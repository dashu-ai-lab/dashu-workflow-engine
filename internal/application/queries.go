package application

import (
	"context"
	"time"
)

// QueryScope 来自已经认证的工作负载，不由 URL 或请求正文覆盖。
type QueryScope struct {
	TenantID       string
	EnvironmentRef string
}

// Principal 是受信接入层确认的工作负载身份，不携带原始认证凭据。
type Principal struct {
	CallerRef      string
	TenantID       string
	EnvironmentRef string
}

func (p Principal) scope() QueryScope { return QueryScope{p.TenantID, p.EnvironmentRef} }

// ObjectAccess 表达本次动作的具体对象，任务和尝试由应用层按主库事实填充。
type ObjectAccess struct {
	Action          string
	RunID           string
	TaskID          string
	AttemptID       string
	OperationID     string
	NodeExecutionID string
}

// Visibility 区分元数据读取与成果、检查点的可见性。ViewRef 用于隔离分页会话。
type Visibility struct {
	ViewRef      string
	Result       bool
	Checkpoint   bool
	NodeResults  bool
	Capabilities []string
}

// ObjectAuthorizer 每次按当前对象授权，不允许应用层缓存正向结果。
type ObjectAuthorizer func(context.Context, Principal, ObjectAccess) (Visibility, error)

// RunProjection 保留原始时间、纪元和事件尾水位，由传输层决定输出编码。
type RunProjection struct {
	RunID, TaskID, AttemptID, WorkflowID, VersionID string
	DefinitionDigest, ManifestDigest, Purpose       string
	State                                           State
	Epoch, Watermark                                int64
	CreatedAt, UpdatedAt, DeadlineAt                time.Time
	ResultRef, CheckpointID                         *string
	FailureCode                                     *int
}

// EventProjection 是内部读取模型，不含 HTTP 游标或 JSON 格式。
type EventProjection struct {
	Sequence, Epoch                     int64
	Kind                                string
	OccurredAt                          time.Time
	NodeExecutionID, State, EvidenceRef *string
	FailureCode                         *int
}

// NodeProjection 的 CreatedAt 用于稳定分页，UpdatedAt 仅作为展示数据。
type NodeProjection struct {
	ID, NodeID           string
	Attempt              int
	IterationPath        []string
	State                State
	CreatedAt, UpdatedAt time.Time
	ResultRef            *string
	FailureCode          *int
}

// QueryPosition 是已核验游标的内部位置，解签算法不属于查询用例。
type QueryPosition struct {
	Present  bool
	Sequence int64
	Created  *time.Time
	ID       string
}

// OpenQueryPosition 只在获得当前可见性后调用，使传输层可验证这一权限修订上的游标。
type OpenQueryPosition func(Visibility) (QueryPosition, error)

// RunQueryStore 提供作用域内的投影读取；事件水位和窗口须来自同一读快照。
type RunQueryStore interface {
	ReadRun(context.Context, QueryScope, string) (RunProjection, error)
	ReadOperation(context.Context, QueryScope, string) (CommandReceipt, error)
	ReadEvents(context.Context, QueryScope, string, QueryPosition, int) ([]EventProjection, error)
	ReadNodes(context.Context, QueryScope, string, string, QueryPosition, int) ([]NodeProjection, error)
}

// RunQueries 处理查询授权、可见性和分页推进，不持有 SQL、HTTP 或签名密钥。
type RunQueries struct {
	store RunQueryStore
	auth  ObjectAuthorizer
}

func NewRunQueries(store RunQueryStore, auth ObjectAuthorizer) *RunQueries {
	return &RunQueries{store: store, auth: auth}
}

// AuthorizeRun 先按可信作用域定位，再以原任务尝试验权；授权失败不返回原投影。
func (q *RunQueries) AuthorizeRun(ctx context.Context, p Principal, x ObjectAccess) (RunProjection, Visibility, error) {
	if x.RunID == "" {
		return RunProjection{}, Visibility{}, ErrInput
	}
	r, err := q.store.ReadRun(ctx, p.scope(), x.RunID)
	if err != nil {
		return RunProjection{}, Visibility{}, err
	}
	x.TaskID, x.AttemptID = r.TaskID, r.AttemptID
	access, err := q.auth(ctx, p, x)
	if err != nil {
		return RunProjection{}, Visibility{}, err
	}
	if !access.Result {
		r.ResultRef = nil
	}
	if !access.Checkpoint {
		r.CheckpointID = nil
	}
	return r, access, nil
}

// GetOperation 用回执绑定的实际运行验权，不允许调用方指定替代运行。
func (q *RunQueries) GetOperation(ctx context.Context, p Principal, id string) (CommandReceipt, error) {
	if id == "" {
		return CommandReceipt{}, ErrInput
	}
	op, err := q.store.ReadOperation(ctx, p.scope(), id)
	if err != nil {
		return CommandReceipt{}, err
	}
	x := ObjectAccess{Action: "getWorkflowRunOperation", RunID: op.RunID, OperationID: id}
	if _, _, err := q.AuthorizeRun(ctx, p, x); err != nil {
		return CommandReceipt{}, err
	}
	return op, nil
}

// EventWindow 跟踪原始扫描水位，即便该页没有可见事件，也能继续读取。
type EventWindow struct {
	Items     []EventProjection
	NextAfter int64
	More      bool
}

// ListEvents 先授权再验证相应权限版本上的游标；存储层只接收已解析位置。
func (q *RunQueries) ListEvents(ctx context.Context, p Principal, id string, limit int, open OpenQueryPosition,
) (EventWindow, Visibility, error) {
	if limit < 1 || limit > 100 {
		return EventWindow{}, Visibility{}, ErrInput
	}
	_, access, err := q.AuthorizeRun(ctx, p, ObjectAccess{Action: "listWorkflowRunEvents", RunID: id})
	if err != nil {
		return EventWindow{}, Visibility{}, err
	}
	pos, err := open(access)
	if err != nil {
		return EventWindow{}, Visibility{}, err
	}
	items, err := q.store.ReadEvents(ctx, p.scope(), id, pos, limit+1)
	if err != nil {
		return EventWindow{}, Visibility{}, err
	}
	return visibleEvents(items, limit, pos.Sequence, access), access, nil
}

// visibleEvents 先截断原始扫描窗，再隐藏成果事件或检查点证据。
func visibleEvents(items []EventProjection, limit int, after int64, access Visibility) EventWindow {
	page := EventWindow{More: len(items) > limit, NextAfter: after}
	if page.More {
		items = items[:limit]
	}
	page.Items = make([]EventProjection, 0, len(items))
	for _, item := range items {
		page.NextAfter = item.Sequence
		if item.Kind == "RESULT_AVAILABLE" && !access.Result {
			continue
		}
		if item.Kind == "CHECKPOINT" && !access.Checkpoint {
			item.EvidenceRef = nil
		}
		page.Items = append(page.Items, item)
	}
	return page
}

// NodeWindow 用最后一条扫描记录的不可变坐标签发下一页，不依赖更新时间。
type NodeWindow struct {
	Items []NodeProjection
	More  bool
}

func (q *RunQueries) ListNodes(ctx context.Context, p Principal, id, filter string, limit int, open OpenQueryPosition,
) (NodeWindow, Visibility, error) {
	if limit < 1 || limit > 100 {
		return NodeWindow{}, Visibility{}, ErrInput
	}
	_, access, err := q.AuthorizeRun(ctx, p, ObjectAccess{Action: "listWorkflowNodeExecutions", RunID: id})
	if err != nil {
		return NodeWindow{}, Visibility{}, err
	}
	pos, err := open(access)
	if err != nil {
		return NodeWindow{}, Visibility{}, err
	}
	items, err := q.store.ReadNodes(ctx, p.scope(), id, filter, pos, limit+1)
	if err != nil {
		return NodeWindow{}, Visibility{}, err
	}
	page := NodeWindow{More: len(items) > limit}
	if page.More {
		items = items[:limit]
	}
	page.Items = make([]NodeProjection, 0, len(items))
	for _, item := range items {
		if !access.NodeResults {
			item.ResultRef = nil
		}
		page.Items = append(page.Items, item)
	}
	return page, access, nil
}
