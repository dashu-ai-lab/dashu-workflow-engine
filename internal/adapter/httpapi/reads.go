package httpapi

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"kaiwu-ai/workflow-engine/internal/adapter/httpwire"
	"kaiwu-ai/workflow-engine/internal/application"
)

type runView struct {
	RunID            string            `json:"run_id"`
	TaskID           string            `json:"task_id"`
	AttemptID        string            `json:"attempt_id"`
	WorkflowID       string            `json:"workflow_id"`
	VersionID        string            `json:"version_id"`
	DefinitionDigest string            `json:"definition_digest"`
	ManifestDigest   string            `json:"manifest_digest"`
	Purpose          string            `json:"purpose"`
	State            application.State `json:"state"`
	Epoch            string            `json:"execution_epoch"`
	CreatedAt        string            `json:"created_at"`
	UpdatedAt        string            `json:"updated_at"`
	DeadlineAt       string            `json:"deadline_at"`
	ResultRef        *string           `json:"result_ref"`
	FailureCode      *int              `json:"failure_code"`
	CheckpointID     *string           `json:"checkpoint_id"`
	Cursor           string            `json:"events_cursor"`
}

// authorizeQuery 在应用层已解析真实任务尝试后，调用原 HTTP 权威端口验权。
func (a *Handler) authorizeQuery(ctx context.Context, p application.Principal, x application.ObjectAccess,
) (application.Visibility, error) {
	v, err := a.authorize(ctx, WorkloadPrincipal(p), HTTPAccess(x))
	return application.Visibility(v), err
}

// authorizeRun 使取消、恢复和节点证明继续复用同一套主库对象鉴权。
func (a *Handler) authorizeRun(ctx context.Context, p WorkloadPrincipal, action, runID, nodeID string,
) (application.RunProjection, application.Visibility, error) {
	x := application.ObjectAccess{Action: action, RunID: runID, NodeExecutionID: nodeID}
	return a.queries.AuthorizeRun(ctx, application.Principal(p), x)
}

// formatRun 只编码 HTTP 字段；敏感引用已由应用层按当前权限裁剪。
func formatRun(v application.RunProjection, cursor string) runView {
	return runView{
		RunID: v.RunID, TaskID: v.TaskID, AttemptID: v.AttemptID,
		WorkflowID: v.WorkflowID, VersionID: v.VersionID, DefinitionDigest: v.DefinitionDigest,
		ManifestDigest: v.ManifestDigest, Purpose: v.Purpose, State: v.State,
		Epoch: strconv.FormatInt(v.Epoch, 10), CreatedAt: utcText(v.CreatedAt),
		UpdatedAt: utcText(v.UpdatedAt), DeadlineAt: utcText(v.DeadlineAt),
		ResultRef: v.ResultRef, FailureCode: v.FailureCode, CheckpointID: v.CheckpointID, Cursor: cursor,
	}
}

func (a *Handler) getRun(w http.ResponseWriter, r *http.Request, p WorkloadPrincipal) error {
	if _, err := httpwire.Query(r); err != nil {
		return err
	}
	id := a.uuidString(r.PathValue("run_id"))
	v, access, err := a.authorizeRun(r.Context(), p, "getWorkflowRun", id, "")
	if err != nil {
		return err
	}
	domain := pageDomain(p, HTTPVisibility(access), "events", id, "")
	cursor, err := a.encodeCursor(domain, cursorPosition{Sequence: v.Watermark})
	if err != nil {
		return err
	}
	writeSuccess(w, 200, formatRun(v, cursor))
	return nil
}

func (a *Handler) getOperation(w http.ResponseWriter, r *http.Request, p WorkloadPrincipal) error {
	if _, err := httpwire.Query(r); err != nil {
		return err
	}
	id := a.uuidString(r.PathValue("operation_id"))
	op, err := a.queries.GetOperation(r.Context(), application.Principal(p), id)
	if err != nil {
		return err
	}
	writeSuccess(w, 200, op)
	return nil
}

// ready 与宿主启动复用相同探针；存储与权威失败仍返回不同公开错误码。
func (a *Handler) ready(w http.ResponseWriter, r *http.Request) {
	ctx, stop := context.WithTimeout(r.Context(), 2*time.Second)
	defer stop()
	if err := a.ports.StorageReady(ctx); err != nil {
		writeProblem(w, ErrStoreUnavailable)
		return
	}
	if a.ports.AuthorityReady != nil && a.ports.AuthorityReady(ctx) != nil {
		writeProblem(w, ErrAuthorityUnavailable)
		return
	}
	writeSuccess(w, 200, struct{}{})
}
