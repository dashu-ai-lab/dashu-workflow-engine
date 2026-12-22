package httpapi

import (
	"net/http"
	"strconv"

	"kaiwu-ai/workflow-engine/internal/adapter/httpwire"
	"kaiwu-ai/workflow-engine/internal/application"
)

type eventView struct {
	Seq             string  `json:"event_seq"`
	Kind            string  `json:"kind"`
	OccurredAt      string  `json:"occurred_at"`
	Epoch           string  `json:"execution_epoch"`
	NodeExecutionID *string `json:"node_execution_id"`
	State           *string `json:"state"`
	FailureCode     *int    `json:"failure_code"`
	EvidenceRef     *string `json:"evidence_ref"`
}

type eventPage struct {
	Items  []eventView `json:"items"`
	Next   *string     `json:"next_cursor"`
	Resume string      `json:"resume_cursor"`
}

// openPage 只在对象鉴权通过后解码游标，并绑定本次权限修订、列表类型和筛选项。
func (a *Handler) openPage(p WorkloadPrincipal, kind, id, filter, cursor string) application.OpenQueryPosition {
	return func(access application.Visibility) (application.QueryPosition, error) {
		d := pageDomain(p, HTTPVisibility(access), kind, id, filter)
		pos, err := a.decodeCursor(d, cursor)
		if err != nil {
			return application.QueryPosition{}, err
		}
		if kind == "nodes" && cursor != "" && (pos.Created == nil || a.uuidString(pos.ID) == "") {
			return application.QueryPosition{}, ErrConflict
		}
		return application.QueryPosition{Present: cursor != "", Sequence: pos.Sequence,
			Created: pos.Created, ID: pos.ID}, nil
	}
}

func (a *Handler) listEvents(w http.ResponseWriter, r *http.Request, p WorkloadPrincipal) error {
	limit, cursor, _, err := httpwire.Page(r, "")
	if err != nil {
		return err
	}
	id := a.uuidString(r.PathValue("run_id"))
	open := a.openPage(p, "events", id, "", cursor)
	window, access, err := a.queries.ListEvents(r.Context(), application.Principal(p), id, limit, open)
	if err != nil {
		return err
	}
	d := pageDomain(p, HTTPVisibility(access), "events", id, "")
	resume, err := a.encodeCursor(d, cursorPosition{Sequence: window.NextAfter})
	if err != nil {
		return err
	}
	page := eventPage{Items: formatEventItems(window.Items), Resume: resume}
	// 有无下一页按原始扫描窗决定，不按裁剪后可见条数推断。
	if window.More {
		page.Next = &resume
	}
	writeSuccess(w, 200, page)
	return nil
}

func formatEventItems(items []application.EventProjection) []eventView {
	out := make([]eventView, 0, len(items))
	for _, v := range items {
		out = append(out, eventView{Seq: strconv.FormatInt(v.Sequence, 10),
			Kind: v.Kind, OccurredAt: utcText(v.OccurredAt), Epoch: strconv.FormatInt(v.Epoch, 10),
			NodeExecutionID: v.NodeExecutionID, State: v.State, FailureCode: v.FailureCode,
			EvidenceRef: v.EvidenceRef})
	}
	return out
}

type nodeView struct {
	ID            string            `json:"node_execution_id"`
	NodeID        string            `json:"node_id"`
	Attempt       int               `json:"attempt"`
	IterationPath []string          `json:"iteration_path"`
	State         application.State `json:"state"`
	UpdatedAt     string            `json:"updated_at"`
	ResultRef     *string           `json:"result_ref"`
	FailureCode   *int              `json:"failure_code"`
}

type nodePage struct {
	Items []nodeView `json:"items"`
	Next  *string    `json:"next_cursor"`
}

func (a *Handler) listNodes(w http.ResponseWriter, r *http.Request, p WorkloadPrincipal) error {
	limit, cursor, filter, err := httpwire.Page(r, "node_id")
	if err != nil {
		return err
	}
	id := a.uuidString(r.PathValue("run_id"))
	open := a.openPage(p, "nodes", id, filter, cursor)
	window, access, err := a.queries.ListNodes(r.Context(), application.Principal(p), id, filter, limit, open)
	if err != nil {
		return err
	}
	page := nodePage{Items: formatNodeItems(window.Items)}
	if window.More {
		d := pageDomain(p, HTTPVisibility(access), "nodes", id, filter)
		last := window.Items[len(window.Items)-1]
		next, err := a.encodeCursor(d, cursorPosition{Created: &last.CreatedAt, ID: last.ID})
		if err != nil {
			return err
		}
		page.Next = &next
	}
	writeSuccess(w, 200, page)
	return nil
}

// formatNodeItems 保持空页和空迭代路径的 JSON 数组形状。
func formatNodeItems(items []application.NodeProjection) []nodeView {
	out := make([]nodeView, 0, len(items))
	for _, v := range items {
		path := v.IterationPath
		if path == nil {
			path = []string{}
		}
		out = append(out, nodeView{ID: v.ID, NodeID: v.NodeID, Attempt: v.Attempt, IterationPath: path,
			State: v.State, UpdatedAt: utcText(v.UpdatedAt),
			ResultRef: v.ResultRef, FailureCode: v.FailureCode})
	}
	return out
}
