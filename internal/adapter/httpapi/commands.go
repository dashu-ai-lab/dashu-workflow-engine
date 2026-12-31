package httpapi

import (
	"net/http"
	"strconv"
	"time"

	"dashu-ai/workflow-engine/internal/adapter/httpwire"
	"dashu-ai/workflow-engine/internal/application"
)

type startBody struct {
	TaskID           string    `json:"task_id"`
	AttemptID        string    `json:"attempt_id"`
	WorkflowID       string    `json:"workflow_id"`
	VersionID        string    `json:"version_id"`
	DefinitionDigest string    `json:"definition_digest"`
	ManifestDigest   string    `json:"manifest_digest"`
	InputRef         string    `json:"input_snapshot_ref"`
	Deadline         time.Time `json:"deadline_at"`
	Purpose          string    `json:"purpose"`
	GrantRef         string    `json:"dispatch_grant_ref"`
	BudgetRef        string    `json:"budget_ref,omitempty"`
	ReleaseRef       string    `json:"release_ref,omitempty"`
}

// startRun 只接受范围内的派发命令。正式激活版本、用途和期限由专门的在线派发护栏核验。
func (a *Handler) startRun(w http.ResponseWriter, r *http.Request, p WorkloadPrincipal) error {
	key, err := commandKey(r)
	if err != nil {
		return err
	}
	var b startBody
	if err := httpwire.BodyJSON(w, r, &b); err != nil {
		return err
	}
	d := application.Dispatch{
		TenantID: p.TenantID, EnvironmentRef: p.EnvironmentRef, TaskID: b.TaskID, AttemptID: b.AttemptID,
		GrantRef: b.GrantRef, InputRef: b.InputRef, Deadline: b.Deadline, Purpose: b.Purpose,
		BudgetRef: b.BudgetRef, ReleaseRef: b.ReleaseRef,
		Binding: application.Binding{
			WorkflowID: a.uuidString(b.WorkflowID), VersionID: a.uuidString(b.VersionID),
			DefinitionDigest: b.DefinitionDigest, ManifestDigest: b.ManifestDigest,
		},
	}
	if !a.ports.ValidStart(p.CallerRef, key, d) {
		return ErrInput
	}
	x := HTTPAccess{Action: "startWorkflowRun", TaskID: d.TaskID, AttemptID: d.AttemptID}
	if _, err := a.authorize(r.Context(), p, x); err != nil {
		return err
	}
	receipt, err := a.ports.Start(r.Context(), p.CallerRef, key, d)
	if err != nil {
		return err
	}
	sendReceipt(w, 202, receipt.OperationID, receipt)
	return nil
}

type cancelBody struct {
	DecisionRef string `json:"cancel_decision_ref"`
	Epoch       string `json:"expected_execution_epoch"`
}

type resumeBody struct {
	CheckpointID string `json:"checkpoint_id"`
	Epoch        string `json:"expected_execution_epoch"`
	DecisionRef  string `json:"decision_ref"`
}

func (a *Handler) cancelRun(w http.ResponseWriter, r *http.Request, p WorkloadPrincipal) error {
	key, err := commandKey(r)
	if err != nil {
		return err
	}
	var b cancelBody
	if err := httpwire.BodyJSON(w, r, &b); err != nil {
		return err
	}
	run := a.requestCoordinate(p, r.PathValue("run_id"), b.Epoch)
	if run.RunID == "" || run.Epoch <= 0 || !isRef(b.DecisionRef) {
		return ErrInput
	}
	if _, _, err := a.authorizeRun(r.Context(), p, "cancelWorkflowRun", run.RunID, ""); err != nil {
		return err
	}
	// 保留调用方提交的确切旧纪元供持久回执核对，不以主库当前纪元悄悄替换。
	req := application.CancelRequest{Run: run, DecisionRef: b.DecisionRef}
	receipt, err := a.ports.Cancel(r.Context(), p.CallerRef, key, req)
	if err != nil {
		return err
	}
	sendReceipt(w, receipt.HTTPStatus, receipt.OperationID, receipt)
	return nil
}

func (a *Handler) resumeRun(w http.ResponseWriter, r *http.Request, p WorkloadPrincipal) error {
	key, err := commandKey(r)
	if err != nil {
		return err
	}
	var b resumeBody
	if err := httpwire.BodyJSON(w, r, &b); err != nil {
		return err
	}
	req := application.ResumeRequest{Run: a.requestCoordinate(p, r.PathValue("run_id"), b.Epoch),
		CheckpointID: a.uuidString(b.CheckpointID), DecisionRef: b.DecisionRef}
	if !a.ports.NormalizeResume(&req) {
		return ErrInput
	}
	if _, _, err := a.authorizeRun(r.Context(), p, "resumeWorkflowRun", req.Run.RunID, ""); err != nil {
		return err
	}
	receipt, err := a.ports.Resume(r.Context(), p.CallerRef, key, req)
	if err != nil {
		return err
	}
	sendReceipt(w, receipt.HTTPStatus, receipt.OperationID, receipt)
	return nil
}

// 路径只提供运行 ID，租户和环境一律来自已验证的工作负载身份。
func (a *Handler) requestCoordinate(p WorkloadPrincipal, run, epoch string) application.RunCoordinate {
	return application.RunCoordinate{TenantID: p.TenantID, EnvironmentRef: p.EnvironmentRef,
		RunID: a.uuidString(run), Epoch: parseEpoch(epoch)}
}

type proofBody struct {
	Phase              string `json:"phase"`
	AuthorizationRef   string `json:"authorization_ref"`
	TaskID             string `json:"task_id"`
	AttemptID          string `json:"attempt_id"`
	RunID              string `json:"run_id"`
	NodeExecutionID    string `json:"node_execution_id"`
	Epoch              string `json:"execution_epoch"`
	VersionID          string `json:"version_id"`
	InvocationID       string `json:"invocation_id"`
	ResourceVersionRef string `json:"resource_version_ref"`
	Action             string `json:"action"`
	ToolRef            string `json:"tool_ref,omitempty"`
}

func (a *Handler) verifyProof(w http.ResponseWriter, r *http.Request, p WorkloadPrincipal) error {
	if _, err := httpwire.Query(r); err != nil {
		return err
	}
	var b proofBody
	if err := httpwire.BodyJSON(w, r, &b); err != nil {
		return err
	}
	req := application.NodeProofRequest{RunCoordinate: a.requestCoordinate(p, b.RunID, b.Epoch), Phase: b.Phase,
		AuthorizationRef: b.AuthorizationRef, TaskID: b.TaskID, AttemptID: b.AttemptID,
		NodeExecutionID: a.uuidString(b.NodeExecutionID), VersionID: a.uuidString(b.VersionID),
		InvocationID: b.InvocationID, ResourceVersionRef: b.ResourceVersionRef,
		Action: b.Action, ToolRef: b.ToolRef}
	if !a.ports.ValidProof(req) {
		return ErrInput
	}
	run, _, err := a.authorizeRun(r.Context(), p, "verifyWorkflowNodeProof", req.RunID, req.NodeExecutionID)
	if err != nil {
		return err
	}
	if run.TaskID != req.TaskID || run.AttemptID != req.AttemptID {
		return ErrPermission
	}
	proof, err := a.ports.Verify(r.Context(), req)
	if err != nil {
		return err
	}
	b.RunID, b.NodeExecutionID, b.VersionID = proof.RunID, proof.NodeExecutionID, proof.VersionID
	b.Epoch = strconv.FormatInt(proof.Epoch, 10)
	writeSuccess(w, 200, struct {
		proofBody
		ExecutionSubjectRef string `json:"execution_subject_ref"`
		CheckedAt           string `json:"checked_at"`
	}{b, proof.ExecutionSubjectRef, utcText(proof.CheckedAt)})
	return nil
}
