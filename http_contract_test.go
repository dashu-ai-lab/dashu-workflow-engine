package workflowengine

import (
	"encoding/json"
	"time"
)

// 从客户端视角固定路径和选定 JSON 字段，不复用服务端 DTO，以捕获契约意外漂移。
const (
	engineAudience = "workflow-engine"
	runPath        = "/internal/v1/workflow-runs"
	operationPath  = "/internal/v1/workflow-run-operations/"
)

type runView struct {
	State        State   `json:"state"`
	Epoch        string  `json:"execution_epoch"`
	ResultRef    *string `json:"result_ref"`
	CheckpointID *string `json:"checkpoint_id"`
	Cursor       string  `json:"events_cursor"`
}

type eventPage struct {
	Items []struct {
		Seq  string `json:"event_seq"`
		Kind string `json:"kind"`
	} `json:"items"`
	Next   *string `json:"next_cursor"`
	Resume string  `json:"resume_cursor"`
}

type nodePage struct {
	Items []struct {
		ID            string   `json:"node_execution_id"`
		IterationPath []string `json:"iteration_path"`
	} `json:"items"`
	Next *string `json:"next_cursor"`
}

type nodeCapability struct {
	Availability string          `json:"availability"`
	Config       json.RawMessage `json:"config_schema"`
}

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

type cancelBody struct {
	DecisionRef string `json:"cancel_decision_ref"`
	Epoch       string `json:"expected_execution_epoch"`
}

type resumeBody struct {
	CheckpointID string `json:"checkpoint_id"`
	Epoch        string `json:"expected_execution_epoch"`
	DecisionRef  string `json:"decision_ref"`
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
