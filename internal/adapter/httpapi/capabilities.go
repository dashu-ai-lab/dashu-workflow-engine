package httpapi

import (
	"encoding/json"
	"net/http"
	"slices"

	"kaiwu-ai/workflow-engine/internal/adapter/httpwire"
)

// 本地目录只说明可编译与当前可调度的节点，不携带企业市场目录或资源凭据。
const capabilityRevision = "workflow-local-v1"

type nodeCapability struct {
	Type         string          `json:"type"`
	Version      string          `json:"node_version"`
	Config       json.RawMessage `json:"config_schema"`
	Inputs       []string        `json:"input_ports"`
	Outputs      []string        `json:"output_ports"`
	ResourceKind []string        `json:"supported_resource_kinds"`
	Availability string          `json:"availability"`
}

// 空端口名对应 DSL 默认边，必须省略或留空；不要生成编译器不接受的 default 标识。
func localCapabilities() []nodeCapability {
	const closed = `"type":"object","additionalProperties":false`
	const outSchema = `{` + closed + `,"properties":{"outputs":{"type":"object"}}}`
	const condSchema = `{` + closed + `,"required":["inputs"],"properties":{"inputs":{` + closed +
		`,"properties":{"condition":{"type":"object"}},"required":["condition"]}}}`
	mcpSchema := `{` + closed + `,"required":["resource_ref"],"properties":{"resource_ref":{"type":"object"},` +
		`"inputs":{"type":"object"},"timeout_ms":{"type":"integer","minimum":0,"maximum":30000}}}`
	inout := []string{""}
	none := []string{}
	return []nodeCapability{
		{"assign", "1", json.RawMessage(outSchema), inout, inout, none, "AVAILABLE"},
		{"end", "1", json.RawMessage(outSchema), inout, none, none, "AVAILABLE"},
		{"if_else", "1", json.RawMessage(condSchema), inout, []string{"true", "false"}, none, "AVAILABLE"},
		{"mcp_tool", "1", json.RawMessage(mcpSchema), inout, inout, []string{"MCP"}, "DISABLED"},
		{"start", "1", json.RawMessage(`{` + closed + `}`), none, inout, none, "AVAILABLE"},
	}
}

func (a *Handler) listCapabilities(w http.ResponseWriter, r *http.Request, p WorkloadPrincipal) error {
	limit, cursor, filter, err := httpwire.Page(r, "type")
	if err != nil {
		return err
	}
	access, err := a.authorize(r.Context(), p, HTTPAccess{Action: "listWorkflowNodeCapabilities"})
	if err != nil {
		return err
	}
	d := pageDomain(p, access, "capabilities", capabilityRevision, filter)
	pos, err := a.decodeCursor(d, cursor)
	if err != nil {
		return err
	}
	items := make([]nodeCapability, 0, limit+1)
	for _, c := range localCapabilities() {
		if (filter == "" || c.Type == filter) &&
			slices.Contains(access.Capabilities, c.Type) && c.Type > pos.ID {
			items = append(items, c)
		}
	}
	var next *string
	if len(items) > limit {
		items = items[:limit]
		value, err := a.encodeCursor(d, cursorPosition{ID: items[limit-1].Type})
		if err != nil {
			return err
		}
		next = &value
	}
	writeSuccess(w, 200, struct {
		Revision string           `json:"registry_revision"`
		Items    []nodeCapability `json:"items"`
		Next     *string          `json:"next_cursor"`
	}{capabilityRevision, items, next})
	return nil
}
