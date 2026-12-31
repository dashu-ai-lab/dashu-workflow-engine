package workflowengine

import (
	"encoding/json"

	"dashu-ai/workflow-engine/internal/domain"
)

const maxJSON = domain.MaxJSON

func fitsPayload(value any) bool { return domain.FitsPayload(value) }

// CanonicalDigest 沿用原快照摘要口径，已有封存版本不需要重新计算或迁移。
func CanonicalDigest(raw json.RawMessage) (string, error) { return domain.CanonicalDigest(raw) }

func scanJSON(d *json.Decoder) error                  { return domain.ScanJSON(d) }
func decodeJSON(raw json.RawMessage, v any) error     { return domain.DecodeJSON(raw, v) }
func matches(raw json.RawMessage, digest string) bool { return domain.MatchesDigest(raw, digest) }
func isDigest(value string) bool                      { return domain.IsDigest(value) }
func isRef(value string) bool                         { return domain.IsRef(value) }
