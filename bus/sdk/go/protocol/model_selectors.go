// SPDX-License-Identifier: MIT

package protocol

import (
	"bytes"
	"encoding/json"
	"strconv"
)

// modelSelectorEscapesValid runs on schema-validated JSON. Inspect the raw
// selectors before typed decoding can replace an unpaired surrogate with U+FFFD.
func modelSelectorEscapesValid(definition string, raw []byte) bool {
	if !bytes.Contains(raw, []byte(`\u`)) {
		return true
	}
	var fields struct {
		Models       []json.RawMessage `json:"models"`
		ModelCatalog struct {
			Models []json.RawMessage `json:"models"`
		} `json:"model_catalog"`
	}
	var selectors []json.RawMessage
	switch definition {
	case "LaneModelIDs":
		_ = json.Unmarshal(raw, &selectors)
	case "ModelCatalog", "LaneModelsResult", "SessionHelloRequest":
		_ = json.Unmarshal(raw, &fields)
		selectors = fields.Models
		if definition == "SessionHelloRequest" {
			selectors = fields.ModelCatalog.Models
		}
	default:
		return true
	}
	for _, token := range selectors {
		for {
			start := bytes.IndexByte(token, '\\')
			if start < 0 {
				break
			}
			token = token[start+1:]
			if token[0] != 'u' {
				token = token[1:]
				continue
			}
			unit, _ := strconv.ParseUint(string(token[1:5]), 16, 16)
			token = token[5:]
			if unit >= 0xdc00 && unit <= 0xdfff {
				return false
			}
			if unit >= 0xd800 && unit <= 0xdbff {
				if len(token) < 6 || !bytes.HasPrefix(token, []byte(`\u`)) {
					return false
				}
				low, _ := strconv.ParseUint(string(token[2:6]), 16, 16)
				if low < 0xdc00 || low > 0xdfff {
					return false
				}
				token = token[6:]
			}
		}
	}
	return true
}
