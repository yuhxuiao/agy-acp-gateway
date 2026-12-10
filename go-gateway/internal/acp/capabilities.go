package acp

import (
	"encoding/json"
	"errors"
	"strings"
)

// Capabilities records the capabilities advertised by agy during initialize.
type Capabilities struct {
	Resume          bool
	Load            bool
	McpHTTP         bool
	PromptImage     bool
	PromptAudio     bool
	EmbeddedContext bool
}

// SupportsNativeMultimodal reports whether the upstream ACP binary advertises native
// inline audio and embedded resource context support in session/prompt.
func (c Capabilities) SupportsNativeMultimodal() bool {
	return c.PromptAudio && c.EmbeddedContext
}

// ParseCapabilities parses an ACP initialize JSON result into normalized Capabilities.
func ParseCapabilities(raw []byte) (Capabilities, error) {
	var r struct {
		ProtocolVersion   int `json:"protocolVersion"`
		AgentCapabilities struct {
			LoadSession         bool                       `json:"loadSession"`
			SessionCapabilities map[string]json.RawMessage `json:"sessionCapabilities"`
			McpCapabilities     struct {
				HTTP bool `json:"http"`
			} `json:"mcpCapabilities"`
			PromptCapabilities map[string]json.RawMessage `json:"promptCapabilities"`
		} `json:"agentCapabilities"`
	}
	if err := json.Unmarshal(raw, &r); err != nil {
		return Capabilities{}, err
	}
	if r.ProtocolVersion != 1 {
		return Capabilities{}, errors.New("unsupported ACP protocol version; expected v1")
	}
	declared := func(v json.RawMessage) bool {
		s := strings.TrimSpace(string(v))
		return s != "" && s != "null" && s != "false"
	}
	return Capabilities{
		Resume:          declared(r.AgentCapabilities.SessionCapabilities["resume"]),
		Load:            r.AgentCapabilities.LoadSession || declared(r.AgentCapabilities.SessionCapabilities["load"]),
		McpHTTP:         r.AgentCapabilities.McpCapabilities.HTTP,
		PromptImage:     declared(r.AgentCapabilities.PromptCapabilities["image"]),
		PromptAudio:     declared(r.AgentCapabilities.PromptCapabilities["audio"]),
		EmbeddedContext: declared(r.AgentCapabilities.PromptCapabilities["embeddedContext"]),
	}, nil
}
