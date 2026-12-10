package main

import (
	"encoding/json"

	"agy-acp-gateway-go/internal/acp"
)

type acpCapabilities = acp.Capabilities

func parseAcpCapabilities(raw []byte) (acpCapabilities, error) {
	return acp.ParseCapabilities(raw)
}

func (e *SharedAcpEngine) capabilities() acpCapabilities {
	if e == nil {
		return acpCapabilities{}
	}
	e.capsMu.RLock()
	defer e.capsMu.RUnlock()
	return e.caps
}

// CapabilitiesReady returns the initialized engine capabilities and whether initialize has completed.
func (e *SharedAcpEngine) CapabilitiesReady() (acp.Capabilities, bool) {
	if e == nil {
		return acp.Capabilities{}, false
	}
	e.capsMu.RLock()
	defer e.capsMu.RUnlock()
	return e.caps, e.capsReady
}

// Capabilities implements acp.Engine.
func (e *SharedAcpEngine) Capabilities() acp.Capabilities {
	return e.capabilities()
}

var _ = json.Unmarshal
