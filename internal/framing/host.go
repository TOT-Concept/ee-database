package framing

// Host control-plane frames (issue #65), protocol "1". Mirrors
// backend/enricher/services/entity_sync/transport/host_sessions.py.
//
// The control plane carries assignments and host status only — claimed
// databases open the ordinary per-database data plane (sync.Dial + Pump).

import (
	"encoding/json"
	"fmt"
)

// === host → server ==========================================================

type HostHello struct {
	Type    string `json:"type"` // "hello"
	Version string `json:"version"`
	Agent   string `json:"agent"`
	// Dialect of the host's base DSN — feeds the server's assignment
	// eligibility (a registration is only auto-assigned to a host of its dialect).
	Dialect string `json:"dialect,omitempty"`
}

// HostRegistrationStatus tells the server why this host could not start a
// registration — Stage and Error set — or, with no Error, that it started it.
// The server shows it on the database's Sync client card (CLI >= 1.9.0).
type HostRegistrationStatus struct {
	Type       string `json:"type"` // "registration_status"
	DatabaseID string `json:"database_id"`
	// Stage is the step that failed: claim, profile, create_database,
	// connect or sync.
	Stage string `json:"stage,omitempty"`
	Error string `json:"error,omitempty"`
}

// Preflight (preflight report) and Ping are shared with the data plane.

// === server → host ==========================================================

// HostRegistration is one database sync assigned to this host.
type HostRegistration struct {
	DatabaseID   string `json:"database_id"`
	Name         string `json:"name"`
	Dialect      string `json:"dialect"`
	DatabaseName string `json:"database_name"` // server-suggested physical name
	// TargetGeneration counts the changes of the registration's target
	// database: a local profile claimed at another count is the old target's.
	TargetGeneration int `json:"target_generation"`
}

// HostAssigned is the reconcile list sent after hello: the full set of
// registrations assigned to this host. Push events are a doorbell; this list
// is the source of truth, so offline-created registrations are never missed.
type HostAssigned struct {
	Type          string             `json:"type"` // "assigned"
	Registrations []HostRegistration `json:"registrations"`
}

type HostRegistrationAssigned struct {
	Type         string           `json:"type"` // "registration_assigned"
	Registration HostRegistration `json:"registration"`
}

type HostRegistrationRevoked struct {
	Type       string `json:"type"` // "registration_revoked"
	DatabaseID string `json:"database_id"`
}

// DecodeHost parses a server control-plane frame by its "type" discriminator.
func DecodeHost(raw []byte) (any, error) {
	var head struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return nil, fmt.Errorf("host frame: %w", err)
	}
	switch head.Type {
	case "assigned":
		var f HostAssigned
		if err := json.Unmarshal(raw, &f); err != nil {
			return nil, err
		}
		return f, nil
	case "registration_assigned":
		var f HostRegistrationAssigned
		if err := json.Unmarshal(raw, &f); err != nil {
			return nil, err
		}
		return f, nil
	case "registration_revoked":
		var f HostRegistrationRevoked
		if err := json.Unmarshal(raw, &f); err != nil {
			return nil, err
		}
		return f, nil
	case "pong":
		return Pong{Type: "pong"}, nil
	default:
		return nil, fmt.Errorf("host frame: unknown type %q", head.Type)
	}
}
