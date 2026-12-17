// Package framing defines the JSON text frames of the database-sync WebSocket
// protocol (version "1"). Mirrors backend/enricher/services/entity_sync/client_sessions.py.
package framing

import (
	"bytes"
	"encoding/json"
	"fmt"
)

const ProtocolVersion = "1"

// === client → server ========================================================

type Hello struct {
	Type         string       `json:"type"` // "hello"
	Version      string       `json:"version"`
	Agent        string       `json:"agent"`
	Capabilities Capabilities `json:"capabilities"`
}

// Capabilities negotiates behaviour newer than protocol "1": a server that
// does not know a capability ignores it, and the server never uses one the
// client did not announce.
type Capabilities struct {
	// Queries is the client's --app-access mode: "off" | "read" | "write". The
	// raw SQL of a query frame is read-only whatever the mode; it tells the
	// server whether the interface may offer write features (which travel as
	// entity deltas, never as query frames). "off" answers every query frame
	// with a query_error.
	Queries string `json:"queries"`
}

type Ack struct {
	Type   string `json:"type"` // "ack"
	UpToID int64  `json:"up_to_id"`
}

type ApplyError struct {
	Type    string `json:"type"` // "apply_error"
	DeltaID *int64 `json:"delta_id,omitempty"`
	Message string `json:"message"`
}

type Ping struct {
	Type string `json:"type"` // "ping"
}

// PreflightReport is the client's privilege self-check on its target database,
// sent after hello so the Sync client card can show provisioning gaps (a
// missing CREATEDB, a revoked DDL right) before the user publishes and waits
// for a delta that would never apply. Nil booleans mean "not determinable" on
// that dialect; the server stamps the receive time.
type PreflightReport struct {
	Dialect  string `json:"dialect"`
	Database string `json:"database,omitempty"`
	User     string `json:"user,omitempty"`
	CreateDB *bool  `json:"create_db"`
	DDL      *bool  `json:"ddl"`
	DML      *bool  `json:"dml"`
	// Trigram reports pg_trgm availability AFTER the client's own
	// CREATE EXTENSION attempt (postgres only; nil elsewhere). Advisory like
	// the rest: search-index DDL is self-guarded server-side and no-ops
	// without the extension, so a false here means "search indexes will not
	// materialize", never "the sync will fail".
	Trigram *bool    `json:"trigram,omitempty"`
	Details []string `json:"details,omitempty"`
}

type Preflight struct {
	Type   string          `json:"type"` // "preflight"
	Report PreflightReport `json:"report"`
}

// QueryColumn is one result column: its name and its database type name,
// lowercased (int8, jsonb, nvarchar…).
type QueryColumn struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// QueryColumns opens a query's answer, once, before any rows — empty for a
// statement that returns no rows.
type QueryColumns struct {
	Type    string        `json:"type"` // "query_columns"
	ID      string        `json:"id"`
	Columns []QueryColumn `json:"columns"`
}

// QueryRows carries one chunk of rows, each an array of JSON-encoded cells;
// a frame stays under the server's inbound frame limit.
type QueryRows struct {
	Type string            `json:"type"` // "query_rows"
	ID   string            `json:"id"`
	Rows []json.RawMessage `json:"rows"`
}

// QueryEnd ends a query that succeeded. Truncated: more than max_rows rows
// existed and only max_rows were sent.
type QueryEnd struct {
	Type      string `json:"type"` // "query_end"
	ID        string `json:"id"`
	RowCount  int    `json:"row_count"`
	Truncated bool   `json:"truncated"`
	ElapsedMS int64  `json:"elapsed_ms"`
}

// QueryError ends a query that failed, was refused, timed out or was
// cancelled. Exactly one of QueryEnd and QueryError ends each query.
type QueryError struct {
	Type    string `json:"type"` // "query_error"
	ID      string `json:"id"`
	Message string `json:"message"`
}

// === server → client ========================================================

type Delta struct {
	ID         int64   `json:"id"`
	Kind       string  `json:"kind"` // "data" | "schema"
	Op         string  `json:"op"`   // "upsert" | "delete" | "migrate"
	EntityType *string `json:"entity_type"`
	Revision   *int64  `json:"revision"`
	SQL        string  `json:"sql"`
}

type Batch struct {
	Type    string  `json:"type"` // "batch"
	Deltas  []Delta `json:"deltas"`
	HasMore bool    `json:"has_more"`
	// SnapshotRequired pauses the feed: the server withholds deltas until the
	// replica re-applies the .sql snapshot (rows written while a schema was
	// unlinked exist only there). The batch is empty when set; re-bootstrap,
	// then delivery resumes. Absent on older servers (zero value = false).
	SnapshotRequired bool `json:"snapshot_required"`
}

type Pong struct {
	Type string `json:"type"` // "pong"
}

// Query asks the client to run, or only to validate, one SQL statement on its
// replica. The client runs it read-only whatever its --app-access mode.
type Query struct {
	Type string `json:"type"` // "query"
	ID   string `json:"id"`
	// SQL is exactly one statement, its placeholders already in the driver's
	// form ($1… on PostgreSQL, @p1… on SQL Server).
	SQL string `json:"sql"`
	// Params are the positional values of the placeholders, JSON scalars.
	// Numbers stay json.Number so an integer keeps every digit.
	Params []any `json:"params"`
	// Mode is "read" (run it and stream the rows) or "parse" (validate it,
	// never execute it).
	Mode      string `json:"mode"`
	MaxRows   int    `json:"max_rows"`
	TimeoutMS int    `json:"timeout_ms"`
}

// Cancel stops the running query of that id; it then ends with a
// query_error "cancelled".
type Cancel struct {
	Type string `json:"type"` // "cancel"
	ID   string `json:"id"`
}

// Unknown is a server frame of a type this release does not know. It is
// ignored, so a newer server's frames never make the client reconnect in a
// loop.
type Unknown struct {
	Type string
}

// Decode parses a server frame by its "type" discriminator.
func Decode(raw []byte) (any, error) {
	var head struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return nil, fmt.Errorf("frame: %w", err)
	}
	switch head.Type {
	case "batch":
		var f Batch
		if err := json.Unmarshal(raw, &f); err != nil {
			return nil, err
		}
		return f, nil
	case "pong":
		return Pong{Type: "pong"}, nil
	case "query":
		var f Query
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		if err := dec.Decode(&f); err != nil {
			return nil, err
		}
		return f, nil
	case "cancel":
		var f Cancel
		if err := json.Unmarshal(raw, &f); err != nil {
			return nil, err
		}
		return f, nil
	default:
		return Unknown{Type: head.Type}, nil
	}
}
