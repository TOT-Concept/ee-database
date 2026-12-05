package framing

import (
	"encoding/json"
	"testing"
)

func TestDecodeBatch(t *testing.T) {
	raw := []byte(`{"type":"batch","deltas":[{"id":7,"kind":"data","op":"upsert",` +
		`"entity_type":"Company","revision":3,"sql":"INSERT INTO x VALUES (1);"}],"has_more":true}`)
	frame, err := Decode(raw)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	batch, ok := frame.(Batch)
	if !ok {
		t.Fatalf("expected Batch, got %T", frame)
	}
	if len(batch.Deltas) != 1 || batch.Deltas[0].ID != 7 || !batch.HasMore {
		t.Fatalf("unexpected batch: %+v", batch)
	}
	if *batch.Deltas[0].EntityType != "Company" || *batch.Deltas[0].Revision != 3 {
		t.Fatalf("unexpected delta fields: %+v", batch.Deltas[0])
	}
}

func TestDecodeNullableDeltaFields(t *testing.T) {
	raw := []byte(`{"type":"batch","deltas":[{"id":1,"kind":"schema","op":"migrate",` +
		`"entity_type":null,"revision":null,"sql":"CREATE TABLE y ();"}],"has_more":false}`)
	frame, err := Decode(raw)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	batch := frame.(Batch)
	if batch.Deltas[0].EntityType != nil || batch.Deltas[0].Revision != nil {
		t.Fatalf("expected nil nullable fields: %+v", batch.Deltas[0])
	}
}

// A frame type this release does not know is handed back as Unknown, never
// as an error: a newer server must not make the client reconnect in a loop.
func TestDecodeUnknownType(t *testing.T) {
	frame, err := Decode([]byte(`{"type":"mystery","payload":{"x":1}}`))
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if frame != (Unknown{Type: "mystery"}) {
		t.Fatalf("frame = %#v", frame)
	}
	if _, err := Decode([]byte(`not json`)); err == nil {
		t.Fatal("a frame that is not JSON must still fail")
	}
}

// A query keeps its integer parameters exact: numbers decode as json.Number.
func TestDecodeQueryAndCancel(t *testing.T) {
	raw := []byte(`{"type":"query","id":"q-1","sql":"SELECT * FROM t WHERE a = $1 AND b = $2",` +
		`"params":[9007199254740993,"x",null,true,1.5],"mode":"read","max_rows":10000,"timeout_ms":30000}`)
	frame, err := Decode(raw)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	q, ok := frame.(Query)
	if !ok || q.ID != "q-1" || q.Mode != "read" || q.MaxRows != 10000 || q.TimeoutMS != 30000 {
		t.Fatalf("query = %#v", frame)
	}
	if n, ok := q.Params[0].(json.Number); !ok || n.String() != "9007199254740993" {
		t.Errorf("params[0] = %#v, want the exact json.Number", q.Params[0])
	}
	if q.Params[1] != "x" || q.Params[2] != nil || q.Params[3] != true || q.Params[4] != json.Number("1.5") {
		t.Errorf("params = %#v", q.Params)
	}
	frame, err = Decode([]byte(`{"type":"cancel","id":"q-1"}`))
	if err != nil || frame != (Cancel{Type: "cancel", ID: "q-1"}) {
		t.Fatalf("cancel = %#v, %v", frame, err)
	}
}

// The client's query frames, as the server reads them.
func TestQueryFramesWire(t *testing.T) {
	for _, tc := range []struct {
		frame any
		want  string
	}{
		{Hello{Type: "hello", Version: "1", Agent: "ee-database/1.8.0", Capabilities: Capabilities{Queries: "write"}},
			`{"type":"hello","version":"1","agent":"ee-database/1.8.0","capabilities":{"queries":"write"}}`},
		{QueryColumns{Type: "query_columns", ID: "q", Columns: []QueryColumn{{Name: "id", Type: "int8"}}},
			`{"type":"query_columns","id":"q","columns":[{"name":"id","type":"int8"}]}`},
		{QueryColumns{Type: "query_columns", ID: "q", Columns: []QueryColumn{}},
			`{"type":"query_columns","id":"q","columns":[]}`},
		{QueryRows{Type: "query_rows", ID: "q", Rows: []json.RawMessage{json.RawMessage(`[1,"a",null]`)}},
			`{"type":"query_rows","id":"q","rows":[[1,"a",null]]}`},
		{QueryEnd{Type: "query_end", ID: "q", RowCount: 1, ElapsedMS: 12},
			`{"type":"query_end","id":"q","row_count":1,"truncated":false,"elapsed_ms":12}`},
		{QueryError{Type: "query_error", ID: "q", Message: "cancelled"},
			`{"type":"query_error","id":"q","message":"cancelled"}`},
	} {
		raw, err := json.Marshal(tc.frame)
		if err != nil || string(raw) != tc.want {
			t.Errorf("got %s (%v), want %s", raw, err, tc.want)
		}
	}
}

func TestAckRoundTrip(t *testing.T) {
	raw, err := json.Marshal(Ack{Type: "ack", UpToID: 42})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	want := `{"type":"ack","up_to_id":42}`
	if string(raw) != want {
		t.Fatalf("got %s, want %s", raw, want)
	}
}

// A host reads the registration's database type and the generation of its
// target: it serves one type, and a profile claimed at another generation
// belongs to the previous target.
func TestDecodeHostRegistration(t *testing.T) {
	raw := []byte(`{"type":"assigned","registrations":[{"database_id":"db-1","name":"Films",` +
		`"dialect":"sqlserver","database_name":"films__2","target_generation":2,` +
		`"claimable":true,"has_active_credential":false,"credential_host_id":null}]}`)
	frame, err := DecodeHost(raw)
	if err != nil {
		t.Fatalf("DecodeHost: %v", err)
	}
	assigned, ok := frame.(HostAssigned)
	if !ok || len(assigned.Registrations) != 1 {
		t.Fatalf("unexpected frame: %#v", frame)
	}
	want := HostRegistration{
		DatabaseID: "db-1", Name: "Films", Dialect: "sqlserver", DatabaseName: "films__2",
		TargetGeneration: 2, Claimable: true,
	}
	if got := assigned.Registrations[0]; got != want {
		t.Fatalf("registration = %+v, want %+v", got, want)
	}

	// A server that does not count generations yet sends none: generation 0.
	frame, err = DecodeHost([]byte(`{"type":"registration_assigned","registration":` +
		`{"database_id":"db-2","name":"Books","dialect":"postgres","database_name":"books","claimable":true}}`))
	if err != nil {
		t.Fatalf("DecodeHost: %v", err)
	}
	if reg := frame.(HostRegistrationAssigned).Registration; reg.TargetGeneration != 0 || reg.Dialect != "postgres" {
		t.Fatalf("registration = %+v", reg)
	}
}
