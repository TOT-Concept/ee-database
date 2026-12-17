package query

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOT-Concept/ee-database/internal/framing"
)

func cellJSON(t *testing.T, dbType string, v any) string {
	t.Helper()
	raw, err := json.Marshal(encodeCell(dbType, v))
	if err != nil {
		t.Fatalf("marshal %s %v: %v", dbType, v, err)
	}
	return string(raw)
}

func TestEncodeCell(t *testing.T) {
	paris := time.FixedZone("CET", 3600)
	at := time.Date(2026, 12, 3, 14, 5, 6, 123456000, paris)
	cases := []struct {
		name   string
		dbType string
		value  any
		want   string
	}{
		{"null", "int8", nil, `null`},
		{"bool", "bool", true, `true`},
		{"bit", "bit", false, `false`},
		{"small integer", "int8", int64(42), `42`},
		{"2^53 is still exact", "int8", int64(1 << 53), `9007199254740992`},
		{"beyond 2^53", "int8", int64(1<<53 + 1), `"9007199254740993"`},
		{"below -2^53", "bigint", int64(math.MinInt64), `"-9223372036854775808"`},
		{"float", "float8", 1.5, `1.5`},
		{"NaN", "float8", math.NaN(), `"NaN"`},
		{"infinity", "float8", math.Inf(1), `"+Inf"`},
		{"minus infinity", "float", math.Inf(-1), `"-Inf"`},
		{"postgres numeric (text from pgx)", "numeric", "12345678901234567890.123", `"12345678901234567890.123"`},
		{"sql server decimal (bytes)", "decimal", []byte("-0.000100"), `"-0.000100"`},
		{"sql server money (bytes)", "money", []byte("12.3400"), `"12.3400"`},
		{"jsonb (bytes from pgx)", "jsonb", []byte(`{"a": 1}`), `"{\"a\": 1}"`},
		{"xml (HTML characters escaped, as the frame carries them)", "xml", []byte(`<a/>`), "\"\\u003ca/\\u003e\""},
		{"uuid (text from pgx)", "uuid", "6f9619ff-8b86-d011-b42d-00c04fc964ff", `"6f9619ff-8b86-d011-b42d-00c04fc964ff"`},
		{"uniqueidentifier wire order", "uniqueidentifier",
			[]byte{0xff, 0x19, 0x96, 0x6f, 0x86, 0x8b, 0x11, 0xd0, 0xb4, 0x2d, 0x00, 0xc0, 0x4f, 0xc9, 0x64, 0xff},
			`"6f9619ff-8b86-d011-b42d-00c04fc964ff"`},
		{"bytea", "bytea", []byte{0, 1, 0xfe}, `{"$binary":"AAH+"}`},
		{"varbinary", "varbinary", []byte("hi"), `{"$binary":"aGk="}`},
		{"date", "date", at, `"2026-12-03"`},
		{"sql server time", "time", time.Date(1, 1, 1, 14, 5, 6, 100, time.UTC), `"14:05:06.0000001"`},
		{"timestamp", "timestamp", at, `"2026-12-03T14:05:06.123456"`},
		{"datetime2", "datetime2", at, `"2026-12-03T14:05:06.123456"`},
		{"timestamptz in UTC", "timestamptz", at, `"2026-12-03T13:05:06.123456Z"`},
		{"datetimeoffset keeps its offset", "datetimeoffset", at, `"2026-12-03T14:05:06.123456+01:00"`},
	}
	for _, tc := range cases {
		if got := cellJSON(t, tc.dbType, tc.value); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

// A binary value over the cap travels truncated, flagged as such.
func TestEncodeLongBinary(t *testing.T) {
	long := bytes.Repeat([]byte{7}, maxBinaryBytes+1)
	cell, ok := encodeCell("bytea", long).(binaryCell)
	if !ok || !cell.Truncated {
		t.Fatalf("cell = %#v", encodeCell("bytea", long))
	}
	decoded, err := base64.StdEncoding.DecodeString(cell.Binary)
	if err != nil || !bytes.Equal(decoded, long[:maxBinaryBytes]) {
		t.Errorf("the truncated value is not the first %d bytes (err %v)", maxBinaryBytes, err)
	}
	exact := bytes.Repeat([]byte{7}, maxBinaryBytes)
	if cell := encodeCell("bytea", exact).(binaryCell); cell.Truncated {
		t.Error("a value of exactly the cap is not truncated")
	}
}

func TestQueryArgs(t *testing.T) {
	args, err := queryArgs([]any{json.Number("9007199254740993"), json.Number("-2"),
		json.Number("1.5"), json.Number("1e3"), "x", nil, true})
	if err != nil {
		t.Fatal(err)
	}
	want := []any{int64(9007199254740993), int64(-2), 1.5, 1000.0, "x", nil, true}
	for i := range want {
		if args[i] != want[i] {
			t.Errorf("args[%d] = %#v, want %#v", i, args[i], want[i])
		}
	}
	if _, err := queryArgs([]any{json.Number("99999999999999999999")}); err == nil {
		t.Error("an integer beyond int64 must be refused")
	}
}

// Rows are gathered into frames that each stay under the limit, in order,
// none lost.
func TestStreamChunksUnderTheFrameLimit(t *testing.T) {
	var frames [][]byte
	s := &stream{ctx: context.Background(), id: "0b9c7f5e-3c1a-4d47-9a43-6f1d2c3b4a5e",
		send: func(_ context.Context, frame any) error {
			raw, err := json.Marshal(frame)
			frames = append(frames, raw)
			return err
		}}
	var sent []string
	for i := 0; i < 400; i++ {
		// Rows of varied sizes, with characters JSON escapes.
		row, err := encodeRow([]string{"int8", "text"},
			[]any{int64(i), strings.Repeat("<é\"", 100+(i*397)%3000)})
		if err != nil {
			t.Fatal(err)
		}
		sent = append(sent, string(row))
		if err := s.add(row, i+1); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.flush(); err != nil {
		t.Fatal(err)
	}
	if len(frames) < 2 {
		t.Fatalf("%d frame(s): the rows should not fit in one", len(frames))
	}
	var got []string
	for i, raw := range frames {
		if len(raw) >= maxFrameBytes {
			t.Errorf("frame %d is %d bytes, over %d", i, len(raw), maxFrameBytes)
		}
		var f struct {
			Type string            `json:"type"`
			ID   string            `json:"id"`
			Rows []json.RawMessage `json:"rows"`
		}
		if err := json.Unmarshal(raw, &f); err != nil || f.Type != "query_rows" || f.ID != s.id {
			t.Fatalf("frame %d: %s (%v)", i, raw[:80], err)
		}
		for _, r := range f.Rows {
			got = append(got, string(r))
		}
	}
	if strings.Join(got, "\n") != strings.Join(sent, "\n") {
		t.Error("the rows that arrived differ from the rows sent")
	}

	// A row no frame can hold fails the query, naming the row.
	huge, _ := encodeRow([]string{"text"}, []any{strings.Repeat("x", maxFrameBytes)})
	err := s.add(huge, 401)
	if err == nil || !strings.HasPrefix(err.Error(), "row 401 takes 192 KiB, more than a frame holds") {
		t.Errorf("err = %v", err)
	}
}

// Nothing gathered sends nothing.
func TestStreamFlushOfNothing(t *testing.T) {
	s := &stream{ctx: context.Background(), id: "q", send: func(context.Context, any) error {
		t.Fatal("a frame was sent")
		return nil
	}}
	if err := s.flush(); err != nil {
		t.Fatal(err)
	}
}

// A client run with --app-access=off answers every query with the same error.
func TestOffAnswersEveryQuery(t *testing.T) {
	e, err := New(nil, "", Off)
	if err != nil {
		t.Fatal(err)
	}
	var got []any
	var mu sync.Mutex
	send := func(_ context.Context, frame any) error {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, frame)
		return nil
	}
	e.Start(context.Background(), framing.Query{ID: "q", SQL: "SELECT 1", Mode: "read"}, send)
	e.Wait()
	want := framing.QueryError{Type: "query_error", ID: "q",
		Message: "queries are turned off on this client (--app-access=off)"}
	if len(got) != 1 || got[0] != want {
		t.Errorf("frames = %#v", got)
	}
	if err := e.Close(); err != nil {
		t.Error(err)
	}
}
