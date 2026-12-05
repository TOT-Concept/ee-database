package query

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"math"
	"strconv"
	"time"
)

// maxSafeInteger is the largest integer a JSON reader holding numbers as
// doubles (JavaScript, Python's json with floats) keeps exactly: 2^53.
const maxSafeInteger = 1 << 53

// maxBinaryBytes caps a binary cell. A cell must fit, with its row, in one
// query_rows frame (under 192 KiB): 64 KiB of bytes is about 87 KiB of base64.
const maxBinaryBytes = 64 << 10

// binaryCell is how a binary value travels, base64-encoded; Truncated: the
// value was longer than maxBinaryBytes and only its start was sent.
type binaryCell struct {
	Binary    string `json:"$binary"`
	Truncated bool   `json:"truncated,omitempty"`
}

// textBytes are the database types whose driver hands the value over as bytes
// although it is text: PostgreSQL's json, jsonb and xml (pgx), SQL Server's
// exact numbers (go-mssqldb renders decimal and money as their digits).
var textBytes = map[string]bool{
	"json": true, "jsonb": true, "xml": true,
	"decimal": true, "numeric": true, "money": true, "smallmoney": true,
}

// encodeCell turns one scanned value into its JSON form. dbType is the
// column's lowercased database type name, which tells apart values the driver
// hands over in the same Go type. Exact numbers stay strings, so no precision
// is lost on the way.
func encodeCell(dbType string, value any) any {
	switch v := value.(type) {
	case int64:
		if v > maxSafeInteger || v < -maxSafeInteger {
			return strconv.FormatInt(v, 10)
		}
		return v
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return strconv.FormatFloat(v, 'g', -1, 64) // NaN, +Inf, -Inf
		}
		return v
	case time.Time:
		return encodeTime(dbType, v)
	case []byte:
		switch {
		case dbType == "uniqueidentifier" && len(v) == 16:
			return sqlServerUUID(v)
		case textBytes[dbType]:
			return string(v)
		case len(v) > maxBinaryBytes:
			return binaryCell{Binary: base64.StdEncoding.EncodeToString(v[:maxBinaryBytes]), Truncated: true}
		default:
			return binaryCell{Binary: base64.StdEncoding.EncodeToString(v)}
		}
	}
	// nil, bool, string: JSON as they are. pgx hands over every type it has
	// no Go value for (numeric, uuid, interval, arrays, enums…) as its text.
	return value
}

// encodeTime writes a date or time in ISO 8601, as precise as the type: a
// date has no time, a time no date, and only the types that store an offset
// show one (timestamptz in UTC, datetimeoffset with its own).
func encodeTime(dbType string, t time.Time) string {
	switch dbType {
	case "date":
		return t.Format("2006-01-02")
	case "time":
		return t.Format("15:04:05.999999999")
	case "timestamptz":
		return t.UTC().Format(time.RFC3339Nano)
	case "datetimeoffset":
		return t.Format(time.RFC3339Nano)
	default: // timestamp, datetime, datetime2, smalldatetime
		return t.Format("2006-01-02T15:04:05.999999999")
	}
}

// sqlServerUUID writes a uniqueidentifier as its canonical lowercase string.
// SQL Server sends the first three groups little-endian, so their bytes are
// reversed first.
func sqlServerUUID(b []byte) string {
	u := make([]byte, 16)
	copy(u, b)
	u[0], u[1], u[2], u[3] = b[3], b[2], b[1], b[0]
	u[4], u[5] = b[5], b[4]
	u[6], u[7] = b[7], b[6]
	h := hex.EncodeToString(u)
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// encodeRow renders one row as a JSON array, in the bytes the frame will
// carry: json.Marshal escapes HTML characters, so a row encoded any other way
// would grow when the frame is marshalled and break the size its chunk was
// measured at.
func encodeRow(types []string, values []any) (json.RawMessage, error) {
	cells := make([]any, len(values))
	for i, v := range values {
		cells[i] = encodeCell(types[i], v)
	}
	return json.Marshal(cells)
}
