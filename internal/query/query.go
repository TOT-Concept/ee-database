// Package query answers the server's query frames: it runs one SQL statement
// on the replica, read-only, and streams the rows back (issue #251).
//
// Queries run on a pool of their own, opened from the target's DSN, never on
// the one applying deltas, so a session setting a query makes cannot reach
// delta application. Each query runs on its own goroutine, so a cancel frame
// is seen while a delta window or another query runs. What keeps a query from
// writing differs by database type (apply.Driver.QueryTx); every transaction
// a query runs in is rolled back.
package query

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/TOT-Concept/ee-database/internal/apply"
	"github.com/TOT-Concept/ee-database/internal/framing"
)

// Mode is the --app-access setting the client announces in its hello.
type Mode string

const (
	// Off answers every query frame with an error.
	Off Mode = "off"
	// Read lets the server run queries; the interface offers no write feature.
	Read Mode = "read"
	// Write is Read, and the interface may offer write features. Those travel
	// as entity deltas: a query itself is read-only in every mode.
	Write Mode = "write"
)

// ParseMode reads the --app-access option.
func ParseMode(s string) (Mode, error) {
	switch m := Mode(s); m {
	case Off, Read, Write:
		return m, nil
	}
	return "", fmt.Errorf("%q is not a mode: off, read or write", s)
}

// maxOpenConns bounds the query pool: a busy page does not take more
// connections than that from the replica.
const maxOpenConns = 4

// maxFrameBytes is the size a query_rows frame stays under: the server's
// inbound frame limit is 256 KiB.
const maxFrameBytes = 192 << 10

// offMessage answers a query frame on a client run with --app-access=off.
const offMessage = "queries are turned off on this client (--app-access=off)"

// The causes a query context ends with, besides the connection closing.
var (
	errCancelled = errors.New("cancelled")
	errTimedOut  = errors.New("timed out")
	errTruncated = errors.New("enough rows read")
)

// Sender writes one frame on the WebSocket; it is safe for concurrent use.
type Sender func(ctx context.Context, frame any) error

// Executor runs the query frames of one data-plane connection.
type Executor struct {
	mode   Mode
	driver apply.Driver
	db     *sql.DB // nil when the mode is Off

	mu      sync.Mutex
	running map[string]context.CancelCauseFunc
	wg      sync.WaitGroup
}

// New prepares the executor of a target. The query pool opens no connection
// until a query arrives; with Off there is none.
func New(driver apply.Driver, dsn string, mode Mode) (*Executor, error) {
	e := &Executor{mode: mode, driver: driver, running: make(map[string]context.CancelCauseFunc)}
	if mode == Off {
		return e, nil
	}
	db, err := driver.OpenQueries(dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(maxOpenConns)
	e.db = db
	return e, nil
}

// Start runs the query on its own goroutine and returns at once. Its frames
// go out through send, under ctx: the connection's context, which stops the
// query when the connection ends. The query is registered before Start
// returns, so a cancel frame read right after it finds it.
func (e *Executor) Start(ctx context.Context, q framing.Query, send Sender) {
	cancelCtx, cancel := context.WithCancelCause(ctx)
	e.mu.Lock()
	e.running[q.ID] = cancel
	e.mu.Unlock()
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		defer func() {
			e.mu.Lock()
			delete(e.running, q.ID)
			e.mu.Unlock()
			cancel(nil)
		}()
		e.run(ctx, cancelCtx, cancel, q, send)
	}()
}

// Cancel stops the running query of that id, which then ends with the error
// "cancelled". A query already ended is left alone.
func (e *Executor) Cancel(id string) {
	e.mu.Lock()
	cancel := e.running[id]
	e.mu.Unlock()
	if cancel != nil {
		cancel(errCancelled)
	}
}

// Wait returns once every started query has ended.
func (e *Executor) Wait() { e.wg.Wait() }

// Close closes the query pool. Call it after Wait.
func (e *Executor) Close() error {
	if e.db == nil {
		return nil
	}
	return e.db.Close()
}

// run answers one query frame with its frames: query_columns, query_rows…,
// then exactly one of query_end and query_error. ctx is the connection's,
// which the frames go out under; cancelCtx is the query's, which cancel ends.
func (e *Executor) run(ctx, cancelCtx context.Context, cancel context.CancelCauseFunc,
	q framing.Query, send Sender) {
	fail := func(message string) {
		_ = send(ctx, framing.QueryError{Type: "query_error", ID: q.ID, Message: message})
	}
	if e.mode == Off {
		fail(offMessage)
		return
	}
	qctx, stop := context.WithTimeoutCause(cancelCtx,
		time.Duration(q.TimeoutMS)*time.Millisecond, errTimedOut)
	defer stop()

	started := time.Now()
	out := &stream{ctx: ctx, id: q.ID, send: send}
	count, truncated, err := e.execute(qctx, q, out, func() { cancel(errTruncated) })
	if err != nil {
		switch cause := context.Cause(qctx); {
		case ctx.Err() != nil:
			return // the connection is gone: nobody to answer
		case errors.Is(cause, errCancelled):
			fail("cancelled")
		case errors.Is(cause, errTimedOut):
			fail(fmt.Sprintf("timed out after %d ms", q.TimeoutMS))
		default:
			fail(e.driver.DescribeError(q.SQL, err))
		}
		return
	}
	_ = send(ctx, framing.QueryEnd{
		Type: "query_end", ID: q.ID, RowCount: count, Truncated: truncated,
		ElapsedMS: time.Since(started).Milliseconds(),
	})
}

// execute runs or validates the statement inside a transaction it always
// rolls back. It returns the rows sent, and whether more than MaxRows
// existed; truncate is called once enough rows are read, so the database
// stops producing the rest instead of the driver draining them.
func (e *Executor) execute(ctx context.Context, q framing.Query, out *stream,
	truncate func()) (int, bool, error) {
	parse := q.Mode == "parse"
	if !parse && q.Mode != "read" {
		return 0, false, fmt.Errorf("unknown query mode %q: read or parse", q.Mode)
	}
	args, err := queryArgs(q.Params)
	if err != nil {
		return 0, false, err
	}
	tx, err := e.driver.QueryTx(ctx, e.db, q.SQL, parse)
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = tx.Rollback() }()
	if parse {
		return 0, false, e.driver.ParseQuery(ctx, tx, q.SQL, args)
	}

	rows, err := tx.QueryContext(ctx, q.SQL, args...)
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = rows.Close() }()
	columnTypes, err := rows.ColumnTypes()
	if err != nil {
		return 0, false, err
	}
	columns := make([]framing.QueryColumn, len(columnTypes))
	types := make([]string, len(columnTypes))
	for i, ct := range columnTypes {
		types[i] = strings.ToLower(ct.DatabaseTypeName())
		columns[i] = framing.QueryColumn{Name: ct.Name(), Type: types[i]}
	}
	if err := out.send(out.ctx, framing.QueryColumns{Type: "query_columns", ID: q.ID, Columns: columns}); err != nil {
		return 0, false, err
	}

	values := make([]any, len(columns))
	dest := make([]any, len(columns))
	for i := range values {
		dest[i] = &values[i]
	}
	count := 0
	for rows.Next() {
		if count == q.MaxRows {
			truncate()
			return count, true, out.flush()
		}
		if err := rows.Scan(dest...); err != nil {
			return count, false, err
		}
		row, err := encodeRow(types, values)
		if err != nil {
			return count, false, err
		}
		if err := out.add(row, count+1); err != nil {
			return count, false, err
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return count, false, err
	}
	return count, false, out.flush()
}

// queryArgs turns the frame's JSON scalars into driver arguments. A number
// arrives as json.Number: one without a fraction or exponent is an integer
// (int64, every digit kept), any other a float64.
func queryArgs(params []any) ([]any, error) {
	args := make([]any, len(params))
	for i, p := range params {
		n, ok := p.(json.Number)
		if !ok {
			args[i] = p
			continue
		}
		if !strings.ContainsAny(n.String(), ".eE") {
			v, err := n.Int64()
			if err != nil {
				return nil, fmt.Errorf("parameter %d: %w", i+1, err)
			}
			args[i] = v
			continue
		}
		v, err := n.Float64()
		if err != nil {
			return nil, fmt.Errorf("parameter %d: %w", i+1, err)
		}
		args[i] = v
	}
	return args, nil
}

// stream gathers encoded rows into query_rows frames, each under
// maxFrameBytes.
type stream struct {
	ctx  context.Context // the connection's: a frame goes out even as the query ends
	id   string
	send Sender
	rows []json.RawMessage
	size int // bytes the gathered rows take in the frame, commas included
}

// overhead is what a query_rows frame takes besides its rows.
func (s *stream) overhead() int {
	return len(`{"type":"query_rows","id":"","rows":[]}`) + len(s.id)
}

// add gathers one row, sending the rows gathered so far first when the row
// would take the frame over the limit. A row too large for any frame fails
// the query: number is its position, for the message.
func (s *stream) add(row json.RawMessage, number int) error {
	room := maxFrameBytes - s.overhead()
	if len(row) > room {
		return fmt.Errorf("row %d takes %d KiB, more than a frame holds (%d KiB): "+
			"select fewer or shorter columns", number, len(row)>>10, maxFrameBytes>>10)
	}
	if len(s.rows) > 0 && s.size+1+len(row) > room {
		if err := s.flush(); err != nil {
			return err
		}
	}
	if len(s.rows) > 0 {
		s.size++ // the comma before it
	}
	s.rows = append(s.rows, row)
	s.size += len(row)
	return nil
}

// flush sends the gathered rows, if any.
func (s *stream) flush() error {
	if len(s.rows) == 0 {
		return nil
	}
	err := s.send(s.ctx, framing.QueryRows{Type: "query_rows", ID: s.id, Rows: s.rows})
	s.rows, s.size = nil, 0
	return err
}
