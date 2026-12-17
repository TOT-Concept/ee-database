package sync

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/TOT-Concept/ee-database/internal/apply"
	"github.com/TOT-Concept/ee-database/internal/auth"
	"github.com/TOT-Concept/ee-database/internal/framing"
	"github.com/TOT-Concept/ee-database/internal/query"
)

// stubDriver stands in for a database type: it records the script Bootstrap
// hands it and answers with a canned error.
type stubDriver struct {
	apply.Driver
	applied []string
	fail    error
}

func (d *stubDriver) Snapshot(_ context.Context, _ *sql.DB, script string) error {
	d.applied = append(d.applied, script)
	return d.fail
}

func (d *stubDriver) DescribeError(script string, err error) string {
	return "described[" + err.Error() + "] over " + script
}

// syncServer serves the snapshot and receives what the client reports about
// applying it.
type syncServer struct {
	script       string
	reportStatus int

	mu      sync.Mutex
	reports []string // "<authorization> <message>" per apply-error call
}

func (s *syncServer) reported() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.reports
	s.reports = nil
	return out
}

func (s *syncServer) client(t *testing.T) *auth.Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/database-sync/snapshot":
			w.Header().Set("X-EE-Next-Cursor", "42")
			_, _ = io.WriteString(w, s.script)
		case "/api/database-sync/apply-error":
			var body struct {
				Message string `json:"message"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Errorf("apply-error body: %v", err)
			}
			s.mu.Lock()
			s.reports = append(s.reports, r.Header.Get("Authorization")+" "+body.Message)
			s.mu.Unlock()
			w.WriteHeader(s.reportStatus)
		default:
			t.Errorf("unexpected call to %s", r.URL.Path)
		}
	}))
	t.Cleanup(server.Close)
	return auth.New(server.URL, Agent)
}

// The snapshot is applied by the target's driver, and what the driver says
// about a failure is what the operator reads — in the log, and on the Sync
// client card through the server.
func TestBootstrapAppliesThroughTheDriver(t *testing.T) {
	const script = "BEGIN; CREATE TABLE t (k text); COMMIT;"
	server := &syncServer{script: script, reportStatus: http.StatusNoContent}
	client := server.client(t)
	dump := filepath.Join(t.TempDir(), "snapshot-failed.sql")
	var logged bytes.Buffer
	logger := log.New(&logged, "", 0)

	driver := &stubDriver{fail: errors.New("boom")}
	opts := Options{Driver: driver, FailDump: dump}
	err := Bootstrap(context.Background(), client, "access", nil, logger, opts)
	if err == nil || err.Error() != "apply snapshot: boom" || IsPermanent(err) {
		t.Fatalf("err = %v, want a retryable apply failure", err)
	}
	if len(driver.applied) != 1 || driver.applied[0] != script {
		t.Fatalf("driver received %q", driver.applied)
	}
	described := "described[boom] over " + script
	if !strings.Contains(logged.String(), described) {
		t.Errorf("log = %q, want %q", logged.String(), described)
	}
	if saved, err := os.ReadFile(dump); err != nil || string(saved) != script {
		t.Errorf("failed snapshot not kept: %q, %v", saved, err)
	}
	if got := server.reported(); len(got) != 1 || got[0] != "Bearer access snapshot: "+described {
		t.Errorf("reported to the server: %q", got)
	}

	// The next success clears the evidence of the failed attempt, and has
	// nothing to report.
	driver.fail = nil
	logged.Reset()
	if err := Bootstrap(context.Background(), client, "access", nil, logger, opts); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dump); !os.IsNotExist(err) {
		t.Errorf("stale dump still there (err = %v)", err)
	}
	if !strings.Contains(logged.String(), "bootstrap complete (delta cursor 42)") {
		t.Errorf("log = %q", logged.String())
	}
	if got := server.reported(); len(got) != 0 {
		t.Errorf("a successful bootstrap reported %q", got)
	}
}

// Reporting is best effort: a server that refuses the report changes nothing
// about the failure the caller retries on.
func TestBootstrapSurvivesAFailedReport(t *testing.T) {
	server := &syncServer{script: "SELECT 1;", reportStatus: http.StatusInternalServerError}
	var logged bytes.Buffer
	driver := &stubDriver{fail: errors.New("boom")}
	err := Bootstrap(context.Background(), server.client(t), "access", nil,
		log.New(&logged, "", 0), Options{Driver: driver})
	if err == nil || err.Error() != "apply snapshot: boom" || IsPermanent(err) {
		t.Fatalf("err = %v, want the apply failure", err)
	}
	if want := "could not report the failed snapshot to the server: apply-error: server returned 500"; !strings.Contains(logged.String(), want) {
		t.Errorf("log = %q, want %q", logged.String(), want)
	}
}

// A run interrupted while the snapshot applies fails with the context's
// error: there is no database complaint to put on the Sync client card.
func TestBootstrapDoesNotReportAnInterruptedRun(t *testing.T) {
	server := &syncServer{script: "SELECT 1;", reportStatus: http.StatusNoContent}
	client := server.client(t)
	ctx, cancel := context.WithCancel(context.Background())
	driver := &cancellingDriver{stubDriver: stubDriver{fail: context.Canceled}, cancel: cancel}
	var logged bytes.Buffer
	err := Bootstrap(ctx, client, "access", nil, log.New(&logged, "", 0), Options{Driver: driver})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the cancellation", err)
	}
	if got := server.reported(); len(got) != 0 {
		t.Errorf("an interrupted run reported %q", got)
	}
	if strings.Contains(logged.String(), "could not report") {
		t.Errorf("log = %q", logged.String())
	}
}

// cancellingDriver is interrupted while it applies the snapshot.
type cancellingDriver struct {
	stubDriver
	cancel context.CancelFunc
}

func (d *cancellingDriver) Snapshot(ctx context.Context, db *sql.DB, script string) error {
	d.cancel()
	return d.stubDriver.Snapshot(ctx, db, script)
}

// Query frames are answered while a window holds the pump — here a
// re-bootstrap that only returns once the answer arrived — and a frame type
// this release does not know is skipped without dropping the connection. The
// hello announces the --app-access mode.
func TestPumpAnswersQueriesWhileAWindowApplies(t *testing.T) {
	release := make(chan struct{})
	serverDone := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := websocket.Accept(w, r, nil)
		if err != nil {
			serverDone <- err
			return
		}
		defer func() { _ = ws.CloseNow() }()
		serverDone <- func() error {
			ctx := r.Context()
			_, hello, err := ws.Read(ctx)
			if err != nil {
				return err
			}
			if !strings.Contains(string(hello), `"capabilities":{"queries":"off"}`) {
				return errors.New("hello without the queries capability: " + string(hello))
			}
			for _, frame := range []string{
				`{"type":"batch","deltas":[],"has_more":false,"snapshot_required":true}`,
				`{"type":"mystery"}`,
				`{"type":"query","id":"q-1","sql":"SELECT 1","params":[],"mode":"read","max_rows":10,"timeout_ms":1000}`,
			} {
				if err := ws.Write(ctx, websocket.MessageText, []byte(frame)); err != nil {
					return err
				}
			}
			_, answer, err := ws.Read(ctx)
			if err != nil {
				return err
			}
			close(release) // the window was still applying when the answer came
			want := `{"type":"query_error","id":"q-1","message":"queries are turned off on this client (--app-access=off)"}`
			if string(answer) != want {
				return errors.New("answer " + string(answer))
			}
			return ws.Close(websocket.StatusNormalClosure, "done")
		}()
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), "access",
		framing.Capabilities{Queries: string(query.Off)})
	if err != nil {
		t.Fatal(err)
	}
	queries, err := query.New(nil, "", query.Off)
	if err != nil {
		t.Fatal(err)
	}
	var logged bytes.Buffer
	var logMu sync.Mutex
	rebootstrap := func(ctx context.Context) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	err = Pump(ctx, conn, nil, log.New(&lockedWriter{w: &logged, mu: &logMu}, "", 0), rebootstrap, false,
		Options{Queries: queries, Verbose: true})
	if err == nil || ctx.Err() != nil {
		t.Fatalf("Pump = %v (ctx %v), want the closed connection", err, ctx.Err())
	}
	if err := <-serverDone; err != nil {
		t.Fatal(err)
	}
	logMu.Lock()
	defer logMu.Unlock()
	if !strings.Contains(logged.String(), `ignoring a "mystery" frame this release does not know`) {
		t.Errorf("log = %q", logged.String())
	}
}

// lockedWriter lets the pump's goroutines share one test log.
type lockedWriter struct {
	w  io.Writer
	mu *sync.Mutex
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}
