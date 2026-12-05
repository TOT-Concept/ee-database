package query

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOT-Concept/ee-database/internal/apply"
	"github.com/TOT-Concept/ee-database/internal/framing"
)

// The live tests run queries against real servers. Like the driver's live
// tests, they need an admin DSN in EE_TEST_POSTGRES_DSN (a superuser) or
// EE_TEST_SQLSERVER_DSN (a sysadmin, naming no database) and skip without it.
// Each creates a database named ee_t251_go_<random> and drops it at the end.

// liveTarget is a database created for one test, holding the table `film`.
type liveTarget struct {
	driver apply.Driver
	dsn    string
	db     *sql.DB // the delta pool's twin, to check what the queries left
}

func newLiveTarget(t *testing.T, env, dialect, setup string) *liveTarget {
	t.Helper()
	adminDSN := os.Getenv(env)
	if adminDSN == "" {
		t.Skip(env + " is not set")
	}
	driver, err := apply.For(dialect)
	if err != nil {
		t.Fatal(err)
	}
	raw := make([]byte, 4)
	if _, err := rand.Read(raw); err != nil {
		t.Fatal(err)
	}
	name := "ee_t251_go_" + hex.EncodeToString(raw)
	dsn, err := driver.DeriveDSN(adminDSN, name)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if _, err := driver.EnsureDatabase(ctx, dsn, ""); err != nil {
		t.Fatal(err)
	}
	maintenance := map[string]string{"postgres": "postgres", "sqlserver": "master"}[dialect]
	maintDSN, err := driver.DeriveDSN(adminDSN, maintenance)
	if err != nil {
		t.Fatal(err)
	}
	db, err := driver.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = db.Close()
		admin, err := driver.Open(maintDSN)
		if err != nil {
			t.Error(err)
			return
		}
		defer admin.Close()
		drop := map[string]string{
			"postgres":  `DROP DATABASE IF EXISTS "` + name + `" WITH (FORCE)`,
			"sqlserver": "ALTER DATABASE [" + name + "] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [" + name + "]",
		}[dialect]
		if _, err := admin.ExecContext(context.Background(), drop); err != nil {
			t.Errorf("drop %s: %v", name, err)
		}
	})
	if _, err := db.ExecContext(ctx, setup); err != nil {
		t.Fatal(err)
	}
	return &liveTarget{driver: driver, dsn: dsn, db: db}
}

// recorder collects the frames an executor sends.
type recorder struct {
	mu     sync.Mutex
	frames []any
}

func (r *recorder) send(_ context.Context, frame any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.frames = append(r.frames, frame)
	return nil
}

// answer is everything the executor sent for one query.
type answer struct {
	columns []framing.QueryColumn
	rows    []string // each row's JSON
	end     *framing.QueryEnd
	err     string
}

func (r *recorder) answer(t *testing.T, id string) answer {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	var a answer
	terminal := 0
	for _, frame := range r.frames {
		switch f := frame.(type) {
		case framing.QueryColumns:
			if f.ID == id {
				a.columns = f.Columns
			}
		case framing.QueryRows:
			if f.ID == id {
				for _, row := range f.Rows {
					a.rows = append(a.rows, string(row))
				}
			}
		case framing.QueryEnd:
			if f.ID == id {
				a.end = &f
				terminal++
			}
		case framing.QueryError:
			if f.ID == id {
				a.err = f.Message
				terminal++
			}
		}
	}
	if terminal != 1 {
		t.Fatalf("query %s ended %d times: %#v", id, terminal, r.frames)
	}
	return a
}

// ask runs one query to its end and returns its answer.
func (lt *liveTarget) ask(t *testing.T, e *Executor, q framing.Query) answer {
	t.Helper()
	rec := &recorder{}
	if q.ID == "" {
		q.ID = "q"
	}
	if q.Mode == "" {
		q.Mode = "read"
	}
	if q.MaxRows == 0 {
		q.MaxRows = 100
	}
	if q.TimeoutMS == 0 {
		q.TimeoutMS = 20000
	}
	e.Start(context.Background(), q, rec.send)
	e.Wait()
	return rec.answer(t, q.ID)
}

// cancelled starts a query that would sleep 30 s, cancels it, and checks it
// ends at once with "cancelled".
func (lt *liveTarget) cancelled(t *testing.T, e *Executor, sleep string) {
	t.Helper()
	rec := &recorder{}
	started := time.Now()
	e.Start(context.Background(), framing.Query{ID: "slow", SQL: sleep, Mode: "read",
		MaxRows: 10, TimeoutMS: 60000}, rec.send)
	time.Sleep(500 * time.Millisecond)
	e.Cancel("slow")
	e.Wait()
	if a := rec.answer(t, "slow"); a.err != "cancelled" {
		t.Errorf("answer = %+v, want cancelled", a)
	}
	if elapsed := time.Since(started); elapsed > 10*time.Second {
		t.Errorf("the cancel took %s", elapsed)
	}
}

func (lt *liveTarget) filmCount(t *testing.T) int {
	t.Helper()
	var n int
	if err := lt.db.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM film").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (lt *liveTarget) executor(t *testing.T) *Executor {
	t.Helper()
	e, err := New(lt.driver, lt.dsn, Write)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	return e
}

func columnsJSON(columns []framing.QueryColumn) string {
	raw, _ := json.Marshal(columns)
	return string(raw)
}

func TestPostgresQueriesLive(t *testing.T) {
	lt := newLiveTarget(t, "EE_TEST_POSTGRES_DSN", "postgres", `
		CREATE TABLE film (id int8 PRIMARY KEY, title text, budget numeric(20,2), big int8,
			poster bytea, meta jsonb, ref uuid, released date, shot timestamptz, tags text[]);
		INSERT INTO film VALUES
			(1, 'Alien', 11000000.50, 9007199254740993, '\x00ff', '{"a": [1]}',
			 '6f9619ff-8b86-d011-b42d-00c04fc964ff', '1979-05-25', '1978-07-05 10:00:00+00', '{space,horror}'),
			(2, 'Heat', NULL, 2, NULL, NULL, NULL, NULL, NULL, NULL);`)
	e := lt.executor(t)

	t.Run("rows and their encoding", func(t *testing.T) {
		a := lt.ask(t, e, framing.Query{SQL: "SELECT * FROM film WHERE id >= $1 ORDER BY id",
			Params: []any{json.Number("1")}})
		if a.err != "" {
			t.Fatal(a.err)
		}
		wantColumns := `[{"name":"id","type":"int8"},{"name":"title","type":"text"},` +
			`{"name":"budget","type":"numeric"},{"name":"big","type":"int8"},{"name":"poster","type":"bytea"},` +
			`{"name":"meta","type":"jsonb"},{"name":"ref","type":"uuid"},{"name":"released","type":"date"},` +
			`{"name":"shot","type":"timestamptz"},{"name":"tags","type":"_text"}]`
		if got := columnsJSON(a.columns); got != wantColumns {
			t.Errorf("columns\n got %s\nwant %s", got, wantColumns)
		}
		want := []string{
			`[1,"Alien","11000000.50","9007199254740993",{"$binary":"AP8="},"{\"a\": [1]}",` +
				`"6f9619ff-8b86-d011-b42d-00c04fc964ff","1979-05-25","1978-07-05T10:00:00Z","{space,horror}"]`,
			`[2,"Heat",null,2,null,null,null,null,null,null]`,
		}
		if strings.Join(a.rows, "\n") != strings.Join(want, "\n") {
			t.Errorf("rows\n got %s\nwant %s", a.rows, want)
		}
		if a.end == nil || a.end.RowCount != 2 || a.end.Truncated {
			t.Errorf("end = %+v", a.end)
		}
	})

	t.Run("a statement returning no rows", func(t *testing.T) {
		a := lt.ask(t, e, framing.Query{SQL: "SET search_path = nowhere"})
		if a.err != "" || a.columns == nil || len(a.columns) != 0 || a.end == nil || a.end.RowCount != 0 {
			t.Errorf("answer = %+v", a)
		}
	})

	t.Run("a delete is refused by the read-only transaction", func(t *testing.T) {
		a := lt.ask(t, e, framing.Query{SQL: "DELETE FROM film"})
		if !strings.Contains(a.err, "cannot execute DELETE in a read-only transaction") {
			t.Errorf("err = %q", a.err)
		}
		if n := lt.filmCount(t); n != 2 {
			t.Errorf("%d films left", n)
		}
	})

	t.Run("several statements are refused", func(t *testing.T) {
		a := lt.ask(t, e, framing.Query{SQL: "SELECT 1; DELETE FROM film"})
		if !strings.Contains(a.err, "cannot insert multiple commands into a prepared statement") {
			t.Errorf("err = %q", a.err)
		}
		a = lt.ask(t, e, framing.Query{SQL: "COMMIT; DELETE FROM film"})
		if a.err == "" || lt.filmCount(t) != 2 {
			t.Errorf("err = %q, %d films", a.err, lt.filmCount(t))
		}
	})

	t.Run("parse validates without executing", func(t *testing.T) {
		a := lt.ask(t, e, framing.Query{SQL: "DELETE FROM film WHERE id = $1", Mode: "parse"})
		if a.err != "" || a.end == nil || a.end.RowCount != 0 || a.columns != nil {
			t.Errorf("answer = %+v", a)
		}
		if n := lt.filmCount(t); n != 2 {
			t.Errorf("%d films left", n)
		}
		a = lt.ask(t, e, framing.Query{SQL: "SELECT nope FROM film", Mode: "parse"})
		if !strings.Contains(a.err, `column "nope" does not exist`) ||
			!strings.Contains(a.err, "script line 1: SELECT nope FROM film") {
			t.Errorf("err = %q", a.err)
		}
	})

	t.Run("a session setting stays in its transaction", func(t *testing.T) {
		lt.ask(t, e, framing.Query{SQL: "SELECT set_config('search_path', 'nowhere', false)"})
		a := lt.ask(t, e, framing.Query{SQL: "SELECT count(*) FROM film"})
		if a.err != "" || len(a.rows) != 1 || a.rows[0] != "[2]" {
			t.Errorf("answer = %+v", a)
		}
	})

	t.Run("truncation", func(t *testing.T) {
		started := time.Now()
		a := lt.ask(t, e, framing.Query{SQL: "SELECT a FROM generate_series(1, 10000) a, generate_series(1, 10000) b", MaxRows: 3})
		if a.err != "" || len(a.rows) != 3 || a.end == nil || !a.end.Truncated || a.end.RowCount != 3 {
			t.Errorf("answer = %+v", a)
		}
		if elapsed := time.Since(started); elapsed > 10*time.Second {
			t.Errorf("truncating took %s: the rest was read", elapsed)
		}
		a = lt.ask(t, e, framing.Query{SQL: "SELECT g FROM generate_series(1, 3) g", MaxRows: 3})
		if a.end == nil || a.end.Truncated || a.end.RowCount != 3 {
			t.Errorf("exactly max_rows rows: %+v", a)
		}
	})

	t.Run("cancel", func(t *testing.T) {
		lt.cancelled(t, e, "SELECT pg_sleep(30)")
		if a := lt.ask(t, e, framing.Query{SQL: "SELECT 1 AS one"}); a.err != "" || a.rows[0] != "[1]" {
			t.Errorf("the pool after a cancel: %+v", a)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		a := lt.ask(t, e, framing.Query{SQL: "SELECT pg_sleep(30)", TimeoutMS: 300})
		if a.err != "timed out after 300 ms" {
			t.Errorf("err = %q", a.err)
		}
	})
}

func TestSQLServerQueriesLive(t *testing.T) {
	lt := newLiveTarget(t, "EE_TEST_SQLSERVER_DSN", "sqlserver", `
		CREATE TABLE film (id BIGINT PRIMARY KEY, title NVARCHAR(100), budget DECIMAL(20,2), big BIGINT,
			poster VARBINARY(10), ref UNIQUEIDENTIFIER, released DATE, shot DATETIMEOFFSET, cut TIME, on_air BIT);
		INSERT INTO film VALUES
			(1, N'Alien', 11000000.50, 9007199254740993, 0x00FF, '6F9619FF-8B86-D011-B42D-00C04FC964FF',
			 '1979-05-25', '1978-07-05 10:00:00 +02:00', '01:57:00', 1),
			(2, N'Heat', NULL, 2, NULL, NULL, NULL, NULL, NULL, NULL);`)
	e := lt.executor(t)

	t.Run("rows and their encoding", func(t *testing.T) {
		a := lt.ask(t, e, framing.Query{SQL: "SELECT * FROM film WHERE id >= @p1 ORDER BY id",
			Params: []any{json.Number("1")}})
		if a.err != "" {
			t.Fatal(a.err)
		}
		wantColumns := `[{"name":"id","type":"bigint"},{"name":"title","type":"nvarchar"},` +
			`{"name":"budget","type":"decimal"},{"name":"big","type":"bigint"},{"name":"poster","type":"varbinary"},` +
			`{"name":"ref","type":"uniqueidentifier"},{"name":"released","type":"date"},` +
			`{"name":"shot","type":"datetimeoffset"},{"name":"cut","type":"time"},{"name":"on_air","type":"bit"}]`
		if got := columnsJSON(a.columns); got != wantColumns {
			t.Errorf("columns\n got %s\nwant %s", got, wantColumns)
		}
		want := []string{
			`[1,"Alien","11000000.50","9007199254740993",{"$binary":"AP8="},` +
				`"6f9619ff-8b86-d011-b42d-00c04fc964ff","1979-05-25","1978-07-05T10:00:00+02:00","01:57:00",true]`,
			`[2,"Heat",null,2,null,null,null,null,null,null]`,
		}
		if strings.Join(a.rows, "\n") != strings.Join(want, "\n") {
			t.Errorf("rows\n got %s\nwant %s", a.rows, want)
		}
	})

	t.Run("variables before the select", func(t *testing.T) {
		a := lt.ask(t, e, framing.Query{SQL: "DECLARE @n INT = 5; SELECT @n + 1 AS n"})
		if a.err != "" || len(a.rows) != 1 || a.rows[0] != "[6]" {
			t.Errorf("answer = %+v", a)
		}
	})

	t.Run("writes are refused before they run", func(t *testing.T) {
		for sqlText, want := range map[string]string{
			"DELETE FROM film":                          "read-only: DELETE is not allowed in a query",
			"SELECT 1; DELETE FROM film":                "read-only: DELETE is not allowed in a query",
			"SELECT * INTO film_copy FROM film":         "read-only: INTO is not allowed in a query",
			"sp_rename 'film', 'movie'":                 "read-only: a query must start with SELECT",
			"SELECT 1; COMMIT; DELETE FROM film":        "read-only: COMMIT is not allowed in a query",
			"SELECT 1 /* x */; EXEC('DROP TABLE film')": "read-only: EXEC is not allowed in a query",
		} {
			if a := lt.ask(t, e, framing.Query{SQL: sqlText}); !strings.HasPrefix(a.err, want) {
				t.Errorf("%s: err = %q", sqlText, a.err)
			}
		}
		if n := lt.filmCount(t); n != 2 {
			t.Errorf("%d films left", n)
		}
	})

	t.Run("parse validates without executing", func(t *testing.T) {
		a := lt.ask(t, e, framing.Query{SQL: "DELETE FROM film WHERE id = @p1", Mode: "parse",
			Params: []any{json.Number("1")}})
		if a.err != "" || a.end == nil || a.end.RowCount != 0 {
			t.Errorf("answer = %+v", a)
		}
		a = lt.ask(t, e, framing.Query{SQL: "DELETE FROM film", Mode: "parse"})
		if a.err != "" {
			t.Errorf("err = %q", a.err)
		}
		if n := lt.filmCount(t); n != 2 {
			t.Errorf("%d films left", n)
		}
		a = lt.ask(t, e, framing.Query{SQL: "SELECT id,\n nope FROM film", Mode: "parse"})
		if !strings.Contains(a.err, "Invalid column name 'nope'") || !strings.Contains(a.err, "number: 207") ||
			!strings.Contains(a.err, "script line 2: nope FROM film") {
			t.Errorf("err = %q", a.err)
		}
		a = lt.ask(t, e, framing.Query{SQL: "SET NOEXEC OFF; DELETE FROM film", Mode: "parse"})
		if a.err != "read-only: NOEXEC is not allowed in a query" || lt.filmCount(t) != 2 {
			t.Errorf("err = %q", a.err)
		}
	})

	t.Run("truncation", func(t *testing.T) {
		started := time.Now()
		a := lt.ask(t, e, framing.Query{SQL: "SELECT a.object_id FROM sys.all_objects a " +
			"CROSS JOIN sys.all_objects b CROSS JOIN sys.all_objects c", MaxRows: 3})
		if a.err != "" || len(a.rows) != 3 || a.end == nil || !a.end.Truncated {
			t.Errorf("answer = %+v", a)
		}
		if elapsed := time.Since(started); elapsed > 10*time.Second {
			t.Errorf("truncating took %s: the rest was read", elapsed)
		}
	})

	t.Run("cancel", func(t *testing.T) {
		lt.cancelled(t, e, "WAITFOR DELAY '00:00:30'")
		if a := lt.ask(t, e, framing.Query{SQL: "SELECT 1 AS one"}); a.err != "" || a.rows[0] != "[1]" {
			t.Errorf("the pool after a cancel: %+v", a)
		}
	})

	t.Run("timeout", func(t *testing.T) {
		a := lt.ask(t, e, framing.Query{SQL: "WAITFOR DELAY '00:00:30'", TimeoutMS: 300})
		if a.err != "timed out after 300 ms" {
			t.Errorf("err = %q", a.err)
		}
	})
}
