package apply

import (
	"reflect"
	"testing"
)

func TestTokenizeTSQL(t *testing.T) {
	batch := "SELECT N'it''s DELETE' AS [a]]DROP], \"x\"\"y\" -- INSERT\n" +
		"/* outer /* UPDATE */ still EXEC */ FROM t;x.Delete@v#t$1 é"
	var got []string
	for _, tok := range tokenizeTSQL(batch) {
		got = append(got, tok.text)
	}
	want := []string{"SELECT", "N", "'it''s DELETE'", "AS", "[a]]DROP]", ",", `"x""y"`,
		"FROM", "t", ";", "x", ".", "Delete@v#t$1", "é"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("tokens\n got %q\nwant %q", got, want)
	}
}

func TestGuardTSQL(t *testing.T) {
	cases := []struct {
		name  string
		batch string
		parse bool
		want  string // "" = allowed
	}{
		{"a select", "SELECT a, b FROM t WHERE c = @p1 ORDER BY a OFFSET 0 ROWS FETCH NEXT 5 ROWS ONLY", false, ""},
		{"a CTE", "WITH x AS (SELECT 1 AS a) SELECT a FROM x", false, ""},
		{"variables first", "DECLARE @n int = 5; SET @n = @n + 1; SELECT @n", false, ""},
		{"a delay", "WAITFOR DELAY '00:00:01'", false, ""},
		{"a parenthesized union", ";(SELECT 1) UNION (SELECT 2)", false, ""},
		{"keywords in a string", "SELECT 'DELETE FROM t; DROP TABLE t'", false, ""},
		{"keywords in a national string", "SELECT N'INSERT'", false, ""},
		{"keywords in a doubled quote", "SELECT 'it''s; DELETE'", false, ""},
		{"keywords in a line comment", "SELECT 1 -- then DELETE FROM t\n", false, ""},
		{"keywords in a nested comment", "SELECT /* a /* DROP */ TRUNCATE */ 1", false, ""},
		{"keywords in brackets", "SELECT [delete], [into]]x] FROM [insert]", false, ""},
		{"keywords in double quotes", `SELECT "update" FROM "merge"`, false, ""},
		{"a keyword-like variable", "SELECT @insert, #into", false, ""},

		{"a delete", "DELETE FROM t", false, "read-only: DELETE is not allowed in a query"},
		{"a delete after a select", "SELECT 1;delete FROM t", false, "read-only: DELETE is not allowed in a query"},
		{"a delete after a comment closes", "SELECT /* x /* y */ */ 1; DELETE t", false,
			"read-only: DELETE is not allowed in a query"},
		{"a delete after a line comment", "SELECT 1 -- x\nDELETE t", false, "read-only: DELETE is not allowed in a query"},
		{"a delete after a bracket closes", "SELECT [a]]]; UPDATE t SET a = 1", false,
			"read-only: UPDATE is not allowed in a query"},
		{"select into", "SELECT * INTO copy FROM t", false, "read-only: INTO is not allowed in a query"},
		{"exec", "SELECT 1; EXEC sp_who", false, "read-only: EXEC is not allowed in a query"},
		{"a transaction", "SELECT 1; COMMIT", false, "read-only: COMMIT is not allowed in a query"},
		{"openrowset", "SELECT * FROM OPENROWSET('x', 'y', 'z')", false,
			"read-only: OPENROWSET is not allowed in a query"},
		{"a sequence", "SELECT NEXT VALUE FOR dbo.seq", false, "read-only: NEXT VALUE FOR is not allowed in a query"},
		{"a bare procedure", "dbo.purge_everything", false,
			"read-only: a query must start with SELECT, WITH, DECLARE, SET or WAITFOR " +
				"(a name opening a batch runs the procedure of that name)"},
		{"a bracketed procedure", "[purge]", false,
			"read-only: a query must start with SELECT, WITH, DECLARE, SET or WAITFOR " +
				"(a name opening a batch runs the procedure of that name)"},
		{"nothing", "  -- only a comment", false,
			"read-only: a query must start with SELECT, WITH, DECLARE, SET or WAITFOR " +
				"(a name opening a batch runs the procedure of that name)"},

		{"parse: a delete compiles only", "DELETE FROM t WHERE a = @p1", true, ""},
		{"parse: a procedure compiles only", "dbo.purge_everything", true, ""},
		{"parse: noexec turned off", "SET NOEXEC OFF; DELETE FROM t", true,
			"read-only: NOEXEC is not allowed in a query"},
		{"parse: a commit", "SELECT 1; COMMIT", true, "read-only: COMMIT is not allowed in a query"},
		{"parse: a shutdown", "shutdown", true, "read-only: SHUTDOWN is not allowed in a query"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := guardTSQL(tc.batch, tc.parse)
			got := ""
			if err != nil {
				got = err.Error()
			}
			if got != tc.want {
				t.Errorf("guard(%q) = %q, want %q", tc.batch, got, tc.want)
			}
		})
	}
}
