package cli

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/TOT-Concept/ee-database/internal/config"
)

// command runs one command line and returns what it did.
func command(args ...string) (code int, stdout, stderr string) {
	var out, errs bytes.Buffer
	code = Run(args, &out, &errs)
	return code, out.String(), errs.String()
}

func pairedWith(t *testing.T, names ...string) {
	t.Helper()
	isolateConfig(t)
	for _, name := range names {
		if err := config.SaveProfile("id-"+name, &config.Config{
			DatabaseID: "id-" + name, DatabaseName: name, Dialect: "postgres", ServerURL: "https://ee.example",
		}, "tok"); err != nil {
			t.Fatal(err)
		}
	}
}

// The name typed is the database acted on: with one pairing, a name that is
// not its own used to be ignored, and the only pairing was forgotten.
func TestUnpairForgetsOnlyTheNamedDatabase(t *testing.T) {
	pairedWith(t, "Mushrooms")
	code, _, stderr := command("unpair", "Films")
	if code != 1 || !strings.Contains(stderr, `no paired database matches "Films"`) {
		t.Errorf("exit %d, stderr %q", code, stderr)
	}
	if _, _, err := config.LoadProfile("id-Mushrooms"); err != nil {
		t.Fatalf("the other pairing was forgotten: %v", err)
	}

	pairedWith(t, "Mushrooms", "Films")
	if code, stdout, stderr := command("unpair", "films"); code != 0 || !strings.Contains(stdout, "Films is no longer paired") {
		t.Errorf("exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	profiles, err := config.ListProfiles()
	if err != nil || len(profiles) != 1 || profiles[0].Label() != "Mushrooms" {
		t.Errorf("left: %+v, %v", profiles, err)
	}
}

// Options are read on both sides of the argument.
func TestOptionsFollowTheArgument(t *testing.T) {
	isolateConfig(t)
	server := fakeServer(t, map[string]func() (int, string){
		"exchange": func() (int, string) {
			return 200, `{"access_token": "a", "database_id": "db-1", "database_name": "My Films", "dialect": "postgres"}`
		},
		"host-exchange": hostExchangeOK,
	})
	code, stdout, stderr := command("pair", "token", "--server", server)
	if code != 0 || !strings.Contains(stdout, `run:  ee-database run "My Films"`) {
		t.Errorf("pair: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	if code, _, stderr := command("host", "pair", "eeh_1", "--dsn", unreachableBaseDSN, "--server", server); code != 0 {
		t.Errorf("host pair: exit %d, stderr %q", code, stderr)
	}

	pairedWith(t, "Films", "Mushrooms")
	code, _, stderr = command("run", "Films", "--app-access", "sometimes")
	if code != 2 || !strings.HasPrefix(stderr, "run: --app-access: ") {
		t.Errorf("run: exit %d, stderr %q", code, stderr)
	}
}

func TestUsageMistakesAreNamed(t *testing.T) {
	pairedWith(t, "Films")
	for _, tc := range []struct {
		line, want string
	}{
		{"statu", "Did you mean 'ee-database status'?"},
		{"host rnu", "Did you mean 'ee-database host run'?"},
		{"run --bogus", "run: unknown option --bogus\n"},
		{"run --dsn", "run: missing value for --dsn\n"},
		{"run My Films", "run: takes one database at most"},
		{"run Films --all", "run: --all syncs every database"},
		{"run --all --dsn x", "run: --dsn names one database"},
		{"host pair token", "host pair: --dsn is required"},
		{"host pair --dsn postgres://u:p@h:5432/", "host pair: the token is missing"},
		{"host run Films", "host run: takes no argument"},
	} {
		code, stdout, stderr := command(strings.Fields(tc.line)...)
		if code != 2 || stdout != "" || !strings.Contains(stderr, tc.want) || strings.Count(stderr, "\n") > 3 {
			t.Errorf("%s: exit %d, stdout %q, stderr %q", tc.line, code, stdout, stderr)
		}
	}
}

func TestHelpOfEveryCommand(t *testing.T) {
	isolateConfig(t)
	for name, text := range commandHelp {
		words := strings.Fields(name)
		for _, line := range [][]string{append(words, "--help"), append([]string{"help"}, words...)} {
			if code, stdout, stderr := command(line...); code != 0 || stdout != text || stderr != "" {
				t.Errorf("%v: exit %d, stdout %q, stderr %q", line, code, stdout, stderr)
			}
		}
	}
	for _, line := range []string{"help", "--help", "help help"} {
		if code, stdout, _ := command(strings.Fields(line)...); code != 0 || !strings.Contains(stdout, "ee-database pair ") {
			t.Errorf("%s: exit %d, stdout %q", line, code, stdout)
		}
	}
}

func TestStatusShowsDatabasesAndHosts(t *testing.T) {
	pairedWith(t, "Films", "Mushrooms")
	if err := config.SaveHost(&config.HostConfig{
		HostID: "h", HostName: "laptop", Dialect: "sqlserver", ServerURL: "https://ee.example",
	}, "eeh", "sqlserver://u:secret@h:1433", ""); err != nil {
		t.Fatal(err)
	}
	unlock, err := config.LockProfile("id-Films")
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()

	code, stdout, stderr := command("status")
	films, rest, _ := strings.Cut(stdout, "Database Mushrooms")
	mushrooms, host, found := strings.Cut(rest, "Sync host laptop (SQL Server) @ https://ee.example")
	if code != 0 || !found || !strings.Contains(films, "running") || !strings.Contains(mushrooms, "stopped") ||
		!strings.Contains(host, "stopped") || strings.Contains(stdout, "secret") {
		t.Errorf("exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	// Looking at the state takes no lock away from a run.
	if unlock, err := config.LockProfile("id-Mushrooms"); err != nil {
		t.Errorf("status kept a lock: %v", err)
	} else {
		unlock()
	}

	if code, stdout, _ := command("status", "Films"); code != 0 || strings.Contains(stdout, "Mushrooms") || strings.Contains(stdout, "laptop") {
		t.Errorf("status Films: exit %d, stdout %q", code, stdout)
	}
}

// A sync host with nothing assigned yet is paired: run points at its own
// command instead of asking for a pairing.
func TestRunOnASyncHostNamesTheHostCommand(t *testing.T) {
	isolateConfig(t)
	if err := config.SaveHost(&config.HostConfig{HostID: "h", ServerURL: "https://ee.example"},
		"eeh", unreachableBaseDSN, ""); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := command("run"); code != 1 || !strings.Contains(stderr, "'ee-database host run'") {
		t.Errorf("exit %d, stderr %q", code, stderr)
	}
}

// The command to run next can be pasted as it is: a name shared by two
// pairings, or that a shell would not read back, gives way to the id.
func TestRunCommandIsPasteable(t *testing.T) {
	pairedWith(t, "Films")
	if err := config.SaveProfile("id-2", &config.Config{DatabaseID: "id-2", DatabaseName: "films"}, "tok"); err != nil {
		t.Fatal(err)
	}
	if err := config.SaveProfile("id-3", &config.Config{DatabaseID: "id-3", DatabaseName: "Vins & caves"}, "tok"); err != nil {
		t.Fatal(err)
	}
	if err := config.SaveProfile("id-4", &config.Config{DatabaseID: "id-4", DatabaseName: "Étoiles 2"}, "tok"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ key, name, want string }{
		{"id-2", "films", "ee-database run id-2"},
		{"id-3", "Vins & caves", "ee-database run id-3"},
		{"id-4", "Étoiles 2", `ee-database run "Étoiles 2"`},
		{"legacy", "", "ee-database run legacy"},
	} {
		if got := runCommand(tc.key, tc.name); got != tc.want {
			t.Errorf("runCommand(%q, %q) = %q, want %q", tc.key, tc.name, got, tc.want)
		}
	}
}

// Needs EE_TEST_POSTGRES_DSN (skipped without it): a --dsn that connects is
// kept, one read from the environment or that does not connect is not.
func TestRunSavesTheDSNThatConnects(t *testing.T) {
	dsn := os.Getenv("EE_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("EE_TEST_POSTGRES_DSN is not set")
	}
	serverURL := fakeServer(t, map[string]func() (int, string){"exchange": revoked})
	paired := func() {
		isolateConfig(t)
		if err := config.SaveProfile("db-1", &config.Config{
			DatabaseID: "db-1", DatabaseName: "Films", Dialect: "postgres", ServerURL: serverURL,
		}, "tok"); err != nil {
			t.Fatal(err)
		}
	}

	paired()
	command("run", "Films", "--dsn", unreachableBaseDSN+"films")
	if saved := config.LoadProfileDSN("db-1"); saved != "" {
		t.Errorf("a DSN that does not connect was saved: %q", saved)
	}
	_, stdout, _ := command("run", "Films", "--dsn", dsn)
	if config.LoadProfileDSN("db-1") != dsn || !strings.Contains(stdout, "Connection of Films saved") {
		t.Errorf("the DSN was not saved; stdout %q", stdout)
	}
	if _, stdout, _ = command("run", "Films", "--dsn", dsn); strings.Contains(stdout, "saved on this machine") {
		t.Errorf("said again for the same DSN: %q", stdout)
	}

	paired()
	t.Setenv("EE_DATABASE_DSN", dsn)
	command("run", "Films")
	if saved := config.LoadProfileDSN("db-1"); saved != "" {
		t.Errorf("the DSN of the environment was saved: %q", saved)
	}
	dir, _ := config.ProfileDir("db-1")
	if _, err := os.Stat(filepath.Join(dir, "config.json")); err != nil {
		t.Error(err)
	}
}
