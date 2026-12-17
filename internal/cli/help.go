package cli

import (
	"fmt"
	"io"
)

func printHelp(w io.Writer) {
	fmt.Fprintf(w, `ee-database %s — keeps your own database in sync with Entity Enricher

Usage:
  ee-database pair               Pair this machine with a database sync (opens the browser)
  ee-database run [DATABASE]     Sync a paired database; asks for its connection if needed
  ee-database run --all          Sync every paired database at once
  ee-database status             Show what is paired, and what is running
  ee-database unpair [DATABASE]  Forget a pairing on this machine

  ee-database host pair          Pair this machine once, for every database assigned to it
  ee-database host run           Create and sync every database assigned to this machine

DATABASE is the name of the database sync, or its id. It is needed only when
several are paired.

Run 'ee-database <command> --help' for the options and examples of a command.
`, Version)
}

func printHostHelp(w io.Writer) {
	fmt.Fprint(w, `ee-database host — pair a machine once; the databases assigned to it in
Entity Enricher are then created and synced without pairing each one.

Usage:
  ee-database host pair --dsn BASE_DSN <token>  Pair this machine as a sync host
  ee-database host run                          Create and sync every assigned database
  ee-database host unpair                       Forget the host pairing on this machine

'ee-database status' shows the host pairings too.
Run 'ee-database host <command> --help' for the options and examples of a command.
`)
}

const serverOption = `  --server URL        Entity Enricher server to pair with
                      (default https://entityenricher.ai)
`

const feedOptions = `  --app-access MODE   What Entity Enricher may do with the database through this
                      client (default write):
                        write  read it, and offer to edit its entities
                        read   read it only
                        off    nothing but the sync
                      Edits arrive through the sync, like any other change: a
                      query sent by the app never writes, whatever the mode.
  --verbose           Log what each change wrote and how long it took
`

// commandHelp is the text of each command's --help, keyed by the name of its
// flag set.
var commandHelp = map[string]string{
	"pair": `Pair this machine with one database sync.

Usage:
  ee-database pair             Opens the browser to pick the database sync
  ee-database pair <token>     Uses a token from the Database Sync page
                               (for a machine without a browser)

Options:
` + serverOption + `
Pairing again replaces the token and keeps the saved connection.
`,
	"run": `Sync a paired database: copy its current data, then apply every change.

Usage:
  ee-database run [DATABASE] [options]
  ee-database run --all [options]

DATABASE is the name of the database sync, or its id. It is needed only when
several are paired.

Examples:
  ee-database run
      Asks for the host, port, user, password and database the first time.
  ee-database run Films --dsn "postgres://user:pass@localhost:5432/films"
  ee-database run Films --dsn "sqlserver://user:pass@localhost:1433?database=films"
      Gives the connection directly.
  ee-database run Films --dsn "…" --admin-dsn "postgres://postgres:pass@localhost:5432/postgres"
      Also creates the login and the database when they do not exist.

Options:
  --dsn DSN           Connection string of your database. Once it connects, it is
                      saved on this machine (readable by you only) and later runs
                      need no --dsn.
  --create-missing    Create the database when it does not exist, with the login of
                      the DSN (it needs CREATEDB on PostgreSQL, CREATE ANY DATABASE
                      on SQL Server)
  --admin-dsn DSN     Create the database, and the login of the DSN, through this
                      administrator connection when they do not exist. Never saved.
  --all               Sync every paired database; each needs a saved connection
` + feedOptions + `  --skip-bootstrap    Do not copy the current data first, for a database that already
                      holds it. Remembered for later runs; pairing again undoes it.

Environment:
  EE_DATABASE_DSN     Used when --dsn is not given. Never saved.
`,
	"status": `Show the databases and the host pairings of this machine, whether each is
running, and where its files are.

Usage:
  ee-database status [DATABASE]

DATABASE is the name of a database sync, or its id: only that one is shown.
`,
	"unpair": `Forget a pairing on this machine: its token and its saved connection.

Usage:
  ee-database unpair [DATABASE]

DATABASE is the name of the database sync, or its id. It is needed only when
several are paired.

Your database is not touched. To cut the access of this machine, also revoke the
client on the Database Sync page.
`,
	"host pair": `Pair this machine as a sync host. The token comes from the Database Sync page
(Sync hosts → Add host) and is shown once.

Usage:
  ee-database host pair --dsn BASE_DSN [options] <token>

Examples:
  ee-database host pair --dsn "postgres://user:pass@localhost:5432/" <token>
  ee-database host pair --dsn "sqlserver://user:pass@localhost:1433" <token>

Options:
  --dsn BASE_DSN      Connection string of your database server, without a database
                      name: each assigned database gets its own. Its scheme is the
                      one database type this host serves. Saved on this machine
                      (readable by you only), never sent to Entity Enricher.
  --admin-dsn DSN     Create the databases, and the login of the base DSN, through
                      this administrator connection. Saved on this machine too.
` + serverOption + `  --skip-preflight    Pair even when the login may not create databases

A machine can be paired with several servers, once each.
`,
	"host run": `Create and sync every database assigned to this machine in Entity Enricher, on
every paired server.

Usage:
  ee-database host run [options]

Options:
  --server URL        Run only the pairing with this server
` + feedOptions,
	"host unpair": `Forget a host pairing on this machine.

Usage:
  ee-database host unpair [--server URL]

Options:
  --server URL        The pairing to forget, when several servers are paired

Your databases are not touched. To cut the access of this machine, also revoke the
host on the Database Sync page (Sync hosts).
`,
}
