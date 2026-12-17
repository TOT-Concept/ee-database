package cli

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"
)

// newFlagSet makes the flag set of one command. The flag package's own output
// is silenced: parseArgs says what is wrong, and help.go holds the help.
func newFlagSet(command string) *flag.FlagSet {
	fs := flag.NewFlagSet(command, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return fs
}

// parseArgs reads a command's options and arguments in any order — the flag
// package stops at the first argument, and what follows it would be ignored.
// Returns the arguments and -1, or the exit code when the command ends here:
// 0 after printing the help asked for, 2 after naming the mistake.
func parseArgs(fs *flag.FlagSet, args []string, maxArgs int, tooMany string, stdout, stderr io.Writer) ([]string, int) {
	var positional []string
	for {
		err := fs.Parse(args)
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stdout, commandHelp[fs.Name()])
			return nil, 0
		}
		if err != nil {
			return nil, usageError(fs, stderr, parseMessage(err))
		}
		if fs.NArg() == 0 {
			break
		}
		positional = append(positional, fs.Arg(0))
		args = fs.Args()[1:]
	}
	if len(positional) > maxArgs {
		return nil, usageError(fs, stderr, tooMany)
	}
	return positional, -1
}

// usageError names a mistake in the command line and where its help is.
func usageError(fs *flag.FlagSet, stderr io.Writer, message string) int {
	fmt.Fprintf(stderr, "%s: %s\n", fs.Name(), message)
	fmt.Fprintf(stderr, "Run 'ee-database %s --help' to see its options.\n", fs.Name())
	return 2
}

// parseMessage rewords the flag package's errors with the options as the help
// spells them (--dsn, not -dsn).
func parseMessage(err error) string {
	return strings.NewReplacer(
		"flag provided but not defined: -", "unknown option --",
		"flag needs an argument: -", "missing value for --",
	).Replace(err.Error())
}

// databaseArg is the one optional argument of run, status and unpair.
func databaseArg(positional []string) string {
	if len(positional) == 0 {
		return ""
	}
	return positional[0]
}

const oneDatabase = "takes one database at most (put quotes around a name that holds spaces)"

// commandNames and hostCommandNames are what a mistyped command is compared to.
var (
	commandNames     = []string{"pair", "run", "status", "unpair", "host", "version", "help"}
	hostCommandNames = []string{"pair", "run", "unpair"}
)

// unknownCommand names the command that was typed, the one it looks like, and
// where the list is.
func unknownCommand(stderr io.Writer, prefix, typed string, names []string) int {
	fmt.Fprintf(stderr, "unknown command %q\n", prefix+typed)
	if name := closest(typed, names); name != "" {
		fmt.Fprintf(stderr, "Did you mean 'ee-database %s%s'?\n", prefix, name)
	}
	fmt.Fprintf(stderr, "Run 'ee-database %shelp' to see the commands.\n", prefix)
	return 2
}

// closest returns the name at most two edits away from typed, "" when none is.
func closest(typed string, names []string) string {
	best, bestDistance := "", 3
	for _, name := range names {
		if d := editDistance(typed, name); d < bestDistance && d < len(name) {
			best, bestDistance = name, d
		}
	}
	return best
}

func editDistance(a, b string) int {
	row := make([]int, len(b)+1)
	for j := range row {
		row[j] = j
	}
	for i := 1; i <= len(a); i++ {
		diagonal := row[0]
		row[0] = i
		for j := 1; j <= len(b); j++ {
			substitution := diagonal
			if a[i-1] != b[j-1] {
				substitution++
			}
			diagonal = row[j]
			row[j] = min(substitution, row[j]+1, row[j-1]+1)
		}
	}
	return row[len(b)]
}
