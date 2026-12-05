package apply

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// SQL Server has no read-only transaction, so a query is read before it runs:
// a batch naming a statement that writes, or that ends the transaction the
// query runs in, is refused. The transaction is rolled back whatever ran, but
// a statement such as COMMIT would end it first, and some writes (a sequence's
// next value, a Service Broker message) are not transactional at all.

// tsqlWriteWords are refused as keywords in a query that runs. INTO is there
// because SELECT … INTO creates a table; NEXT VALUE FOR is matched separately
// (NEXT alone also pages: OFFSET … FETCH NEXT).
var tsqlWriteWords = wordSet(
	"INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE", "DROP", "ALTER", "CREATE",
	"EXEC", "EXECUTE", "COMMIT", "ROLLBACK", "SAVE", "BEGIN", "GRANT", "REVOKE",
	"DENY", "BACKUP", "RESTORE", "DBCC", "KILL", "SHUTDOWN", "RECONFIGURE", "BULK",
	"OPENROWSET", "OPENDATASOURCE", "OPENQUERY", "INTO",
	// Writes the list above misses: legacy text-column writes, trigger
	// switches, and Service Broker queues, whose messages a RECEIVE removes.
	"UPDATETEXT", "WRITETEXT", "ENABLE", "DISABLE", "RECEIVE", "SEND", "CONVERSATION",
)

// tsqlParseWords are refused in a query that is only validated. Nothing runs
// under SET NOEXEC ON, except the statements that end or end it: the
// transaction and server controls, and SET NOEXEC OFF itself, after which the
// rest of the batch would run.
var tsqlParseWords = wordSet(
	"COMMIT", "ROLLBACK", "BEGIN", "SHUTDOWN", "KILL", "RECONFIGURE", "NOEXEC",
)

// tsqlFirstWords may open a batch. A batch whose first statement is a bare
// name runs the procedure of that name, without any EXEC to refuse.
var tsqlFirstWords = wordSet("SELECT", "WITH", "DECLARE", "SET", "WAITFOR")

func wordSet(words ...string) map[string]bool {
	set := make(map[string]bool, len(words))
	for _, w := range words {
		set[w] = true
	}
	return set
}

// tsqlKind sorts what tokenizeTSQL reads. Only words can be keywords: a
// keyword inside a string, a comment or a quoted identifier is not one.
type tsqlKind int

const (
	tsqlWord    tsqlKind = iota // a keyword, a bare identifier, a @variable, a number
	tsqlQuoted                  // [identifier] or "identifier"
	tsqlLiteral                 // 'string' (N'string' reads as the word N, then this)
	tsqlPunct                   // any other character
)

type tsqlToken struct {
	kind tsqlKind
	text string
}

// tokenizeTSQL splits a T-SQL batch into tokens, skipping whitespace, `--`
// comments and `/* */` comments, which nest in T-SQL. A doubled closing quote
// inside a string or a quoted identifier is part of it; an unterminated one
// runs to the end of the batch (the server refuses it anyway).
//
// The apply log's scanner (tokens, in shape.go) is not reused: it reads both
// dialects leniently — `$tag$` bodies, punctuation glued to a word — which is
// right for naming tables but would let `x;DELETE` pass as one word here. A
// word here ends at any character that cannot continue an identifier.
func tokenizeTSQL(batch string) []tsqlToken {
	var out []tsqlToken
	n := len(batch)
	for i := 0; i < n; {
		r, size := utf8.DecodeRuneInString(batch[i:])
		switch {
		case unicode.IsSpace(r):
			i += size
		case r == '-' && i+1 < n && batch[i+1] == '-':
			if j := strings.IndexByte(batch[i:], '\n'); j < 0 {
				i = n
			} else {
				i += j + 1
			}
		case r == '/' && i+1 < n && batch[i+1] == '*':
			i = skipBlockComment(batch, i)
		case r == '\'':
			j := skipQuoted(batch, i, '\'')
			out = append(out, tsqlToken{tsqlLiteral, batch[i:j]})
			i = j
		case r == '"':
			j := skipQuoted(batch, i, '"')
			out = append(out, tsqlToken{tsqlQuoted, batch[i:j]})
			i = j
		case r == '[':
			j := skipQuoted(batch, i, ']')
			out = append(out, tsqlToken{tsqlQuoted, batch[i:j]})
			i = j
		case isWordRune(r):
			j := i
			for j < n {
				r, size := utf8.DecodeRuneInString(batch[j:])
				if !isWordRune(r) {
					break
				}
				j += size
			}
			out = append(out, tsqlToken{tsqlWord, batch[i:j]})
			i = j
		default:
			out = append(out, tsqlToken{tsqlPunct, batch[i : i+size]})
			i += size
		}
	}
	return out
}

func isWordRune(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '@' || r == '#' || r == '$'
}

// guardTSQL refuses a SQL Server batch that could write. A query that is only
// validated (parse) is refused only the statements that escape SET NOEXEC.
func guardTSQL(batch string, parse bool) error {
	tokens := tokenizeTSQL(batch)
	refused := tsqlWriteWords
	if parse {
		refused = tsqlParseWords
	}
	for i, tok := range tokens {
		if tok.kind != tsqlWord {
			continue
		}
		word := strings.ToUpper(tok.text)
		if refused[word] {
			return refusal(word + " is not allowed in a query")
		}
		if !parse && word == "NEXT" && wordAt(tokens, i+1, "VALUE") && wordAt(tokens, i+2, "FOR") {
			return refusal("NEXT VALUE FOR is not allowed in a query")
		}
	}
	if parse {
		return nil
	}
	first := 0
	for first < len(tokens) && tokens[first].text == ";" {
		first++
	}
	if first < len(tokens) {
		tok := tokens[first]
		if tok.text == "(" || (tok.kind == tsqlWord && tsqlFirstWords[strings.ToUpper(tok.text)]) {
			return nil
		}
	}
	return refusal("a query must start with SELECT, WITH, DECLARE, SET or WAITFOR " +
		"(a name opening a batch runs the procedure of that name)")
}

// queryRefused is a query the client will not run; it reads as the message
// the server shows.
type queryRefused string

func (r queryRefused) Error() string { return "read-only: " + string(r) }

func refusal(reason string) error { return queryRefused(reason) }

func wordAt(tokens []tsqlToken, i int, word string) bool {
	return i < len(tokens) && tokens[i].kind == tsqlWord && strings.EqualFold(tokens[i].text, word)
}
