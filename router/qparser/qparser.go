package qparser

import (
	"strings"

	"github.com/pg-sharding/lyx/lyx"
	"github.com/pg-sharding/spqr/pkg/models/spqrerror"
	"github.com/pg-sharding/spqr/pkg/spqrlog"
)

type QParser struct {
	query string
	stmt  lyx.Node
	stmts []lyx.Node
}

func (qp *QParser) OriginQuery() string {
	return qp.query
}

func (qp *QParser) SetOriginQuery(q string) {
	qp.query = q
}

func (qp *QParser) Stmt() lyx.Node {
	return qp.stmt
}

func (qp *QParser) SetStmt(stmt lyx.Node) {
	qp.stmt = stmt
}

func (qp *QParser) Stmts() []lyx.Node {
	return qp.stmts
}

func (qp *QParser) SetStmts(stmts []lyx.Node) {
	qp.stmts = stmts
}

func isIdentChar(c byte) bool {
	return c == '_' || c >= 0x80 || '0' <= c && c <= '9' || 'a' <= c|0x20 && c|0x20 <= 'z'
}

func skipPast(query string, i int, delim string) int {
	if n := strings.Index(query[i:], delim); n >= 0 {
		return i + n + len(delim)
	}
	return len(query)
}

func skipToken(query string, i int) int {
	switch query[i] {
	case '"':
		return skipPast(query, i+1, `"`)
	case '\'':
		// Only E'' strings treat backslash as an escape.
		if i == 0 || query[i-1]|0x20 != 'e' || i > 1 && (isIdentChar(query[i-2]) || query[i-2] == '$') {
			return skipPast(query, i+1, "'")
		}
		for j := i + 1; j < len(query); j++ {
			if query[j] == '\\' || strings.HasPrefix(query[j:], "''") {
				j++
			} else if query[j] == '\'' {
				return j + 1
			}
		}
		return len(query)
	case '-':
		if query[i+1] == '-' {
			if n := strings.IndexAny(query[i:], "\r\n"); n >= 0 {
				return i + n
			}
			return len(query)
		}
	case '$':
		// $ inside an identifier (a$b$) or before a digit ($1) does not open a string.
		if i > 0 && isIdentChar(query[i-1]) || '0' <= query[i+1] && query[i+1] <= '9' {
			return i + 1
		}
		j := i + 1
		for j < len(query) && isIdentChar(query[j]) {
			j++
		}
		if j < len(query) && query[j] == '$' {
			return skipPast(query, j+1, query[i:j+1])
		}
	default:
		if c := query[i]; c == '_' || c >= 0x80 || 'a' <= c|0x20 && c|0x20 <= 'z' {
			j := i + 1
			for j < len(query) && (isIdentChar(query[j]) || query[j] == '$') {
				j++
			}
			return j
		}
	}
	return i + 1
}

// TODO : unit tests
func (qp *QParser) Parse(query string) ([]lyx.Node, []string, error) {
	qp.query = query
	qp.stmts = nil

	comments := []string{}
	for i := 0; i < len(query)-4; {

		if query[i] != '/' || query[i+1] != '*' {
			i = skipToken(query, i)
			continue
		}
		j := i + 2

		for ; j+1 < len(query); j++ {
			if query[j] == '*' && query[j+1] == '/' {
				break
			}
		}

		if j+1 >= len(query) {
			break
		}

		comments = append(comments, query[i+2:j])
		i = j + 2
	}

	spqrlog.Zero.Debug().Str("query", query).Msg("parsing client query")

	routerStmts, pos, err := lyx.Parse(query)
	if err != nil {
		return nil, comments, &spqrerror.SpqrError{
			Err:           err,
			Position:      int32(pos),
			ErrorCode:     spqrerror.PG_SYNTAX_ERROR,
			InternalQuery: query,
		}
	}

	qp.stmt = routerStmts[0]
	qp.stmts = routerStmts

	return routerStmts, comments, nil
}
