package push

import (
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strings"
)

// verdict is what an answer's status means to a request.
type verdict int

const (
	acts      verdict = iota // the request goes by it
	refuses                  // the same request would be answered so again
	asksAgain                // nothing is known: the same request again
)

// answerKind is the one rule for every request's answers, by status.
func answerKind(status int, acted []int) verdict {
	switch {
	case slices.Contains(acted, status):
		return acts
	case status >= 300 && status < 500:
		return refuses
	}
	return asksAgain
}

// refusalError is an answer that refuses.
type refusalError struct {
	status int
	names  string
}

func (r *refusalError) Error() string { return fmt.Sprintf("PulsusDB answered %d", r.status) }

// reason is the refusal as a run's reason.
func (r *refusalError) reason() string {
	if r.status == 401 {
		return "login"
	}
	return fmt.Sprintf("http_%d", r.status)
}

// maxRefusal is how much of a refusal is read.
const maxRefusal = 64 << 10

var (
	errorCode = regexp.MustCompile(`^[A-Z][A-Z_]+: `)
	fieldName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.\-\[\]]*: `)
)

// names are those with which the error of an answer begins, as in
// "VERSION_CONFLICT: scope_keys: must stay …". The text after them can repeat a
// value of the bill, and goes nowhere.
func names(body io.Reader) string {
	raw, err := io.ReadAll(io.LimitReader(body, maxRefusal))
	if err != nil {
		return ""
	}
	var said struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(raw, &said) != nil {
		return ""
	}
	code := errorCode.FindString(said.Error)
	field := fieldName.FindString(said.Error[len(code):])
	return strings.TrimSuffix(code+field, ": ")
}
