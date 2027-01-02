package push

import "encoding/json"

// Kind is a delivery's outcome.
type Kind string

// The outcomes, and Error for an input, configuration or spool error.
const (
	Published Kind = "published"
	Unchanged Kind = "unchanged"
	Validated Kind = "validated"
	Older     Kind = "older" // a later reading of the scope is published
	Failed    Kind = "failed"
	Refused   Kind = "refused" // asking again changes nothing
	Retryable Kind = "retryable"
	Error     Kind = "error"
)

// Failure is one fault of PulsusDB's import checks; Part is null when it is the delivery's.
type Failure struct {
	Part       *uint64 `json:"part"`
	RowOrdinal uint64  `json:"row_ordinal"`
	Column     string  `json:"column"`
	Check      string  `json:"check"`
}

// Totals are one currency's control totals on the wire.
type Totals struct {
	Billed    string `json:"billed"`
	Effective string `json:"effective"`
}

// MaxFailuresShown is how many failures the outcome line carries.
const MaxFailuresShown = 100

// Outcome is what a push ended with.
type Outcome struct {
	Kind           Kind
	ImportID       string
	State          string
	Reason         string
	Names          string // the names that the text of a refusal begins with
	ActiveSequence []uint64
	Failures       []Failure
	FailuresTotal  int
	ControlTotals  map[string]Totals
}

// ExitCode is the command's exit status for the outcome.
func (o Outcome) ExitCode() int {
	switch o.Kind {
	case Published, Unchanged, Validated:
		return 0
	case Failed, Older, Refused:
		return 1
	case Retryable:
		return 2
	}
	return 3
}

// The stdout line of each outcome (plan §4.6). Every key of a kind is in every
// line of that kind: an unknown value is null, an empty collection is empty.

type doneLine struct {
	Outcome  Kind   `json:"outcome"`
	ImportID string `json:"import_id"`
	State    string `json:"state"`
}

type validatedLine struct {
	Outcome       Kind              `json:"outcome"`
	ImportID      string            `json:"import_id"`
	State         string            `json:"state"`
	ControlTotals map[string]Totals `json:"control_totals"`
}

type failedLine struct {
	Outcome        Kind      `json:"outcome"`
	ImportID       *string   `json:"import_id"`
	State          *string   `json:"state"`
	Reason         *string   `json:"reason"`
	ActiveSequence []uint64  `json:"active_sequence"` // null: the scope has no publication
	Failures       []Failure `json:"failures"`
	FailuresTotal  int       `json:"failures_total"`
}

type refusedLine struct {
	Outcome        Kind     `json:"outcome"`
	ImportID       *string  `json:"import_id"`
	State          *string  `json:"state"`
	Reason         *string  `json:"reason"`
	Names          *string  `json:"names"`
	ActiveSequence []uint64 `json:"active_sequence"`
}

type retryableLine struct {
	Outcome  Kind   `json:"outcome"`
	ImportID string `json:"import_id,omitempty"` // only once known (§4.6)
}

type errorLine struct {
	Outcome Kind `json:"outcome"`
}

// orNull is a text value, or null when it is unknown.
func orNull(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// The one encoding of an empty collection on stdout: [] and {}, never null or absent.
func emptyList[E any](s []E) []E {
	if s == nil {
		return []E{}
	}
	return s
}

func emptyMap[K comparable, V any](m map[K]V) map[K]V {
	if m == nil {
		return map[K]V{}
	}
	return m
}

// Line is the outcome's stdout line, JSON, ending "\n".
func (o Outcome) Line() []byte {
	var v any
	switch o.Kind {
	case Published, Unchanged:
		v = doneLine{o.Kind, o.ImportID, o.State}
	case Validated:
		v = validatedLine{o.Kind, o.ImportID, o.State, emptyMap(o.ControlTotals)}
	case Failed:
		v = failedLine{o.Kind, orNull(o.ImportID), orNull(o.State), orNull(o.Reason), o.ActiveSequence, emptyList(o.Failures), o.FailuresTotal}
	case Older, Refused:
		v = refusedLine{o.Kind, orNull(o.ImportID), orNull(o.State), orNull(o.Reason), orNull(o.Names), o.ActiveSequence}
	case Retryable:
		v = retryableLine{o.Kind, o.ImportID}
	default:
		v = errorLine{Error}
	}
	b, _ := json.Marshal(v)
	return append(b, '\n')
}
