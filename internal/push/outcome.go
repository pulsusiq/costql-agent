package push

import "encoding/json"

// Kind is a delivery's outcome.
type Kind string

// The outcomes, and Error for an input, configuration or spool error.
const (
	Published Kind = "published"
	Unchanged Kind = "unchanged"
	Validated Kind = "validated"
	Failed    Kind = "failed"
	Retryable Kind = "retryable"
	Error     Kind = "error"
)

// Failure is one failing row, column and check of PulsusDB's import checks.
type Failure struct {
	RowOrdinal uint64 `json:"row_ordinal"`
	Column     string `json:"column"`
	Check      string `json:"check"`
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
	case Failed:
		return 1
	case Retryable:
		return 2
	}
	return 3
}

type doneLine struct {
	Outcome  Kind   `json:"outcome"`
	ImportID string `json:"import_id"`
	State    string `json:"state"`
}

type validatedLine struct {
	Outcome       Kind              `json:"outcome"`
	ImportID      string            `json:"import_id"`
	State         string            `json:"state"`
	ControlTotals map[string]Totals `json:"control_totals"` // {} for a delivery of no rows
}

type failedLine struct {
	Outcome        Kind      `json:"outcome"`
	ImportID       string    `json:"import_id,omitempty"`
	State          string    `json:"state,omitempty"`
	Reason         string    `json:"reason"`
	ActiveSequence []uint64  `json:"active_sequence"`
	Failures       []Failure `json:"failures"`
	FailuresTotal  int       `json:"failures_total"`
}

type otherLine struct {
	Outcome  Kind   `json:"outcome"`
	ImportID string `json:"import_id,omitempty"`
}

// Line is the outcome's stdout line, JSON, ending "\n".
func (o Outcome) Line() []byte {
	var v any
	switch o.Kind {
	case Published, Unchanged:
		v = doneLine{Outcome: o.Kind, ImportID: o.ImportID, State: o.State}
	case Validated:
		t := o.ControlTotals
		if t == nil {
			t = map[string]Totals{}
		}
		v = validatedLine{o.Kind, o.ImportID, o.State, t}
	case Failed:
		f := o.Failures
		if f == nil {
			f = []Failure{}
		}
		v = failedLine{o.Kind, o.ImportID, o.State, o.Reason, o.ActiveSequence, f, o.FailuresTotal}
	case Retryable:
		v = otherLine{Outcome: o.Kind, ImportID: o.ImportID}
	default:
		v = otherLine{Outcome: Error}
	}
	b, _ := json.Marshal(v)
	return append(b, '\n')
}
