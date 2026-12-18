package push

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
func (o Outcome) ExitCode() int { return -1 }

// Line is the outcome's stdout line, JSON, ending "\n".
func (o Outcome) Line() []byte { return nil }
