package run

import "encoding/json"

// Kind is how a source's run ended.
type Kind string

// The kinds of a result.
const (
	OK        Kind = "ok"
	Blocked   Kind = "blocked"   // a day is refused by PulsusDB or by the agent's own checks
	Refused   Kind = "refused"   // asking again changes nothing
	Retryable Kind = "retryable" // the next run goes on
	Failed    Kind = "error"     // this machine, or the configuration
)

var exitCodes = map[Kind]int{OK: 0, Blocked: 1, Refused: 1, Retryable: 2, Failed: 3}

// Result is a source's run.
type Result struct {
	Source     string
	Kind       Kind
	Published  int
	Unchanged  int // PulsusDB had them, or a later reading of them
	ReportedTo string
	Reason     string // for every kind but OK
	Day, Bill  string // for Blocked
}

// Line is the result's line on stdout.
func (r Result) Line() []byte {
	line := struct {
		Source     string  `json:"source"`
		Result     Kind    `json:"result"`
		Published  int     `json:"published"`
		Unchanged  int     `json:"unchanged"`
		ReportedTo *string `json:"reported_to"`
		Reason     string  `json:"reason,omitempty"`
		Day        string  `json:"day,omitempty"`
		Bill       string  `json:"bill,omitempty"`
	}{Source: r.Source, Result: r.Kind, Published: r.Published, Unchanged: r.Unchanged, Reason: r.Reason, Day: r.Day, Bill: r.Bill}
	if r.ReportedTo != "" {
		line.ReportedTo = &r.ReportedTo
	}
	raw, err := json.Marshal(line)
	if err != nil {
		panic(err) // texts and counts always marshal
	}
	return append(raw, '\n')
}

// ExitCode is the command's exit status for the result.
func (r Result) ExitCode() int { return exitCodes[r.Kind] }
