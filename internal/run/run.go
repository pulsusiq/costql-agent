// Package run is one run of a source: what it sends, in which order, and where it
// stops (design §5.2).
package run

import (
	"context"
	"log/slog"
	"time"

	"github.com/pulsusiq/costql-agent/internal/clock"
	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/push"
	"github.com/pulsusiq/costql-agent/internal/state"
)

// Runner runs sources.
type Runner struct {
	Push        *push.Client
	State       *state.File
	FS          parquet.FS
	SpoolDir    string
	RowsPerPart uint64
	Clock       clock.Clock
	Log         *slog.Logger
}

// Item is one delivery of a run; its LatestExport is 0 for a day without lines.
type Item struct{ provider.Change }

// List is a run's work. Stop is the blocked day that it ends in front of, or nil.
type List struct {
	Items []Item // changed days and days without lines, by day, then bill
	Stop  *state.Blocked
}

// Plan lists what a run sends.
func Plan(found provider.Found, st *state.Source, p provider.Provider, now time.Time) List {
	return List{}
}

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
func (r Result) Line() []byte { return []byte("{}\n") }

// ExitCode is the command's exit status for the result.
func (r Result) ExitCode() int { return 0 }

// Once runs a source once.
func (r *Runner) Once(ctx context.Context, id string, p provider.Provider) Result { return Result{} }
