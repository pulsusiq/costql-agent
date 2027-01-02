// Package provider is the interface a cloud provider implements (design §3).
package provider

import (
	"context"
	"log/slog"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/pulsusiq/costql-agent/internal/dec"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/manifest"
)

// ScopeKey names one delivery scope, as the provider's manifest declares its
// keys. Which of them is what, the provider alone knows.
type ScopeKey struct{ Parts []string }

// String is the scope as one text.
func (k ScopeKey) String() string { return strings.Join(k.Parts, "|") }

// Sequence is compared element by element; PulsusDB keeps the active one per scope.
type Sequence []uint64

// Totals is a sum per currency.
type Totals map[string]dec.D

// Change is one scope with lines exported after the watermark.
type Change struct {
	Scope        ScopeKey
	Day          string // the usage day, YYYY-MM-DD, UTC
	Bill         string // the bill that the scope is on
	LatestExport int64  // microseconds
	After        int64  // new means exported after this; microseconds
	NewLines     uint64 // how many are new; a read that gives fewer has lost some
}

// Found is what a run starts from.
type Found struct {
	Changes []Change  // in any order
	ReadAt  time.Time // up to when the export was read
	Until   int64     // the latest export time found; Read takes nothing later
}

// Delivery is one scope's rows. Next gives them in their fixed order and then
// io.EOF; only then is End known. A row is valid until the next call.
type Delivery struct {
	Dataset focus.Dataset
	Scope   ScopeKey
	Next    func() (focus.Row, error)
	End     func() End
}

// End is what is known of a delivery once its rows are read.
type End struct {
	Sequence Sequence
	Source   Totals // per currency, what the export's own lines add up to, summed apart from the conversion
}

// Start is the configured start and the export it reads.
type Start struct{ Day, Export string }

// Report is what a check found.
type Report struct {
	FirstDay     string // of the first line on its own month's bill; empty without one
	Lines        uint64
	StartDay     string
	NewestExport int64 // microseconds; 0 without a line
	ReadBytes    int64 // what one run's statements would read
	Warnings     []string
}

// NoLine is what a check warns of, and a run logs, when nothing has been exported yet.
const NoLine = "the export has no line"

// Kind is how a source ends when its export cannot be read.
type Kind string

// The kinds of Error.
const (
	Refused   Kind = "refused"   // asking again changes nothing
	Retryable Kind = "retryable" // the next run tries again
	Failed    Kind = "error"     // the configuration and the export do not go together
)

// Error says why a provider could not read its export.
type Error struct {
	Kind   Kind
	Text   string // the agent's own, fit for a log
	Detail string // the cloud's, which can repeat a value: filled by Check alone
}

func (e *Error) Error() string { return e.Text }

// Provider is one cloud provider's reading of its billing export.
type Provider interface {
	Manifest() manifest.Manifest
	Columns() []focus.Column   // of every row, in byte order of name
	Start() Start              // the configured start and the export it reads
	Bills(day string) []Change // the scopes that run on a UTC day, oldest bill first, without lines
	EmptySequence() Sequence   // of a day without lines
	Sends(change Change) bool  // false: it lies before the start
	Changed(ctx context.Context, runStart time.Time, since *int64) (Found, error)
	Newest(ctx context.Context) (int64, error) // the newest export time of any line, on whatever bill; microseconds, 0 without a line
	// Read gives the changes' lines up to until, in the order given; the same arguments give the same rows.
	Read(ctx context.Context, changes []Change, until int64, emit func(Delivery) error) error
	EffectiveIsBilled() bool // false: the export spreads purchases over months, and V2 is not checked
	Check(ctx context.Context) (Report, error)
}

// Factory makes a provider from its configuration block.
type Factory func(id string, settings yaml.Node, log *slog.Logger) (Provider, error)
