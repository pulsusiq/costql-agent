// Package provider is the interface a cloud provider implements (design §3).
package provider

import (
	"context"
	"log/slog"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/pulsusiq/costql-agent/internal/dec"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/manifest"
)

// ScopeKey names one delivery scope, as the provider's manifest declares its keys.
type ScopeKey struct{ Parts []string } // gcp: billing account, invoice month YYYYMM, usage day YYYY-MM-DD

// Sequence is compared element by element; PulsusDB keeps the active one per scope.
type Sequence []uint64

// Totals is a sum per currency.
type Totals map[string]dec.D // currency -> sum

// ScopeSummary is one scope with its row count and latest export.
type ScopeSummary struct {
	Scope        ScopeKey
	Rows         uint64
	LatestExport time.Time
}

// Change is one scope with rows exported after the watermark.
type Change struct {
	Scope        ScopeKey
	LatestExport time.Time // newest export time of the scope's new rows
}

// Delivery is one scope's rows.
type Delivery struct {
	Dataset  focus.Dataset // CostAndUsage; SkuPrice and the other FOCUS datasets have their own column lists in focus
	Scope    ScopeKey
	Sequence Sequence
	Rows     func(yield func(focus.Row) error) error // every row of the scope, in canonical order
	Source   Totals                                  // Cost and Usage: per currency, the cash of the source rows read (cost plus every credit); empty otherwise
}

// Provider is one cloud provider's reading of its billing export.
type Provider interface {
	Manifest() manifest.Manifest                                       // the capability manifest of v1.21 part 1 §7, for this mapping version
	Probe(ctx context.Context) error                                   // identity and read permission, without reading rows
	Check(ctx context.Context) error                                   // one bounded read through the provider's full read path (§5.8 check)
	Preview(ctx context.Context, month string) ([]ScopeSummary, error) // scopes of a month with row counts and latest export (§5.8 preview)
	Lookup(ctx context.Context, scope ScopeKey) (Change, error)        // one scope's latest export, for Read (§5.8 validate)
	// Changed lists the scopes with rows exported after since; nil since is the first run,
	// and the provider starts from its own configured start.
	Changed(ctx context.Context, since *time.Time) ([]Change, time.Time, error)
	// Read delivers every changed scope whole; the provider batches its own statements.
	Read(ctx context.Context, changes []Change, emit func(Delivery) error) error
}

// Factory makes a provider from its configuration block.
type Factory func(id string, settings yaml.Node, log *slog.Logger) (Provider, error)
