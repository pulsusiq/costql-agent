// Package gcp reads a Google Cloud bill from its detailed usage cost export in
// BigQuery (design §6).
package gcp

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/pulsusiq/costql-agent/internal/clock"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/manifest"
	"github.com/pulsusiq/costql-agent/internal/provider"
)

// reach is how BigQuery is reached.
type reach struct {
	login   func(ctx context.Context) (*http.Client, error) // asked before each request
	baseURL string
	clock   clock.Clock
}

// New makes the provider of a source from its settings.
func New(id string, block yaml.Node, log *slog.Logger) (provider.Provider, error) {
	return newGoogle(reach{login: googleLogin, baseURL: googleURL, clock: clock.Wall}, block, log)
}

// At is New for an address other than Google's, asked through client: for tests.
// No setting leads here.
func At(client *http.Client, baseURL string, clk clock.Clock) provider.Factory {
	login := func(context.Context) (*http.Client, error) { return client, nil }
	return func(_ string, block yaml.Node, log *slog.Logger) (provider.Provider, error) {
		return newGoogle(reach{login: login, baseURL: baseURL, clock: clk}, block, log)
	}
}

const googleURL = "https://bigquery.googleapis.com"

func googleLogin(ctx context.Context) (*http.Client, error) { return nil, nil }

// MappingVersion is the version of the conversion.
const MappingVersion = 1

func newGoogle(r reach, block yaml.Node, log *slog.Logger) (*google, error) { return &google{}, nil }

// bounds are the first instant of a bill and the next one's.
func bounds(month string) (begins, ends time.Time) { return begins, ends }

// columnRule is a column and where its value comes from.
type columnRule struct {
	name  string
	value func(*charge) focus.Value
}

type charge struct{}

var columns []columnRule

// lineColumns are the columns of read.sql, in its order.
var lineColumns []string

type google struct {
	manifest manifest.Manifest
	log      *slog.Logger
}

func (g *google) cut(next func() ([]*string, error), emit func(provider.Delivery) error) error {
	return nil
}

func (g *google) Manifest() manifest.Manifest          { return g.manifest }
func (g *google) Columns() []focus.Column              { return nil }
func (g *google) Start() provider.Start                { return provider.Start{} }
func (g *google) Bills(day string) []provider.ScopeKey { return nil }
func (g *google) EmptySequence() provider.Sequence     { return nil }
func (g *google) Sends(change provider.Change) bool    { return false }
func (g *google) EffectiveIsBilled() bool              { return false }

func (g *google) Changed(ctx context.Context, runStart time.Time, since *int64) (provider.Found, error) {
	return provider.Found{}, nil
}

func (g *google) Read(ctx context.Context, changes []provider.Change, until int64, emit func(provider.Delivery) error) error {
	return nil
}

func (g *google) Check(ctx context.Context) (provider.Report, error) { return provider.Report{}, nil }
