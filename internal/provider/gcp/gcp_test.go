package gcp

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/gcptest"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/pulsustest"
)

// node is a settings block.
func node(t *testing.T, text string) yaml.Node {
	t.Helper()
	var block yaml.Node
	if err := yaml.Unmarshal([]byte(text), &block); err != nil {
		t.Fatal(err)
	}
	return block
}

type fixture struct {
	t      *testing.T
	export *gcptest.Server
	clock  *pulsustest.Clock
	logs   *bytes.Buffer
	google provider.Provider
}

// newFixture is a source from startDay on over a stand-in for BigQuery.
func newFixture(t *testing.T, startDay string) *fixture {
	t.Helper()
	f := &fixture{t: t, export: gcptest.New(t), clock: pulsustest.NewClock(), logs: &bytes.Buffer{}}
	server := httptest.NewServer(f.export)
	t.Cleanup(server.Close)
	f.google = f.at(server.Client(), server.URL, startDay)
	return f
}

func (f *fixture) at(client *http.Client, address, startDay string) provider.Provider {
	f.t.Helper()
	google, err := At(client, address, f.clock)("gcp-a", node(f.t, gcptest.Settings(startDay)), slog.New(slog.NewJSONHandler(f.logs, nil)))
	if err != nil {
		f.t.Fatal(err)
	}
	return google
}

// delivery is a delivery that has been read whole.
type delivery struct {
	scope string
	rows  []focus.Row
	end   provider.End
}

// drain reads every delivery whole.
func drain(into *[]delivery) func(provider.Delivery) error {
	return func(d provider.Delivery) error {
		read := delivery{scope: d.Scope.String()}
		for {
			row, err := d.Next()
			if errors.Is(err, io.EOF) {
				read.end = d.End()
				*into = append(*into, read)
				return nil
			}
			if err != nil {
				return err
			}
			read.rows = append(read.rows, append(focus.Row(nil), row...))
		}
	}
}

// found asks for everything that the export has.
func (f *fixture) found() provider.Found {
	f.t.Helper()
	found, err := f.google.Changed(f.t.Context(), f.clock.Now(), nil)
	if err != nil {
		f.t.Fatal(err)
	}
	return found
}

// readAll reads every change that is sent, by day.
func (f *fixture) readAll() []delivery {
	f.t.Helper()
	found := f.found()
	var out []delivery
	if err := f.google.Read(f.t.Context(), byDay(found.Changes), found.Until, drain(&out)); err != nil {
		f.t.Fatal(err)
	}
	return out
}

// errorOf is the provider.Error that err has to be.
func errorOf(t *testing.T, err error) provider.Error {
	t.Helper()
	var refusal *provider.Error
	if !errors.As(err, &refusal) {
		t.Fatalf("error %v", err)
	}
	return *refusal
}

func TestSettings(t *testing.T) {
	good := gcptest.Settings("2026-12-30")
	if _, err := New("gcp-a", node(t, good), slog.New(slog.DiscardHandler)); err != nil {
		t.Errorf("refused: %v", err)
	}
	for name, change := range map[string][2]string{
		"a backtick in the table":   {"_0A0A0A_0A0A0A_0A0A0A", "_0A`; DROP"},
		"two parts":                 {"billing-project.billing.", "billing."},
		"before the price columns":  {"2026-12-30", "2025-08-01"},
		"no day":                    {"2026-12-30", "December"},
		"no location":               {"location: EU", "location: ''"},
		"no limit":                  {"max_bytes_billed: 50000000000", "max_bytes_billed: 0"},
		"a field that is not known": {"location: EU", "location: EU, region: EU"},
	} {
		if _, err := New("gcp-a", node(t, strings.Replace(good, change[0], change[1], 1)), slog.New(slog.DiscardHandler)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestManifest(t *testing.T) {
	f := newFixture(t, "2026-12-30")
	m := f.google.Manifest()
	if !bytes.Equal(m.Bytes, pulsustest.GoogleManifest) || m.MappingVersion != MappingVersion {
		t.Errorf("manifest %d: %s", m.MappingVersion, m.Bytes)
	}
}
