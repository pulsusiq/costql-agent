package provider

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/pulsusiq/costql-agent/internal/manifest"
)

type fake struct{ id string }

func (fake) Manifest() manifest.Manifest                             { return manifest.Manifest{MappingVersion: 1} }
func (fake) Probe(context.Context) error                             { return nil }
func (fake) Check(context.Context) error                             { return nil }
func (fake) Preview(context.Context, string) ([]ScopeSummary, error) { return nil, nil }
func (fake) Lookup(_ context.Context, s ScopeKey) (Change, error)    { return Change{Scope: s}, nil }
func (fake) Changed(context.Context, *time.Time) ([]Change, time.Time, error) {
	return nil, time.Time{}, nil
}
func (fake) Read(context.Context, []Change, func(Delivery) error) error { return nil }

func newFake(id string, _ yaml.Node, _ *slog.Logger) (Provider, error) { return fake{id}, nil }

// TestShape fails to compile when a method of design §3's interface changes.
func TestShape(t *testing.T) {
	var f Factory = newFake
	p, err := f("gcp-main", yaml.Node{}, slog.Default())
	if err != nil || p.Manifest().MappingVersion != 1 {
		t.Fatalf("%v %v", p, err)
	}
	c, _ := p.Lookup(context.Background(), ScopeKey{Parts: []string{"A", "202611", "2026-11-15"}})
	if len(c.Scope.Parts) != 3 {
		t.Fatalf("%v", c)
	}
}
