package gcp

import (
	"bytes"
	"slices"
	"strings"
	"testing"

	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/gcptest"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp/statements"
)

// byDay is the order that a run reads in.
func byDay(changes []provider.Change) []provider.Change {
	slices.SortFunc(changes, func(one, other provider.Change) int {
		return strings.Compare(one.Day+one.Bill, other.Day+other.Bill)
	})
	return changes
}

// TestSequences is D01, D02 and D05 of the delivery cases.
func TestSequences(t *testing.T) {
	f := newFixture(t, "2026-11-02")
	line := gcptest.Charge("2026-11-15T10:00", "202611", "1", gcptest.At("2026-11-15T10:00").UnixMicro())
	f.export.Add(line, line.With(gcptest.Line{"resource_name": "b"}))
	all := f.readAll()
	if len(all) != 1 || !slices.Equal(all[0].end.Sequence, provider.Sequence{1, 1794736800000000, 2}) {
		t.Fatalf("first %+v", all)
	}
	f.export.Add(gcptest.Charge("2026-11-15T10:00", "202611", "2", gcptest.At("2026-11-15T16:00").UnixMicro()))
	all = f.readAll()
	if got := all[0].end.Sequence; !slices.Equal(got, provider.Sequence{1, 1794758400000000, 3}) {
		t.Errorf("with a later line %v", got)
	}
	if got := all[0].end.Source["USD"].String(); got != "4.000000000000" {
		t.Errorf("the lines add up to %s", got)
	}
	if got := f.google.EmptySequence(); !slices.Equal(got, provider.Sequence{0, 0, 0}) {
		t.Errorf("no lines %v", got)
	}
}

func column(t *testing.T, g provider.Provider, row focus.Row, name string) focus.Value {
	t.Helper()
	at := slices.IndexFunc(g.Columns(), func(c focus.Column) bool { return c.Name == name })
	if at < 0 || at >= len(row) {
		t.Fatalf("no column %s", name)
	}
	return row[at]
}

func TestEqualLines(t *testing.T) {
	f := newFixture(t, "2026-11-02")
	line := gcptest.Charge("2026-11-15T10:00", "202611", "1", gcptest.At("2026-11-15T10:00").UnixMicro())
	f.export.Add(line, line)
	all := f.readAll()
	if len(all) != 1 || len(all[0].rows) != 2 {
		t.Fatalf("%+v", all)
	}
	one, two := column(t, f.google, all[0].rows[0], "x_SourceRowId").Text, column(t, f.google, all[0].rows[1], "x_SourceRowId").Text
	if !strings.HasSuffix(one, ":0") || !strings.HasSuffix(two, ":1") || strings.TrimSuffix(one, ":0") != strings.TrimSuffix(two, ":1") {
		t.Errorf("%s, %s", one, two)
	}
}

func TestBatches(t *testing.T) {
	f := newFixture(t, "2026-11-02")
	f.export.Add(hours(40, 1)...)
	if got := len(f.readAll()); got != 40 {
		t.Errorf("%d deliveries", got)
	}
	var sizes []int
	for _, request := range f.export.Requests() {
		if request.Statement == statements.Read {
			sizes = append(sizes, len(request.Scopes))
		}
	}
	if !slices.Equal(sizes, []int{31, 9}) {
		t.Errorf("40 days: batches of %v", sizes)
	}
	changes := byDay(f.found().Changes)[:3]
	for i := range changes {
		changes[i].NewLines = 600_000
	}
	if first, second := batch(changes), batch(changes[2:]); first != 2 || second != 1 {
		t.Errorf("many lines: batches of %d and %d", first, second)
	}
}

// TestMappingVersion: the manifest's version is the one that the sequences begin with.
func TestMappingVersion(t *testing.T) {
	f := newFixture(t, "2026-12-02")
	f.export.Add(hours(1, 1)...)
	f.google.(*google).manifest.MappingVersion = 7
	if got := f.readAll()[0].end.Sequence[0]; got != 7 {
		t.Errorf("version %d", got)
	}
}

// TestUnknownValues: one line a column with the count and the first one's place, and not the value.
func TestUnknownValues(t *testing.T) {
	f := newFixture(t, "2026-11-02")
	line := gcptest.Charge("2026-11-15T10:00", "202611", "1", gcptest.At("2026-11-15T10:00").UnixMicro()).With(gcptest.Line{ //nolint:gosec // invented
		"service_description": "MARKER", "cost_type": "MARKER", "usage_unit": "MARKER", "credits": `[{"type":"MARKER","name":"MARKER","amount":"0"}]`})
	f.export.Add(line, line)
	f.readAll()
	for _, name := range []string{"service_description", "cost_type", "usage_unit", "credits"} {
		if want := `"msg":"unknown value","column":"` + name + `","count":2,"day":"2026-11-15","bill":"202611","row_ordinal":1}`; strings.Count(f.logs.String(), want) != 1 {
			t.Errorf("no line %s in %s", want, f.logs)
		}
	}
	if bytes.Contains(f.logs.Bytes(), []byte("MARKER")) {
		t.Errorf("a value is logged: %s", f.logs)
	}
}
