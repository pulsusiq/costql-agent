package gcp

import (
	"bytes"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/gcptest"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp/statements"
)

// byDay is the order that a run reads in.
func byDay(changes []provider.Change) []provider.Change {
	slices.SortFunc(changes, func(one, other provider.Change) int {
		return strings.Compare(one.Day+one.Scope.Bill(), other.Day+other.Scope.Bill())
	})
	return changes
}

// TestSequences is D01, D02 and D05 of the delivery cases.
func TestSequences(t *testing.T) {
	f := newFixture(t, "2026-11-02")
	line := gcptest.Charge("2026-11-15T10:00", "202611", "1", gcptest.At("2026-11-15T10:00").UnixMicro())
	f.export.Add(line, line.With(gcptest.Line{"resource_name": "b"}))
	all := f.readAll()
	if len(all) != 1 || !slices.Equal(all[0].end.Sequence, provider.Sequence{MappingVersion, 1794736800000000, 2}) {
		t.Fatalf("first %+v", all)
	}
	f.export.Add(gcptest.Charge("2026-11-15T10:00", "202611", "2", gcptest.At("2026-11-15T16:00").UnixMicro()))
	all = f.readAll()
	if got := all[0].end.Sequence; !slices.Equal(got, provider.Sequence{MappingVersion, 1794758400000000, 3}) {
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
	changes := func(days int, lines uint64) []provider.Change {
		var out []provider.Change
		for number := range days {
			day := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC).AddDate(0, 0, number)
			out = append(out, provider.Change{Scope: provider.ScopeKey{Parts: []string{gcptest.Account, day.Format("200601"), day.Format(time.DateOnly)}},
				Day: day.Format(time.DateOnly), LatestExport: day.UnixMicro(), NewLines: lines})
		}
		return out
	}
	for _, c := range []struct {
		name    string
		changes []provider.Change
		want    []int
	}{{"40 days", changes(40, 1), []int{31, 9}}, {"many lines", changes(3, 600_000), []int{2, 1}}} {
		f := newFixture(t, "2026-11-02")
		if err := f.google.Read(t.Context(), c.changes, 1, drain(&[]delivery{})); err != nil {
			t.Fatal(err)
		}
		var got []int
		for _, request := range f.export.Requests() {
			if request.Statement == statements.Read {
				got = append(got, len(request.Scopes))
			}
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: batches of %v, want %v", c.name, got, c.want)
		}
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
