package gcp

import (
	"strings"
	"testing"

	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/gcptest"
	"github.com/pulsusiq/costql-agent/internal/provider"
)

func TestBills(t *testing.T) {
	f := newFixture(t, "2026-11-02")
	for day, want := range map[string]string{
		"2026-11-01": "202610 202611", "2026-11-02": "202611", "2026-12-01": "202611 202612", "2026-11-30": "202611",
	} {
		var bills []string
		for _, change := range f.google.Bills(day) {
			if change.Scope.String() != gcptest.Account+"|"+change.Bill+"|"+day || change.Day != day {
				t.Errorf("%s: %+v", day, change)
			}
			bills = append(bills, change.Bill)
		}
		if got := strings.Join(bills, " "); got != want {
			t.Errorf("%s: bills %q, want %q", day, got, want)
		}
	}
	for month, want := range map[string][2]string{
		"202611": {"2026-11-01T07:00:00.000000Z", "2026-12-01T08:00:00.000000Z"},
		"202603": {"2026-03-01T08:00:00.000000Z", "2026-04-01T07:00:00.000000Z"},
	} {
		begins, ends := bounds(month)
		if got := [2]string{focus.FormatMicros(begins.UnixMicro()), focus.FormatMicros(ends.UnixMicro())}; got != want {
			t.Errorf("%s: %v, want %v", month, got, want)
		}
	}
}

func TestSends(t *testing.T) {
	for _, c := range []struct {
		start, day, bill string
		want             bool
	}{
		{"2026-11-01", "2026-11-01", "202610", true}, // both bills of the day
		{"2026-11-01", "2026-11-01", "202611", true},
		{"2026-11-01", "2026-10-20", "202611", true},
		{"2026-11-01", "2026-10-31", "202610", false},
		{"2026-11-01", "2026-09-15", "202610", false}, // a correction on a bill before the first
		{"2026-11-02", "2026-10-20", "202611", true},  // a correction on the first bill
		{"2026-11-02", "2026-11-01", "202611", true},  // the first bill's first day
		{"2026-11-02", "2026-11-01", "202610", false}, // the older bill's
		{"2026-11-02", "2026-11-02", "202611", true},
		{"2026-11-10", "2026-11-05", "202611", false}, // the export lacks that day's hours
		{"2026-11-10", "2026-11-01", "202611", false},
		{"2026-11-10", "2026-11-05", "202612", true}, // a correction on a later bill
		{"2026-11-10", "2026-10-20", "202611", true},
		{"2026-11-10", "2026-11-10", "202611", true},
	} {
		f := newFixture(t, c.start)
		change := provider.Change{Scope: provider.ScopeKey{Parts: []string{gcptest.Account, c.bill, c.day}}, Day: c.day, Bill: c.bill}
		if got := f.google.Sends(change); got != c.want {
			t.Errorf("start %s: %s on %s sent %v, want %v", c.start, c.day, c.bill, got, c.want)
		}
	}
}
