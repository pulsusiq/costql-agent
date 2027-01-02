package run

import (
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/pulsusiq/costql-agent/internal/gcptest"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp"
	"github.com/pulsusiq/costql-agent/internal/state"
)

func google(t *testing.T, startDay string) provider.Provider {
	t.Helper()
	var block yaml.Node
	if err := yaml.Unmarshal([]byte(gcptest.Settings(startDay)), &block); err != nil {
		t.Fatal(err)
	}
	p, err := gcp.New("gcp-a", block, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// change is a day and bill with lines, as "2026-12-30 202612".
func change(text string, exported time.Time) provider.Change {
	day, bill, _ := strings.Cut(text, " ")
	return provider.Change{Scope: provider.ScopeKey{Parts: []string{gcptest.Account, bill, day}}, Day: day, Bill: bill, LatestExport: exported.UnixMicro(), NewLines: 1}
}

func found(exported time.Time, days ...string) provider.Found {
	f := provider.Found{}
	for _, day := range days {
		f.Changes = append(f.Changes, change(day, exported))
		f.Until = exported.UnixMicro()
	}
	return f
}

// listed are a list's items: + has lines, - has none.
func listed(list List) []string {
	var out []string
	for _, item := range list.Items {
		mark := "-"
		if item.LatestExport > 0 {
			mark = "+"
		}
		out = append(out, mark+item.Day+" "+item.Bill)
	}
	if list.Stop != nil {
		out = append(out, "stop "+list.Stop.Scope)
	}
	return out
}

func TestPlan(t *testing.T) {
	at := gcptest.At
	exported := at("2027-01-02T04:35")
	scope := func(text string) string { return change(text, exported).Scope.String() }
	for _, c := range []struct {
		name, start string
		found       provider.Found
		state       state.Source
		now         time.Time
		want        []string
	}{
		{"the days of two bills", "2026-12-30", found(exported, "2027-01-01 202701", "2027-01-01 202612", "2026-12-29 202612", "2026-12-30 202612"),
			state.Source{StartDay: "2026-12-30"}, exported,
			[]string{"+2026-12-30 202612", "-2026-12-31 202612", "+2027-01-01 202612", "+2027-01-01 202701"}},
		{"what is done, and a blocked day", "2026-12-30", found(exported, "2027-01-01 202701", "2027-01-01 202612", "2026-12-30 202612", "2026-12-30 202701"),
			state.Source{StartDay: "2026-12-30", ReportedTo: "2026-12-31", Done: map[string]int64{scope("2026-12-30 202612"): exported.UnixMicro(), scope("2026-12-31 202612"): 0},
				Blocked: &state.Blocked{Scope: scope("2027-01-01 202612"), ExportTimeUS: exported.UnixMicro(), Reason: "checks"}}, exported,
			[]string{"+2026-12-30 202701", "stop " + scope("2027-01-01 202612")}},
		{"a blocked day with a new line", "2026-12-30", found(exported, "2027-01-01 202612"),
			state.Source{StartDay: "2026-12-30", ReportedTo: "2026-12-31", Blocked: &state.Blocked{Scope: scope("2027-01-01 202612"), ExportTimeUS: 1, Reason: "checks"}}, exported,
			[]string{"+2027-01-01 202612", "-2027-01-01 202701"}},
		{"idle for a day", "2026-11-02", provider.Found{}, state.Source{StartDay: "2026-11-02", ReportedTo: "2026-11-10", NewestDay: "2026-11-10", NewestExportUS: at("2026-11-10T12:00").UnixMicro()},
			at("2026-11-11T12:00"), nil},
		{"idle for five days less an hour", "2026-11-02", provider.Found{}, state.Source{StartDay: "2026-11-02", ReportedTo: "2026-11-10", NewestDay: "2026-11-10", NewestExportUS: at("2026-11-10T12:00").UnixMicro()},
			at("2026-11-15T11:00"), nil},
		{"idle for six days", "2026-11-02", provider.Found{}, state.Source{StartDay: "2026-11-02", ReportedTo: "2026-11-10", NewestDay: "2026-11-10", NewestExportUS: at("2026-11-10T12:00").UnixMicro()},
			at("2026-11-16T12:00"), []string{"-2026-11-11 202611", "-2026-11-12 202611", "-2026-11-13 202611", "-2026-11-14 202611", "-2026-11-15 202611", "-2026-11-16 202611"}},
		{"a new export that has reached day 3 on the 20th", "2026-11-02", found(at("2026-11-20T10:00"), "2026-11-03 202611"), state.Source{StartDay: "2026-11-02"},
			at("2026-11-20T12:00"), []string{"-2026-11-02 202611", "+2026-11-03 202611"}},
		{"no line at all", "2026-11-02", provider.Found{}, state.Source{StartDay: "2026-11-02"}, at("2026-11-20T12:00"), nil},
	} {
		st := c.state
		st.Saw(c.found)
		if got := listed(Plan(c.found, &st, google(t, c.start), c.now)); !slices.Equal(got, c.want) {
			t.Errorf("%s:\n got %s\nwant %s", c.name, fmt.Sprint(got), fmt.Sprint(c.want))
		}
	}
}
