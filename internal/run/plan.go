package run

import (
	"slices"
	"strings"
	"time"

	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/state"
)

// Item is one delivery of a run; its LatestExport is 0 for a day without lines.
type Item struct{ provider.Change }

func (i Item) hasLines() bool { return i.LatestExport != 0 }

// List is a run's work. Stop is the blocked day that it ends in front of, or nil.
type List struct {
	Items []Item // changed days and days without lines, by day, then bill
	Stop  *state.Blocked
}

// quiet is how long an export has brought nothing when its last days count as
// days without charges. Until then Google can still be filling a new one.
const quiet = 5 * 24 * time.Hour

// lastDay is the day up to which a run reports (design §5.3), empty for an export without a line.
func lastDay(st *state.Source, now time.Time) string {
	today := now.UTC().Format(time.DateOnly)
	switch {
	case st.NewestExportUS == 0:
		return ""
	case now.Sub(time.UnixMicro(st.NewestExportUS)) >= quiet:
		return today
	}
	return min(st.NewestDay, today)
}

// beside is the day so many days after another.
func beside(day string, days int) string {
	at, err := time.Parse(time.DateOnly, day)
	if err != nil {
		return ""
	}
	return at.AddDate(0, 0, days).Format(time.DateOnly)
}

// Plan lists what a run sends: the changed days and, after reported_to, each day
// without lines up to the last day, less what is done.
func Plan(found provider.Found, st *state.Source, p provider.Provider, now time.Time) List {
	var items []Item
	changed := map[string]bool{}
	for _, change := range found.Changes {
		if p.Sends(change) {
			changed[change.Scope.String()] = true
			items = append(items, Item{change})
		}
	}
	from := p.Start().Day
	if st.ReportedTo != "" {
		from = max(from, beside(st.ReportedTo, 1))
	}
	for day, last := from, lastDay(st, now); day <= last; day = beside(day, 1) {
		for _, scope := range p.Bills(day) {
			if !changed[scope.String()] {
				items = append(items, Item{provider.Change{Scope: scope, Day: day}})
			}
		}
	}
	items = slices.DeleteFunc(items, func(item Item) bool {
		exported, sent := st.Done[item.Scope.String()]
		return sent && (exported == item.LatestExport || !item.hasLines())
	})
	slices.SortFunc(items, func(one, other Item) int {
		return strings.Compare(one.Day+one.Scope.Bill(), other.Day+other.Scope.Bill())
	})
	if stop := st.Blocked; stop != nil {
		at := slices.IndexFunc(items, func(item Item) bool {
			return item.Scope.String() == stop.Scope && item.LatestExport == stop.ExportTimeUS
		})
		if at >= 0 {
			return List{Items: items[:at], Stop: stop}
		}
	}
	return List{Items: items}
}
