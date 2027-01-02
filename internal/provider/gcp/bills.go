package gcp

import (
	"time"
	_ "time/tzdata" // US/Pacific, wherever the agent runs

	"github.com/pulsusiq/costql-agent/internal/provider"
)

// Google's bills run by the calendar months of US Pacific time.

const monthOnly = "200601"

var pacific = func() *time.Location {
	zone, err := time.LoadLocation("US/Pacific")
	if err != nil {
		panic(err) // embedded
	}
	return zone
}()

// bounds are the first instant of a bill and the next one's.
func bounds(month string) (begins, ends time.Time) {
	begins, err := time.ParseInLocation(monthOnly, month, pacific)
	if err != nil {
		return time.Time{}, time.Time{}
	}
	return begins, begins.AddDate(0, 1, 0)
}

// billOf is the bill that runs at an instant.
func billOf(at time.Time) string { return at.In(pacific).Format(monthOnly) }

// dayBegins is the first instant of a UTC day.
func dayBegins(day string) time.Time {
	at, err := time.Parse(time.DateOnly, day)
	if err != nil {
		return time.Time{}
	}
	return at
}

// billsOn are the bills that run on a UTC day, the oldest first: two on the 1st.
func billsOn(day string) []string {
	begins := dayBegins(day)
	first, last := billOf(begins), billOf(begins.Add(24*time.Hour-time.Microsecond))
	if first == last {
		return []string{first}
	}
	return []string{first, last}
}

// Bills are the scopes that run on a UTC day.
func (g *google) Bills(day string) []provider.Change {
	var scopes []provider.Change
	for _, bill := range billsOn(day) {
		scopes = append(scopes, provider.Change{Scope: provider.ScopeKey{Parts: []string{g.settings.BillingAccount, bill, day}}, Day: day, Bill: bill})
	}
	return scopes
}

// Sends says whether a change is sent (design §6.3). From start_day on all is.
// Before it, a bill is sent from the first one on that begins with the start: its
// charges of days on which it did not run, and its own first day, of which
// start_day's eve has the rest of the older bill.
func (g *google) Sends(change provider.Change) bool {
	start := g.settings.StartDay
	if change.Day >= start {
		return true
	}
	running := billsOn(start)
	first := running[len(running)-1]
	bill := change.Scope.Bill()
	if bill < first {
		return false
	}
	begins, _ := bounds(bill)
	firstDay := begins.UTC().Format(time.DateOnly)
	return change.Day < firstDay || change.Day == firstDay && dayBegins(start).AddDate(0, 0, -1).Format(time.DateOnly) == firstDay
}
