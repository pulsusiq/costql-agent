//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/pulsusiq/costql-agent/internal/clock"
	"github.com/pulsusiq/costql-agent/internal/closing"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/gcptest"
	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp"
	"github.com/pulsusiq/costql-agent/internal/provider/providertest"
	"github.com/pulsusiq/costql-agent/internal/pulsustest"
	"github.com/pulsusiq/costql-agent/internal/push"
	"github.com/pulsusiq/costql-agent/internal/run"
	"github.com/pulsusiq/costql-agent/internal/state"
)

const source = "gcp-a"

// shifted is the system clock with another date.
type shifted struct {
	clock.Clock
	by time.Duration
}

func (s shifted) Now() time.Time { return s.Clock.Now().Add(s.by) }

func (s shifted) WithDeadline(ctx context.Context, t time.Time) (context.Context, context.CancelFunc) {
	return s.Clock.WithDeadline(ctx, t.Add(-s.by))
}

// agent is the agent between a stand-in for BigQuery and a PulsusDB.
type agent struct {
	t       *testing.T
	address string
	tenant  string
	export  *gcptest.Server
	google  *httptest.Server
	dir     string
	logs    bytes.Buffer
}

// newAgent registers the source, as an administrator does.
func newAgent(t *testing.T) *agent {
	t.Helper()
	a := &agent{t: t, address: pulsusDB(t), tenant: newTenant(), export: gcptest.New(t), dir: t.TempDir()}
	a.google = httptest.NewServer(a.export)
	t.Cleanup(a.google.Close)
	status, answer, err := pulsustest.Do(t.Context(), a.address, a.tenant, "POST", "/api/v1/cost/sources",
		fmt.Appendf(nil, `{"source_id":%q,"account_scope":[%q],"expected_coverage":{"datasets":["CostAndUsage"],"within_hours":24}}`, source, gcptest.Account))
	if err != nil || status != 201 {
		t.Fatalf("the source: %d %s %v", status, answer, err)
	}
	return a
}

func asItIs(p provider.Provider) provider.Provider { return p }

// run runs the source once from startDay on, at a time.
func (a *agent) run(ctx context.Context, startDay string, now time.Time, wrap func(provider.Provider) provider.Provider) run.Result {
	a.t.Helper()
	log := slog.New(slog.NewJSONHandler(&a.logs, nil))
	clk := shifted{Clock: clock.Wall, by: time.Until(now)}
	var block yaml.Node
	if err := yaml.Unmarshal([]byte(gcptest.Settings(startDay)), &block); err != nil {
		a.t.Fatal(err)
	}
	google, err := gcp.At(a.google.Client(), a.google.URL, clk)(source, block, log)
	if err != nil {
		a.t.Fatal(err)
	}
	st, err := state.Load(parquet.OS, filepath.Join(a.dir, "agent.json"))
	if err != nil {
		a.t.Fatal(err)
	}
	runner := run.Runner{Push: push.NewClient(push.Config{URL: a.address, Tenant: a.tenant, Clock: clk, PollTimeout: 2 * time.Minute, Log: log}),
		State: st, FS: parquet.OS, SpoolDir: filepath.Join(a.dir, "spool"), RowsPerPart: 1_000_000, Clock: clk, Log: log}
	return runner.Once(ctx, source, wrap(google))
}

func (a *agent) runs(startDay string, now time.Time, kind run.Kind) run.Result {
	a.t.Helper()
	got := a.run(a.t.Context(), startDay, now, asItIs)
	if got.Kind != kind {
		a.t.Fatalf("%+v, want %s\n%s", got, kind, a.logs.String())
	}
	return got
}

// ask answers a query with the sums by one label, and the warnings.
func (a *agent) ask(query string, at time.Time, label string) (sums map[string]string, warnings []string) {
	a.t.Helper()
	address := a.address + "/api/v1/query?" + url.Values{"query": {query}, "time": {at.Format(time.RFC3339)}}.Encode()
	request, err := http.NewRequestWithContext(a.t.Context(), http.MethodGet, address, http.NoBody)
	if err != nil {
		a.t.Fatal(err)
	}
	request.Header.Set("X-Scope-OrgID", a.tenant)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		a.t.Fatal(err)
	}
	raw, err := io.ReadAll(response.Body)
	if err = closing.With(err, response.Body); err != nil {
		a.t.Fatal(err)
	}
	var answer struct {
		Data struct {
			Result []struct {
				Metric map[string]string
				Value  [2]any
			}
		}
		Warnings []string
	}
	if err := json.Unmarshal(raw, &answer); err != nil || response.StatusCode != http.StatusOK {
		a.t.Fatalf("%s: %d %s", query, response.StatusCode, raw)
	}
	sums = map[string]string{}
	for _, series := range answer.Data.Result {
		if series.Metric["currency"] != "USD" {
			a.t.Errorf("%s: %v", query, series.Metric)
		}
		sums[series.Metric[label]] = fmt.Sprint(series.Value[1])
	}
	return sums, answer.Warnings
}

// answers checks the sums by a label, and that the warnings are as many as the texts, one beginning with each.
func (a *agent) answers(query string, at time.Time, label string, want map[string]string, warned ...string) {
	a.t.Helper()
	sums, warnings := a.ask(query, at, label)
	if fmt.Sprint(sums) != fmt.Sprint(want) {
		a.t.Errorf("%s: %v, want %v", query, sums, want)
	}
	if len(warnings) != len(warned) {
		a.t.Errorf("%s: warnings %q, want %q", query, warnings, warned)
	}
	for _, text := range warned {
		if !slices.ContainsFunc(warnings, func(w string) bool { return strings.HasPrefix(w, text) }) {
			a.t.Errorf("%s: no warning %q in %q", query, text, warnings)
		}
	}
}

// answer is what a query gives: the sums by the label, and how warnings begin.
type answer struct {
	sums   map[string]string
	warned []string
}

// byClock is the first answer until PulsusDB, which goes by its own clock, waits
// for the day after the last one sent: from two days after that one on. Then the
// costs of the last day count, with a warning that some can be missing.
func byClock(lastSent string, caughtUp, later answer) answer {
	if time.Now().Before(gcptest.At(lastSent+"T00:00").AddDate(0, 0, 2)) {
		return caughtUp
	}
	return later
}

func (a *agent) check(query string, at time.Time, label string, want answer) {
	a.t.Helper()
	a.answers(query, at, label, want.sums, want.warned...)
}

const (
	effective     = "sum(sum_over_time(costql:effective[30d]))"
	notCaughtUp   = source + " has not caught up yet"
	byTeam        = `sum by ("tag:team") (sum_over_time(costql:invoice[30d]))`
	tagCluster    = "tag:goog-k8s-cluster-name"
	untaggedValue = "(untagged)"
)

var from30th = completeFrom("2026-12-30")

func TestFirstBill(t *testing.T) {
	a := newAgent(t)
	a.export.Add(gcptest.GB()...)
	if got := a.runs("2026-12-30", gcptest.At("2027-01-02T11:35"), run.OK); got.Published != 6 || got.ReportedTo != "2027-01-02" {
		t.Errorf("%+v", got)
	}
	noon := gcptest.At("2027-01-02T12:00")
	complete := completeTo(gcptest.At("2027-01-01T11:00"))
	sums := func(caughtUp, later map[string]string) answer {
		return byClock("2027-01-02", answer{caughtUp, []string{complete, from30th}}, answer{later, []string{notCaughtUp}})
	}
	a.check(effective, noon, "", sums(map[string]string{"": "1.23"}, map[string]string{"": "1.63"}))
	a.check("sum by (cloud_service) (sum_over_time(costql:effective[30d]))", noon, "cloud_service",
		sums(map[string]string{"Compute Engine": "0.88", "Cloud Storage": "0.30", "": "0.05"}, map[string]string{"Compute Engine": "1.28", "Cloud Storage": "0.30", "": "0.05"}))
	a.check(`sum by ("`+tagCluster+`") (sum_over_time(costql:effective[30d]))`, noon, tagCluster,
		sums(map[string]string{"shop": "0.88", untaggedValue: "0.35"}, map[string]string{"shop": "1.28", untaggedValue: "0.35"}))
	a.check("sum(sum_over_time(costql:invoice[30d]))", gcptest.At("2026-12-31T08:00"), "",
		byClock("2027-01-02", answer{map[string]string{"": "0.53"}, []string{from30th}}, answer{map[string]string{"": "0.53"}, []string{notCaughtUp}}))
}

// TestExample is design §5.2's: a line without a ServiceCategory, and the corrected conversion.
func TestExample(t *testing.T) {
	const newest = 1_798_864_512_329_524
	a := newAgent(t)
	two := func(start, bill string, exported int64) gcptest.Line {
		return gcptest.Charge(start, bill, "2", exported)
	}
	a.export.Add(two("2026-12-29T22:00", "202612", newest), two("2026-12-30T10:00", "202612", newest), two("2026-12-30T11:00", "202612", newest), two("2026-12-30T12:00", "202612", newest),
		two("2027-01-01T02:00", "202612", newest+1), two("2027-01-01T05:00", "202612", newest+1), two("2027-01-01T08:00", "202701", newest+2), two("2027-01-01T10:00", "202701", newest+2))
	category := 0
	faulty := func(p provider.Provider) provider.Provider {
		category = slices.IndexFunc(p.Columns(), func(c focus.Column) bool { return c.Name == "ServiceCategory" })
		return providertest.Wrapped{Provider: p, Row: func(scope provider.ScopeKey, number int, row focus.Row) {
			if scope.Parts[1] == "202701" && number == 2 {
				row[category] = focus.Value{Null: true}
			}
		}}
	}
	got := a.run(t.Context(), "2026-12-30", gcptest.At("2027-01-02T04:36"), faulty)
	if got.Kind != run.Blocked || got.Reason != "checks" || got.Bill != "202701" || got.Published != 3 {
		t.Fatalf("%+v\n%s", got, a.logs.String())
	}
	if !strings.Contains(a.logs.String(), `"part":1,"row_ordinal":2,"column":"ServiceCategory","check":"not_null"`) {
		t.Errorf("the fault is not in the log: %s", a.logs.String())
	}
	noon := gcptest.At("2027-01-02T12:00")
	a.check(effective, noon, "", byClock("2027-01-01", answer{map[string]string{"": "6.00"}, []string{completeTo(gcptest.At("2027-01-01T00:00")), from30th}},
		answer{map[string]string{"": "10.00"}, []string{notCaughtUp}}))
	a.export.Add(two("2027-01-02T03:00", "202701", newest+3))
	corrected := func(p provider.Provider) provider.Provider { return providertest.Wrapped{Provider: p, Version: 2} }
	got = a.run(t.Context(), "2026-12-30", gcptest.At("2027-01-02T11:35"), corrected)
	if got.Kind != run.OK || got.Published != 4 || got.Unchanged != 1 {
		t.Fatalf("%+v\n%s", got, a.logs.String())
	}
	a.check(effective, noon, "", byClock("2027-01-02", answer{map[string]string{"": "14.00"}, []string{completeTo(gcptest.At("2027-01-01T11:00")), from30th}},
		answer{map[string]string{"": "16.00"}, []string{notCaughtUp}}))
}

func completeTo(at time.Time) string { return "data complete to " + at.UTC().Format(time.RFC3339) }

func completeFrom(day string) string {
	return source + " is complete from " + day + "T00:00:00Z; costs before that can be missing"
}

// TestCompleteTo counts its days from today, since PulsusDB goes by its own clock.
func TestCompleteTo(t *testing.T) {
	a := newAgent(t)
	now := time.Now().UTC()
	today := now.Truncate(24 * time.Hour)
	charge := func(start time.Time, cost string, exported time.Time) gcptest.Line {
		// The bill of a US/Pacific month.
		return gcptest.Charge(start.Format("2006-01-02T15:04"), start.Add(-8*time.Hour).Format("200601"), cost, exported.UnixMicro())
	}
	startDay := today.AddDate(0, 0, -2).Format(time.DateOnly)
	a.export.Add(charge(today.Add(-25*time.Hour), "2", now.Add(-time.Minute)), charge(today.Add(-time.Hour), "4", now.Add(-time.Minute)))
	a.runs(startDay, now, run.OK)
	a.answers(effective, time.Now(), "", map[string]string{"": "2.00"}, completeTo(today.Add(-24*time.Hour)), completeFrom(startDay))
	a.export.Add(charge(today, "8", now))
	a.runs(startDay, now, run.OK)
	a.answers(effective, time.Now(), "", map[string]string{"": "2.00"}, completeTo(now.Add(-24*time.Hour).Truncate(time.Hour)), completeFrom(startDay))
}

// TestEarlierStart: a start that moves back holds "complete to" back until the days meet.
func TestEarlierStart(t *testing.T) {
	a := newAgent(t)
	now := time.Now().UTC()
	today := now.Truncate(24 * time.Hour)
	day := func(before int) time.Time { return today.AddDate(0, 0, -before) }
	for _, before := range []int{18, 10, 0} {
		start := day(before)
		a.export.Add(gcptest.Charge(start.Format("2006-01-02T15:04"), start.Add(-8*time.Hour).Format("200601"), "2", now.Add(-time.Minute).UnixMicro()))
	}
	late, early := day(10).Format(time.DateOnly), day(18).Format(time.DateOnly)
	a.runs(late, now, run.OK)
	complete := completeTo(now.Add(-24 * time.Hour).Truncate(time.Hour))
	a.answers(effective, time.Now(), "", map[string]string{"": "2.00"}, complete, completeFrom(late))
	// A stop once the first of the earlier days is published.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stop := func(p provider.Provider) provider.Provider { return stopping{Provider: p, cancel: cancel} }
	if got := a.run(ctx, early, now, stop); got.Kind != run.Retryable || got.Published != 1 {
		t.Fatalf("%+v\n%s", got, a.logs.String())
	}
	a.ask(effective, time.Now(), "")
	a.answers(effective, time.Now(), "", map[string]string{"": "2.00"}, completeTo(day(17)), completeFrom(early))
	a.runs(early, now, run.OK)
	a.answers(effective, time.Now(), "", map[string]string{"": "4.00"}, complete, completeFrom(early))
	if got := a.runs(late, now, run.Refused); got.Reason != "start_day cannot move forward: PulsusDB has costs from "+early {
		t.Errorf("%+v", got)
	}
}

// stopping ends the run when the first delivery has been published.
type stopping struct {
	provider.Provider
	cancel context.CancelFunc
}

func (s stopping) Read(ctx context.Context, changes []provider.Change, until int64, emit func(provider.Delivery) error) error {
	return s.Provider.Read(ctx, changes, until, func(d provider.Delivery) error {
		err := emit(d)
		s.cancel()
		return err
	})
}

// TestConditionalColumns: PulsusDB names a column that the manifest's conditions ask for and the file lacks.
func TestConditionalColumns(t *testing.T) {
	for _, column := range []string{"ConsumedQuantity", "ResourceId"} {
		t.Run(column, func(t *testing.T) {
			a := newAgent(t)
			a.export.Add(gcptest.GB()...)
			without := func(p provider.Provider) provider.Provider { return providertest.Wrapped{Provider: p, Without: column} }
			got := a.run(t.Context(), "2026-12-30", gcptest.At("2027-01-02T11:35"), without)
			if got.Kind != run.Blocked || got.Reason != "checks" || !strings.Contains(a.logs.String(), `"column":"`+column+`","check":"conditional_column"`) {
				t.Errorf("%+v\n%s", got, a.logs.String())
			}
		})
	}
}

func TestNovember(t *testing.T) {
	a := newAgent(t)
	a.export.Add(gcptest.GM()...)
	a.runs("2026-11-02", gcptest.At("2026-12-04T11:35"), run.OK)
	end := gcptest.At("2026-12-01T00:00")
	a.answers("sum(sum_over_time(costql:invoice[30d]))", end, "", map[string]string{"": "192.99"}, notCaughtUp)
	a.answers(byTeam, end, "tag:team", map[string]string{"pay": "124.00", "data": "53.00", untaggedValue: "15.99"}, notCaughtUp)
	a.answers(`sum(sum_over_time(costql:invoice{charge_category="Tax"}[30d]))`, end, "", map[string]string{"": "14.00"}, notCaughtUp)
}
