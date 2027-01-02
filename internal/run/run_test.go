package run_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/pulsusiq/costql-agent/internal/dec"
	"github.com/pulsusiq/costql-agent/internal/gcptest"
	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp/statements"
	"github.com/pulsusiq/costql-agent/internal/provider/providertest"
	"github.com/pulsusiq/costql-agent/internal/pulsustest"
	"github.com/pulsusiq/costql-agent/internal/push"
	"github.com/pulsusiq/costql-agent/internal/run"
	"github.com/pulsusiq/costql-agent/internal/state"
)

const tenant = "acme"

// fixture is an agent between both stand-ins.
type fixture struct {
	t           *testing.T
	export      *gcptest.Server
	google      *httptest.Server
	pulsus      *pulsustest.Server
	address     string
	clock       *pulsustest.Clock
	dir         string
	tenant      string
	logs        bytes.Buffer
	startDay    string
	rowsPerPart uint64
	pollTimeout time.Duration
	fs          parquet.FS
	wrap        func(provider.Provider) provider.Provider // what stands between the run and the provider
}

func newFixture(t *testing.T, startDay, now string) *fixture {
	t.Helper()
	f := &fixture{t: t, export: gcptest.New(t), pulsus: pulsustest.New(), clock: pulsustest.NewClock(), dir: t.TempDir(), tenant: tenant,
		startDay: startDay, rowsPerPart: 1_000_000, fs: parquet.OS, wrap: func(p provider.Provider) provider.Provider { return p }}
	f.at(now)
	f.pulsus.Now = f.clock.Now
	for _, id := range []string{"gcp-a", "gcp-b"} {
		f.pulsus.AddSource(tenant, id)
	}
	f.google = httptest.NewServer(f.export)
	t.Cleanup(f.google.Close)
	pulsus := httptest.NewServer(f.pulsus)
	t.Cleanup(pulsus.Close)
	f.address = pulsus.URL
	return f
}

// at sets the time.
func (f *fixture) at(now string) { f.clock.Advance(gcptest.At(now).Sub(f.clock.Now())) }

func (f *fixture) run(id string) run.Result { return f.runCtx(f.t.Context(), id) }

func (f *fixture) runCtx(ctx context.Context, id string) run.Result {
	f.t.Helper()
	log := slog.New(slog.NewJSONHandler(&f.logs, nil))
	var block yaml.Node
	if err := yaml.Unmarshal([]byte(gcptest.Settings(f.startDay)), &block); err != nil {
		f.t.Fatal(err)
	}
	google, err := gcp.At(f.google.Client(), f.google.URL, f.clock)(id, block, log)
	if err != nil {
		f.t.Fatal(err)
	}
	st, err := state.Load(f.fs, f.statePath())
	if err != nil {
		f.t.Fatal(err)
	}
	runner := run.Runner{Push: push.NewClient(push.Config{URL: f.address, Tenant: f.tenant, Clock: f.clock, PollTimeout: f.pollTimeout, Log: log}),
		State: st, FS: f.fs, SpoolDir: filepath.Join(f.dir, "spool"), RowsPerPart: f.rowsPerPart, Clock: f.clock, Log: log}
	result := runner.Once(ctx, id, f.wrap(google))
	if left, err := os.ReadDir(filepath.Join(f.dir, "spool")); err == nil && len(left) > 0 {
		f.t.Errorf("the spool folder keeps %v", left)
	}
	return result
}

func (f *fixture) statePath() string { return filepath.Join(f.dir, "state", "agent.json") }

// state is the state file, with PulsusDB's address, which is another in each test, as "pulsus".
func (f *fixture) state() string {
	raw, err := os.ReadFile(f.statePath())
	if errors.Is(err, os.ErrNotExist) {
		return ""
	}
	if err != nil {
		f.t.Fatal(err)
	}
	return strings.ReplaceAll(string(raw), f.address, "pulsus")
}

func (f *fixture) source(id string) state.Source {
	f.t.Helper()
	var file struct{ Sources map[string]state.Source }
	if text := f.state(); text != "" {
		if err := json.Unmarshal([]byte(text), &file); err != nil {
			f.t.Fatal(err)
		}
	}
	return file.Sources[id]
}

// sent are a source's creates from a number on, in order.
func (f *fixture) sent(id string, from int) []string {
	var out []string
	for _, im := range f.pulsus.Imports(tenant, id)[from:] {
		out = append(out, fmt.Sprint(im.Scope[2], " ", im.Scope[1], " ", im.Sequence, " ", im.State))
	}
	return out
}

func (f *fixture) wantSent(what string, from int, want ...string) {
	f.t.Helper()
	if from > len(f.pulsus.Imports(tenant, "gcp-a")) {
		f.t.Fatalf("%s: only %d creates before", what, len(f.pulsus.Imports(tenant, "gcp-a")))
	}
	if got := f.sent("gcp-a", from); !slices.Equal(got, want) {
		f.t.Errorf("%s:\n got %s\nwant %s", what, strings.Join(got, "\n     "), strings.Join(want, "\n     "))
	}
}

func (f *fixture) want(what string, got run.Result, kind run.Kind, code int) {
	f.t.Helper()
	if got.Kind != kind || got.ExitCode() != code || (got.Reason == "") != (kind == run.OK) {
		f.t.Errorf("%s: %+v (exit %d), want %s, exit %d", what, got, got.ExitCode(), kind, code)
	}
}

// unchanged runs f and checks that the state file is the same after it.
func (f *fixture) unchanged(what string, step func()) {
	f.t.Helper()
	before := f.state()
	step()
	if after := f.state(); after != before {
		f.t.Errorf("%s: the state was\n%s and is\n%s", what, before, after)
	}
}

func charge(start, bill string, exported int64) gcptest.Line {
	return gcptest.Charge(start, bill, "2", exported)
}

// newest is the export time in design §5.2's example: …524 and on.
const newest = 1_798_864_512_329_524

// example is the export of design §5.2 as the run at 04:35 finds it.
func example() []gcptest.Line {
	return []gcptest.Line{
		charge("2026-12-29T22:00", "202612", newest-1),
		charge("2026-12-30T10:00", "202612", newest-1), charge("2026-12-30T11:00", "202612", newest), charge("2026-12-30T12:00", "202612", newest-1),
		charge("2027-01-01T02:00", "202612", newest+1), charge("2027-01-01T05:00", "202612", newest+1),
		charge("2027-01-01T08:00", "202701", newest+2), charge("2027-01-01T10:00", "202701", newest+2),
	}
}

// failBill makes PulsusDB find a fault in the deliveries of a bill.
func (f *fixture) failBill(bill string) {
	f.pulsus.SetKnobs(pulsustest.Knobs{After: func(r pulsustest.Request) {
		if strings.HasSuffix(r.Path, "/imports") {
			f.pulsus.Update(func(k *pulsustest.Knobs) {
				k.Failures = nil
				if bytes.Contains(r.Body, []byte(`"`+bill+`"`)) {
					k.Failures = []pulsustest.Failure{{RowOrdinal: 2, Column: "ServiceCategory", Check: "not_null"}}
				}
			})
		}
	}})
}

func TestExample(t *testing.T) {
	f := newFixture(t, "2026-12-30", "2027-01-02T04:36")
	f.export.Add(example()...)
	f.failBill("202701")
	got := f.run("gcp-a")
	f.want("04:35", got, run.Blocked, 1)
	if want := (run.Result{Source: "gcp-a", Kind: run.Blocked, Published: 3, ReportedTo: "2026-12-31", Reason: "checks", Day: "2027-01-01", Bill: "202701"}); got != want {
		t.Errorf("result %+v, want %+v", got, want)
	}
	if want := `{"source":"gcp-a","result":"blocked","published":3,"unchanged":0,"reported_to":"2026-12-31","reason":"checks","day":"2027-01-01","bill":"202701"}` + "\n"; string(got.Line()) != want {
		t.Errorf("line %s", got.Line())
	}
	first := []string{
		"2026-12-30 202612 [1 1798864512329524 3] published", "2026-12-31 202612 [0 0 0] published",
		"2027-01-01 202612 [1 1798864512329525 2] published", "2027-01-01 202701 [1 1798864512329526 2] failed"}
	f.wantSent("04:35", 0, first...)
	for _, im := range f.pulsus.Imports(tenant, "gcp-a") {
		if im.SourceReadAt != "2027-01-02T04:36:00Z" {
			t.Errorf("source_read_at %q", im.SourceReadAt)
		}
	}
	scope := func(bill, day string) string { return gcptest.Account + "|" + bill + "|" + day }
	if want := `{"version":2,"sources":{"gcp-a":{"pulsusdb":{"url":"pulsus","tenant":"acme"},"mapping_version":1,"start_day":"2026-12-30","export_table":"` + gcptest.Table + `",` +
		`"watermark":null,"published_from":"2026-12-30","reported_to":"2026-12-31","newest_day":"2027-01-01","newest_export_us":1798864512329526,` +
		`"done":{"` + scope("202612", "2026-12-30") + `":1798864512329524,"` + scope("202612", "2026-12-31") + `":0,"` + scope("202612", "2027-01-01") + `":1798864512329525},` +
		`"blocked":{"scope":"` + scope("202701", "2027-01-01") + `","day":"2027-01-01","bill":"202701","export_time_us":1798864512329526,"reason":"checks"}}}}` + "\n"; f.state() != want {
		t.Errorf("state\n%s, want\n%s", f.state(), want)
	}
	if !strings.Contains(f.logs.String(), `"day":"2026-12-29","bill":"202612"`) {
		t.Errorf("29 December is not in the log: %s", f.logs.String())
	}

	// Again, with nothing changed: the manifest and the discovery.
	f.at("2027-01-02T05:00")
	f.unchanged("04:35 again", func() { f.want("04:35 again", f.run("gcp-a"), run.Blocked, 1) })
	f.wantSent("04:35 again", 4)
	if got, want := f.export.Statements(), map[string]int{statements.Changed: 2, statements.Read: 1}; !maps.Equal(got, want) {
		t.Errorf("statements %v, want %v", got, want)
	}

	// A line for 30 December on January's bill is sent, and the run stops where it did.
	f.pulsus.SetKnobs(pulsustest.Knobs{})
	f.export.Add(charge("2026-12-30T10:00", "202701", newest+3))
	f.want("a correction", f.run("gcp-a"), run.Blocked, 1)
	f.wantSent("a correction", 4, "2026-12-30 202701 [1 1798864512329527 1] published")

	// 11:35, with the conversion corrected.
	f.at("2027-01-02T11:35")
	f.export.Add(charge("2027-01-02T03:00", "202701", newest+4))
	f.wrap = func(p provider.Provider) provider.Provider { return providertest.Wrapped{Provider: p, Version: 2} }
	got = f.run("gcp-a")
	f.want("11:35", got, run.OK, 0)
	if got.Published != 5 || got.Unchanged != 1 || got.ReportedTo != "2027-01-02" {
		t.Errorf("11:35: %+v", got)
	}
	f.wantSent("11:35", 5, "2026-12-30 202612 [2 1798864512329524 3] published", "2026-12-30 202701 [2 1798864512329527 1] published",
		"2026-12-31 202612 [0 0 0] quarantined", "2027-01-01 202612 [2 1798864512329525 2] published",
		"2027-01-01 202701 [2 1798864512329526 2] published", "2027-01-02 202701 [2 1798864512329528 1] published")
}

// TestLinesDuringARun: what Google exports while a run reads is the next run's.
func TestLinesDuringARun(t *testing.T) {
	f := newFixture(t, "2026-12-30", "2027-01-02T04:36")
	f.export.Add(example()...)
	added := false
	f.export.SetKnobs(gcptest.Knobs{Before: func(r gcptest.Request) {
		if r.Statement == statements.Read && !added {
			added = true
			f.export.Add(charge("2026-12-30T13:00", "202612", newest+5), charge("2027-01-01T12:00", "202701", newest+5))
		}
	}})
	f.want("the first run", f.run("gcp-a"), run.OK, 0)
	f.wantSent("the first run", 0, "2026-12-30 202612 [1 1798864512329524 3] published",
		"2026-12-31 202612 [0 0 0] published", "2027-01-01 202612 [1 1798864512329525 2] published", "2027-01-01 202701 [1 1798864512329526 2] published")
	f.want("the second run", f.run("gcp-a"), run.OK, 0)
	f.wantSent("the second run", 4, "2026-12-30 202612 [1 1798864512329529 4] published", "2027-01-01 202701 [1 1798864512329529 3] published")
}

// TestLoadedAfterMidnight: a line stamped before midnight stands in the next day's partition.
func TestLoadedAfterMidnight(t *testing.T) {
	f := newFixture(t, "2026-12-30", "2027-01-02T04:36")
	stamped := time.Date(2027, 1, 1, 23, 59, 59, 0, time.UTC).UnixMicro()
	f.export.Add(charge("2026-12-30T10:00", "202612", stamped-2), charge("2026-12-30T11:00", "202612", stamped-1),
		charge("2026-12-30T12:00", "202612", stamped).Loaded(gcptest.At("2027-01-02T00:10")))
	f.want("the run", f.run("gcp-a"), run.OK, 0)
	f.wantSent("the run", 0, fmt.Sprintf("2026-12-30 202612 [1 %d 3] published", stamped))
}

// TestLinesMissing: a day of which the read has fewer new lines than the discovery counted is not sent.
func TestLinesMissing(t *testing.T) {
	for _, c := range []struct {
		name string
		day  string // of the line that is loaded late
	}{{"a day with older lines", "2026-12-31T13:00"}, {"a day without", "2027-01-01T10:00"}} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, "2026-12-30", "2027-01-01T20:00")
			f.export.Add(charge("2026-12-30T10:00", "202612", newest-9), charge("2026-12-31T10:00", "202612", newest-9),
				charge("2026-12-31T11:00", "202612", newest-9), charge("2026-12-31T12:00", "202612", newest-9))
			f.want("the first run", f.run("gcp-a"), run.OK, 0)
			watermark := *f.source("gcp-a").Watermark
			f.at("2027-01-05T12:00")
			f.export.Add(charge("2026-12-30T11:00", "202612", newest), charge(c.day, "202612", newest).Loaded(gcptest.At("2027-01-04T10:00")))
			got := f.run("gcp-a")
			f.want("the second run", got, run.Failed, 3)
			if got.Reason != "lines_missing" {
				t.Errorf("reason %s", got.Reason)
			}
			f.wantSent("the second run", 2, fmt.Sprintf("2026-12-30 202612 [1 %d 2] published", newest))
			if after := f.source("gcp-a").Watermark; after == nil || *after != watermark {
				t.Errorf("the watermark moved from %d", watermark)
			}
			if want := `"day":"` + c.day[:10] + `","bill":"202612","counted":1,"read":0`; !strings.Contains(f.logs.String(), want) {
				t.Errorf("no %s in %s", want, f.logs.String())
			}
			// The next source, over an export of its own.
			export := gcptest.New(t)
			export.Add(charge("2026-12-30T10:00", "202612", newest))
			f.google = httptest.NewServer(export)
			t.Cleanup(f.google.Close)
			f.want("the second source", f.run("gcp-b"), run.OK, 0)
		})
	}
}

// TestLineBetweenStatements: more lines than the discovery counted are no fault.
func TestLineBetweenStatements(t *testing.T) {
	f := newFixture(t, "2026-12-30", "2027-01-02T04:36")
	f.export.Add(charge("2026-12-30T10:00", "202612", newest))
	added := false
	f.export.SetKnobs(gcptest.Knobs{Before: func(r gcptest.Request) {
		if r.Statement == statements.Read && !added {
			added = true
			f.export.Add(charge("2026-12-30T11:00", "202612", newest-1))
		}
	}})
	f.want("the run", f.run("gcp-a"), run.OK, 0)
	f.wantSent("the run", 0, "2026-12-30 202612 [1 1798864512329524 2] published")
}

func TestIdleAccount(t *testing.T) {
	f := newFixture(t, "2026-12-10", "2026-12-10T23:30")
	f.export.Add(charge("2026-12-10T10:00", "202612", gcptest.At("2026-12-10T12:00").UnixMicro()))
	f.want("the 10th", f.run("gcp-a"), run.OK, 0)
	first := f.source("gcp-a").Watermark
	if first == nil {
		t.Fatal("no watermark")
	}
	watermark := *first
	stays := func(now string) {
		t.Helper()
		if after := f.source("gcp-a").Watermark; after == nil || *after != watermark {
			t.Errorf("%s: the watermark moved from %d", now, watermark)
		}
	}
	for _, now := range []string{"2026-12-11T12:00", "2026-12-15T11:00"} {
		f.at(now)
		f.want(now, f.run("gcp-a"), run.OK, 0)
		f.wantSent(now, 1)
		stays(now)
	}
	f.at("2026-12-16T12:00")
	got := f.run("gcp-a")
	stays("the 16th")
	f.want("the 16th", got, run.OK, 0)
	if got.Published != 6 || got.ReportedTo != "2026-12-16" {
		t.Errorf("the 16th: %+v", got)
	}
	f.want("the 16th again", f.run("gcp-a"), run.OK, 0)
	if creates := f.sent("gcp-a", 1); len(creates) != 6 || creates[0] != "2026-12-11 202612 [0 0 0] published" {
		t.Errorf("sent %v", creates)
	}
	stays("the 16th again")
	before := len(f.export.Requests())
	f.export.SetKnobs(gcptest.Knobs{Inject: []gcptest.Inject{{Status: 429, Body: gcptest.Refusal(429, "rateLimitExceeded", "")}}})
	f.unchanged("429", func() { f.want("429", f.run("gcp-a"), run.Retryable, 2) })
	if asked := len(f.export.Requests()) - before; asked != 5 {
		t.Errorf("%d requests", asked)
	}
}

// stopAfter cancels a run at PulsusDB's request number n, whose answer is lost.
func (f *fixture) stopAfter(n int) run.Result {
	ctx, cancel := context.WithCancel(f.t.Context())
	defer cancel()
	count := 0
	f.pulsus.SetKnobs(pulsustest.Knobs{Drop: []int{len(f.pulsus.Log()) + n}, After: func(pulsustest.Request) {
		if count++; count == n {
			cancel()
		}
	}})
	defer f.pulsus.SetKnobs(pulsustest.Knobs{})
	return f.runCtx(ctx, "gcp-a")
}

// TestPartSizeChanges: an import that was begun goes on with its own part size.
func TestPartSizeChanges(t *testing.T) {
	for _, c := range []struct {
		name   string
		status int // of Google's answer to the second read
		kind   run.Kind
		code   int
	}{{"read again", 200, run.OK, 0}, {"Google is busy", 429, run.Retryable, 2}, {"Google refuses", 403, run.Refused, 1}} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t, "2026-12-30", "2026-12-30T20:00")
			for _, start := range []string{"2026-12-30T10:00", "2026-12-30T11:00", "2026-12-30T12:00"} {
				f.export.Add(charge(start, "202612", gcptest.At("2026-12-30T15:00").UnixMicro()))
			}
			f.rowsPerPart = 1
			f.want("stopped after part 1", f.stopAfter(3), run.Retryable, 2)
			f.rowsPerPart = 2
			reads, before := 0, len(f.pulsus.Log())
			f.export.SetKnobs(gcptest.Knobs{Before: func(r gcptest.Request) {
				if r.Statement != statements.Read || r.Page {
					return
				}
				if reads++; reads == 2 && c.status != 200 {
					f.export.SetKnobs(gcptest.Knobs{Inject: []gcptest.Inject{{Statement: statements.Read, Status: c.status, Body: gcptest.Refusal(c.status, "MARKER", "")}}})
				}
			}})
			f.want(c.name, f.run("gcp-a"), c.kind, c.code)
			asked := strings.Join(f.pulsus.Log()[before:], "\n")
			if c.status != 200 {
				if strings.Contains(asked, "/commit") {
					t.Errorf("a commit in %s", asked)
				}
				return
			}
			if strings.Contains(asked, "/parts/1 ") || !strings.Contains(asked, "/parts/2 200") || !strings.Contains(asked, "/parts/3 200") || f.pulsus.Published(tenant, "gcp-a") != 1 {
				t.Errorf("%d publications, requests\n%s", f.pulsus.Published(tenant, "gcp-a"), asked)
			}
		})
	}
}

// TestFirstLinesOfAnEmptyDay is D12.
func TestFirstLinesOfAnEmptyDay(t *testing.T) {
	f := newFixture(t, "2026-12-30", "2027-01-02T11:35")
	f.export.Add(gcptest.GB()...)
	f.want("the first run", f.run("gcp-a"), run.OK, 0)
	before := f.export.Statements()[statements.Read]
	f.export.Add(charge("2026-12-31T10:00", "202612", gcptest.FirstBillNewest+1))
	f.want("the second run", f.run("gcp-a"), run.OK, 0)
	f.wantSent("the second run", 6, "2026-12-31 202612 [1 1798864512329529 1] published")
	if reads := f.export.Statements()[statements.Read]; reads != before+1 {
		t.Errorf("%d reads", reads-before)
	}
}

// stoppingFS cancels a run once the state file has been written n times.
type stoppingFS struct {
	parquet.FS
	left   *int
	cancel context.CancelFunc
}

func (s stoppingFS) Rename(from, to string) error {
	err := s.FS.Rename(from, to)
	if filepath.Base(to) == "agent.json" {
		if *s.left--; *s.left == 0 {
			s.cancel()
		}
	}
	return err
}

// TestStops: a run that stops anywhere and the run after it publish what one run does, each once.
func TestStops(t *testing.T) {
	begin := func(t *testing.T) *fixture {
		f := newFixture(t, "2026-12-30", "2027-01-02T11:35")
		f.export.Add(gcptest.GB()...)
		return f
	}
	whole := begin(t)
	whole.want("without a stop", whole.run("gcp-a"), run.OK, 0)
	want, requests := whole.sent("gcp-a", 0), len(whole.pulsus.Log())
	if len(want) != 6 || requests < 20 {
		t.Fatalf("without a stop: %v, %d requests", want, requests)
	}
	check := func(t *testing.T, f *fixture) {
		t.Helper()
		held, before := f.source("gcp-a"), len(f.export.Requests())
		done := held.Done
		// What is published is written down at once: the stop can fall between the two.
		if published := f.pulsus.Published(tenant, "gcp-a"); held.Watermark == nil && published > len(done)+1 {
			t.Errorf("%d publications, and done has %d", published, len(done))
		}
		f.want("the next run", f.run("gcp-a"), run.OK, 0)
		f.wantSent("both runs", 0, want...)
		if got := f.pulsus.Published(tenant, "gcp-a"); got != 6 {
			t.Errorf("%d publications", got)
		}
		if f.state() != whole.state() {
			t.Errorf("the state is\n%s, want\n%s", f.state(), whole.state())
		}
		for _, request := range f.export.Requests()[before:] {
			for _, scope := range request.Scopes {
				if _, held := done[scope]; held {
					t.Errorf("%s is read again", scope)
				}
			}
		}
	}
	for n := 1; n <= requests; n++ {
		t.Run(fmt.Sprint("request ", n), func(t *testing.T) {
			f := begin(t)
			f.want("the stop", f.stopAfter(n), run.Retryable, 2)
			check(t, f)
		})
	}
	for n := 1; n <= 6; n++ {
		t.Run(fmt.Sprint("state write ", n), func(t *testing.T) {
			f := begin(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			left := n
			f.fs = stoppingFS{FS: parquet.OS, left: &left, cancel: cancel}
			f.runCtx(ctx, "gcp-a")
			f.fs = parquet.OS
			check(t, f)
		})
	}
}

func TestFirstChargeLate(t *testing.T) {
	f := newFixture(t, "2026-11-02", "2026-11-29T20:00")
	f.export.Add(charge("2026-11-29T10:00", "202611", gcptest.At("2026-11-29T15:00").UnixMicro()))
	f.want("the run", f.run("gcp-a"), run.OK, 0)
	sent := f.sent("gcp-a", 0)
	if len(sent) != 28 || sent[0] != "2026-11-02 202611 [0 0 0] published" || sent[26] != "2026-11-28 202611 [0 0 0] published" ||
		sent[27] != fmt.Sprintf("2026-11-29 202611 [1 %d 1] published", gcptest.At("2026-11-29T15:00").UnixMicro()) {
		t.Errorf("sent %s", strings.Join(sent, "\n"))
	}
}

// TestOnlyOlderBills: an account whose charges all stand on bills before the first one.
func TestOnlyOlderBills(t *testing.T) {
	f := newFixture(t, "2026-12-30", "2027-01-02T12:00")
	f.export.Add(charge("2026-10-20T10:00", "202610", gcptest.At("2026-12-31T10:00").UnixMicro()))
	f.want("two days after the last export", f.run("gcp-a"), run.OK, 0)
	f.wantSent("two days after the last export", 0)
	if strings.Contains(f.logs.String(), provider.NoLine) {
		t.Error("the export is said to have no line")
	}
	f.at("2027-01-05T12:00")
	got := f.run("gcp-a")
	f.want("five days after it", got, run.OK, 0)
	if got.Published != 8 || got.ReportedTo != "2027-01-05" {
		t.Errorf("five days after it: %+v", got)
	}
	if asked := f.export.Statements()[statements.First]; asked != 1 {
		t.Errorf("first.sql sent %d times", asked)
	}
}

// TestElsewhere: what one tenant of a PulsusDB has says nothing of another tenant or another PulsusDB.
func TestElsewhere(t *testing.T) {
	f := newFixture(t, "2026-12-30", "2027-01-02T11:35")
	f.export.Add(gcptest.GB()...)
	f.want("the first tenant", f.run("gcp-a"), run.OK, 0)
	f.tenant = "beta"
	f.pulsus.AddSource(f.tenant, "gcp-a")
	wantAll := func(what string) {
		t.Helper()
		got := f.run("gcp-a")
		f.want(what, got, run.OK, 0)
		if got.Published != 6 {
			t.Errorf("%s: %+v", what, got)
		}
	}
	wantAll("the second tenant")
	elsewhere := pulsustest.New()
	elsewhere.AddSource(f.tenant, "gcp-a")
	server := httptest.NewServer(elsewhere)
	defer server.Close()
	f.address = server.URL
	wantAll("another PulsusDB")
}

// dayFirst is a provider whose scopes have the day before the bill.
type dayFirst struct{ provider.Provider }

func swapped(changes []provider.Change) []provider.Change {
	out := slices.Clone(changes)
	for i := range out {
		out[i].Scope = swappedScope(out[i].Scope)
	}
	return out
}

func swappedScope(scope provider.ScopeKey) provider.ScopeKey {
	return provider.ScopeKey{Parts: []string{scope.Parts[0], scope.Parts[2], scope.Parts[1]}}
}

func (d dayFirst) Bills(day string) []provider.Change { return swapped(d.Provider.Bills(day)) }

func (d dayFirst) Changed(ctx context.Context, runStart time.Time, since *int64) (provider.Found, error) {
	found, err := d.Provider.Changed(ctx, runStart, since)
	found.Changes = swapped(found.Changes)
	return found, err
}

func (d dayFirst) Read(ctx context.Context, changes []provider.Change, until int64, emit func(provider.Delivery) error) error {
	return d.Provider.Read(ctx, swapped(changes), until, func(delivery provider.Delivery) error {
		delivery.Scope = swappedScope(delivery.Scope)
		return emit(delivery)
	})
}

// TestScopeOrder: where day and bill stand in a scope is the provider's own.
func TestScopeOrder(t *testing.T) {
	f := newFixture(t, "2026-12-30", "2027-01-02T11:35")
	f.export.Add(gcptest.GB()...)
	f.wrap = func(p provider.Provider) provider.Provider {
		return dayFirst{providertest.Wrapped{Provider: p, End: func(end *provider.End) { end.Source = provider.Totals{"USD": dec.D{}} }}}
	}
	for _, name := range []string{"stopped", "stopped in front of it"} {
		got := f.run("gcp-a")
		f.want(name, got, run.Blocked, 1)
		if got.Day != "2026-11-15" || got.Bill != "202612" {
			t.Errorf("%s: %+v", name, got)
		}
	}
}

func TestNoLine(t *testing.T) {
	f := newFixture(t, "2026-11-02", "2026-11-02T12:00")
	for i, now := range []string{"2026-11-02T12:00", "2026-11-06T12:00", "2026-11-07T12:00", "2026-11-10T12:00"} {
		f.at(now)
		got := f.run("gcp-a")
		f.want(now, got, run.OK, 0)
		if got.ReportedTo != "" || !strings.Contains(string(got.Line()), `"reported_to":null`) {
			t.Errorf("%s: %s", now, got.Line())
		}
		if said := strings.Count(f.logs.String(), `"msg":"the export has no line"`); said != i+1 {
			t.Errorf("%s: said %d times", now, said)
		}
	}
	f.wantSent("without a line", 0)
	f.at("2026-11-11T12:00")
	f.export.Add(charge("2026-11-04T10:00", "202611", gcptest.At("2026-11-11T10:00").UnixMicro()))
	f.want("the first line", f.run("gcp-a"), run.OK, 0)
	if sent := f.sent("gcp-a", 0); len(sent) != 3 || !strings.HasPrefix(sent[0], "2026-11-02 202611 [0 0 0]") || !strings.HasPrefix(sent[2], "2026-11-04 202611 [1 ") {
		t.Errorf("sent %v", sent)
	}
}

// TestLoadFails: a day that PulsusDB cannot load yet is the next run's, and so is the day after it.
func TestLoadFails(t *testing.T) {
	f := newFixture(t, "2026-12-30", "2026-12-31T20:00")
	f.pollTimeout = 15 * time.Minute
	exported := gcptest.At("2026-12-31T15:00").UnixMicro()
	f.export.Add(charge("2026-12-30T10:00", "202612", exported), charge("2026-12-31T10:00", "202612", exported))
	replays := func(from int) int {
		return strings.Count(strings.Join(f.pulsus.Log()[from:], "\n"), "/replay 202")
	}
	f.pulsus.SetKnobs(pulsustest.Knobs{LoadStuck: true})
	f.unchanged("the load fails", func() { f.want("the load fails", f.run("gcp-a"), run.Retryable, 2) })
	f.wantSent("the load fails", 0, fmt.Sprintf("2026-12-30 202612 [1 %d 1] validated", exported))
	if got := replays(0); got != 1 {
		t.Errorf("%d replays", got)
	}
	// The next question finds the load failed again; the run after that gets it published.
	f.clock.Advance(pulsustest.LoadFor)
	before := len(f.pulsus.Log())
	f.pulsus.SetKnobs(pulsustest.Knobs{LoadStuck: true, After: func(r pulsustest.Request) {
		if r.Method == "GET" {
			f.pulsus.Update(func(k *pulsustest.Knobs) { k.LoadStuck = false })
		}
	}})
	f.want("the next run", f.run("gcp-a"), run.OK, 0)
	asked := f.pulsus.Log()[before:]
	if len(asked) < 5 {
		t.Fatalf("requests %v", asked)
	}
	if replays(before) != 1 || !strings.HasSuffix(asked[1], "/imports 200") || strings.Contains(strings.Join(asked[:5], "\n"), "/parts/") || f.pulsus.Published(tenant, "gcp-a") != 2 {
		t.Errorf("%d publications, requests\n%s", f.pulsus.Published(tenant, "gcp-a"), strings.Join(asked, "\n"))
	}
}

func TestStartAndExportChange(t *testing.T) {
	f := newFixture(t, "2026-12-30", "2027-01-02T11:35")
	f.export.Add(gcptest.GB()...)
	f.want("the first run", f.run("gcp-a"), run.OK, 0)
	quiet := func(what string, refusal string) {
		t.Helper()
		pulsus, google := len(f.pulsus.Log()), len(f.export.Requests())
		f.unchanged(what, func() {
			got := f.run("gcp-a")
			f.want(what, got, run.Refused, 1)
			if !strings.Contains(got.Reason, refusal) {
				t.Errorf("%s: reason %s", what, got.Reason)
			}
		})
		if len(f.pulsus.Log()) != pulsus || len(f.export.Requests()) != google {
			t.Errorf("%s: requests were sent", what)
		}
	}
	f.startDay = "2026-12-31"
	quiet("a later start", "start_day cannot move forward: PulsusDB has costs from 2026-12-30")
	f.startDay = "2026-12-30"
	f.want("the old start", f.run("gcp-a"), run.OK, 0)
	// Another table: the state holds the old name.
	before := strings.ReplaceAll(f.state(), `"pulsus"`, `"`+f.address+`"`)
	if err := os.WriteFile(f.statePath(), []byte(strings.Replace(before, "billing.gcp", "moved.gcp", 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	quiet("another table", "export_table has changed: copy the old table's partitions")
	if err := os.WriteFile(f.statePath(), []byte(before), 0o600); err != nil {
		t.Fatal(err)
	}
	f.want("the old table", f.run("gcp-a"), run.OK, 0)
	// A newer agent has registered its manifest.
	newer := bytes.Replace(pulsustest.GoogleManifest, []byte(`"mapping_version": 1`), []byte(`"mapping_version": 2`), 1)
	if status, answer, err := pulsustest.Do(t.Context(), f.address, tenant, "PUT", "/api/v1/cost/sources/gcp-a/manifests/2", newer); status != 201 || err != nil {
		t.Fatalf("manifest 2: %d %s %v", status, answer, err)
	}
	google := len(f.export.Requests())
	f.want("a newer manifest", f.run("gcp-a"), run.Refused, 1)
	if len(f.export.Requests()) != google {
		t.Error("a newer manifest: Google was asked")
	}
}

func TestStateLost(t *testing.T) {
	f := newFixture(t, "2026-12-30", "2027-01-02T11:35")
	f.export.Add(gcptest.GB()...)
	f.want("the first run", f.run("gcp-a"), run.OK, 0)
	state := f.state()
	if err := os.Remove(f.statePath()); err != nil {
		t.Fatal(err)
	}
	before := len(f.pulsus.Log())
	f.at("2027-01-02T17:35")
	got := f.run("gcp-a")
	f.want("without the state", got, run.OK, 0)
	if got.Published != 0 || got.Unchanged != 6 || f.pulsus.Published(tenant, "gcp-a") != 6 || f.state() != state {
		t.Errorf("%+v, %d publications, state\n%s", got, f.pulsus.Published(tenant, "gcp-a"), f.state())
	}
	for _, request := range f.pulsus.Log()[before:] {
		if !strings.HasSuffix(request, " 200") {
			t.Errorf("%s", request)
		}
	}
}

// TestOwnCheckFails is D11.
func TestOwnCheckFails(t *testing.T) {
	f := newFixture(t, "2026-11-15", "2026-11-16T12:00")
	lines := func(count int, exported string) {
		for number := range count {
			f.export.Add(charge("2026-11-15T10:00", "202611", gcptest.At(exported).UnixMicro()).With(gcptest.Line{"resource_name": fmt.Sprint(exported, number)}))
		}
	}
	lines(40, "2026-11-15T12:00")
	f.want("the first run", f.run("gcp-a"), run.OK, 0)
	lines(2, "2026-11-16T10:00")
	f.export.Add(charge("2026-11-16T09:00", "202611", gcptest.At("2026-11-16T10:00").UnixMicro()))
	// The lines add up to a cost that the rows do not have.
	f.wrap = func(p provider.Provider) provider.Provider {
		return providertest.Wrapped{Provider: p, End: func(end *provider.End) { end.Source = provider.Totals{"USD": dec.D{}} }}
	}
	got := f.run("gcp-a")
	f.want("V1", got, run.Blocked, 1)
	if got.Reason != "V1" || got.Day != "2026-11-15" || got.Bill != "202611" {
		t.Errorf("%+v", got)
	}
	f.wantSent("both runs", 0, fmt.Sprintf("2026-11-15 202611 [1 %d 40] published", gcptest.At("2026-11-15T12:00").UnixMicro()))
	if blocked := f.source("gcp-a").Blocked; blocked == nil || blocked.Reason != "V1" || blocked.ExportTimeUS != gcptest.At("2026-11-16T10:00").UnixMicro() {
		t.Errorf("blocked %+v", blocked)
	}
	if !strings.Contains(f.logs.String(), `"check":"V1"`) || !strings.Contains(f.logs.String(), `"currency":"USD"`) {
		t.Errorf("log %s", f.logs.String())
	}
}

// TestStatementWithoutEnd: a source that Google does not answer leaves its state, and the next source runs.
func TestStatementWithoutEnd(t *testing.T) {
	f := newFixture(t, "2026-12-30", "2027-01-02T11:35")
	f.export.Add(gcptest.GB()...)
	f.export.SetKnobs(gcptest.Knobs{Incomplete: -1})
	f.unchanged("no end", func() { f.want("no end", f.run("gcp-a"), run.Retryable, 2) })
	f.export.SetKnobs(gcptest.Knobs{})
	f.want("the second source", f.run("gcp-b"), run.OK, 0)
}
