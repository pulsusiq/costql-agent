package main

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/pulsusiq/costql-agent/internal/gcptest"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp/statements"
	"github.com/pulsusiq/costql-agent/internal/pulsustest"
	"github.com/pulsusiq/costql-agent/internal/testfs"
)

// billFixture is an agent with sources that read a stand-in for BigQuery.
type billFixture struct {
	*fixture
	export *gcptest.Server
	google *httptest.Server
	state  string
}

// newBillFixture has the sources gcp-a and, if second, gcp-b.
func newBillFixture(t *testing.T, startDay string, second bool) *billFixture {
	t.Helper()
	f := &billFixture{fixture: newFixture(t), export: gcptest.New(t)}
	f.clock.Advance(gcptest.At("2027-01-02T11:35").Sub(f.clock.Now()))
	f.google = httptest.NewServer(f.export)
	t.Cleanup(f.google.Close)
	f.state = filepath.Join(f.dir, "state.json")
	f.configure(startDay, second)
	return f
}

func (f *billFixture) configure(startDay string, second bool) {
	f.t.Helper()
	body := fmt.Sprintf("pulsusdb: {url: %q, tenant: acme}\nspool_dir: %q\nstate_file: %q\nsources:\n", f.url, f.spool, f.state)
	for _, id := range []string{"gcp-a", "gcp-b"} {
		if id == "gcp-b" && !second {
			continue
		}
		f.st.AddSource("acme", id)
		body += fmt.Sprintf("  - {id: %s, provider: gcp, settings: %s}\n", id, gcptest.Settings(startDay))
	}
	f.cfg = testfs.Write(f.t, f.dir, "agent.yaml", []byte(body))
}

// command runs a command of the agent.
func (f *billFixture) command(args ...string) result {
	f.t.Helper()
	e := f.env(nil, nil)
	e.providers = map[string]provider.Factory{"gcp": gcp.At(f.google.Client(), f.google.URL, f.clock)}
	r := f.run(context.Background(), e, append([]string{args[0], "--config", f.cfg}, args[1:]...))
	f.spoolEmpty(args[0])
	return r
}

func wantEnd(t *testing.T, what string, r result, code int, stdout string) {
	t.Helper()
	if r.code != code || r.stdout != stdout {
		t.Errorf("%s: exit %d, want %d\n got %swant %s\n%s", what, r.code, code, r.stdout, stdout, r.stderr)
	}
}

const wholeBill = `{"source":"gcp-a","result":"ok","published":6,"unchanged":0,"reported_to":"2027-01-02"}` + "\n"

// TestRunOnce is the first bill: check, then run, three times.
func TestRunOnce(t *testing.T) {
	f := newBillFixture(t, "2026-12-30", false)
	f.export.Add(gcptest.GB()...)
	wantEnd(t, "check", f.command("check", "--source", "gcp-a"), 0,
		`{"source":"gcp-a","first_day":"2026-12-29","lines":8,"start_day":"2026-12-30","newest_export":"2027-01-02T04:35:12.329528Z","read_bytes":41943040,"warnings":[]}`+"\n")
	if asked := f.st.Log(); len(asked) != 0 {
		t.Errorf("check asked PulsusDB: %v", asked)
	}
	first := f.command("run", "--once")
	wantEnd(t, "run", first, 0, wholeBill)
	var sent []string
	for _, im := range f.st.Imports("acme", "gcp-a") {
		sent = append(sent, fmt.Sprint(im.Scope[2], " ", im.Scope[1], " ", im.Sequence))
	}
	if want := []string{"2026-11-15 202612 [1 1798864512329521 1]", "2026-12-30 202612 [1 1798864512329525 3]", "2026-12-31 202612 [0 0 0]",
		"2027-01-01 202612 [1 1798864512329526 1]", "2027-01-01 202701 [1 1798864512329527 1]", "2027-01-02 202701 [1 1798864512329528 1]"}; !slices.Equal(sent, want) {
		t.Errorf("sent\n%s, want\n%s", strings.Join(sent, "\n"), strings.Join(want, "\n"))
	}
	if !strings.Contains(first.stderr, "2026-12-29") {
		t.Errorf("29 December is not in the log: %s", first.stderr)
	}
	state := `{"version":2,"sources":{"gcp-a":{"pulsusdb":{"url":"` + f.url + `","tenant":"acme"},"mapping_version":1,"start_day":"2026-12-30","export_table":"` + gcptest.Table + `",` +
		`"watermark":1798864512329528,"published_from":"2026-12-30","reported_to":"2027-01-02","newest_day":"2027-01-02","newest_export_us":1798864512329528,"done":{},"blocked":null}}}` + "\n"
	for _, what := range []string{"the first run", "a second run", "a third run"} {
		if what != "the first run" {
			before := f.export.Statements()
			again := f.command("run", "--once")
			wantEnd(t, what, again, 0, `{"source":"gcp-a","result":"ok","published":0,"unchanged":0,"reported_to":"2027-01-02"}`+"\n")
			if len(again.requests) != 1 || !strings.HasSuffix(again.requests[0], "/manifests/1 200") {
				t.Errorf("%s: requests %v", what, again.requests)
			}
			before[statements.Changed]++
			if after := f.export.Statements(); !maps.Equal(after, before) {
				t.Errorf("%s: statements %v, want %v", what, after, before)
			}
		}
		if raw, err := os.ReadFile(f.state); err != nil || string(raw) != state {
			t.Errorf("%s: state %v\n%s, want\n%s", what, err, raw, state)
		}
	}
}

func TestCheck(t *testing.T) {
	other := gcptest.Charge("2026-12-29T10:00", "202612", "1", gcptest.FirstBillNewest).With(gcptest.Line{"billing_account_id": "0B0B0B-0B0B0B-0B0B0B"})
	for _, c := range []struct {
		name, start string
		lines       []gcptest.Line
		code        int
		want        []string // in the line on stdout
	}{
		{"the first line is before start_day", "2026-12-30", gcptest.GB(), 0, []string{`"warnings":[]`}},
		{"on it", "2026-12-29", gcptest.GB(), 0, []string{`"warnings":["the first line is on or after start_day`}},
		{"after it", "2026-12-28", gcptest.GB(), 0, []string{`"warnings":["the first line is on or after start_day`}},
		{"no line", "2026-12-30", nil, 0, []string{`"first_day":null,"lines":0`, `"newest_export":null`, `"warnings":["the export has no line"]`}},
		{"a line of another account", "2026-12-30", append(gcptest.GB(), other), 3, []string{`"result":"error"`, `another billing account`}},
		{"before the price columns", "2025-08-01", gcptest.GB(), 3, []string{`"result":"error"`}},
	} {
		f := newBillFixture(t, c.start, false)
		f.export.Add(c.lines...)
		got := f.command("check", "--source", "gcp-a")
		if got.code != c.code || strings.Count(got.stdout, "\n") != 1 {
			t.Errorf("%s: exit %d, %s", c.name, got.code, got.stdout)
		}
		for _, want := range c.want {
			if !strings.Contains(got.stdout, want) {
				t.Errorf("%s: no %s in %s", c.name, want, got.stdout)
			}
		}
	}
	// Google's own text is shown, since no line has been read.
	f := newBillFixture(t, "2026-12-30", false)
	f.export.SetKnobs(gcptest.Knobs{Inject: []gcptest.Inject{{Statement: statements.Changed, Status: 400, Body: gcptest.Refusal(400, "invalidQuery", "Unrecognized name: export_time")}}})
	got := f.command("check", "--source", "gcp-a")
	wantEnd(t, "a fault in a statement", got, 1, `{"source":"gcp-a","result":"refused","reason":"changed.sql: 400 invalidQuery","detail":"Unrecognized name: export_time"}`+"\n")
	if f.export.Statements()[statements.First] != 0 {
		t.Error("first.sql was sent")
	}
}

func TestRunFlags(t *testing.T) {
	f := newBillFixture(t, "2026-12-30", true)
	f.export.Add(gcptest.GB()...)
	got := f.command("run")
	if got.code != 3 || !strings.Contains(got.stderr, "run needs --once in this version") || len(got.requests) != 0 {
		t.Errorf("without --once: exit %d, %s", got.code, got.stderr)
	}
	for _, args := range [][]string{{"run", "--once", "--source", "none"}, {"check", "--source", "none"}, {"check"}} {
		if got := f.command(args...); got.code != 3 || len(got.requests) != 0 || got.stdout != `{"result":"error"}`+"\n" {
			t.Errorf("%v: exit %d, stdout %s, requests %v", args, got.code, got.stdout, got.requests)
		}
	}
	got = f.command("run", "--once", "--source", "gcp-a")
	wantEnd(t, "one source", got, 0, wholeBill)
	if strings.Contains(strings.Join(got.requests, "\n"), "gcp-b") {
		t.Errorf("gcp-b: %v", got.requests)
	}
	wantEnd(t, "both", f.command("run", "--once"), 0, strings.Replace(wholeBill, `"published":6`, `"published":0`, 1)+strings.Replace(wholeBill, "gcp-a", "gcp-b", 1))
}

// TestSourcesGoOn: a source that ends early ends alone, and the exit status is the highest.
func TestSourcesGoOn(t *testing.T) {
	f := newBillFixture(t, "2026-12-30", true)
	f.export.Add(gcptest.GB()...)
	f.st.SetKnobs(pulsustest.Knobs{After: func(pulsustest.Request) { // while gcp-b has sent nothing
		f.st.Update(func(k *pulsustest.Knobs) {
			k.Failures = []pulsustest.Failure{{RowOrdinal: 1, Column: "BilledCost", Check: "precision"}}
		})
		if len(f.st.Imports("acme", "gcp-b")) > 0 {
			f.st.Update(func(k *pulsustest.Knobs) { k.Failures = nil })
		}
	}})
	wantEnd(t, "the first blocked", f.command("run", "--once"), 1,
		`{"source":"gcp-a","result":"blocked","published":0,"unchanged":0,"reported_to":null,"reason":"checks","day":"2026-11-15","bill":"202612"}`+"\n"+
			strings.Replace(wholeBill, "gcp-a", "gcp-b", 1))
}

func TestAnotherAccount(t *testing.T) {
	f := newBillFixture(t, "2026-12-30", false)
	f.export.Add(append(gcptest.GB(), gcptest.Charge("2026-12-30T10:00", "202612", "1", gcptest.FirstBillNewest).With(gcptest.Line{"billing_account_id": "0B0B0B-0B0B0B-0B0B0B"}))...)
	got := f.command("run", "--once")
	if got.code != 3 || !strings.Contains(got.stdout, `"result":"error"`) || len(f.st.Imports("acme", "gcp-a")) != 0 {
		t.Errorf("exit %d, %s, creates %v", got.code, got.stdout, f.st.Imports("acme", "gcp-a"))
	}
	if strings.Contains(got.stdout+got.stderr, "0B0B0B") {
		t.Errorf("the account is shown: %s", got.stdout)
	}
}

// TestNothingOfTheBill: what stands on a bill, and the texts of both services, are in neither stream.
func TestNothingOfTheBill(t *testing.T) {
	marked := func(line gcptest.Line, cost string) gcptest.Line {
		return line.With(gcptest.Line{"service_description": "MARKER", "project_id": "MARKER", "cost_type": "MARKER", "cost": cost, //nolint:gosec // invented
			"labels": `[{"key":"MARKER","value":"MARKER"}]`, "credits": `[{"type":"MARKER","id":null,"full_name":null,"name":"MARKER","amount":"-31.4159"}]`})
	}
	for _, c := range []struct {
		name string
		set  func(f *billFixture)
		cost string
		kind string
	}{
		{"ok", func(*billFixture) {}, "27.1828", "ok"},
		{"blocked", func(f *billFixture) {
			f.st.SetKnobs(pulsustest.Knobs{Failures: []pulsustest.Failure{{RowOrdinal: 1, Column: "BilledCost", Check: "precision"}}})
		}, "27.1828", "blocked"},
		{"a cost that is no number", func(*billFixture) {}, "MARKER", "blocked"},
		{"refused by PulsusDB", func(f *billFixture) {
			f.st.SetKnobs(pulsustest.Knobs{Inject: []pulsustest.Inject{{Match: pulsustest.Match{Method: "POST"}, Status: 400, Body: []byte(`{"error":"scope[0]: MARKER is not an account"}`)}}})
		}, "27.1828", "refused"},
		{"refused by Google", func(f *billFixture) {
			f.export.SetKnobs(gcptest.Knobs{Inject: []gcptest.Inject{{Statement: statements.Read, Status: 400, Body: gcptest.Refusal(400, "invalidQuery", "MARKER")}}})
		}, "27.1828", "refused"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newBillFixture(t, "2026-12-30", false)
			line := gcptest.Charge("2026-12-30T10:00", "202612", "1", gcptest.FirstBillNewest)
			f.export.Add(marked(line, c.cost), marked(line, c.cost))
			c.set(f)
			got := f.command("run", "--once")
			if !strings.Contains(got.stdout, `"result":"`+c.kind+`"`) {
				t.Errorf("stdout %s", got.stdout)
			}
			for _, secret := range []string{"MARKER", "27.1828", "31.4159", "-4.2331"} {
				if strings.Contains(got.stdout+got.stderr, secret) {
					t.Errorf("%s is shown:\n%s%s", secret, got.stdout, got.stderr)
				}
			}
			if c.kind != "ok" {
				return
			}
			counts := map[string]int{}
			for _, line := range strings.Split(got.stderr, "\n") {
				var entry struct {
					Msg, Column string
					Count       int
				}
				if json.Unmarshal([]byte(line), &entry) == nil && entry.Msg == "unknown value" {
					if _, twice := counts[entry.Column]; twice {
						t.Errorf("two lines for %s", entry.Column)
					}
					counts[entry.Column] = entry.Count
				}
			}
			if want := map[string]int{"service_description": 2, "cost_type": 2, "credits": 2}; !maps.Equal(counts, want) {
				t.Errorf("unknown values %v, want %v", counts, want)
			}
		})
	}
}
