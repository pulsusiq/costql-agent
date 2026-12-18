package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/focusfile"
	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/pulsustest"
)

// childModes are what a re-executed test binary can be; signal_test.go and memory_test.go add theirs.
var childModes = map[string]func() int{}

const childEnv = "COSTQL_AGENT_TEST_CHILD"

func TestMain(m *testing.M) {
	if mode := os.Getenv(childEnv); mode != "" {
		os.Exit(childModes[mode]())
	}
	os.Exit(m.Run())
}

const (
	push5 = "../../testdata/push5.csv"
	m1    = "../../testdata/m1.json"
)

type fixture struct {
	t     *testing.T
	st    *pulsustest.Server
	url   string
	dir   string
	spool string
	cfg   string
	clock *pulsustest.Clock
}

func newFixture(t *testing.T) *fixture {
	st := pulsustest.New()
	st.AddSource("acme", "gcp-main")
	hs := httptest.NewServer(st)
	t.Cleanup(hs.Close)
	f := &fixture{t: t, st: st, url: hs.URL, dir: t.TempDir(), clock: pulsustest.NewClock()}
	f.spool = filepath.Join(f.dir, "spool")
	f.cfg = f.config(2)
	return f
}

func (f *fixture) config(rows int) string {
	p := filepath.Join(f.dir, fmt.Sprintf("agent-%d.yaml", rows))
	body := fmt.Sprintf("pulsusdb: {url: %q, tenant: acme}\nspool_dir: %q\n", f.url, f.spool)
	if rows > 0 {
		body += fmt.Sprintf("max_rows_per_part: %d\n", rows)
	}
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		f.t.Fatal(err)
	}
	return p
}

func (f *fixture) args(extra ...string) []string {
	a := []string{"push", "--config", f.cfg, "--source", "gcp-main", "--manifest", m1, "--scope", "A,202611,2026-11-15", "--sequence", "1,1794758400000000,4200"}
	return append(a, extra...)
}

type result struct {
	code           int
	stdout, stderr string
	requests       []string
}

func (f *fixture) env(stdout, stderr io.Writer) env {
	e := defaultEnv()
	e.stdout, e.stderr, e.clock = stdout, stderr, f.clock
	return e
}

func (f *fixture) run(ctx context.Context, e env, args []string) result {
	f.t.Helper()
	before := len(f.st.Log())
	var out, errb bytes.Buffer
	if e.stdout == nil {
		e.stdout, e.stderr = &out, &errb
	}
	code := run(ctx, args, e)
	return result{code: code, stdout: out.String(), stderr: errb.String(), requests: f.st.Log()[before:]}
}

func (f *fixture) push(args ...string) result {
	return f.run(context.Background(), f.env(nil, nil), f.args(args...))
}

func (f *fixture) spoolEmpty(what string) {
	f.t.Helper()
	ents, err := os.ReadDir(f.spool)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		f.t.Fatal(err)
	}
	if len(ents) != 0 {
		f.t.Errorf("%s: spool_dir holds %v", what, ents)
	}
}

func TestExitCodes(t *testing.T) {
	f := newFixture(t)
	for _, c := range []struct {
		name  string
		knobs pulsustest.Knobs
		extra []string
		code  int
		out   string
	}{
		{"published", pulsustest.Knobs{}, nil, 0, "published"},
		{"unchanged", pulsustest.Knobs{}, nil, 0, "unchanged"},
		{"validated", pulsustest.Knobs{}, []string{"--validate-only"}, 0, "validated"},
		{"failed", pulsustest.Knobs{Failures: []pulsustest.Failure{{RowOrdinal: 1, Column: "BilledCost", Check: "non_null"}}}, nil, 1, "failed"},
		{"retryable", pulsustest.Knobs{Inject: []pulsustest.Inject{{Match: pulsustest.Match{Method: "POST"}, Status: 503}}}, nil, 2, "retryable"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f.st.SetKnobs(c.knobs)
			args := slices.Clone(c.extra)
			if c.name == "failed" || c.name == "retryable" {
				args = append(args, "--sequence", fmt.Sprintf("1,1794758400000000,%d", 4300+len(c.name)))
			}
			r := f.push(append(args, push5)...)
			if r.code != c.code || !strings.HasPrefix(r.stdout, `{"outcome":"`+c.out+`"`) {
				t.Errorf("exit %d stdout %s stderr %s", r.code, r.stdout, r.stderr)
			}
			f.spoolEmpty(c.name)
		})
	}
	f.st.SetKnobs(pulsustest.Knobs{})
	before := len(f.st.Log())
	r := f.push("--sequence", "1,x,4200", push5)
	if r.code != 3 || r.stdout != `{"outcome":"error"}`+"\n" || len(f.st.Log()) != before {
		t.Errorf("bad --sequence: exit %d stdout %s requests %v", r.code, r.stdout, f.st.Log()[before:])
	}
	f.spoolEmpty("bad --sequence")
}

// cells lists every cell of a CSV file of 4 characters or more.
func cells(t *testing.T, path string) []string {
	b, _ := os.ReadFile(path)
	recs, err := csv.NewReader(bytes.NewReader(b)).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, r := range recs[1:] {
		for _, c := range r {
			if len(c) >= 4 {
				out = append(out, c)
			}
		}
	}
	return out
}

func TestOutputAndLogs(t *testing.T) {
	f := newFixture(t)
	if _, err := os.Stat(f.spool); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("spool_dir exists beforehand")
	}
	r := f.push(push5)
	if r.code != 0 || r.stdout != `{"outcome":"published","import_id":"imp-1","state":"published"}`+"\n" {
		t.Errorf("exit %d stdout %q", r.code, r.stdout)
	}
	var msgs []string
	for _, l := range strings.Split(strings.TrimSpace(r.stderr), "\n") {
		var m struct{ Msg string }
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("stderr line %q: %v", l, err)
		}
		msgs = append(msgs, m.Msg)
	}
	if want := []string{"manifest", "import", "part", "part", "part", "commit", "state", "outcome"}; !slices.Equal(msgs, want) {
		t.Errorf("msgs %v, want %v", msgs, want)
	}
	for _, c := range cells(t, push5) {
		if strings.Contains(r.stderr, c) {
			t.Errorf("stderr holds the cell %q", c)
		}
	}
	f.spoolEmpty("after")
}

func TestFlags(t *testing.T) {
	f := newFixture(t)
	txt := filepath.Join(f.dir, "push5.txt")
	b, _ := os.ReadFile(push5)
	os.WriteFile(txt, b, 0o600)
	file := filepath.Join(f.dir, "spoolfile")
	os.WriteFile(file, nil, 0o600)
	cfgFile := f.cfg
	drop := func(args []string, flag string) []string {
		i := slices.Index(args, flag)
		return slices.Delete(slices.Clone(args), i, i+2)
	}
	cases := []struct {
		name string
		args []string
	}{
		{"no --manifest", append(drop(f.args(), "--manifest"), push5)},
		{"no --scope", append(drop(f.args(), "--scope"), push5)},
		{"no --sequence", append(drop(f.args(), "--sequence"), push5)},
		{"a file not .csv", f.args(txt)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := f.run(context.Background(), f.env(nil, nil), c.args)
			if r.code != 3 || r.stdout != `{"outcome":"error"}`+"\n" || len(r.requests) != 0 {
				t.Errorf("exit %d stdout %q requests %v", r.code, r.stdout, r.requests)
			}
		})
	}
	t.Run("a malformed destination", func(t *testing.T) {
		bad := filepath.Join(f.dir, "bad.yaml")
		os.WriteFile(bad, []byte("pulsusdb: {url: \"http://[::1\", tenant: acme}\n"), 0o600)
		args := f.args(push5)
		args[slices.Index(args, "--config")+1] = bad
		r := f.run(context.Background(), f.env(nil, nil), args)
		if r.code != 3 || r.stdout != `{"outcome":"error"}`+"\n" || len(r.requests) != 0 {
			t.Errorf("exit %d stdout %q requests %v", r.code, r.stdout, r.requests)
		}
	})
	t.Run("spool_dir a regular file", func(t *testing.T) {
		f.spool = file
		f.cfg = f.config(2)
		defer func() { f.cfg = cfgFile }()
		r := f.push(push5)
		if r.code != 3 || r.stdout != `{"outcome":"error"}`+"\n" || len(r.requests) != 0 {
			t.Errorf("exit %d stdout %q requests %v", r.code, r.stdout, r.requests)
		}
	})
}

// failFS fails one operation on part 2.
type failFS struct {
	parquet.FS
	op      string // create, sync or rename
	mu      sync.Mutex
	renamed []string
}

type failFile struct {
	parquet.File
	fail bool
}

func (f *failFile) Sync() error {
	if f.fail {
		return errors.New("sync refused")
	}
	return f.File.Sync()
}

func (f *failFS) Create(name string) (parquet.File, error) {
	part2 := filepath.Base(name) == "part-2.tmp"
	if part2 && f.op == "create" {
		return nil, errors.New("create refused")
	}
	file, err := f.FS.Create(name)
	if err != nil {
		return nil, err
	}
	return &failFile{File: file, fail: part2 && f.op == "sync"}, nil
}

func (f *failFS) Rename(o, n string) error {
	f.mu.Lock()
	f.renamed = append(f.renamed, filepath.Base(o))
	f.mu.Unlock()
	if filepath.Base(o) == "part-2.tmp" && f.op == "rename" {
		return errors.New("rename refused")
	}
	return f.FS.Rename(o, n)
}

func TestSpoolError(t *testing.T) {
	for _, op := range []string{"create", "sync", "rename"} {
		t.Run(op, func(t *testing.T) {
			f := newFixture(t)
			ffs := &failFS{FS: parquet.OS, op: op}
			e := f.env(nil, nil)
			e.fs = ffs
			r := f.run(context.Background(), e, f.args(push5))
			if r.code != 3 || r.stdout != `{"outcome":"error"}`+"\n" || len(r.requests) != 0 {
				t.Errorf("exit %d stdout %q requests %v", r.code, r.stdout, r.requests)
			}
			if op == "sync" && slices.Contains(ffs.renamed, "part-2.tmp") {
				t.Error("part 2 renamed after its sync failed")
			}
			f.spoolEmpty(op)
		})
	}
}

// countingReader cancels its context as it yields row at.
type countingReader struct {
	focusfile.Reader
	n      int
	at     int
	cancel context.CancelFunc
}

func (c *countingReader) Next() (focus.Row, error) {
	r, err := c.Reader.Next()
	if err == nil {
		c.n++
		if c.n == c.at {
			c.cancel()
		}
	}
	return r, err
}

func TestSpoolInterrupted(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var cr *countingReader
	e := f.env(nil, nil)
	e.open = func(p string) (focusfile.Reader, error) {
		r, err := focusfile.Open(p)
		if err != nil {
			return nil, err
		}
		cr = &countingReader{Reader: r, at: 3, cancel: cancel}
		return cr, nil
	}
	r := f.run(ctx, e, f.args(push5))
	if r.code != 2 || !strings.HasPrefix(r.stdout, `{"outcome":"retryable"`) || len(r.requests) != 0 {
		t.Errorf("exit %d stdout %q requests %v", r.code, r.stdout, r.requests)
	}
	if cr == nil || cr.n > 3 {
		t.Errorf("rows read: %v", cr)
	}
	f.spoolEmpty("interrupted")
}

func TestSameDeliveryTwice(t *testing.T) {
	f := newFixture(t)
	release := make(chan struct{})
	held := make(chan struct{})
	var once sync.Once
	f.st.SetKnobs(pulsustest.Knobs{
		Gate: []pulsustest.Gate{{Match: pulsustest.Match{Method: "PUT", Path: "/api/v1/cost/imports/imp-1/parts/1", Times: 1}, Release: release}},
		After: func(q pulsustest.Request) {
			if q.Path == "/api/v1/cost/imports/imp-1/parts/1" {
				once.Do(func() { close(held) })
			}
		},
	})
	var a result
	done := make(chan struct{})
	go func() {
		var out, errb bytes.Buffer
		a.code = run(context.Background(), f.args(push5), f.env(&out, &errb))
		a.stdout = out.String()
		close(done)
	}()
	select {
	case <-held:
	case <-done:
		t.Fatalf("A ended before its first part answer: exit %d %s", a.code, a.stdout)
	}
	b := f.push(push5)
	if b.code != 0 || b.stdout != `{"outcome":"published","import_id":"imp-1","state":"published"}`+"\n" {
		t.Errorf("B: exit %d stdout %s", b.code, b.stdout)
	}
	ents, _ := os.ReadDir(f.spool)
	if len(ents) != 1 {
		t.Fatalf("spool_dir while A waits: %v", ents)
	}
	for _, p := range []string{"part-2.parquet", "part-3.parquet"} {
		if _, err := os.Stat(filepath.Join(f.spool, ents[0].Name(), p)); err != nil {
			t.Errorf("A's directory: %v", err)
		}
	}
	close(release)
	<-done
	if a.code != 0 || a.stdout != `{"outcome":"published","import_id":"imp-1","state":"published"}`+"\n" {
		t.Errorf("A: exit %d stdout %s", a.code, a.stdout)
	}
	if n := f.st.Published("acme", "gcp-main"); n != 1 {
		t.Errorf("%d publications", n)
	}
	log := f.st.Log()
	if n := strings.Count(strings.Join(log, "\n"), "PUT /api/v1/cost/imports/imp-1/parts/2 200"); n != 2 {
		t.Errorf("part 2 sent %d times: %v", n, log)
	}
	f.spoolEmpty("after both")
}
