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
	"github.com/pulsusiq/costql-agent/internal/testfs"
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
	code := execute(ctx, args, e)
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
		{"failed", pulsustest.Knobs{Failures: []pulsustest.Failure{{RowOrdinal: 1, Column: "BilledCost", Check: "not_null"}}}, nil, 1, "failed"},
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
	b, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		t.Fatal(err)
	}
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

// TestSourceReadAt: the time goes into the create, to the second, and a validation registers no manifest.
func TestSourceReadAt(t *testing.T) {
	f := newFixture(t)
	var creates []string
	f.st.SetKnobs(pulsustest.Knobs{After: func(q pulsustest.Request) {
		if strings.HasSuffix(q.Path, "/imports") {
			creates = append(creates, string(q.Body))
		}
	}})
	f.push("--source-read-at", "2027-01-02T12:35:10.9+01:00", push5)
	f.push("--sequence", "1,1794758400000000,4300", push5)
	if len(creates) != 2 || !strings.Contains(creates[0], `"source_read_at":"2027-01-02T11:35:10Z"`) || strings.Contains(creates[1], "source_read_at") {
		t.Errorf("creates %v", creates)
	}
	if r := f.push("--validate-only", push5); r.code != 0 || strings.Contains(strings.Join(r.requests, "\n"), "/manifests/") {
		t.Errorf("exit %d, requests %v", r.code, r.requests)
	}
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

// wantLocalError is Table A's local row: exit 3, stdout {"outcome":"error"}, no request, and the input event then outcome on stderr.
func wantLocalError(t *testing.T, r result) {
	t.Helper()
	if r.code != 3 || r.stdout != `{"outcome":"error"}`+"\n" || len(r.requests) != 0 {
		t.Errorf("exit %d stdout %q requests %v", r.code, r.stdout, r.requests)
	}
	var msgs []string
	for _, l := range strings.Split(strings.TrimSpace(r.stderr), "\n") {
		var m struct{ Msg string }
		if json.Unmarshal([]byte(l), &m) == nil && m.Msg != "" {
			msgs = append(msgs, m.Msg)
		}
	}
	if len(msgs) < 2 || msgs[len(msgs)-2] != "input" || msgs[len(msgs)-1] != "outcome" {
		t.Errorf("events %v, want ... input, outcome", msgs)
	}
}

// TestFlags pins Table A's rows before the first request: flags, the configuration, the password file, the manifest and the input file.
func TestFlags(t *testing.T) {
	f := newFixture(t)
	file := func(name, body string) string { return testfs.Write(t, f.dir, name, []byte(body)) }
	dir := func(name string) string {
		p := filepath.Join(f.dir, filepath.Base(name))
		if err := os.MkdirAll(p, 0o700); err != nil {
			t.Fatal(err)
		}
		return p
	}
	b, _ := os.ReadFile(push5)
	txt := file("push5.txt", string(b))
	set := func(args []string, flag, v string) []string {
		a := slices.Clone(args)
		a[slices.Index(a, flag)+1] = v
		return a
	}
	drop := func(args []string, flag string) []string {
		i := slices.Index(args, flag)
		return slices.Delete(slices.Clone(args), i, i+2)
	}
	cfg := func(body string) string {
		return file(fmt.Sprintf("cfg-%d.yaml", len(body)), body)
	}
	good := fmt.Sprintf("pulsusdb: {url: %q, tenant: acme}\nspool_dir: %q\n", f.url, f.spool)
	base := f.args()
	cases := []struct {
		name string
		args []string
	}{
		{"an unknown flag", append(append(slices.Clone(base), "--bogus"), push5)},
		{"no --config", append(drop(base, "--config"), push5)},
		{"no --source", append(drop(base, "--source"), push5)},
		{"no --manifest", append(drop(base, "--manifest"), push5)},
		{"no --scope", append(drop(base, "--scope"), push5)},
		{"no --sequence", append(drop(base, "--sequence"), push5)},
		{"no file", base},
		{"two files", append(slices.Clone(base), push5, push5)},
		{"--sequence not integers", append(set(base, "--sequence", "1,x,4200"), push5)},
		{"a negative --sequence element", append(set(base, "--sequence", "1,-1,4200"), push5)},
		{"no subcommand", []string{}},
		{"another subcommand", []string{"pull"}},
		{"--source-read-at not a time", append(append(slices.Clone(base), "--source-read-at", "yesterday"), push5)},
		{"the configuration absent", append(set(base, "--config", filepath.Join(f.dir, "absent.yaml")), push5)},
		{"the configuration unreadable after open", append(set(base, "--config", dir("cfgdir")), push5)},
		{"the configuration not YAML", append(set(base, "--config", cfg("pulsusdb: [")), push5)},
		{"the configuration with an unknown key", append(set(base, "--config", cfg(good+"bogus: 1\n")), push5)},
		{"a malformed destination", append(set(base, "--config", cfg("pulsusdb: {url: \"http://[::1\", tenant: acme}\n")), push5)},
		{"a destination of only a port", append(set(base, "--config", cfg("pulsusdb: {url: \"http://:9000\", tenant: acme}\n")), push5)},
		{"the password file unreadable after open", append(set(base, "--config", cfg(strings.Replace(good, "tenant: acme}", "tenant: acme, password_file: "+dir("pwdir")+"}", 1))), push5)},
		{"the manifest absent", append(set(base, "--manifest", filepath.Join(f.dir, "absent.json")), push5)},
		{"the manifest unreadable after open", append(set(base, "--manifest", dir("mdir")), push5)},
		{"the manifest not JSON", append(set(base, "--manifest", file("bad.json", "{")), push5)},
		{"the manifest without a mapping_version", append(set(base, "--manifest", file("nov.json", "{}")), push5)},
		{"a file not .csv", append(slices.Clone(base), txt)},
		{"the file absent", append(slices.Clone(base), filepath.Join(f.dir, "absent.csv"))},
		{"the file unreadable after open", append(slices.Clone(base), dir("x.csv"))},
		{"a header error", append(slices.Clone(base), file("hdr.csv", "BilledCost,Foo\n1,2\n"))},
		{"a value error", append(slices.Clone(base), file("val.csv", "BilledCost\n1.0000000000001\n"))},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			wantLocalError(t, f.run(context.Background(), f.env(nil, nil), c.args))
		})
	}
	t.Run("the password file absent, plainly", func(t *testing.T) {
		args := append(set(base, "--config", cfg(strings.Replace(good, "tenant: acme}", "tenant: acme, password_file: "+filepath.Join(f.dir, "nopw")+"}", 1))), push5)
		wantLocalError(t, f.run(context.Background(), f.env(nil, nil), args))
	})
	t.Run("a read error in the middle of the file", func(t *testing.T) {
		e := f.env(nil, nil)
		e.open = func(string) (focusfile.Reader, error) {
			return focusfile.NewCSV(io.NopCloser(&failingReader{r: strings.NewReader(string(b)), after: 400}))
		}
		wantLocalError(t, f.run(context.Background(), e, f.args(push5)))
	})
}

// failingReader fails once after bytes.
type failingReader struct {
	r     io.Reader
	after int
}

func (f *failingReader) Read(p []byte) (int, error) {
	if f.after <= 0 {
		return 0, errors.New("read refused")
	}
	if len(p) > f.after {
		p = p[:f.after]
	}
	n, err := f.r.Read(p)
	f.after -= n
	return n, err
}

// failFS fails one operation on part 2's file or its descriptor, or on the spool directory.
type failFS struct {
	parquet.FS
	op      string // mkdirall, mkdirtemp, create, write, sync, close, rename, descriptor create, descriptor write, descriptor close
	mu      sync.Mutex
	renamed []string
}

type failFile struct {
	parquet.File
	op string
}

func (f *failFile) Write(p []byte) (int, error) {
	if f.op == "write" || f.op == "descriptor write" {
		return 0, errors.New("write refused")
	}
	return f.File.Write(p)
}

func (f *failFile) Sync() error {
	if f.op == "sync" {
		return errors.New("sync refused")
	}
	return f.File.Sync()
}

func (f *failFile) Close() error {
	err := f.File.Close()
	if f.op == "close" || f.op == "descriptor close" {
		return errors.New("close refused")
	}
	return err
}

func (f *failFS) MkdirAll(p string, m os.FileMode) error {
	if f.op == "mkdirall" {
		return errors.New("mkdir refused")
	}
	return f.FS.MkdirAll(p, m)
}

func (f *failFS) RemoveAll(p string) error {
	if f.op == "removeall" {
		return errors.New("removeall refused")
	}
	return f.FS.RemoveAll(p)
}

func (f *failFS) MkdirTemp(d, p string) (string, error) {
	if f.op == "mkdirtemp" {
		return "", errors.New("mkdirtemp refused")
	}
	return f.FS.MkdirTemp(d, p)
}

func (f *failFS) Create(name string) (parquet.File, error) {
	base := filepath.Base(name)
	op := ""
	switch {
	case base == "part-2.tmp" && f.op == "create", base == "part-2.sha256" && f.op == "descriptor create":
		return nil, errors.New("create refused")
	case base == "part-2.tmp" && (f.op == "write" || f.op == "sync" || f.op == "close"):
		op = f.op
	case base == "part-2.sha256" && (f.op == "descriptor write" || f.op == "descriptor close"):
		op = f.op
	}
	file, err := f.FS.Create(name)
	if err != nil {
		return nil, err
	}
	return &failFile{File: file, op: op}, nil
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

// TestSpoolError pins Table A's spool rows: every file operation of the spool, each exit 3 with the input event.
func TestSpoolError(t *testing.T) {
	for _, op := range []string{"mkdirall", "mkdirtemp", "create", "write", "sync", "close", "rename", "descriptor create", "descriptor write", "descriptor close"} {
		t.Run(op, func(t *testing.T) {
			f := newFixture(t)
			ffs := &failFS{FS: parquet.OS, op: op}
			e := f.env(nil, nil)
			e.fs = ffs
			wantLocalError(t, f.run(context.Background(), e, f.args(push5)))
			if op == "sync" && slices.Contains(ffs.renamed, "part-2.tmp") {
				t.Error("part 2 renamed after its sync failed")
			}
			f.spoolEmpty(op)
		})
	}
	t.Run("removeall: the outcome stands", func(t *testing.T) {
		f := newFixture(t)
		e := f.env(nil, nil)
		e.fs = &failFS{FS: parquet.OS, op: "removeall"}
		if r := f.run(context.Background(), e, f.args(push5)); r.code != 0 || !strings.HasPrefix(r.stdout, `{"outcome":"published"`) {
			t.Errorf("exit %d stdout %s", r.code, r.stdout)
		}
	})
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
		a.code = execute(context.Background(), f.args(push5), f.env(&out, &errb))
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
