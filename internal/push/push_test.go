package push

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pulsusiq/costql-agent/internal/clock"
	"github.com/pulsusiq/costql-agent/internal/closing/closetest"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/focusfile"
	"github.com/pulsusiq/costql-agent/internal/manifest"
	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/pulsustest"
	"github.com/pulsusiq/costql-agent/internal/testfs"
)

const (
	tenant  = "acme"
	src     = "gcp-main"
	push5   = "../../testdata/push5.csv"
	idD02   = "3eebbf68f4876d22ef9499b16d159ab54851af0b7d8ba0a70dffd5fa1dcc1687"
	idD01   = "f493d2ef2bde3c66161da74ca3f401c55c69fe23f5da4a769de9fe41ca2354f2"
	hash5   = "d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e"
	totals5 = `{"USD":{"billed":"11.691500000000","effective":"18.891500000000"}}`
)

var (
	scope  = []string{"A", "202611", "2026-11-15"}
	seqD01 = []uint64{1, 1794736800000000, 4000}
	seqD02 = []uint64{1, 1794758400000000, 4200}
)

// Paths of the log.
const (
	creates = "/api/v1/cost/sources/gcp-main/imports"
)

func man(v uint64) string          { return fmt.Sprintf("/api/v1/cost/sources/gcp-main/manifests/%d", v) }
func part(id string, n int) string { return "/api/v1/cost/imports/" + id + fmt.Sprintf("/parts/%d", n) }
func commit(id string) string      { return "/api/v1/cost/imports/" + id + "/commit" }
func get(id string) string         { return "/api/v1/cost/imports/" + id }
func replay(id string) string      { return "/api/v1/cost/imports/" + id + "/replay" }
func L(method, path string, status int) string {
	return fmt.Sprintf("%s %s %d", method, path, status)
}

// published is the log of a first push of 3 parts as import id.
func published(id string, manifestStatus int) []string {
	return []string{L("PUT", man(1), manifestStatus), L("POST", creates, 201),
		L("PUT", part(id, 1), 200), L("PUT", part(id, 2), 200), L("PUT", part(id, 3), 200),
		L("POST", commit(id), 202), L("GET", get(id), 200)}
}

type env struct {
	t     *testing.T
	st    *pulsustest.Server
	hs    *httptest.Server
	clock *pulsustest.Clock
	logs  *syncBuffer
	m1    manifest.Manifest
	mark  int
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func newEnv(t *testing.T) *env {
	st := pulsustest.New()
	st.AddSource(tenant, src)
	hs := httptest.NewServer(st)
	t.Cleanup(hs.Close)
	m1, err := manifest.Load("../../testdata/m1.json")
	if err != nil {
		t.Fatal(err)
	}
	return &env{t: t, st: st, hs: hs, clock: pulsustest.NewClock(), logs: &syncBuffer{}, m1: m1}
}

func (e *env) client(mod ...func(*Config)) *Client {
	cfg := Config{URL: e.hs.URL, Tenant: tenant, Clock: e.clock, Log: slog.New(slog.NewJSONHandler(e.logs, nil))}
	for _, f := range mod {
		f(&cfg)
	}
	return NewClient(cfg)
}

func manifestOf(t *testing.T, body string) manifest.Manifest {
	t.Helper()
	p := filepath.Join(t.TempDir(), "m.json")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := manifest.Load(p)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func m2(t *testing.T) manifest.Manifest {
	return manifestOf(t, `{"mapping_version":2,"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":["mapping_version","export_time_us","row_count"]}`)
}

// spool writes a file's parts at r rows a part.
func spool(t *testing.T, fs parquet.FS, path string, r uint64) (*parquet.Spooled, *focus.Summary) {
	t.Helper()
	rd, err := focusfile.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer closetest.Close(t, rd)
	sum := focus.NewSummary(rd.Columns())
	sp, err := parquet.Spool(context.Background(), fs, t.TempDir(), rd.Columns(), r, rd.Next, sum)
	if err != nil {
		t.Fatal(err)
	}
	return sp, sum
}

func (e *env) delivery(path string, r uint64, seq []uint64, m manifest.Manifest) *Delivery {
	sp, sum := spool(e.t, parquet.OS, path, r)
	return &Delivery{Source: src, Dataset: focus.CostAndUsage, Scope: scope, Sequence: seq, Manifest: m,
		RowCount: sum.Rows(), ContentHash: sum.ContentHash(), Totals: sum.Totals(), Parts: sp,
		Respool: func(_ context.Context, n uint64) (*parquet.Spooled, string, error) {
			sp, sum := spool(e.t, parquet.OS, path, n)
			return sp, sum.ContentHash(), nil
		}}
}

// send is a push as the push command does it: the manifest first, but not for a validation.
func send(ctx context.Context, c *Client, d *Delivery) Outcome {
	if !d.ValidateOnly {
		if o, ok := c.Register(ctx, d.Source, d.Manifest); !ok {
			return o
		}
	}
	return c.Send(ctx, d)
}

// run pushes d and returns its outcome and the log of its requests alone.
func (e *env) run(c *Client, d *Delivery) (Outcome, []string) {
	return e.runCtx(context.Background(), c, d)
}

func (e *env) runCtx(ctx context.Context, c *Client, d *Delivery) (Outcome, []string) {
	o := send(ctx, c, d)
	log := e.st.Log()
	got := log[e.mark:]
	e.mark = len(log)
	return o, got
}

func (e *env) skip() { e.mark = len(e.st.Log()) }

func (e *env) raw(method, path string, body []byte, hdr ...string) (int, []byte) {
	e.t.Helper()
	st, b, err := pulsustest.Do(e.t.Context(), e.hs.URL, tenant, method, path, body, hdr...)
	if err != nil {
		e.t.Fatal(err)
	}
	return st, b
}

func totalsJSON(d *Delivery) string {
	b, _ := json.Marshal(wireTotals(d.Totals))
	return string(b)
}

func wireTotals(t map[string]focus.Totals) map[string]Totals {
	out := map[string]Totals{}
	for k, v := range t {
		out[k] = Totals{Billed: v.Billed.String(), Effective: v.Effective.String()}
	}
	return out
}

// rawUpload creates an import of d's rows under id, sends every part and, if asked, commits; it returns the import ID.
func (e *env) rawUpload(d *Delivery, id string, mv uint64, seq []uint64, doCommit bool) string {
	e.t.Helper()
	seqJSON, _ := json.Marshal(seq)
	body := fmt.Sprintf(`{"delivery_id":%q,"dataset":"CostAndUsage","scope":["A","202611","2026-11-15"],"correction_style":"replacement","sequence":%s,"mapping_version":%d,"focus_version":"1.5","format":"parquet","rows_per_part":%d,"part_count":%d,"row_count":%d,"content_hash":%q,"control_totals":%s}`,
		id, seqJSON, mv, d.Parts.RowsPerPart, d.Parts.Count, d.RowCount, d.ContentHash, totalsJSON(d))
	st, b := e.raw("POST", creates, []byte(body))
	var im struct {
		ID string `json:"import_id"`
	}
	if err := json.Unmarshal(b, &im); err != nil && st == 201 {
		e.t.Fatalf("create: %v (%s)", err, b)
	}
	if st != 201 {
		return im.ID
	}
	for n := 1; n <= d.Parts.Count; n++ {
		p, _ := d.Parts.Part(n)
		b, _ := os.ReadFile(p.Path)
		e.raw("PUT", part(im.ID, n), b, "X-Pulsus-Part-SHA256", p.SHA256)
	}
	if doCommit {
		e.raw("POST", commit(im.ID), nil)
	}
	return im.ID
}

func (e *env) registerRaw(m manifest.Manifest) {
	e.t.Helper()
	if st, b := e.raw("PUT", man(m.MappingVersion), m.Bytes); st != 201 && st != 200 {
		e.t.Fatalf("manifest %d: %d %s", m.MappingVersion, st, b)
	}
}

func eq(t *testing.T, what string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s:\n got %s\nwant %s", what, strings.Join(got, "\n     "), strings.Join(want, "\n     "))
	}
}

func wantOutcome(t *testing.T, o Outcome, kind Kind, code int) {
	t.Helper()
	if o.Kind != kind || o.ExitCode() != code {
		t.Errorf("outcome %+v (exit %d), want %s exit %d", o, o.ExitCode(), kind, code)
	}
}

func count(log []string, prefix string) int {
	n := 0
	for _, l := range log {
		if strings.HasPrefix(l, prefix) {
			n++
		}
	}
	return n
}

// D01.
func TestPublishFirst(t *testing.T) {
	e := newEnv(t)
	e.st.AuthUser, e.st.AuthPass = "agent", "s3cret"
	var reqs []pulsustest.Request
	e.st.SetKnobs(pulsustest.Knobs{After: func(r pulsustest.Request) { reqs = append(reqs, r) }})
	d := e.delivery(push5, 2, seqD01, e.m1)
	o, log := e.run(e.client(func(c *Config) { c.Username, c.Password = "agent", "s3cret" }), d)
	wantOutcome(t, o, Published, 0)
	if o.ImportID != "imp-1" || o.State != "published" || string(o.Line()) != `{"outcome":"published","import_id":"imp-1","state":"published"}`+"\n" {
		t.Errorf("outcome %+v line %s", o, o.Line())
	}
	eq(t, "requests", log, published("imp-1", 201))
	if len(reqs) != 7 {
		t.Fatalf("%d requests", len(reqs))
	}
	for _, r := range reqs {
		if v := r.Header.Values("X-Scope-OrgID"); len(v) != 1 || v[0] != tenant {
			t.Errorf("%s %s: X-Scope-OrgID %v", r.Method, r.Path, v)
		}
		if r.Header.Get("Authorization") != "Basic YWdlbnQ6czNjcmV0" {
			t.Errorf("%s %s: Authorization %q", r.Method, r.Path, r.Header.Get("Authorization"))
		}
	}
	if string(reqs[0].Body) != string(e.m1.Bytes) {
		t.Errorf("manifest body %s", reqs[0].Body)
	}
	want := `{"delivery_id":"` + idD01 + `","dataset":"CostAndUsage","scope":["A","202611","2026-11-15"],"correction_style":"replacement","sequence":[1,1794736800000000,4000],"mapping_version":1,"focus_version":"1.5","format":"parquet","rows_per_part":2,"part_count":3,"row_count":5,"content_hash":"` + hash5 + `","control_totals":` + totals5 + `}`
	if string(reqs[1].Body) != want {
		t.Errorf("create body\n got %s\nwant %s", reqs[1].Body, want)
	}
	for n := 1; n <= 3; n++ {
		r := reqs[1+n]
		p, _ := d.Parts.Part(n)
		if r.ContentLength != p.Size || int64(len(r.Body)) != p.Size || r.Header.Get("Content-Type") != "application/vnd.apache.parquet" || r.Header.Get("X-Pulsus-Part-SHA256") != p.SHA256 {
			t.Errorf("part %d: length %d, body %d, size %d, type %q, sha %q", n, r.ContentLength, len(r.Body), p.Size, r.Header.Get("Content-Type"), r.Header.Get("X-Pulsus-Part-SHA256"))
		}
	}
	if e.st.Published(tenant, src) != 1 {
		t.Errorf("%d publications", e.st.Published(tenant, src))
	}
}

// D02.
func TestHigherSequenceSupersedes(t *testing.T) {
	e := newEnv(t)
	c := e.client()
	wantOutcome(t, first(e.run(c, e.delivery(push5, 2, seqD01, e.m1))), Published, 0)
	o, log := e.run(c, e.delivery(push5, 2, seqD02, e.m1))
	wantOutcome(t, o, Published, 0)
	eq(t, "second push", log, published("imp-2", 200))
	if im, _ := e.st.Import("imp-1"); im.State != "superseded" {
		t.Errorf("first import %s", im.State)
	}
	if a := e.st.Active(tenant, src, "CostAndUsage", scope); a.ImportID != "imp-2" || !slices.Equal(a.Sequence, seqD02) {
		t.Errorf("active %+v", a)
	}
}

func first(o Outcome, _ []string) Outcome { return o }

// D03.
func TestResendAfterPublish(t *testing.T) {
	e := newEnv(t)
	c := e.client()
	wantOutcome(t, first(e.run(c, e.delivery(push5, 2, seqD02, e.m1))), Published, 0)
	o, log := e.run(c, e.delivery(push5, 2, seqD02, e.m1))
	wantOutcome(t, o, Unchanged, 0)
	eq(t, "resend", log, []string{L("PUT", man(1), 200), L("POST", creates, 200)})
	if o.ImportID != "imp-1" || e.st.Published(tenant, src) != 1 {
		t.Errorf("outcome %+v, %d publications", o, e.st.Published(tenant, src))
	}
}

// D05.
func TestNewMappingVersion(t *testing.T) {
	e := newEnv(t)
	c := e.client()
	wantOutcome(t, first(e.run(c, e.delivery(push5, 2, seqD02, e.m1))), Published, 0)
	seq2 := []uint64{2, 1794758400000000, 4200}
	o, log := e.run(c, e.delivery(push5, 2, seq2, m2(t)))
	wantOutcome(t, o, Published, 0)
	if len(log) != 7 || log[0] != L("PUT", man(2), 201) {
		t.Errorf("log %v", log)
	}
	if a := e.st.Active(tenant, src, "CostAndUsage", scope); !slices.Equal(a.Sequence, seq2) {
		t.Errorf("active %+v", a)
	}
}

// D06.
func TestOldManifestRefused(t *testing.T) {
	e := newEnv(t)
	c := e.client()
	seq2 := []uint64{2, 1794758400000000, 4200}
	wantOutcome(t, first(e.run(c, e.delivery(push5, 2, seq2, m2(t)))), Published, 0)
	o, log := e.run(c, e.delivery(push5, 2, seqD02, e.m1))
	wantOutcome(t, o, Refused, 1)
	eq(t, "old agent", log, []string{L("PUT", man(1), 409)})
	if o.Reason != "http_409" || o.Names != "VERSION_CONFLICT" {
		t.Errorf("reason %q names %q", o.Reason, o.Names)
	}
	if a := e.st.Active(tenant, src, "CostAndUsage", scope); !slices.Equal(a.Sequence, seq2) || a.ImportID != "imp-1" {
		t.Errorf("active %+v", a)
	}
}

// D08 and §4.7.
func TestInterruption(t *testing.T) {
	rows := []struct {
		name     string
		cancelAt int // request ordinal of the interrupted run whose answer is lost; 0 before the run
		hold     string
		between  string // the interrupted import's state between runs; "" none
		held     []int
		second   []string
		kind     Kind
	}{
		{"before the first request", 0, "", "", nil, published("imp-2", 200), Published},
		{"after the manifest's answer", 1, "", "", nil, published("imp-2", 200), Published},
		{"after the create's answer", 2, "", "receiving", []int{}, []string{L("PUT", man(1), 200), L("POST", creates, 200),
			L("PUT", part("imp-2", 1), 200), L("PUT", part("imp-2", 2), 200), L("PUT", part("imp-2", 3), 200),
			L("POST", commit("imp-2"), 202), L("GET", get("imp-2"), 200)}, Published},
		{"after part k of n", 3, "", "receiving", []int{1}, []string{L("PUT", man(1), 200), L("POST", creates, 200),
			L("PUT", part("imp-2", 2), 200), L("PUT", part("imp-2", 3), 200),
			L("POST", commit("imp-2"), 202), L("GET", get("imp-2"), 200)}, Published},
		{"after the commit, import at validated", 6, "validated", "validated", []int{1, 2, 3}, []string{L("PUT", man(1), 200), L("POST", creates, 200),
			L("GET", get("imp-2"), 200)}, Unchanged},
		{"after publication", 7, "", "published", []int{1, 2, 3}, []string{L("PUT", man(1), 200), L("POST", creates, 200)}, Unchanged},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			e := newEnv(t)
			c := e.client()
			wantOutcome(t, first(e.run(c, e.delivery(push5, 2, seqD01, e.m1))), Published, 0)
			ctx, cancel := context.WithCancel(context.Background())
			base := len(e.st.Log())
			e.st.SetKnobs(pulsustest.Knobs{HoldAt: r.hold, Drop: []int{base + r.cancelAt}, After: func(q pulsustest.Request) {
				if q.N-base == r.cancelAt {
					cancel()
				}
			}})
			if r.cancelAt == 0 {
				cancel()
			}
			o, log := e.runCtx(ctx, c, e.delivery(push5, 2, seqD02, e.m1))
			wantOutcome(t, o, Retryable, 2)
			if len(log) != r.cancelAt {
				t.Errorf("first run: %v", log)
			}
			im, ok := e.st.Import("imp-2")
			if r.between == "" && ok || r.between != "" && (im.State != r.between || !slices.Equal(im.PartsHeld, r.held)) {
				t.Errorf("between runs: %+v", im)
			}
			if a := e.st.Active(tenant, src, "CostAndUsage", scope); r.between != "published" && a.ImportID != "imp-1" {
				t.Errorf("between runs, active %+v", a)
			}
			e.st.SetKnobs(pulsustest.Knobs{})
			o, log = e.run(c, e.delivery(push5, 2, seqD02, e.m1))
			wantOutcome(t, o, r.kind, 0)
			eq(t, "second run", log, r.second)
			if o.ImportID != "imp-2" || e.st.Published(tenant, src) != 2 {
				t.Errorf("outcome %+v, %d publications", o, e.st.Published(tenant, src))
			}
			if a := e.st.Active(tenant, src, "CostAndUsage", scope); a.ImportID != "imp-2" {
				t.Errorf("active %+v", a)
			}
		})
	}
}

// D10 and B12.
func TestStaleVersionAtPublication(t *testing.T) {
	e := newEnv(t)
	c := e.client()
	d := e.delivery(push5, 2, seqD02, e.m1)
	other := e.delivery("../../testdata/im.csv", 1000, nil, e.m1)
	seq2 := []uint64{2, 1794736800000000, 4000}
	e.st.SetKnobs(pulsustest.Knobs{After: func(q pulsustest.Request) {
		if q.Method == "PUT" && q.Path == part("imp-1", 1) {
			e.registerRaw(m2(t))
			e.rawUpload(other, "raw-v2", 2, seq2, true)
		}
	}})
	o, log := e.run(c, d)
	wantOutcome(t, o, Refused, 1) // a newer agent has the source
	eq(t, "run", log, []string{L("PUT", man(1), 201), L("POST", creates, 201), L("PUT", part("imp-1", 1), 200),
		L("PUT", man(2), 201), L("POST", creates, 201), L("PUT", part("imp-2", 1), 200), L("POST", commit("imp-2"), 202),
		L("PUT", part("imp-1", 2), 200), L("PUT", part("imp-1", 3), 200), L("POST", commit("imp-1"), 202), L("GET", get("imp-1"), 200)})
	if o.Reason != "stale_sequence" || o.State != "quarantined" || !slices.Equal(o.ActiveSequence, seq2) {
		t.Errorf("outcome %+v", o)
	}
	a := e.st.Active(tenant, src, "CostAndUsage", scope)
	if a.ImportID != "imp-2" || a.ControlTotals["USD"].Billed != "208.548648000000" || len(a.ControlTotals) != 1 {
		t.Errorf("active %+v", a)
	}
	e.st.SetKnobs(pulsustest.Knobs{})
	o, log = e.run(c, e.delivery(push5, 2, seqD02, e.m1))
	wantOutcome(t, o, Refused, 1)
	eq(t, "a new run of the version 1 agent", log, []string{L("PUT", man(1), 409)})
}

// DL19, the agent's half.
func TestQuarantineAtCreate(t *testing.T) {
	e := newEnv(t)
	c := e.client()
	m := manifestOf(t, `{"mapping_version":1,"sequence_elements":["revision"]}`)
	wantOutcome(t, first(e.run(c, e.delivery(push5, 2, []uint64{3}, m))), Published, 0)
	o, log := e.run(c, e.delivery(push5, 2, []uint64{2}, m))
	wantOutcome(t, o, Older, 1)
	eq(t, "stale", log, []string{L("PUT", man(1), 200), L("POST", creates, 409)})
	line := string(o.Line())
	if o.Reason != "stale_sequence" || !slices.Equal(o.ActiveSequence, []uint64{3}) || !strings.Contains(line, `"reason":"stale_sequence"`) || !strings.Contains(line, `"active_sequence":[3]`) {
		t.Errorf("outcome %+v line %s", o, line)
	}
	o, log = e.run(c, e.delivery("../../testdata/im.csv", 2, []uint64{3}, m))
	wantOutcome(t, o, Failed, 1)
	eq(t, "other rows", log, []string{L("PUT", man(1), 200), L("POST", creates, 409)})
	if o.Reason != "sequence_conflict" || !strings.Contains(string(o.Line()), `"reason":"sequence_conflict"`) {
		t.Errorf("outcome %+v", o)
	}
	if a := e.st.Active(tenant, src, "CostAndUsage", scope); a.ImportID != "imp-1" || a.ControlTotals["USD"].Billed != "11.691500000000" {
		t.Errorf("active %+v", a)
	}
}

// DL20, the agent's half.
func TestAuthAndTenant(t *testing.T) {
	st := pulsustest.New()
	st.AuthUser, st.AuthPass = "agent", "pw"
	st.AddSource("B", src)
	hs := httptest.NewServer(st)
	defer hs.Close()
	e := &env{t: t, st: st, hs: hs, clock: pulsustest.NewClock(), logs: &syncBuffer{}}
	e.m1, _ = manifest.Load("../../testdata/m1.json")
	var reqs []pulsustest.Request
	st.SetKnobs(pulsustest.Knobs{After: func(r pulsustest.Request) { reqs = append(reqs, r) }})
	as := func(tn, pw string) *Client {
		return e.client(func(c *Config) { c.Tenant, c.Username, c.Password = tn, "agent", pw })
	}
	o, _ := e.run(as("B", "pw"), e.delivery(push5, 2, seqD02, e.m1))
	wantOutcome(t, o, Published, 0)
	for _, r := range reqs {
		if r.Header.Get("X-Scope-OrgID") != "B" || r.Header.Get("Authorization") != "Basic YWdlbnQ6cHc=" {
			t.Errorf("%s %s: %v", r.Method, r.Path, r.Header)
		}
	}
	o, log := e.run(as("A", "pw"), e.delivery(push5, 2, seqD02, e.m1))
	wantOutcome(t, o, Refused, 1)
	eq(t, "as A", log, []string{L("PUT", man(1), 404)})
	o, log = e.run(as("B", "wrong"), e.delivery(push5, 2, seqD02, e.m1))
	wantOutcome(t, o, Refused, 1)
	eq(t, "a wrong password", log, []string{L("PUT", man(1), 401)})
	if o.Reason != "login" || o.Names != "" {
		t.Errorf("reason %q names %q", o.Reason, o.Names)
	}
}

// DL22, the agent's half.
func TestValidateOnly(t *testing.T) {
	e := newEnv(t)
	c := e.client()
	var bodies [][]byte
	e.st.SetKnobs(pulsustest.Knobs{After: func(r pulsustest.Request) {
		if r.Path == creates {
			bodies = append(bodies, r.Body)
		}
	}})
	d := e.delivery(push5, 2, seqD02, e.m1)
	d.ValidateOnly = true
	o, log := e.run(c, d)
	wantOutcome(t, o, Validated, 0)
	eq(t, "validation", log, []string{L("POST", creates, 201), L("PUT", part("imp-1", 1), 200), L("PUT", part("imp-1", 2), 200),
		L("PUT", part("imp-1", 3), 200), L("POST", commit("imp-1"), 202), L("GET", get("imp-1"), 200)})
	if got := string(o.Line()); got != `{"outcome":"validated","import_id":"imp-1","state":"validated","control_totals":`+totals5+"}\n" {
		t.Errorf("line %s", got)
	}
	var cr struct {
		DeliveryID   string          `json:"delivery_id"`
		ValidateOnly bool            `json:"validate_only"`
		Manifest     json.RawMessage `json:"manifest"`
	}
	if err := json.Unmarshal(bodies[0], &cr); err != nil || !cr.ValidateOnly || string(cr.Manifest) != string(e.m1.Bytes) ||
		cr.DeliveryID != ValidationID(src, focus.CostAndUsage, scope, seqD02, e.m1.SHA256, hash5) {
		t.Errorf("create %s", bodies[0])
	}
	o, log = e.run(c, d)
	wantOutcome(t, o, Validated, 0)
	eq(t, "resend", log, []string{L("POST", creates, 200)})
	edited := manifestOf(t, `{"mapping_version":1,"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":["mapping_version","export_time_us","row_count"],"connector":"edited"}`)
	d2 := e.delivery(push5, 2, seqD02, edited)
	d2.ValidateOnly = true
	o, log = e.run(c, d2)
	wantOutcome(t, o, Validated, 0)
	if len(log) == 0 || log[0] != L("POST", creates, 201) || o.ImportID != "imp-2" {
		t.Errorf("edited manifest: %v %+v", log, o)
	}
	empty := e.delivery(headerOnly(t), 2, seqD02, e.m1)
	empty.ValidateOnly = true
	for _, want := range []string{"201", "200"} {
		o, log = e.run(c, empty)
		if got := string(o.Line()); got != `{"outcome":"validated","import_id":"imp-3","state":"validated","control_totals":{}}`+"\n" || len(log) == 0 || !strings.HasSuffix(log[0], want) {
			t.Errorf("an empty validation, create %s: %s %v", want, got, log)
		}
	}
	t.Run("PulsusDB's answer without control_totals", func(t *testing.T) {
		e := newEnv(t)
		e.st.SetKnobs(pulsustest.Knobs{Inject: []pulsustest.Inject{{Match: pulsustest.Match{Method: "POST", Path: creates}, Status: 200,
			Body: []byte(`{"import_id":"imp-9","state":"validated","rows_per_part":2,"parts_held":[]}`)}}})
		d := e.delivery(push5, 2, seqD02, e.m1)
		d.ValidateOnly = true
		o, _ := e.run(e.client(), d)
		if got := string(o.Line()); got != `{"outcome":"validated","import_id":"imp-9","state":"validated","control_totals":{}}`+"\n" {
			t.Errorf("line %s", got)
		}
	})
	if e.st.Published(tenant, src) != 0 {
		t.Error("a validation published")
	}
	if st, _ := e.raw("PUT", man(1), e.m1.Bytes); st != 201 {
		t.Errorf("a validation registered its manifest: %d", st)
	}
}

// TestAnswers has each row of the tables of answers (design §5.4): the requests in order, and the outcome.
func TestAnswers(t *testing.T) {
	type setup func(e *env, d *Delivery)
	type row struct {
		name   string
		before setup // what PulsusDB has
		knobs  func(e *env) pulsustest.Knobs
		check  bool   // --validate-only
		empty  bool   // a day without lines
		file   string // another file than push5
		seq    []uint64
		want   []string
		kind   Kind
		reason string
		noID   bool // the outcome knows no import
	}
	commits := func(knobs pulsustest.Knobs) setup {
		return func(e *env, d *Delivery) {
			e.registerRaw(e.m1)
			e.st.SetKnobs(knobs)
			e.rawUpload(d, idD02, 1, seqD02, true)
		}
	}
	// another bill of the scope, published under a sequence
	another := func(version uint64, seq ...uint64) setup {
		return func(e *env, _ *Delivery) {
			e.registerRaw(e.m1)
			e.rawUpload(e.delivery("../../testdata/v122.csv", 2, nil, e.m1), "another", version, seq, true)
		}
	}
	registered := func(e *env, _ *Delivery) { e.registerRaw(e.m1) }
	inject := func(method, path string, times, status int, body string) func(*env) pulsustest.Knobs {
		return func(*env) pulsustest.Knobs {
			return pulsustest.Knobs{Inject: []pulsustest.Inject{{Match: pulsustest.Match{Method: method, Path: path, Times: times}, Status: status, Body: []byte(body)}}}
		}
	}
	heldUntil := func(state, path string) func(*env) pulsustest.Knobs {
		return func(e *env) pulsustest.Knobs {
			return pulsustest.Knobs{HoldAt: state, After: func(q pulsustest.Request) {
				if q.Path == path {
					e.st.Update(func(k *pulsustest.Knobs) { k.HoldAt = "" })
				}
			}}
		}
	}
	first := L("PUT", man(1), 200)
	full := published("imp-1", 201)
	again := []string{first, L("POST", creates, 200)}
	refusal := []string{first, L("POST", creates, 409)}
	question := L("GET", get("imp-1"), 200)
	newer := []uint64{2, 1794758400000000, 4200}
	for _, r := range []row{
		{name: "manifest 200, create 201 receiving", before: registered, want: published("imp-1", 200), kind: Published},
		{name: "create receiving, one part held", before: func(e *env, d *Delivery) {
			e.registerRaw(e.m1)
			e.rawUpload(d, idD02, 1, seqD02, false)
			e.st.ForgetPart("imp-1", 2)
			e.st.ForgetPart("imp-1", 3)
		}, want: append(slices.Clone(again), full[3:]...), kind: Published},
		{name: "create committed", before: commits(pulsustest.Knobs{HoldAt: "committed"}), knobs: heldUntil("committed", creates),
			want: append(slices.Clone(again), question), kind: Unchanged},
		{name: "create validated", before: commits(pulsustest.Knobs{HoldAt: "validated"}), knobs: heldUntil("validated", creates),
			want: append(slices.Clone(again), question), kind: Unchanged},
		{name: "create published", before: commits(pulsustest.Knobs{}), want: again, kind: Unchanged},
		{name: "create superseded", before: func(e *env, d *Delivery) {
			commits(pulsustest.Knobs{})(e, d)
			another(1, 1, 1794758400000000, 4300)(e, d)
		}, want: again, kind: Unchanged},
		{name: "validated, a validation", check: true, want: full[1:], kind: Validated},
		{name: "validated, a validation, again", check: true, before: func(e *env, d *Delivery) {
			d.ValidateOnly = true
			e.client().Send(context.Background(), d)
		}, want: again[1:], kind: Validated},
		{name: "failed load", before: commits(pulsustest.Knobs{LoadFailures: 1}),
			want: append(slices.Clone(again), L("POST", replay("imp-1"), 202), question), kind: Unchanged},
		{name: "failed load after the commit", knobs: func(*env) pulsustest.Knobs { return pulsustest.Knobs{LoadFailures: 1} },
			want: append(slices.Clone(full), L("POST", replay("imp-1"), 202), question), kind: Published},
		{name: "failed checks", before: commits(pulsustest.Knobs{Failures: []pulsustest.Failure{{RowOrdinal: 2, Column: "BilledCost", Check: "not_null"}}}),
			want: again, kind: Failed, reason: "checks"},
		{name: "failed, expired", before: func(e *env, d *Delivery) {
			e.registerRaw(e.m1)
			e.rawUpload(d, idD02, 1, seqD02, false)
			e.st.Expire("imp-1")
		}, want: published("imp-2", 200), kind: Published},
		{name: "expired while it is sent", knobs: func(e *env) pulsustest.Knobs {
			return pulsustest.Knobs{After: func(q pulsustest.Request) {
				if q.Path == part("imp-1", 3) {
					e.st.Expire("imp-1")
				}
			}}
		}, want: slices.Concat(full[:5], []string{L("POST", commit("imp-1"), 409), question}, published("imp-2", 201)[1:]), kind: Published},
		{name: "a higher sequence", before: another(1, 1, 1794758400000000, 4300), want: refusal, kind: Older, reason: "stale_sequence"},
		{name: "a higher sequence, no lines", empty: true, seq: []uint64{0, 0, 0}, before: another(1, 1, 1794758400000000, 4300), want: refusal, kind: Older, reason: "stale_sequence"},
		{name: "a higher sequence of a newer version", before: another(1, newer...), want: refusal, kind: Refused, reason: "stale_sequence"},
		{name: "the same sequence, other lines", before: another(1, seqD02...), want: refusal, kind: Failed, reason: "sequence_conflict"},
		{name: "the same sequence, no lines", empty: true, seq: []uint64{0, 0, 0}, before: func(e *env, _ *Delivery) {
			e.registerRaw(e.m1)
			e.rawUpload(e.delivery(headerOnly(e.t), 2, nil, e.m1), "another", 1, []uint64{0, 0, 0}, true)
		}, want: refusal, kind: Unchanged},
		{name: "the same sequence, an empty file", file: headerOnly(t), before: another(1, seqD02...), want: refusal, kind: Failed, reason: "sequence_conflict"},
		{name: "the same ID, other lines", before: func(e *env, _ *Delivery) {
			e.registerRaw(e.m1)
			e.rawUpload(e.delivery("../../testdata/v122.csv", 2, nil, e.m1), idD02, 1, seqD02, false)
		}, want: refusal, kind: Failed, reason: "sequence_conflict", noID: true},
		{name: "no lines over an import of its ID that has some", empty: true, seq: []uint64{0, 0, 0}, before: func(e *env, _ *Delivery) {
			e.registerRaw(e.m1)
			e.rawUpload(e.delivery("../../testdata/v122.csv", 2, nil, e.m1), ProductionID(src, focus.CostAndUsage, scope, []uint64{0, 0, 0}), 1, []uint64{0, 0, 0}, false)
		}, want: refusal, kind: Failed, reason: "sequence_conflict", noID: true},
		{name: "create 409 without an import", before: registered, knobs: inject("POST", creates, 0, 409, "conflict"), want: refusal, kind: Refused, reason: "http_409", noID: true},
		{name: "a lower sequence under an old version", before: registered, knobs: inject("POST", creates, 0, 409,
			`{"import_id":"imp-9","state":"quarantined","rows_per_part":2,"parts_held":[],"reason":"stale_sequence","active_sequence":[1,1,1]}`),
			want: refusal, kind: Refused, reason: "stale_sequence"},
		{name: "no active sequence under an old version", before: registered, knobs: inject("POST", creates, 0, 409,
			`{"import_id":"imp-9","state":"quarantined","rows_per_part":2,"parts_held":[],"reason":"stale_sequence","active_sequence":null}`),
			want: refusal, kind: Refused, reason: "stale_sequence"},
		{name: "commit 409 once, every part held", knobs: inject("POST", commit("imp-1"), 1, 409, ""),
			want: slices.Concat(full[:5], []string{L("POST", commit("imp-1"), 409), question}, full[5:]), kind: Published},
		{name: "commit 409 for ever", knobs: inject("POST", commit("imp-1"), 0, 409, ""),
			want: append(slices.Clone(full[:5]), L("POST", commit("imp-1"), 409), question, L("POST", commit("imp-1"), 409), question), kind: Failed, reason: "no_progress"},
		{name: "not published at poll_timeout", knobs: func(*env) pulsustest.Knobs { return pulsustest.Knobs{HoldAt: "validated"} },
			want: append(slices.Clone(full[:6]), slices.Repeat([]string{question}, 182)...), kind: Retryable, reason: "poll_timeout"},
		{name: "superseded after the commit", knobs: func(e *env) pulsustest.Knobs {
			return pulsustest.Knobs{After: func(q pulsustest.Request) {
				if q.Path == commit("imp-1") {
					another(1, 1, 1794758400000000, 4300)(e, nil)
				}
			}}
		}, want: append(slices.Clone(full[:6]), first, L("POST", creates, 201), L("PUT", part("imp-2", 1), 200), L("POST", commit("imp-2"), 202), question), kind: Published},
	} {
		t.Run(r.name, func(t *testing.T) {
			e := newEnv(t)
			path := cmp.Or(r.file, push5)
			if r.empty {
				path = headerOnly(t)
			}
			d := e.delivery(path, 2, seqD02, e.m1)
			d.NoLines = r.empty
			if r.seq != nil {
				d.Sequence = r.seq
			}
			if r.before != nil {
				r.before(e, d)
			}
			e.st.SetKnobs(pulsustest.Knobs{})
			if r.knobs != nil {
				e.st.SetKnobs(r.knobs(e))
			}
			e.skip()
			d.ValidateOnly = r.check
			o, log := e.run(e.client(), d)
			code := map[Kind]int{Failed: 1, Older: 1, Refused: 1, Retryable: 2}[r.kind]
			wantOutcome(t, o, r.kind, code)
			if o.Reason != r.reason {
				t.Errorf("reason %q, want %q", o.Reason, r.reason)
			}
			eq(t, "requests", log, r.want)
			wantKeys(t, o, r.noID)
		})
	}
}

// TestRefusals: an answer that the next request would get too is asked for once, and only the names of its text are kept.
func TestRefusals(t *testing.T) {
	elsewhere := 0
	second := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere++ }))
	defer second.Close()
	for _, c := range []struct {
		status        int
		body          string
		reason, names string
	}{
		{400, `{"status":"error","errorType":"bad_data","error":"scope[0]: MARKER is not an account of the source"}`, "http_400", "scope[0]"},
		{400, `{"status":"error","errorType":"bad_data","error":"source_read_at: must be given"}`, "http_400", "source_read_at"},
		{422, `{"error":"VERSION_CONFLICT: scope_keys: must stay as MARKER"}`, "http_422", "VERSION_CONFLICT: scope_keys"},
		{404, `{"error":"no source MARKER: register it"}`, "http_404", ""},
		{401, "unauthorized", "login", ""},
		{302, "", "http_302", ""},
	} {
		t.Run(c.reason+" "+c.names, func(t *testing.T) {
			e := newEnv(t)
			e.st.SetKnobs(pulsustest.Knobs{Inject: []pulsustest.Inject{{Match: pulsustest.Match{Method: "POST", Path: creates}, Status: c.status,
				Body: []byte(c.body), Header: map[string]string{"Location": second.URL}}}})
			o, log := e.run(e.client(), e.delivery(push5, 2, seqD02, e.m1))
			wantOutcome(t, o, Refused, 1)
			eq(t, "requests", log, []string{L("PUT", man(1), 201), L("POST", creates, c.status)})
			if o.Reason != c.reason || o.Names != c.names {
				t.Errorf("reason %q names %q", o.Reason, o.Names)
			}
			logs, line := e.logs.String(), string(o.Line())
			for _, want := range []string{c.reason, c.names} {
				if !strings.Contains(logs, want) || !strings.Contains(line, want) {
					t.Errorf("%q is not in both of: %s\n%s", want, line, logs)
				}
			}
			if strings.Contains(logs+line, "MARKER") {
				t.Errorf("the answer's text: %s\n%s", line, logs)
			}
			wantKeys(t, o, true)
		})
	}
	if elsewhere != 0 {
		t.Errorf("%d requests to the second server", elsewhere)
	}
}

// TestPartTooLarge: a part over PulsusDB's limit is seen before anything is created.
func TestPartTooLarge(t *testing.T) {
	e := newEnv(t)
	d := e.delivery(push5, 2, seqD02, e.m1)
	largest := int64(0)
	for n := 1; n <= d.Parts.Count; n++ {
		p, err := d.Parts.Part(n)
		if err != nil {
			t.Fatal(err)
		}
		largest = max(largest, p.Size)
	}
	limited := func(c *Config) { c.MaxPartBytes = largest - 1 }
	o, log := e.run(e.client(limited), d)
	wantOutcome(t, o, Error, 3)
	eq(t, "requests", log, []string{L("PUT", man(1), 201)})
	if text := "bytes, more than PulsusDB takes: lower max_rows_per_part"; !strings.Contains(e.logs.String(), text) || o.Reason != "part_size" {
		t.Errorf("reason %q, log %s", o.Reason, e.logs)
	}
	o, _ = e.run(e.client(limited), e.delivery(push5, 1, seqD02, e.m1))
	wantOutcome(t, o, Published, 0)
	if got := grouped(2_300_000_000); got != "2,300,000,000" {
		t.Errorf("grouped %s", got)
	}
}

// TestSourceReadAt: the time goes to the second, rounded down, and the zero time sends no field.
func TestSourceReadAt(t *testing.T) {
	e := newEnv(t)
	d := e.delivery(push5, 2, seqD02, e.m1)
	d.SourceReadAt = time.Date(2027, 1, 2, 12, 35, 59, 999_999_999, time.FixedZone("", 3600))
	raw, err := json.Marshal(createOf(d))
	if err != nil || !strings.Contains(string(raw), `"scope":["A","202611","2026-11-15"],"source_read_at":"2027-01-02T11:35:59Z",`) {
		t.Errorf("%s %v", raw, err)
	}
}

// lineKeys are the keys of a stdout line, in order.
func lineKeys(t *testing.T, line []byte) []string {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(line))
	if _, err := d.Token(); err != nil {
		t.Fatalf("%v: %s", err, line)
	}
	var keys []string
	for d.More() {
		k, err := d.Token()
		if err != nil {
			t.Fatalf("%v: %s", err, line)
		}
		keys = append(keys, k.(string))
		var v json.RawMessage
		if err := d.Decode(&v); err != nil {
			t.Fatalf("%v: %s", err, line)
		}
	}
	return keys
}

// wantKeys pins Table C: every key of a kind, in every line of that kind, and
// an unknown import as null (failed) or absent (retryable), never "".
func wantKeys(t *testing.T, o Outcome, noID bool) {
	t.Helper()
	want := map[Kind]string{
		Published: "outcome import_id state", Unchanged: "outcome import_id state",
		Validated: "outcome import_id state control_totals",
		Failed:    "outcome import_id state reason active_sequence failures failures_total",
		Older:     "outcome import_id state reason names active_sequence",
		Refused:   "outcome import_id state reason names active_sequence",
		Retryable: "outcome import_id",
		Error:     "outcome",
	}[o.Kind]
	if o.Kind == Retryable && noID {
		want = "outcome"
	}
	if got := strings.Join(lineKeys(t, o.Line()), " "); got != want {
		t.Errorf("%s line keys %q, want %q: %s", o.Kind, got, want, o.Line())
	}
	var v struct {
		ImportID      json.RawMessage    `json:"import_id"`
		Failures      *[]Failure         `json:"failures"`
		ControlTotals *map[string]Totals `json:"control_totals"`
	}
	if err := json.Unmarshal(o.Line(), &v); err != nil {
		t.Fatalf("%v: %s", err, o.Line())
	}
	if strings.Contains(want, "failures") && v.Failures == nil || strings.Contains(want, "control_totals") && v.ControlTotals == nil {
		t.Errorf("an empty collection encoded as null: %s", o.Line())
	}
	switch id := string(v.ImportID); {
	case !strings.Contains(want, "import_id"):
	case noID && id != "null":
		t.Errorf("import_id %s, want null: %s", id, o.Line())
	case !noID && (len(id) < 3 || id[0] != '"'):
		t.Errorf("import_id %s, want an ID: %s", id, o.Line())
	}
}

func TestDroppedAnswer(t *testing.T) {
	full := published("imp-1", 201)
	for k := 1; k <= 7; k++ {
		t.Run(fmt.Sprint("request ", k), func(t *testing.T) {
			e := newEnv(t)
			e.st.SetKnobs(pulsustest.Knobs{Drop: []int{k}})
			o, log := e.run(e.client(), e.delivery(push5, 2, seqD02, e.m1))
			wantOutcome(t, o, Published, 0)
			want := slices.Clone(full[:k])
			again := full[k-1]
			switch k {
			case 1:
				again = L("PUT", man(1), 200)
			case 2:
				again = L("POST", creates, 200)
			}
			want = append(want, again)
			if k != 6 { // the second answer to a commit has the import at its end
				want = append(want, full[k:]...)
			}
			eq(t, "requests", log, want)
			if e.st.Published(tenant, src) != 1 {
				t.Errorf("%d publications", e.st.Published(tenant, src))
			}
		})
	}
	t.Run("replay", func(t *testing.T) {
		e := newEnv(t)
		e.st.SetKnobs(pulsustest.Knobs{LoadFailures: 1, Drop: []int{8}})
		o, log := e.run(e.client(), e.delivery(push5, 2, seqD02, e.m1))
		wantOutcome(t, o, Published, 0)
		eq(t, "requests", log, append(slices.Clone(full), L("POST", replay("imp-1"), 202), L("POST", replay("imp-1"), 202)))
	})
}

func TestRetries(t *testing.T) {
	t.Run("an import answer that cannot be decoded", func(t *testing.T) {
		e := newEnv(t)
		e.st.SetKnobs(pulsustest.Knobs{Inject: []pulsustest.Inject{{Match: pulsustest.Match{Method: "POST", Path: creates}, Status: 200, Body: []byte(`{"state":`)}}})
		o, log := e.run(e.client(), e.delivery(push5, 2, seqD02, e.m1))
		wantOutcome(t, o, Retryable, 2)
		if n := count(log, "POST "+creates+" 200"); n != 5 || fmt.Sprint(e.clock.Sleeps()) != "[1s 2s 4s 8s]" {
			t.Errorf("%d creates, sleeps %v", n, e.clock.Sleeps())
		}
	})
	t.Run("a TLS handshake that fails", func(t *testing.T) {
		e := newEnv(t)
		hs := httptest.NewTLSServer(e.st) // a certificate the client does not trust
		defer hs.Close()
		o, log := e.run(e.client(func(c *Config) { c.URL = hs.URL }), e.delivery(push5, 2, seqD02, e.m1))
		wantOutcome(t, o, Retryable, 2)
		if len(log) != 0 || fmt.Sprint(e.clock.Sleeps()) != "[1s 2s 4s 8s]" {
			t.Errorf("requests %v, sleeps %v", log, e.clock.Sleeps())
		}
	})
	t.Run("no listener", func(t *testing.T) {
		e := newEnv(t)
		// A port that no other test's server is ever given; one just closed can be.
		o, _ := e.run(e.client(func(c *Config) { c.URL = "http://127.0.0.1:1" }), e.delivery(push5, 2, seqD02, e.m1))
		wantOutcome(t, o, Retryable, 2)
		if fmt.Sprint(e.clock.Sleeps()) != "[1s 2s 4s 8s]" || !hasEvent(e.logs.String(), "retry") {
			t.Errorf("sleeps %v", e.clock.Sleeps())
		}
	})
	for _, req := range []struct{ name, method, path string }{
		{"manifest", "PUT", man(1)}, {"create", "POST", creates}, {"part", "PUT", part("imp-1", 1)},
		{"commit", "POST", commit("imp-1")}, {"GET", "GET", get("imp-1")}, {"replay", "POST", replay("imp-1")},
	} {
		for _, st := range []int{400, 401, 404, 405, 500, 503, 0, 302, 307} {
			t.Run(fmt.Sprintf("%s %d", req.name, st), func(t *testing.T) {
				e := newEnv(t)
				k := pulsustest.Knobs{Inject: []pulsustest.Inject{{Match: pulsustest.Match{Method: req.method, Path: req.path}, Status: st,
					Header: map[string]string{"Location": "/redirected"}}}}
				if req.name == "replay" {
					k.LoadFailures = 1
				}
				e.st.SetKnobs(k)
				o, log := e.run(e.client(), e.delivery(push5, 2, seqD02, e.m1))
				if st >= 300 && st < 500 { // asking again changes nothing
					wantOutcome(t, o, Refused, 1)
					reason := fmt.Sprintf("http_%d", st)
					if st == 401 {
						reason = "login"
					}
					if n := count(log, L(req.method, req.path, st)); n != 1 || o.Reason != reason {
						t.Errorf("%d tries, reason %s: %v", n, o.Reason, log)
					}
				} else {
					wantOutcome(t, o, Retryable, 2)
					if n := count(log, L(req.method, req.path, st)); n != 5 {
						t.Errorf("%d tries: %v", n, log)
					}
					if s := fmt.Sprint(e.clock.Sleeps()); !strings.HasSuffix(s, "1s 2s 4s 8s]") {
						t.Errorf("sleeps %v", s)
					}
				}
				if slices.ContainsFunc(log, func(l string) bool { return strings.Contains(l, "/redirected") }) {
					t.Errorf("a redirect followed: %v", log)
				}
			})
		}
	}
}

// slowFS holds the last byte of part 1 for a while.
type slowFS struct {
	parquet.FS
	hold time.Duration
}

type slowFile struct {
	parquet.File
	hold time.Duration
	left int64
}

func (f slowFS) Open(name string) (parquet.File, error) {
	file, err := f.FS.Open(name)
	if err != nil || filepath.Base(name) != "part-1.parquet" {
		return file, err
	}
	fi, _ := file.Stat()
	return &slowFile{File: file, hold: f.hold, left: fi.Size()}, nil
}

func (f *slowFile) Read(p []byte) (int, error) {
	if f.left == 1 {
		time.Sleep(f.hold)
	}
	if int64(len(p)) > f.left-1 && f.left > 1 {
		p = p[:f.left-1]
	}
	n, err := f.File.Read(p)
	f.left -= int64(n)
	return n, err
}

func TestTimeouts(t *testing.T) {
	if c, h, b := NewClient(Config{}).Timeouts(); c != 30*time.Second || h != 120*time.Second || b != 120*time.Second {
		t.Errorf("defaults %v %v %v", c, h, b)
	}
	short := func(c *Config) { c.HeaderTimeout = 50 * time.Millisecond }
	match := func(method, path string) pulsustest.Match { return pulsustest.Match{Method: method, Path: path} }
	t.Run("header timeout on create", func(t *testing.T) {
		e := newEnv(t)
		e.st.SetKnobs(pulsustest.Knobs{Delay: []pulsustest.Delay{{Match: match("POST", creates), D: 200 * time.Millisecond}}})
		o, log := e.run(e.client(short), e.delivery(push5, 2, seqD02, e.m1))
		wantOutcome(t, o, Retryable, 2)
		if n := count(log, "POST "+creates+" "); n != 5 {
			t.Errorf("%d creates", n)
		}
	})
	t.Run("a slow upload is not a header timeout", func(t *testing.T) {
		e := newEnv(t)
		d := e.delivery(push5, 2, seqD02, e.m1)
		d.Parts.FS = slowFS{FS: parquet.OS, hold: 200 * time.Millisecond}
		o, log := e.run(e.client(short), d)
		wantOutcome(t, o, Published, 0)
		if n := count(log, "PUT "+part("imp-1", 1)+" "); n != 1 {
			t.Errorf("%d part 1 requests", n)
		}
	})
	t.Run("header timeout after a part", func(t *testing.T) {
		e := newEnv(t)
		e.st.SetKnobs(pulsustest.Knobs{Delay: []pulsustest.Delay{{Match: match("PUT", part("imp-1", 1)), D: 200 * time.Millisecond}}})
		o, log := e.run(e.client(short), e.delivery(push5, 2, seqD02, e.m1))
		wantOutcome(t, o, Retryable, 2)
		if n := count(log, "PUT "+part("imp-1", 1)+" "); n != 5 {
			t.Errorf("%d part 1 requests", n)
		}
	})
	t.Run("body timeout", func(t *testing.T) {
		e := newEnv(t)
		e.st.SetKnobs(pulsustest.Knobs{Stall: []pulsustest.Match{match("POST", creates)}})
		o, log := e.run(e.client(func(c *Config) { c.BodyTimeout = 50 * time.Millisecond }), e.delivery(push5, 2, seqD02, e.m1))
		wantOutcome(t, o, Retryable, 2)
		if n := count(log, "POST "+creates+" "); n != 5 {
			t.Errorf("%d creates", n)
		}
	})
	t.Run("a status-only answer is acted on without its body", func(t *testing.T) {
		e := newEnv(t)
		e.st.SetKnobs(pulsustest.Knobs{Stall: []pulsustest.Match{match("PUT", part("imp-1", 1)), match("PUT", man(1))}})
		o, log := e.run(e.client(func(c *Config) { c.BodyTimeout = 50 * time.Millisecond }), e.delivery(push5, 2, seqD02, e.m1))
		wantOutcome(t, o, Published, 0)
		eq(t, "requests", log, published("imp-1", 201))
	})
	t.Run("a trickled body is read", func(t *testing.T) {
		e := newEnv(t)
		e.st.SetKnobs(pulsustest.Knobs{Trickle: []pulsustest.Trickle{{Match: match("GET", get("imp-1")), Pieces: 10, Gap: 20 * time.Millisecond}}})
		o, log := e.run(e.client(func(c *Config) { c.BodyTimeout = 50 * time.Millisecond }), e.delivery(push5, 2, seqD02, e.m1))
		wantOutcome(t, o, Published, 0)
		if n := count(log, "GET "); n != 1 {
			t.Errorf("%d GETs", n)
		}
	})
	wall := func(c *Config) { c.Clock, c.PollTimeout = clock.Wall, 300*time.Millisecond }
	for _, c := range []struct {
		name  string
		pre   bool
		knobs pulsustest.Knobs
	}{
		{"every GET stalls", false, pulsustest.Knobs{Stall: []pulsustest.Match{match("GET", "")}}},
		{"the replay stalls", false, pulsustest.Knobs{LoadFailures: 1, Stall: []pulsustest.Match{match("POST", replay("imp-1"))}}},
		{"A8's replay stalls", true, pulsustest.Knobs{Stall: []pulsustest.Match{match("POST", replay("imp-1"))}}},
		{"a retry wait crosses the deadline", false, pulsustest.Knobs{Inject: []pulsustest.Inject{{Match: match("GET", ""), Status: 503}}}},
	} {
		t.Run("poll_timeout: "+c.name, func(t *testing.T) {
			e := newEnv(t)
			d := e.delivery(push5, 2, seqD02, e.m1)
			if c.pre {
				e.registerRaw(e.m1)
				e.st.SetKnobs(pulsustest.Knobs{LoadFailures: 1})
				e.rawUpload(d, idD02, 1, seqD02, true)
			}
			e.st.SetKnobs(c.knobs)
			start := time.Now()
			o, _ := e.run(e.client(wall), d)
			wantOutcome(t, o, Retryable, 2)
			if el := time.Since(start); el > time.Second {
				t.Errorf("took %v", el)
			}
		})
	}
}

func TestTransient(t *testing.T) {
	e := newEnv(t)
	e.st.SetKnobs(pulsustest.Knobs{Inject: []pulsustest.Inject{{Match: pulsustest.Match{Method: "PUT", Path: part("imp-1", 2), Times: 1}, Status: 503}}})
	o, log := e.run(e.client(), e.delivery(push5, 2, seqD02, e.m1))
	wantOutcome(t, o, Published, 0)
	full := published("imp-1", 201)
	eq(t, "requests", log, append(append(slices.Clone(full[:3]), L("PUT", part("imp-1", 2), 503)), full[3:]...))
	if s := e.clock.Sleeps(); fmt.Sprint(s) != "[1s 1s]" { // the part's second try, the first question
		t.Errorf("sleeps %v", s)
	}
}

func TestBadChecksum(t *testing.T) {
	e := newEnv(t)
	e.st.SetKnobs(pulsustest.Knobs{Corrupt: 2})
	o, log := e.run(e.client(), e.delivery(push5, 2, seqD02, e.m1))
	wantOutcome(t, o, Refused, 1)
	eq(t, "requests", log, append(slices.Clone(published("imp-1", 201)[:3]), L("PUT", part("imp-1", 2), 400)))
	if o.Names != "X-Pulsus-Part-SHA256" {
		t.Errorf("names %q", o.Names)
	}
}

// heldAnswer generates an import answer as it is read: receiving, parts_held 1…last.
type heldAnswer struct {
	next, last uint64
	buf        []byte
	done       bool
}

func (h *heldAnswer) Read(p []byte) (int, error) {
	for len(h.buf) < len(p) && !h.done {
		switch {
		case h.next == 0:
			h.buf = append(h.buf, `{"import_id":"imp-1","state":"receiving","rows_per_part":1,"parts_held":[`...)
			h.next = 1
		case h.next <= h.last:
			if h.next > 1 {
				h.buf = append(h.buf, ',')
			}
			h.buf = fmt.Appendf(h.buf, "%d", h.next)
			h.next++
		default:
			h.buf = append(h.buf, "]}"...)
			h.done = true
		}
	}
	if len(h.buf) == 0 {
		return 0, io.EOF
	}
	n := copy(p, h.buf)
	h.buf = h.buf[n:]
	return n, nil
}

func TestHeldWalk(t *testing.T) {
	var sent []uint64
	err := WalkHeld(bufio.NewReader(&heldAnswer{last: 4999998}), parquet.OS, t.TempDir(), 5000000, func(n uint64) error {
		sent = append(sent, n)
		return nil
	})
	if err != nil || fmt.Sprint(sent) != "[4999999 5000000]" {
		t.Errorf("sent %v, %v", sent, err)
	}
	dir := t.TempDir()
	collect := func(answer string) ([]uint64, error) {
		var sent []uint64
		err := WalkHeld(strings.NewReader(answer), parquet.OS, dir, 3, func(n uint64) error { sent = append(sent, n); return nil })
		return sent, err
	}
	if s, err := collect(`{"state":"receiving","parts_held":[1,2]}`); err != nil || fmt.Sprint(s) != "[3]" {
		t.Errorf("held [1 2]: %v %v", s, err)
	}
	if s, err := collect(`{"state":"receiving"}`); err != nil || fmt.Sprint(s) != "[1 2 3]" {
		t.Errorf("an answer without parts_held, in the same directory: %v %v", s, err)
	}
}

// failFS fails one operation on a local file of a push: part 1's file or descriptor, or the held parts file.
type failFS struct {
	parquet.FS
	op string
}

type failFile struct {
	parquet.File
	op   string
	data []byte // for "held short": the file's bytes, cut
}

func (f failFile) Write(p []byte) (int, error) {
	if f.op == "held write" {
		return 0, fmt.Errorf("write refused")
	}
	return f.File.Write(p)
}

func (f failFile) Close() error {
	err := f.File.Close()
	if f.op == "held close" {
		return fmt.Errorf("close refused")
	}
	return err
}

func (f *failFile) Read(p []byte) (int, error) {
	switch f.op {
	case "held read", "part read", "descriptor read":
		return 0, fmt.Errorf("read refused")
	case "part late read":
		time.Sleep(100 * time.Millisecond)
		return 0, fmt.Errorf("read refused")
	case "held short":
		if len(f.data) == 0 {
			return 0, io.EOF
		}
		n := copy(p, f.data)
		f.data = f.data[n:]
		return n, nil
	}
	return f.File.Read(p)
}

func (f *failFile) Stat() (os.FileInfo, error) {
	if f.op == "part stat" {
		return nil, fmt.Errorf("stat refused")
	}
	return f.File.Stat()
}

// which is the op a file of this base name fails, or "".
func (f failFS) which(base string) string {
	switch {
	case base == "held" && strings.HasPrefix(f.op, "held "):
	case base == "part-1.parquet" && strings.HasPrefix(f.op, "part "):
	case base == "part-1.sha256" && strings.HasPrefix(f.op, "descriptor "):
	default:
		return ""
	}
	return f.op
}

func (f failFS) Create(name string) (parquet.File, error) {
	op := f.which(filepath.Base(name))
	if op == "held create" {
		return nil, fmt.Errorf("create refused")
	}
	file, err := f.FS.Create(name)
	if err != nil {
		return nil, err
	}
	return &failFile{File: file, op: op}, nil
}

func (f failFS) Open(name string) (parquet.File, error) {
	op := f.which(filepath.Base(name))
	if op == "held open" || op == "part open" || op == "descriptor open" {
		return nil, fmt.Errorf("open refused")
	}
	file, err := f.FS.Open(name)
	if err != nil {
		return file, err
	}
	ff := &failFile{File: file, op: op}
	if op == "held short" {
		b, _ := io.ReadAll(file)
		ff.data = b[:max(len(b)-3, 0)]
	}
	return ff, nil
}

func (f failFS) Remove(name string) error {
	if f.which(filepath.Base(name)) == "held remove" {
		return fmt.Errorf("remove refused")
	}
	return f.FS.Remove(name)
}

// hasEvent reports whether a log holds an event of this name.
func hasEvent(logs, msg string) bool {
	for _, l := range strings.Split(logs, "\n") {
		var m struct{ Msg string }
		if json.Unmarshal([]byte(l), &m) == nil && m.Msg == msg {
			return true
		}
	}
	return false
}

// TestLocalErrors pins Table A's local rows of a push: each an error outcome
// (exit 3) with the input event, never retried and never a resend of a held part.
func TestLocalErrors(t *testing.T) {
	check := func(t *testing.T, e *env, o Outcome) {
		t.Helper()
		wantOutcome(t, o, Error, 3)
		if string(o.Line()) != `{"outcome":"error"}`+"\n" || !hasEvent(e.logs.String(), "input") {
			t.Errorf("line %s, input event %v", o.Line(), hasEvent(e.logs.String(), "input"))
		}
	}
	for _, u := range []string{"http://bad host", "http://:9000", "ftp://h", ""} {
		t.Run("the destination "+u, func(t *testing.T) {
			e := newEnv(t)
			o, log := e.run(e.client(func(c *Config) { c.URL = u }), e.delivery(push5, 2, seqD02, e.m1))
			check(t, e, o)
			eq(t, "requests", log, nil)
		})
	}
	// The held parts file: the create's answer holds [1]; nothing more may be sent.
	for _, op := range []string{"held remove", "held create", "held write", "held close", "held open", "held read", "held short"} {
		t.Run(op, func(t *testing.T) {
			e := newEnv(t)
			d := e.delivery(push5, 2, seqD02, e.m1)
			e.registerRaw(e.m1)
			e.rawUpload(d, idD02, 1, seqD02, false)
			e.st.ForgetPart("imp-1", 2)
			e.st.ForgetPart("imp-1", 3)
			e.skip()
			d.Parts.FS = failFS{FS: parquet.OS, op: op}
			o, log := e.run(e.client(), d)
			check(t, e, o)
			eq(t, "requests", log, []string{L("PUT", man(1), 200), L("POST", creates, 200)})
		})
	}
	// Part 1's file and descriptor: one try at most, never five.
	for _, op := range []string{"part open", "part read", "part stat", "descriptor open", "descriptor read"} {
		t.Run(op, func(t *testing.T) {
			e := newEnv(t)
			d := e.delivery(push5, 2, seqD02, e.m1)
			d.Parts.FS = failFS{FS: parquet.OS, op: op}
			o, log := e.run(e.client(), d)
			check(t, e, o)
			if n := count(log, "PUT "+part("imp-1", 1)); n > 1 || len(e.clock.Sleeps()) != 0 {
				t.Errorf("%d tries of part 1, sleeps %v", n, e.clock.Sleeps())
			}
		})
	}
	// PulsusDB refuses the part before reading it, while the file's read is still to fail:
	// the error is recorded on one goroutine and read on another (run with -race).
	t.Run("a refusal while the part file fails", func(t *testing.T) {
		e := newEnv(t)
		hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == "PUT" && strings.Contains(r.URL.Path, "/parts/") {
				w.WriteHeader(409)
				return
			}
			e.st.ServeHTTP(w, r)
		}))
		defer hs.Close()
		d := e.delivery(push5, 2, seqD02, e.m1)
		d.Parts.FS = failFS{FS: parquet.OS, op: "part late read"}
		o, _ := e.run(e.client(func(c *Config) { c.URL = hs.URL }), d)
		if o.Kind != Failed && o.Kind != Error {
			t.Errorf("outcome %+v", o)
		}
		time.Sleep(200 * time.Millisecond) // the late read ends while the test still runs
	})
	t.Run("a respool that fails", func(t *testing.T) {
		e := newEnv(t)
		e.registerRaw(e.m1)
		body := fmt.Sprintf(`{"delivery_id":%q,"dataset":"CostAndUsage","scope":["A","202611","2026-11-15"],"correction_style":"replacement","sequence":[1,1794758400000000,4200],"mapping_version":1,"focus_version":"1.5","format":"parquet","rows_per_part":1,"part_count":5,"row_count":5,"content_hash":%q,"control_totals":%s}`, idD02, hash5, totals5)
		e.raw("POST", creates, []byte(body))
		e.skip()
		d := e.delivery(push5, 2, seqD02, e.m1)
		d.Respool = func(context.Context, uint64) (*parquet.Spooled, string, error) {
			return nil, "", fmt.Errorf("respool refused")
		}
		o, log := e.run(e.client(), d)
		check(t, e, o)
		eq(t, "requests", log, []string{L("PUT", man(1), 200), L("POST", creates, 200)})
	})
}

func TestImportCheckFailed(t *testing.T) {
	e := newEnv(t)
	knobs := pulsustest.Knobs{Inject: []pulsustest.Inject{{Match: pulsustest.Match{Method: "GET"}, Status: 200, Body: []byte(
		`{"import_id":"imp-1","state":"failed","rows_per_part":2,"parts_held":[1,2,3],"reason":"checks","active_sequence":null,"failures":[` +
			`{"part":2,"row_ordinal":3,"column":"ServiceCategory","check":"not_null"},` +
			`{"part":1,"row_ordinal":1,"column":"BilledCost","check":"precision"},` +
			`{"part":null,"row_ordinal":0,"column":"EffectiveCost","check":"control_totals"}],"failures_total":1200,"replay_eligible":false,"control_totals":{}}`)}}}
	e.st.SetKnobs(knobs)
	o, _ := e.run(e.client(), e.delivery(push5, 2, seqD02, e.m1))
	wantOutcome(t, o, Failed, 1)
	if len(o.Failures) != 3 || o.FailuresTotal != 1200 || !strings.Contains(string(o.Line()), `"failures_total":1200`) ||
		!strings.Contains(string(o.Line()), `{"part":null,"row_ordinal":0,"column":"EffectiveCost","check":"control_totals"}`) {
		t.Errorf("outcome %s", o.Line())
	}
	const where = `"source":"gcp-main","scope":["A","202611","2026-11-15"],"import_id":"imp-1",`
	for _, want := range []string{
		`"part":2,"row_ordinal":3,"column":"ServiceCategory","check":"not_null"`,
		`"part":1,"row_ordinal":1,"column":"BilledCost","check":"precision"`,
		`"part":null,"row_ordinal":0,"column":"EffectiveCost","check":"control_totals"`,
	} {
		if n := strings.Count(e.logs.String(), `"msg":"import check",`+where+want); n != 1 {
			t.Errorf("%d lines %s\n%s", n, want, e.logs)
		}
	}
	if n := strings.Count(e.logs.String(), `"msg":"import check"`); n != 3 {
		t.Errorf("%d import check lines", n)
	}
}

// TestManyFailures: every one is logged, the first 100 are on the line.
func TestManyFailures(t *testing.T) {
	e := newEnv(t)
	faults := make([]pulsustest.Failure, 151)
	for i := range faults {
		faults[i] = pulsustest.Failure{RowOrdinal: uint64(i + 1), Column: "EffectiveCost", Check: "precision"}
	}
	e.st.SetKnobs(pulsustest.Knobs{Failures: faults})
	o, _ := e.run(e.client(), e.delivery(push5, 2, seqD02, e.m1))
	wantOutcome(t, o, Failed, 1)
	if n := strings.Count(e.logs.String(), `"msg":"import check"`); n != 151 || len(o.Failures) != 100 || o.FailuresTotal != 151 || o.Failures[99].RowOrdinal != 100 {
		t.Errorf("%d lines, %d failures of %d", n, len(o.Failures), o.FailuresTotal)
	}
}

func TestRespool(t *testing.T) {
	e := newEnv(t)
	e.registerRaw(e.m1)
	one := e.delivery(push5, 1, seqD02, e.m1)
	body := fmt.Sprintf(`{"delivery_id":%q,"dataset":"CostAndUsage","scope":["A","202611","2026-11-15"],"correction_style":"replacement","sequence":[1,1794758400000000,4200],"mapping_version":1,"focus_version":"1.5","format":"parquet","rows_per_part":1,"part_count":5,"row_count":5,"content_hash":%q,"control_totals":%s}`, idD02, hash5, totals5)
	if st, b := e.raw("POST", creates, []byte(body)); st != 201 {
		t.Fatalf("%d %s", st, b)
	}
	_ = one
	e.skip()
	// The file has other lines by now.
	changed := e.delivery(push5, 2, seqD02, e.m1)
	changed.Respool = e.delivery("../../testdata/im.csv", 2, seqD02, e.m1).Respool
	o, log := e.run(e.client(), changed)
	wantOutcome(t, o, Error, 3)
	eq(t, "changed", log, []string{L("PUT", man(1), 200), L("POST", creates, 200)})
	o, log = e.run(e.client(), e.delivery(push5, 2, seqD02, e.m1))
	wantOutcome(t, o, Published, 0)
	want := []string{L("PUT", man(1), 200), L("POST", creates, 200)}
	for n := 1; n <= 5; n++ {
		want = append(want, L("PUT", part("imp-1", n), 200))
	}
	eq(t, "requests", log, append(want, L("POST", commit("imp-1"), 202), L("GET", get("imp-1"), 200)))
}

func TestCommitMissingParts(t *testing.T) {
	full := published("imp-1", 201)
	resume := []string{L("POST", commit("imp-1"), 409), L("GET", get("imp-1"), 200), L("PUT", part("imp-1", 2), 200), L("POST", commit("imp-1"), 202), L("GET", get("imp-1"), 200)}
	t.Run("part 2 forgotten once", func(t *testing.T) {
		e := newEnv(t)
		e.st.SetKnobs(pulsustest.Knobs{Forget: []pulsustest.Forget{{Part: 2}}})
		o, log := e.run(e.client(), e.delivery(push5, 2, seqD02, e.m1))
		wantOutcome(t, o, Published, 0)
		eq(t, "requests", log, append(slices.Clone(full[:5]), resume...))
	})
	t.Run("a 409 body past 64 KiB", func(t *testing.T) {
		e := newEnv(t)
		big := `{"status":"error","errorType":"conflict","error":"parts missing","pad":"` + strings.Repeat("x", 70000) + `","missing_parts":[2]}`
		e.st.SetKnobs(pulsustest.Knobs{Forget: []pulsustest.Forget{{Part: 2}},
			Inject: []pulsustest.Inject{{Match: pulsustest.Match{Method: "POST", Path: commit("imp-1"), Times: 1}, Status: 409, Body: []byte(big)}}})
		o, log := e.run(e.client(), e.delivery(push5, 2, seqD02, e.m1))
		wantOutcome(t, o, Published, 0)
		eq(t, "requests", log, append(slices.Clone(full[:5]), resume...))
	})
	t.Run("part 2 forgotten on every receipt", func(t *testing.T) {
		e := newEnv(t)
		e.st.SetKnobs(pulsustest.Knobs{Forget: []pulsustest.Forget{{Part: 2, Every: true}}})
		o, log := e.run(e.client(), e.delivery(push5, 2, seqD02, e.m1))
		wantOutcome(t, o, Failed, 1)
		if o.Reason != "no_progress" {
			t.Errorf("reason %s", o.Reason)
		}
		eq(t, "requests", log, append(slices.Clone(full[:5]), resume[0], resume[1], resume[2], resume[0], resume[1]))
		if im, _ := e.st.Import("imp-1"); im.State != "receiving" {
			t.Errorf("import %s", im.State)
		}
	})
}

func TestPartConflict(t *testing.T) {
	e := newEnv(t)
	other, _ := spool(t, parquet.OS, "../../testdata/v122.csv", 2)
	p, _ := other.Part(1)
	b, _ := os.ReadFile(p.Path)
	e.st.SetKnobs(pulsustest.Knobs{After: func(q pulsustest.Request) {
		if q.Path == creates {
			e.raw("PUT", part("imp-1", 1), b, "X-Pulsus-Part-SHA256", p.SHA256)
		}
	}})
	o, log := e.run(e.client(), e.delivery(push5, 2, seqD02, e.m1))
	wantOutcome(t, o, Failed, 1)
	eq(t, "requests", log, []string{L("PUT", man(1), 201), L("POST", creates, 201), L("PUT", part("imp-1", 1), 200), L("PUT", part("imp-1", 1), 409),
		L("GET", get("imp-1"), 200), L("PUT", part("imp-1", 2), 200), L("PUT", part("imp-1", 3), 200), L("POST", commit("imp-1"), 202), L("GET", get("imp-1"), 200)})
	if o.Reason != "checks" {
		t.Errorf("reason %q", o.Reason)
	}
}

// headerOnly is push5.csv's header alone.
func headerOnly(t *testing.T) string {
	head, _ := os.ReadFile(push5)
	return testfs.Write(t, t.TempDir(), "empty.csv", head[:bytes.IndexByte(head, '\n')+1])
}

func TestEmptyDelivery(t *testing.T) {
	e := newEnv(t)
	p := headerOnly(t)
	var create []byte
	e.st.SetKnobs(pulsustest.Knobs{After: func(q pulsustest.Request) {
		if q.Path == creates {
			create = q.Body
		}
	}})
	o, log := e.run(e.client(), e.delivery(p, 2, seqD02, e.m1))
	wantOutcome(t, o, Published, 0)
	eq(t, "requests", log, []string{L("PUT", man(1), 201), L("POST", creates, 201), L("POST", commit("imp-1"), 202), L("GET", get("imp-1"), 200)})
	for _, s := range []string{`"part_count":0`, `"row_count":0`, `"content_hash":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"`, `"control_totals":{}`} {
		if !bytes.Contains(create, []byte(s)) {
			t.Errorf("create %s lacks %s", create, s)
		}
	}
}

var _ = http.MethodGet

// TestDestinations pins Table B: every form of the base URL, accepted or
// refused by the one parser, and the request URL a push sends.
func TestDestinations(t *testing.T) {
	const path = "/api/v1/cost/sources/gcp-main/imports"
	for _, c := range []struct{ base, want string }{
		{"https://p.example", "https://p.example" + path},
		{"https://p.example/", "https://p.example" + path},
		{"https://p.example///", "https://p.example" + path},
		{"https://p.example/pulsus", "https://p.example/pulsus" + path},
		{"https://p.example/pulsus/", "https://p.example/pulsus" + path},
		{"https://p.example/pulsus//", "https://p.example/pulsus" + path},
		{"http://p.example:9000", "http://p.example:9000" + path},
		{"http://[::1]:9000/", "http://[::1]:9000" + path},
		{"http://[2001:db8::1]", "http://[2001:db8::1]" + path},
		{"HTTPS://P.example", "https://P.example" + path},
		{"http://:9000", ""},
		{"http://", ""},
		{"https:///pulsus", ""},
		{"http://agent:pw@p.example", ""},
		{"http://agent@p.example", ""},
		{"https://p.example/?x=1", ""},
		{"https://p.example/?", ""},
		{"https://p.example/#top", ""},
		{"https://p.example/#", ""},
		{"ftp://p.example", ""},
		{"p.example:9000", ""},
		{"p.example", ""},
		{"https:p.example", ""},
		{"http://[::1", ""},
		{"http://p.example:99999", ""},
		{"http://p.example:0", ""},
		{"https://p.example/a%2F", "https://p.example/a%2F" + path},
		{"https://p.example/a%2F/", "https://p.example/a%2F" + path},
		{"https://p.example/a%2Fb/", "https://p.example/a%2Fb" + path},
		{"", ""},
	} {
		d, err := ParseDestination(c.base)
		switch {
		case c.want == "" && err == nil:
			t.Errorf("%q accepted: %s", c.base, d.URL(path))
		case c.want != "" && err != nil:
			t.Errorf("%q refused: %v", c.base, err)
		case c.want != "" && d.URL(path) != c.want:
			t.Errorf("%q: %s, want %s", c.base, d.URL(path), c.want)
		}
	}
	// Each accepted form reaches PulsusDB: at its root and under a path prefix.
	for _, c := range []struct{ prefix, suffix string }{{"", "/"}, {"", "//"}, {"/pulsus", ""}, {"/pulsus", "/"}} {
		t.Run("base"+c.prefix+c.suffix, func(t *testing.T) {
			e := newEnv(t)
			var h http.Handler = e.st
			if c.prefix != "" {
				h = http.StripPrefix(c.prefix, e.st)
			}
			hs := httptest.NewServer(h)
			defer hs.Close()
			o, log := e.run(e.client(func(cfg *Config) { cfg.URL = hs.URL + c.prefix + c.suffix }), e.delivery(push5, 2, seqD02, e.m1))
			wantOutcome(t, o, Published, 0)
			eq(t, "requests", log, published("imp-1", 201))
		})
	}
	// An identifier is one escaped path segment.
	e := newEnv(t)
	e.st.AddSource(tenant, "a/b c")
	d := e.delivery(push5, 2, seqD02, e.m1)
	d.Source = "a/b c"
	o, log := e.run(e.client(), d)
	wantOutcome(t, o, Published, 0)
	if len(log) == 0 || log[0] != "PUT /api/v1/cost/sources/a/b c/manifests/1 201" {
		t.Errorf("requests %v", log)
	}
}

// TestPollSchedule pins when an import is asked for, on a test clock: 1, 2, 4
// and 8 s after the answer before, then every 10 s, and from 1 s again after a replay.
func TestPollSchedule(t *testing.T) {
	never := time.Duration(-1)
	for _, c := range []struct {
		name     string
		took     time.Duration // each question and replay takes this long
		timeout  time.Duration // poll_timeout; 0 the default
		publish  time.Duration // a question at or after this sees the import published
		loadFail int           // loads that fail before one succeeds
		byCreate bool          // the load has failed before the create
		want     string        // requests after the commit or the create, in seconds; R a replay
		kind     Kind
	}{
		{"the waits", 0, 0, 30 * time.Second, 0, false, "G1 G3 G7 G15 G25 G35", Published},
		{"from the answer before", 3 * time.Second, 0, 18 * time.Second, 0, false, "G1 G6 G13 G24", Published},
		{"a replay asked for by the create", 3 * time.Second, 0, 0, 1, true, "R0 G4", Unchanged},
		{"two replays", 3 * time.Second, 0, 0, 2, false, "G1 R4 G8 R11 G15", Published},
		{"published at the timeout", 0, 25 * time.Second, 25 * time.Second, 0, false, "G1 G3 G7 G15 G25", Published},
		{"published after it", 0, 25 * time.Second, 26 * time.Second, 0, false, "G1 G3 G7 G15 G25", Retryable},
		{"the timeout falls in a wait", 3 * time.Second, 20 * time.Second, never, 0, false, "G1 G6 G13", Retryable},
		{"no replay at the timeout", 0, 3 * time.Second, 0, 100, false, "G1 R1 G2 R2 G3", Retryable},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			d := e.delivery(push5, 2, seqD02, e.m1)
			if c.byCreate {
				e.registerRaw(e.m1)
				e.st.SetKnobs(pulsustest.Knobs{LoadFailures: c.loadFail})
				e.rawUpload(d, idD02, 1, seqD02, true)
			}
			start := e.clock.Now()
			var got []string
			k := pulsustest.Knobs{LoadFailures: c.loadFail, After: func(q pulsustest.Request) {
				if q.Method == "GET" || strings.HasSuffix(q.Path, "/replay") {
					tag := "G"
					if q.Method == "POST" {
						tag = "R"
					}
					got = append(got, fmt.Sprintf("%s%d", tag, e.clock.Now().Sub(start)/time.Second))
					e.clock.Advance(c.took)
				}
			}}
			if c.byCreate {
				k.LoadFailures = 0
			}
			if c.publish != 0 {
				k.HoldAt = "validated"
				k.Release = func() bool { return c.publish != never && e.clock.Now().Sub(start) >= c.publish }
			}
			e.st.SetKnobs(k)
			o, _ := e.run(e.client(func(cfg *Config) { cfg.PollTimeout = c.timeout }), d)
			if o.Kind != c.kind {
				t.Errorf("outcome %s, want %s", o.Kind, c.kind)
			}
			if g := strings.Join(got, " "); g != c.want {
				t.Errorf("requests %s, want %s", g, c.want)
			}
			if end := e.clock.Now().Sub(start); c.kind == Retryable && end > c.timeout+c.took {
				t.Errorf("ended at %v, past poll_timeout %v", end, c.timeout)
			}
		})
	}
}
