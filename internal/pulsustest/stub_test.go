package pulsustest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/parquet-go/parquet-go"

	"github.com/pulsusiq/costql-agent/internal/closing/closetest"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/focusfile"
	agentparquet "github.com/pulsusiq/costql-agent/internal/parquet"
)

const (
	tenant   = "acme"
	m1       = `{"mapping_version":1,"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":["mapping_version","export_time_us","row_count"]}`
	m1Again  = `{"sequence_elements":["mapping_version","export_time_us","row_count"],"datasets":["CostAndUsage"],"focus_version":"1.5","mapping_version":1.0}`
	m1Other  = `{"mapping_version":1,"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":["export_time_us"]}`
	m2       = `{"mapping_version":2,"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":["mapping_version","export_time_us","row_count"]}`
	m3       = `{"mapping_version":3,"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":["mapping_version","export_time_us","row_count"]}`
	m3Edited = `{"mapping_version":3,"focus_version":"1.5","datasets":["CostAndUsage"],"sequence_elements":["mapping_version","export_time_us","row_count"],"note":"edited"}`
	mRev     = `{"mapping_version":1,"sequence_elements":["revision"]}`
	mNone    = `{"mapping_version":1,"sequence_elements":[]}`
	scopeA   = `["A","202611","2026-11-15"]`
)

// fixture is a file of rows, with its content hash and totals computed outside the Go code.
type fixture struct {
	csv    string // a path, or the text itself when it holds a newline
	hash   string
	totals string
	rows   int
}

var (
	fx5      = fixture{"../../testdata/push5.csv", "d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e", `{"USD":{"billed":"11.691500000000","effective":"18.891500000000"}}`, 5}
	fxIM     = fixture{"../../testdata/im.csv", "0a2493de9322f1e120ac14f8f9ed375ce1cb8d06a16c0d1991ba397850c92cb0", `{"USD":{"billed":"208.548648000000","effective":"0.000000000000"}}`, 9}
	fxV      = fixture{"../../testdata/v122.csv", "8a9fc4843bf9531e3e27aa129a3d029f2abf90ff78a370bcf0bfc9ac8b528bb2", `{}`, 2}
	fxUSD100 = fixture{"BilledCost,BillingCurrency,EffectiveCost\n100,USD,100\n", "2c5200a2307d8b25cc18627d3045e4934cd34bf9968901c89e45a3fe69d63f9f", `{"USD":{"billed":"100.000000000000","effective":"100.000000000000"}}`, 1}
	fxGBP90  = fixture{"BilledCost,BillingCurrency,EffectiveCost\n90,GBP,90\n", "7f1866cc85b756b7627479c41683f3b2cf536b14c630fe6c413b28ea946b1f26", `{"GBP":{"billed":"90.000000000000","effective":"90.000000000000"}}`, 1}
	fxGBP100 = fixture{"BilledCost,BillingCurrency,EffectiveCost\n100,GBP,100\n", "fc8452f7f8e497d0982b526bb6db0e0ef11b8c98dae3d262fc041181c3819443", `{"GBP":{"billed":"100.000000000000","effective":"100.000000000000"}}`, 1}
	fxTwo    = fixture{"BilledCost,BillingCurrency,EffectiveCost\n10,USD,10\n5,GBP,4\n", "3386e41addee6a8724c3926dd8fa4d2f8a57c26e98b1fff3efc4d0d0cf9e5f3e", `{"USD":{"billed":"10.000000000000","effective":"10.000000000000"},"GBP":{"billed":"5.000000000000","effective":"4.000000000000"}}`, 2}
)

type stub struct {
	t   *testing.T
	st  *Server
	url string
}

func newStub(t *testing.T, sources ...string) *stub {
	st := New()
	for _, s := range sources {
		st.AddSource(tenant, s)
	}
	hs := httptest.NewServer(st)
	t.Cleanup(hs.Close)
	return &stub{t: t, st: st, url: hs.URL}
}

func (s *stub) req(tn, method, path, body string, hdr ...string) (int, string) {
	s.t.Helper()
	st, b, err := Do(s.t.Context(), s.url, tn, method, path, []byte(body), hdr...)
	if err != nil {
		s.t.Fatal(err)
	}
	return st, string(b)
}

func (s *stub) do(method, path, body string, hdr ...string) (int, string) {
	s.t.Helper()
	return s.req(tenant, method, path, body, hdr...)
}

func (s *stub) want(what string, gotStatus int, gotBody string, status int, fields ...string) map[string]json.RawMessage {
	s.t.Helper()
	if gotStatus != status {
		s.t.Errorf("%s: status %d, want %d (%s)", what, gotStatus, status, gotBody)
	}
	m := map[string]json.RawMessage{}
	if err := json.Unmarshal([]byte(gotBody), &m); err != nil && len(fields) > 0 {
		s.t.Errorf("%s: not a JSON object: %v (%s)", what, err, gotBody)
	}
	for i := 0; i+1 < len(fields); i += 2 {
		if got := string(m[fields[i]]); got != fields[i+1] {
			s.t.Errorf("%s: %s = %s, want %s (%s)", what, fields[i], got, fields[i+1], gotBody)
		}
	}
	return m
}

func (s *stub) manifest(src string, v int, body string) int {
	st, _ := s.do("PUT", fmt.Sprintf("/api/v1/cost/sources/%s/manifests/%d", src, v), body)
	return st
}

// parts spools a fixture at r rows a part and returns each part's bytes.
func parts(t *testing.T, fx fixture, r uint64) [][]byte {
	t.Helper()
	path := fx.csv
	if strings.Contains(path, "\n") {
		path = filepath.Join(t.TempDir(), "f.csv")
		if err := os.WriteFile(path, []byte(fx.csv), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	rd, err := focusfile.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer closetest.Close(t, rd)
	sp, err := agentparquet.Spool(context.Background(), agentparquet.OS, t.TempDir(), rd.Columns(), r, rd.Next, focus.NewSummary(rd.Columns()))
	if err != nil {
		t.Fatal(err)
	}
	var out [][]byte
	for n := 1; n <= sp.Count; n++ {
		p, _ := sp.Part(n)
		b, _ := os.ReadFile(p.Path)
		out = append(out, b)
	}
	return out
}

func shaHex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// create is a create's literal JSON.
func create(id, dataset, seq string, mv int, fx fixture, nparts int, extra string) string {
	return fmt.Sprintf(`{"delivery_id":%q,"dataset":%q,"scope":%s,"correction_style":"replacement","sequence":%s,"mapping_version":%d,"focus_version":"1.5","format":"parquet","rows_per_part":1000000,"part_count":%d,"row_count":%d,"content_hash":%q,"control_totals":%s%s}`,
		id, dataset, scopeA, seq, mv, nparts, fx.rows, fx.hash, fx.totals, extra)
}

func createsPath(src string) string { return "/api/v1/cost/sources/" + src + "/imports" }
func importPath(id string) string   { return "/api/v1/cost/imports/" + id }

// send creates an import, sends its parts and commits it, answering the create's status and import ID.
func (s *stub) send(src, body string, ps [][]byte, commit bool) (int, string) {
	s.t.Helper()
	st, b := s.do("POST", createsPath(src), body)
	var im struct {
		ID string `json:"import_id"`
	}
	if err := json.Unmarshal([]byte(b), &im); err != nil && (st == 201 || st == 200) {
		s.t.Fatalf("create %d: %v (%s)", st, err, b)
	}
	if st != 201 && st != 200 {
		return st, im.ID
	}
	for n, p := range ps {
		if st, b := s.do("PUT", fmt.Sprintf("%s/parts/%d", importPath(im.ID), n+1), string(p), "X-Pulsus-Part-SHA256", shaHex(p)); st != 200 {
			s.t.Errorf("part %d: %d %s", n+1, st, b)
		}
	}
	if commit {
		if st, b := s.do("POST", importPath(im.ID)+"/commit", ""); st != 202 {
			s.t.Errorf("commit: %d %s", st, b)
		}
	}
	return st, im.ID
}

func (s *stub) state(id string) string {
	s.t.Helper()
	_, b := s.do("GET", importPath(id), "")
	var im struct{ State string }
	if err := json.Unmarshal([]byte(b), &im); err != nil {
		s.t.Fatalf("import %s: %v (%s)", id, err, b)
	}
	return im.State
}

// importID is an answer's import_id.
func importID(t *testing.T, m map[string]json.RawMessage) string {
	t.Helper()
	var id string
	if err := json.Unmarshal(m["import_id"], &id); err != nil {
		t.Fatalf("import_id %s: %v", m["import_id"], err)
	}
	return id
}

func (s *stub) active(src, dataset string) ActiveInfo {
	return s.st.Active(tenant, src, dataset, []string{"A", "202611", "2026-11-15"})
}

func seqs(a ActiveInfo) string { b, _ := json.Marshal(a.Sequence); return string(b) }

func TestDL13(t *testing.T) {
	s := newStub(t, "gcp-main", "gcp-new")
	for i, c := range []struct {
		v      int
		body   string
		status int
	}{{1, m1, 201}, {1, m1, 200}, {1, m1Again, 200}, {1, m1Other, 409}, {1, m1, 200}, {2, m2, 201}, {1, m1, 409}, {2, m2, 200}} {
		if got := s.manifest("gcp-main", c.v, c.body); got != c.status {
			t.Errorf("request %d (version %d): %d, want %d", i+1, c.v, got, c.status)
		}
	}
	if got := s.manifest("gcp-new", 2, m2); got != 201 {
		t.Errorf("new source, version 2: %d", got)
	}
	if got := s.manifest("gcp-new", 1, m1); got != 409 {
		t.Errorf("new source, then version 1: %d", got)
	}
	st, b := s.do("POST", createsPath("gcp-new"), create("x1", "CostAndUsage", "[1,1,1]", 1, fx5, 1, ""))
	s.want("version 1 absent", st, b, 400, "errorType", `"bad_data"`)
	if got := s.manifest("gcp-new", 2, m2); got != 200 {
		t.Errorf("version 2 the newest: %d", got)
	}
}

func TestDL14(t *testing.T) {
	s := newStub(t, "gcp-main")
	s.manifest("gcp-main", 1, m1)
	s.manifest("gcp-main", 2, m2)
	if st, _ := s.send("gcp-main", create("p2", "CostAndUsage", "[2,1794736800000000,4000]", 2, fx5, 1, ""), parts(t, fx5, 1000000), true); st != 201 {
		t.Fatalf("publishing under version 2: %d", st)
	}
	st, b := s.do("POST", createsPath("gcp-main"), create("d14", "CostAndUsage", "[1,1794758400000000,4200]", 1, fx5, 1, ""))
	m := s.want("version 1, a new ID", st, b, 409, "state", `"quarantined"`, "reason", `"stale_sequence"`, "active_sequence", "[2,1794736800000000,4000]")
	id := importID(t, m)
	if im, ok := s.st.Import(id); !ok || im.State != "quarantined" {
		t.Errorf("not recorded: %+v", im)
	}
	st, b = s.do("POST", createsPath("gcp-main"), create("d14b", "CostAndUsage", "[3,1794758400000000,4200]", 3, fx5, 1, ""))
	s.want("version 3, never registered", st, b, 400, "errorType", `"bad_data"`)
}

func TestDL15(t *testing.T) {
	s := newStub(t, "gcp-main")
	s.manifest("gcp-main", 1, m1)
	s.send("gcp-main", create("d01", "CostAndUsage", "[1,1794736800000000,4000]", 1, fxGBP90, 1, ""), parts(t, fxGBP90, 1000000), true)
	ps := parts(t, fx5, 2)
	_, id := s.send("gcp-main", create("d15", "CostAndUsage", "[1,1794758400000000,4200]", 1, fx5, 3, ""), ps, false)
	s.manifest("gcp-main", 2, m2)
	st, b := s.do("POST", importPath(id)+"/commit", "")
	s.want("commit", st, b, 202)
	st, b = s.do("GET", importPath(id), "")
	s.want("at publication", st, b, 200, "state", `"quarantined"`, "reason", `"stale_sequence"`, "active_sequence", "[1,1794736800000000,4000]")
	if a := s.active("gcp-main", "CostAndUsage"); a.ImportID != "imp-1" || a.ControlTotals["GBP"].Billed != "90.000000000000" {
		t.Errorf("active %+v", a)
	}
}

func TestDL16(t *testing.T) {
	s := newStub(t, "gcp-main")
	s.manifest("gcp-main", 1, m1)
	ps := parts(t, fx5, 2)
	body := create("d16", "CostAndUsage", "[1,1794758400000000,4200]", 1, fx5, 3, "")
	st, b := s.do("POST", createsPath("gcp-main"), body)
	s.want("create", st, b, 201, "import_id", `"imp-1"`, "state", `"receiving"`, "rows_per_part", "1000000", "parts_held", "[]")
	put := func(n int, p []byte, hdr ...string) (int, string) {
		return s.do("PUT", fmt.Sprintf("%s/parts/%d", importPath("imp-1"), n), string(p), hdr...)
	}
	sha := func(p []byte) []string { return []string{"X-Pulsus-Part-SHA256", shaHex(p)} }
	st, b = put(1, ps[0], sha(ps[0])...)
	s.want("part 1", st, b, 200)
	// Headers and numbers refused, nothing stored.
	upper := strings.ToUpper(shaHex(ps[1]))
	for _, c := range []struct {
		name string
		n    int
		hdr  []string
	}{
		{"a wrong checksum", 2, sha(ps[2])},
		{"no header", 2, nil},
		{"an uppercase header", 2, []string{"X-Pulsus-Part-SHA256", upper}},
		{"a 63-digit header", 2, []string{"X-Pulsus-Part-SHA256", shaHex(ps[1])[:63]}},
		{"a non-hex header", 2, []string{"X-Pulsus-Part-SHA256", "g" + shaHex(ps[1])[1:]}},
		{"part 0", 0, sha(ps[1])},
		{"part count + 1", 4, sha(ps[1])},
	} {
		st, b := put(c.n, ps[1], c.hdr...)
		s.want(c.name, st, b, 400, "errorType", `"bad_data"`)
	}
	if im, _ := s.st.Import("imp-1"); !slices.Equal(im.PartsHeld, []int{1}) {
		t.Errorf("held after refusals: %v", im.PartsHeld)
	}
	st, b = s.do("POST", createsPath("gcp-main"), body)
	s.want("the create resent", st, b, 200, "import_id", `"imp-1"`, "state", `"receiving"`, "rows_per_part", "1000000", "parts_held", "[1]")
	for n := 2; n <= 3; n++ {
		st, b = put(n, ps[n-1], sha(ps[n-1])...)
		s.want(fmt.Sprint("part ", n), st, b, 200)
	}
	st, b = put(2, ps[1], sha(ps[1])...)
	s.want("part 2 resent with its hash", st, b, 200)
	st, b = put(2, ps[0], sha(ps[0])...)
	s.want("part 2 with another hash", st, b, 409)
	for i := 0; i < 2; i++ {
		st, b = s.do("POST", importPath("imp-1")+"/commit", "")
		s.want("commit", st, b, 202)
	}
	if s.st.Published(tenant, "gcp-main") != 1 || s.state("imp-1") != "published" {
		t.Errorf("publications %d, state %s", s.st.Published(tenant, "gcp-main"), s.state("imp-1"))
	}
	st, b = put(1, ps[0], sha(ps[0])...)
	s.want("part 1 resent after the commit", st, b, 200)
	s.st.ForgetPart("imp-1", 3)
	st, b = put(3, ps[2], sha(ps[2])...)
	s.want("part 3, removed, after the commit", st, b, 409)
	if s.state("imp-1") != "published" {
		t.Errorf("state %s", s.state("imp-1"))
	}
	// A commit before part 3.
	_, id := s.send("gcp-main", create("d16b", "CostAndUsage", "[1,1794758400000000,4300]", 1, fx5, 3, ""), ps[:2], false)
	st, b = s.do("POST", importPath(id)+"/commit", "")
	s.want("a commit before part 3", st, b, 409, "missing_parts", "[3]")
	if s.state(id) != "receiving" {
		t.Errorf("state %s", s.state(id))
	}
}

func TestDL17(t *testing.T) {
	s := newStub(t, "gcp-main", "gcp-other")
	s.manifest("gcp-main", 1, m1)
	p5 := parts(t, fx5, 1000000)
	pub := func(src, id, ds, seq string, mv int, fx fixture, ps [][]byte) string {
		t.Helper()
		st, imp := s.send(src, create(id, ds, seq, mv, fx, len(ps), ""), ps, true)
		if st != 201 {
			t.Fatalf("%s: %d", id, st)
		}
		return s.state(imp)
	}
	pub("gcp-main", "a", "CostAndUsage", "[1,1794736800000000,4000]", 1, fx5, p5)
	if got := pub("gcp-main", "b", "CostAndUsage", "[1,1794758400000000,4200]", 1, fx5, p5); got != "published" {
		t.Errorf("(1, …4200): %s", got)
	}
	s.manifest("gcp-main", 2, m2)
	if got := pub("gcp-main", "c", "CostAndUsage", "[2,1794758400000000,4200]", 2, fx5, p5); got != "published" {
		t.Errorf("(2, …4200): %s", got)
	}
	st, b := s.do("POST", createsPath("gcp-main"), create("d", "CostAndUsage", "[1,1794758400000000,4200]", 1, fx5, 1, ""))
	s.want("(1, …4200) under a new ID", st, b, 409, "reason", `"stale_sequence"`)
	st, b = s.do("POST", createsPath("gcp-main"), create("e", "CostAndUsage", "[2,5]", 2, fx5, 1, ""))
	s.want("(2, 5)", st, b, 400, "errorType", `"bad_data"`)
	if got := pub("gcp-main", "f", "SkuPrice", "[2,1794736800000000,10]", 2, fxV, parts(t, fxV, 1000000)); got != "published" {
		t.Errorf("SKU Price: %s", got)
	}
	if a := s.active("gcp-main", "CostAndUsage"); seqs(a) != "[2,1794758400000000,4200]" {
		t.Errorf("Cost and Usage active %s", seqs(a))
	}
	s.manifest("gcp-other", 1, m1)
	pub("gcp-other", "g", "CostAndUsage", "[1,5,9]", 1, fx5, p5)
	if got := pub("gcp-other", "h", "CostAndUsage", "[1,6,1]", 1, fx5, p5); got != "published" {
		t.Errorf("(1, 6, 1): %s", got)
	}
}

func TestDL18(t *testing.T) {
	s := newStub(t, "gcp-main")
	s.manifest("gcp-main", 1, m1)
	body := create("d18", "CostAndUsage", "[1,1794758400000000,4200]", 1, fx5, 1, "")
	s.send("gcp-main", body, parts(t, fx5, 1000000), true)
	st, b := s.do("POST", createsPath("gcp-main"), body)
	s.want("resent after the commit", st, b, 200, "import_id", `"imp-1"`, "state", `"published"`)
	s.manifest("gcp-main", 2, m2)
	st, b = s.do("POST", createsPath("gcp-main"), body)
	s.want("resent after version 2", st, b, 200, "import_id", `"imp-1"`, "state", `"published"`)
	other := strings.Replace(body, fx5.hash, fxIM.hash, 1)
	st, b = s.do("POST", createsPath("gcp-main"), other)
	s.want("its ID, another hash", st, b, 409, "state", `"quarantined"`, "reason", `"sequence_conflict"`, "failures", "[]", "parts_held", "[]", "control_totals", "null")
	if s.st.Published(tenant, "gcp-main") != 1 {
		t.Errorf("%d publications", s.st.Published(tenant, "gcp-main"))
	}
	// Parts that match their headers while the rows' hash differs from the declared one.
	lie := fixture{fx5.csv, fxIM.hash, fx5.totals, fx5.rows}
	for _, c := range []struct{ name, extra string }{{"production", ""}, {"validation", `,"validate_only":true,"manifest":` + m2}} {
		_, id := s.send("gcp-main", create("d18-"+c.name, "CostAndUsage", "[2,1794758400000000,4300]", 2, lie, 1, c.extra), parts(t, fx5, 1000000), true)
		st, b := s.do("GET", importPath(id), "")
		s.want(c.name, st, b, 200, "state", `"failed"`, "failures", `[{"row_ordinal":0,"column":"","check":"content_hash"}]`)
	}
	if a := s.active("gcp-main", "CostAndUsage"); a.ImportID != "imp-1" {
		t.Errorf("active %+v", a)
	}
}

func TestDL19(t *testing.T) {
	s := newStub(t, "gcp-main")
	s.manifest("gcp-main", 1, mRev)
	s.send("gcp-main", create("r3", "CostAndUsage", "[3]", 1, fxGBP90, 1, ""), parts(t, fxGBP90, 1000000), true)
	st, b := s.do("POST", createsPath("gcp-main"), create("r2", "CostAndUsage", "[2]", 1, fxGBP100, 1, ""))
	m := s.want("revision 2", st, b, 409, "state", `"quarantined"`, "reason", `"stale_sequence"`, "active_sequence", "[3]")
	id := importID(t, m)
	st, b = s.do("GET", importPath(id), "")
	s.want("its GET", st, b, 200, "state", `"quarantined"`, "active_sequence", "[3]")
	if a := s.active("gcp-main", "CostAndUsage"); a.ControlTotals["GBP"].Billed != "90.000000000000" {
		t.Errorf("November %+v", a)
	}
}

func TestDL20(t *testing.T) {
	s := newStub(t)
	s.st.AuthUser, s.st.AuthPass = "agent", "pw"
	s.st.AddSource("A", "gcp-main")
	s.st.AddSource("B", "gcp-main")
	auth := []string{"Authorization", "Basic YWdlbnQ6cHc="}
	s.req("A", "PUT", "/api/v1/cost/sources/gcp-main/manifests/1", m1, auth...)
	body := create("d20", "CostAndUsage", "[1,1794758400000000,4200]", 1, fx5, 1, "")
	req := func(method, body string, hdr ...string) (int, http.Header, string) {
		r, err := http.NewRequestWithContext(t.Context(), method, s.url+createsPath("gcp-main"), strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i+1 < len(hdr); i += 2 {
			r.Header.Add(hdr[i], hdr[i+1])
		}
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(resp.Body)
		if cerr := resp.Body.Close(); cerr != nil {
			t.Error(cerr)
		}
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, resp.Header, string(b)
	}
	if st, h, b := req("POST", body, "X-Scope-OrgID", "A"); st != 401 || b != "unauthorized" || h.Get("WWW-Authenticate") != "Basic" {
		t.Errorf("without credentials: %d %q %v", st, b, h)
	}
	if st, _, b := req("POST", body, "X-Scope-OrgID", "A", "X-Scope-OrgID", "A", auth[0], auth[1]); st != 400 || b != `{"error":"invalid X-Scope-OrgID","errorType":"bad_data","status":"error"}` {
		t.Errorf("X-Scope-OrgID twice: %d %s", st, b)
	}
	if st, h, b := req("GET", ""); st != 405 || b != "" || h.Get("Allow") != "POST" {
		t.Errorf("GET on the create path: %d %q %v", st, b, h)
	}
	st, b := s.req("A", "POST", createsPath("gcp-main"), body, auth...)
	if st != 201 {
		t.Fatalf("create as A: %d %s", st, b)
	}
	st, b = s.req("B", "GET", importPath("imp-1"), "", auth...)
	s.want("B's GET of A's import", st, b, 404, "errorType", `"not_found"`)
	st, b = s.req("A", "GET", importPath("imp-1"), "", auth...)
	s.want("A's GET of its import", st, b, 200, "state", `"receiving"`)
}

func TestDL21(t *testing.T) {
	s := newStub(t, "gcp-main")
	s.manifest("gcp-main", 1, m1)
	s.send("gcp-main", create("a", "CostAndUsage", "[1,1794736800000000,4000]", 1, fxUSD100, 1, ""), parts(t, fxUSD100, 1000000), true)
	failure := strings.Replace(create("v1", "CostAndUsage", "[1,1794758400000000,4200]", 1, fx5, 0, `,"source_failure":"V1"`), `"part_count":0,"row_count":5`, `"part_count":0,"row_count":0`, 1)
	st, b := s.do("POST", createsPath("gcp-main"), failure)
	s.want("failure record", st, b, 201, "import_id", `"imp-2"`, "state", `"failed"`, "reason", `"V1"`)
	imps := s.st.Imports(tenant, "gcp-main")
	if len(imps) != 2 || imps[1].State != "failed" || imps[1].Reason != "V1" || !slices.Equal(imps[1].Sequence, []uint64{1, 1794758400000000, 4200}) {
		t.Errorf("imports %+v", imps)
	}
	if a := s.active("gcp-main", "CostAndUsage"); seqs(a) != "[1,1794736800000000,4000]" || a.ControlTotals["USD"].Billed != "100.000000000000" {
		t.Errorf("active %+v", a)
	}
	st, b = s.do("POST", createsPath("gcp-main"), failure)
	s.want("resent", st, b, 200, "import_id", `"imp-2"`, "state", `"failed"`)
}

func TestDL22(t *testing.T) {
	s := newStub(t, "gcp-main")
	s.manifest("gcp-main", 1, m1)
	s.send("gcp-main", create("a", "CostAndUsage", "[1,1794736800000000,4000]", 1, fxUSD100, 1, ""), parts(t, fxUSD100, 1000000), true)
	s.manifest("gcp-main", 2, m2)
	p5 := parts(t, fx5, 1000000)
	validate := func(seq string, mv int, man string) (int, string) {
		return s.send("gcp-main", create("v-"+seq+man, "CostAndUsage", seq, mv, fx5, 1, `,"validate_only":true,"manifest":`+man), p5, true)
	}
	st, id := validate("[3,1794758400000000,4200]", 3, m3)
	if st != 201 {
		t.Fatalf("validation: %d", st)
	}
	st2, b := s.do("GET", importPath(id), "")
	s.want("validated", st2, b, 200, "state", `"validated"`, "control_totals", fx5.totals)
	st, b = s.do("POST", createsPath("gcp-main"), create("v-again", "CostAndUsage", "[3,1794758400000000,4200]", 3, fx5, 1, `,"validate_only":true,"manifest":`+m3))
	s.want("resent", st, b, 200, "import_id", `"`+id+`"`, "state", `"validated"`, "control_totals", fx5.totals)
	st, id2 := validate("[3,1794758400000000,4200]", 3, m3Edited)
	if st != 201 || id2 == id {
		t.Errorf("edited manifest: %d %s", st, id2)
	}
	for _, c := range []struct{ name, seq string }{{"version 1, below the newest", "[1,1794758400000000,4200]"}, {"below the active sequence", "[2,1,1]"}} {
		mv := 2
		if strings.HasPrefix(c.seq, "[1,") {
			mv = 1
		}
		if _, vid := validate(c.seq, mv, m1); s.state(vid) != "validated" {
			t.Errorf("%s: %s", c.name, s.state(vid))
		}
	}
	if a := s.active("gcp-main", "CostAndUsage"); seqs(a) != "[1,1794736800000000,4000]" || s.st.Published(tenant, "gcp-main") != 1 {
		t.Errorf("after validations: active %s, %d publications", seqs(a), s.st.Published(tenant, "gcp-main"))
	}
	_, pid := s.send("gcp-main", create("prod", "CostAndUsage", "[2,1794758400000000,4200]", 2, fx5, 1, ""), p5, true)
	if s.state(pid) != "published" {
		t.Errorf("production import %s", s.state(pid))
	}
	empty := fixture{"BilledCost,BillingCurrency,EffectiveCost\n", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "{}", 0}
	_, eid := s.send("gcp-main", create("v-empty", "CostAndUsage", "[3,1,0]", 3, empty, 0, `,"validate_only":true,"manifest":`+m3), nil, true)
	st, b = s.do("GET", importPath(eid), "")
	s.want("an empty validation", st, b, 200, "state", `"validated"`, "control_totals", "{}", "failures", "[]", "reason", "null", "active_sequence", "[2,1794758400000000,4200]", "replay_eligible", "false")
	if got := s.manifest("gcp-main", 3, m3); got != 201 {
		t.Errorf("PUT manifests/3 after the validations: %d", got)
	}
}

// TestRules exercises each condition of the version fence and the sequence rule alone, against an active (1, 5, 9) under version 1.
func TestRules(t *testing.T) {
	p5 := parts(t, fx5, 1000000)
	pIM := parts(t, fxIM, 1000000)
	type env struct {
		*stub
		n int
	}
	setup := func(t *testing.T) *env {
		s := &env{stub: newStub(t, "gcp-main")}
		s.manifest("gcp-main", 1, m1)
		if st, _ := s.send("gcp-main", create("active", "CostAndUsage", "[1,5,9]", 1, fx5, 1, ""), p5, true); st != 201 {
			t.Fatal("setup")
		}
		return s
	}
	unchanged := func(s *env) {
		s.t.Helper()
		a := s.active("gcp-main", "CostAndUsage")
		if a.ImportID != "imp-1" || seqs(a) != "[1,5,9]" || a.ControlTotals["USD"].Billed != "11.691500000000" {
			s.t.Errorf("active %+v", a)
		}
	}
	createAns := func(s *env, seq string, mv int, fx fixture, extra string) (int, string) {
		s.n++
		return s.do("POST", createsPath("gcp-main"), create(fmt.Sprint("id-", s.n), "CostAndUsage", seq, mv, fx, 1, extra))
	}
	t.Run("create: version 1 after version 2, nothing of 2 published", func(t *testing.T) {
		s := setup(t)
		s.manifest("gcp-main", 2, m2)
		st, b := createAns(s, "[1,5,10]", 1, fx5, "")
		s.want("fence", st, b, 409, "reason", `"stale_sequence"`, "active_sequence", "[1,5,9]")
		unchanged(s)
	})
	t.Run("create: (1, 5, 8)", func(t *testing.T) {
		s := setup(t)
		st, b := createAns(s, "[1,5,8]", 1, fx5, "")
		m := s.want("lower", st, b, 409, "reason", `"stale_sequence"`, "active_sequence", "[1,5,9]")
		id := importID(t, m)
		if im, ok := s.st.Import(id); !ok || im.State != "quarantined" {
			t.Errorf("not recorded")
		}
		unchanged(s)
	})
	for _, c := range []struct{ seq string }{{"[1,5,10]"}, {"[1,6,1]"}, {"[2,0,0]"}} {
		t.Run("create: "+c.seq+" publishes", func(t *testing.T) {
			s := setup(t)
			mv := 1
			if c.seq == "[2,0,0]" {
				s.manifest("gcp-main", 2, m2)
				mv = 2
			}
			s.n++
			_, id := s.send("gcp-main", create("up", "CostAndUsage", c.seq, mv, fx5, 1, ""), p5, true)
			if s.state(id) != "published" || seqs(s.active("gcp-main", "CostAndUsage")) != c.seq {
				t.Errorf("%s %s", s.state(id), seqs(s.active("gcp-main", "CostAndUsage")))
			}
		})
	}
	for _, c := range []struct {
		name string
		fx   fixture
	}{{"another hash", fxIM}, {"the same hash", fx5}} {
		t.Run("create: a new ID at (1, 5, 9), "+c.name, func(t *testing.T) {
			s := setup(t)
			st, b := createAns(s, "[1,5,9]", 1, c.fx, "")
			s.want("equal", st, b, 409, "reason", `"sequence_conflict"`)
			unchanged(s)
		})
	}
	for _, c := range []struct {
		name, seq string
		v2        bool
	}{{"below the fence", "[1,5,10]", true}, {"below the active sequence", "[1,5,8]", false}} {
		t.Run("failure record: "+c.name, func(t *testing.T) {
			s := setup(t)
			if c.v2 {
				s.manifest("gcp-main", 2, m2)
			}
			st, b := createAns(s, c.seq, 1, fx5, `,"source_failure":"V1"`)
			m := s.want("failure record", st, b, 409, "reason", `"stale_sequence"`)
			id := importID(t, m)
			if _, ok := s.st.Import(id); !ok {
				t.Error("not recorded")
			}
			unchanged(s)
		})
	}
	for _, path := range []string{"commit", "replay"} {
		for _, cond := range []string{"fence", "rule"} {
			t.Run("publication after "+path+": "+cond, func(t *testing.T) {
				s := setup(t)
				if path == "replay" {
					s.st.SetKnobs(Knobs{LoadFailures: 1})
				}
				_, id := s.send("gcp-main", create("late", "CostAndUsage", "[1,5,10]", 1, fx5, 1, ""), p5, path == "replay")
				if path == "replay" && s.state(id) != "failed" {
					t.Fatalf("state %s", s.state(id))
				}
				var want ActiveInfo
				if cond == "fence" {
					s.manifest("gcp-main", 2, m2)
					want = s.active("gcp-main", "CostAndUsage")
				} else {
					s.send("gcp-main", create("higher", "CostAndUsage", "[1,5,11]", 1, fxIM, 1, ""), pIM, true)
					want = s.active("gcp-main", "CostAndUsage")
				}
				st, b := s.do("POST", importPath(id)+"/"+path, "")
				s.want(path, st, b, 202)
				st, b = s.do("GET", importPath(id), "")
				s.want("GET", st, b, 200, "state", `"quarantined"`, "reason", `"stale_sequence"`)
				if a := s.active("gcp-main", "CostAndUsage"); a.ImportID != want.ImportID || seqs(a) != seqs(want) || a.ControlTotals["USD"] != want.ControlTotals["USD"] {
					t.Errorf("active %+v, want %+v", a, want)
				}
			})
		}
	}
	t.Run("a second scope", func(t *testing.T) {
		s := setup(t)
		other := strings.Replace(create("other-scope", "CostAndUsage", "[1,0,0]", 1, fx5, 1, ""), scopeA, `["A","202611","2026-11-16"]`, 1)
		_, id := s.send("gcp-main", other, p5, true)
		if s.state(id) != "published" {
			t.Errorf("second scope %s", s.state(id))
		}
		unchanged(s)
		if a := s.st.Active(tenant, "gcp-main", "CostAndUsage", []string{"A", "202611", "2026-11-16"}); a.ImportID != id {
			t.Errorf("second scope active %+v", a)
		}
	})
	for _, c := range []struct {
		name, seq string
		mv        int
	}{{"below the fence", "[1,5,10]", 1}, {"below the active sequence", "[2,5,8]", 2}} {
		t.Run("validation: "+c.name, func(t *testing.T) {
			s := setup(t)
			s.manifest("gcp-main", 2, m2)
			_, id := s.send("gcp-main", create("val", "CostAndUsage", c.seq, c.mv, fx5, 1, `,"validate_only":true,"manifest":`+m1), p5, true)
			if s.state(id) != "validated" {
				t.Errorf("%s", s.state(id))
			}
			unchanged(s)
		})
	}
}

func TestStep3(t *testing.T) {
	ps := parts(t, fx5, 2)
	two := parts(t, fxTwo, 1000000)
	s := newStub(t, "gcp-main")
	s.manifest("gcp-main", 1, m1)
	n := 0
	check := func(name string, fx fixture, ps [][]byte, want string) {
		t.Helper()
		n++
		_, id := s.send("gcp-main", create(fmt.Sprint("s3-", n), "CostAndUsage", fmt.Sprintf("[1,1,%d]", n), 1, fx, len(ps), ""), ps, true)
		st, b := s.do("GET", importPath(id), "")
		if want == "" {
			s.want(name, st, b, 200, "state", `"published"`)
			return
		}
		s.want(name, st, b, 200, "state", `"failed"`, "failures", `[{"row_ordinal":0,"column":"","check":"`+want+`"}]`)
	}
	check("correct", fx5, ps, "")
	more := fx5
	more.rows++
	check("row_count one higher", more, ps, "row_count")
	off := fx5
	off.totals = `{"USD":{"billed":"11.691500000001","effective":"18.891500000000"}}`
	check("billed off", off, ps, "control_totals")
	off.totals = `{"USD":{"billed":"11.691500000000","effective":"18.891499999999"}}`
	check("effective off", off, ps, "control_totals")
	moved := fxTwo
	moved.totals = `{"USD":{"billed":"10.000000000001","effective":"10.000000000000"},"GBP":{"billed":"4.999999999999","effective":"4.000000000000"}}`
	check("billed moved between currencies", moved, two, "control_totals")
	moved.totals = `{"USD":{"billed":"10.000000000000","effective":"9.999999999999"},"GBP":{"billed":"5.000000000000","effective":"4.000000000001"}}`
	check("effective moved between currencies", moved, two, "control_totals")
	_, id := s.send("gcp-main", create("digests", "CostAndUsage", "[1,2,0]", 1, fx5, 3, ""), ps[:1], false)
	im, _ := s.st.Import(id)
	// The digests of push5.csv's first two lines, computed outside the Go code.
	if !slices.Equal(im.Digests, []string{"188d8ee0e62d527075f49ff898dc0eb0810c79a94e921e0ef7343db4a7ab815f", "7a9704019b9214aa703b7542de84fe1f93ae149e0fe383a84a584a41d7895f75"}) {
		t.Errorf("digests at receipt %v", im.Digests)
	}
}

func TestUnsequenced(t *testing.T) {
	s := newStub(t, "gcp-main")
	s.manifest("gcp-main", 1, mNone)
	_, a := s.send("gcp-main", create("u1", "CostAndUsage", "[]", 1, fx5, 1, ""), parts(t, fx5, 1000000), true)
	_, b := s.send("gcp-main", create("u2", "CostAndUsage", "[]", 1, fxIM, 1, ""), parts(t, fxIM, 1000000), true)
	if s.state(a) != "superseded" || s.state(b) != "published" {
		t.Errorf("states %s %s", s.state(a), s.state(b))
	}
	if act := s.active("gcp-main", "CostAndUsage"); act.ImportID != b || !act.Unsequenced {
		t.Errorf("active %+v", act)
	}
	for _, c := range []struct {
		a, b []uint64
		want int
	}{{[]uint64{1, 5}, []uint64{1, 4, 9}, 1}, {[]uint64{1, 3}, []uint64{1, 4, 9}, -1}, {[]uint64{1, 4}, []uint64{1, 4, 9}, -1}, {[]uint64{1, 4, 9}, []uint64{1, 4}, 1}, {nil, nil, 0}} {
		if got := cmpSeq(c.a, c.b); got != c.want {
			t.Errorf("cmpSeq(%v, %v) = %d, want %d", c.a, c.b, got, c.want)
		}
	}
	s.manifest("gcp-main", 2, m2)
	if _, c := s.send("gcp-main", create("u3", "CostAndUsage", "[2,1,1]", 2, fx5, 1, ""), parts(t, fx5, 1000000), true); s.state(c) != "published" {
		t.Errorf("a sequenced delivery after unsequenced ones: %s", s.state(c))
	}
}

// v122Part writes v1.22's two rows with parquet-go directly.
func v122Part(t *testing.T) []byte {
	schema := parquet.NewSchema("CostAndUsage", parquet.Group{
		"BilledCost":        parquet.Optional(parquet.Decimal(12, 38, parquet.FixedLenByteArrayType(16))),
		"ChargePeriodStart": parquet.Optional(parquet.TimestampAdjusted(parquet.Microsecond, true)),
		"ServiceName":       parquet.Optional(parquet.String()),
		"x_AgentRule":       parquet.Optional(parquet.String()),
	})
	dec := func(hexs string) parquet.Value {
		b, _ := hex.DecodeString(hexs)
		return parquet.FixedLenByteArrayValue(b)
	}
	us := int64(1794736800000000) // 2026-11-15T10:00:00Z
	rows := []parquet.Row{
		{dec("00000000000000000000098cb8c52800").Level(0, 1, 0), parquet.Int64Value(us).Level(0, 1, 1), parquet.ByteArrayValue([]byte("Compute Engine")).Level(0, 1, 2), parquet.ByteArrayValue([]byte("R1")).Level(0, 1, 3)},
		{dec("fffffffffffffffffffffffdabf41c00").Level(0, 1, 0), parquet.Int64Value(us).Level(0, 1, 1), parquet.NullValue().Level(0, 0, 2), parquet.ByteArrayValue([]byte("R2")).Level(0, 1, 3)},
	}
	var buf bytes.Buffer
	w := parquet.NewWriter(&buf, schema)
	if _, err := w.WriteRows(rows); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestV122Part(t *testing.T) {
	s := newStub(t, "gcp-main")
	p := v122Part(t)
	for _, c := range []struct {
		hash, want string
	}{{fxV.hash, "validated"}, {fxIM.hash, "failed"}} {
		fx := fixture{"", c.hash, "{}", 2}
		_, id := s.send("gcp-main", create("v-"+c.hash, "CostAndUsage", "[1,1,1]", 1, fx, 1, `,"validate_only":true,"manifest":`+m1), [][]byte{p}, true)
		if got := s.state(id); got != c.want {
			t.Errorf("against %s: %s, want %s", c.hash[:8], got, c.want)
		}
	}
}
