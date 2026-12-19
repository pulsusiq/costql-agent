// Package pulsustest is a test PulsusDB: the import endpoints of CostQL v1.22
// part 1 §8 ("Pushed deliveries", "Provider sequence", the import lifecycle),
// with knobs for the verdicts it does not compute. Only tests import it.
package pulsustest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gowebpki/jcs"
	"github.com/pulsusiq/costql-agent/internal/closing"
)

// Failure is one failing row, column and check.
type Failure struct {
	RowOrdinal uint64 `json:"row_ordinal"`
	Column     string `json:"column"`
	Check      string `json:"check"`
}

// Totals are one currency's control totals as text.
type Totals struct {
	Billed    string `json:"billed"`
	Effective string `json:"effective"`
}

// Match selects requests by method and a path pattern (a regular expression
// matched against the whole path), for Times requests (0: every one).
type Match struct {
	Method string
	Path   string
	Times  int
}

// Inject answers a matching request with Status and Body without acting on it;
// Status 0 closes the connection.
type Inject struct {
	Match
	Status int
	Body   []byte
	Header map[string]string
}

// Delay holds a matching answer this long before its headers.
type Delay struct {
	Match
	D time.Duration
}

// Trickle sends a matching answer's body in Pieces pieces, Gap apart.
type Trickle struct {
	Match
	Pieces int
	Gap    time.Duration
}

// Gate holds a matching answer until Release is closed.
type Gate struct {
	Match
	Release chan struct{}
}

// Forget removes part Part once stored: on its first receipt, or on every receipt.
type Forget struct {
	Part  int
	Every bool
}

// Request is one handled request, given to Knobs.After.
type Request struct {
	N             int
	Method        string
	Path          string
	Status        int
	Header        http.Header
	ContentLength int64
	Body          []byte
}

// Knobs drive what the stub does not decide itself.
type Knobs struct {
	Failures     []Failure   // import-check failures reported at step 3
	LoadFailures int         // replay-eligible failures before a load succeeds
	HoldAt       string      // staged, validated, loaded or ready: an import stops there until cleared
	Release      func() bool // when set, HoldAt holds only while it answers false: a publication at a given time
	Inject       []Inject
	Drop         []int // request ordinals acted on and left unanswered, the connection closed
	Corrupt      int   // part n's first receipt has one byte flipped before the checksum
	Delay        []Delay
	Stall        []Match // headers and half the body sent, the rest held
	Trickle      []Trickle
	Gate         []Gate
	Forget       []Forget
	After        func(Request) // called after each request is acted on, before its answer
}

// ImportInfo is an import as the stub holds it.
type ImportInfo struct {
	ID            string
	Tenant        string
	Source        string
	Dataset       string
	Scope         []string
	State         string
	Reason        string
	Sequence      []uint64
	RowsPerPart   uint64
	PartsHeld     []int
	Digests       []string // row digests taken at receipt, parts by number
	ControlTotals map[string]Totals
	Failures      []Failure
	ValidateOnly  bool
}

// ActiveInfo is a scope's active publication.
type ActiveInfo struct {
	ImportID      string
	Sequence      []uint64
	Unsequenced   bool
	ControlTotals map[string]Totals
}

type manifestRec struct {
	sha   string
	elems int
	body  []byte
}

type active struct {
	imp         *imp
	unsequenced bool
}

type source struct {
	tenant, id string
	manifests  map[uint64]manifestRec
	newest     uint64
	registered bool
	byDelivery map[string]*imp
	byCheck    map[string]*imp // validation imports
	active     map[string]*active
	published  int
}

type part struct {
	sha     string
	digests [][32]byte
	sums    map[string][2]*big.Int
	bad     bool
}

type createReq struct {
	DeliveryID      string            `json:"delivery_id"`
	Dataset         string            `json:"dataset"`
	Scope           []string          `json:"scope"`
	CorrectionStyle string            `json:"correction_style"`
	Sequence        []uint64          `json:"sequence"`
	MappingVersion  *uint64           `json:"mapping_version"`
	FocusVersion    string            `json:"focus_version"`
	Format          string            `json:"format"`
	RowsPerPart     uint64            `json:"rows_per_part"`
	PartCount       int               `json:"part_count"`
	RowCount        uint64            `json:"row_count"`
	ContentHash     string            `json:"content_hash"`
	ControlTotals   map[string]Totals `json:"control_totals"`
	ValidateOnly    bool              `json:"validate_only"`
	Manifest        json.RawMessage   `json:"manifest"`
	SourceFailure   string            `json:"source_failure"`
}

type imp struct {
	id             string
	src            *source
	c              createReq
	elems          int
	state          string
	reason         string
	failures       []Failure
	replayEligible bool
	parts          map[int]*part
	totals         map[string]Totals
}

// Server is the test PulsusDB, an http.Handler.
type Server struct {
	AuthUser, AuthPass string

	mu      sync.Mutex
	knobs   Knobs
	left    map[*Match]int
	tenants map[string]map[string]*source
	byID    map[string]*imp
	n       int
	log     []string
	inAfter bool
}

// New is an empty stub with no sources.
func New() *Server {
	return &Server{tenants: map[string]map[string]*source{}, byID: map[string]*imp{}, left: map[*Match]int{}}
}

// AddSource registers a cost source of a tenant (PulsusDB's AT118; the agent registers none).
func (s *Server) AddSource(tenant, id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tenants[tenant] == nil {
		s.tenants[tenant] = map[string]*source{}
	}
	s.tenants[tenant][id] = &source{tenant: tenant, id: id, manifests: map[uint64]manifestRec{},
		byDelivery: map[string]*imp{}, byCheck: map[string]*imp{}, active: map[string]*active{}}
}

// SetKnobs replaces every knob.
func (s *Server) SetKnobs(k Knobs) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.knobs = k
	s.left = map[*Match]int{}
}

// Update changes knobs in place; counts already used stay used.
func (s *Server) Update(f func(*Knobs)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f(&s.knobs)
}

// Log is "METHOD path status" per request, in order.
func (s *Server) Log() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.log)
}

// Published counts the publications of a source.
func (s *Server) Published(tenant, src string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if so := s.tenants[tenant][src]; so != nil {
		return so.published
	}
	return 0
}

// Import is the import with this ID.
func (s *Server) Import(id string) (ImportInfo, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	im := s.byID[id]
	if im == nil {
		return ImportInfo{}, false
	}
	return im.info(), true
}

// Imports lists a source's imports in creation order.
func (s *Server) Imports(tenant, src string) []ImportInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []ImportInfo
	for _, im := range s.byID {
		if im.src.tenant == tenant && im.src.id == src {
			out = append(out, im.info())
		}
	}
	sort.Slice(out, func(i, j int) bool { return idNum(out[i].ID) < idNum(out[j].ID) })
	return out
}

func idNum(id string) int {
	n, _ := strconv.Atoi(strings.TrimPrefix(id, "imp-"))
	return n
}

// Active is a scope's active publication; the zero value when it has none.
func (s *Server) Active(tenant, src, dataset string, scope []string) ActiveInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	so := s.tenants[tenant][src]
	if so == nil {
		return ActiveInfo{}
	}
	a := so.active[scopeKey(dataset, scope)]
	if a == nil {
		return ActiveInfo{}
	}
	return ActiveInfo{ImportID: a.imp.id, Sequence: slices.Clone(a.imp.c.Sequence), Unsequenced: a.unsequenced, ControlTotals: a.imp.totals}
}

// ForgetPart removes part n of an import, as a test's call.
func (s *Server) ForgetPart(id string, n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if im := s.byID[id]; im != nil {
		delete(im.parts, n)
	}
}

func (im *imp) info() ImportInfo {
	inf := ImportInfo{ID: im.id, Tenant: im.src.tenant, Source: im.src.id, Dataset: im.c.Dataset, Scope: slices.Clone(im.c.Scope),
		State: im.state, Reason: im.reason, Sequence: slices.Clone(im.c.Sequence), RowsPerPart: im.c.RowsPerPart,
		PartsHeld: im.held(), ControlTotals: im.totals, Failures: slices.Clone(im.failures), ValidateOnly: im.c.ValidateOnly}
	for _, n := range inf.PartsHeld {
		for _, d := range im.parts[n].digests {
			inf.Digests = append(inf.Digests, hex.EncodeToString(d[:]))
		}
	}
	return inf
}

func (im *imp) held() []int {
	out := []int{}
	for n := range im.parts {
		out = append(out, n)
	}
	sort.Ints(out)
	return out
}

func scopeKey(dataset string, scope []string) string {
	return dataset + "\x00" + strings.Join(scope, "\x00")
}

var tenantRE = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,150}$`)

type answer struct {
	status int
	header map[string]string
	body   []byte
	close  bool
}

func errAnswer(status int, typ, msg string) answer {
	b, _ := json.Marshal(map[string]string{"status": "error", "errorType": typ, "error": msg})
	return answer{status: status, body: b}
}

func (s *Server) matches(m *Match, method, path string) bool {
	if m.Method != "" && m.Method != method {
		return false
	}
	if m.Path != "" && !regexp.MustCompile("^(?:"+m.Path+")$").MatchString(path) {
		return false
	}
	if m.Times == 0 {
		return true
	}
	if s.left[m] >= m.Times {
		return false
	}
	s.left[m]++
	return true
}

// ServeHTTP handles one request under the stub's lock, then writes its answer.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	s.mu.Lock()
	s.n++
	n := s.n
	var a answer
	injected := false
	for i := range s.knobs.Inject {
		in := &s.knobs.Inject[i]
		if s.matches(&in.Match, r.Method, r.URL.Path) {
			a, injected = answer{status: in.Status, header: in.Header, body: in.Body, close: in.Status == 0}, true
			break
		}
	}
	if !injected {
		a = s.handle(r, body)
	}
	s.log = append(s.log, fmt.Sprintf("%s %s %d", r.Method, r.URL.Path, a.status))
	drop := slices.Contains(s.knobs.Drop, n)
	var delay time.Duration
	for i := range s.knobs.Delay {
		if d := &s.knobs.Delay[i]; s.matches(&d.Match, r.Method, r.URL.Path) {
			delay = d.D
		}
	}
	stall := false
	for i := range s.knobs.Stall {
		if s.matches(&s.knobs.Stall[i], r.Method, r.URL.Path) {
			stall = true
		}
	}
	var trickle *Trickle
	for i := range s.knobs.Trickle {
		if t := &s.knobs.Trickle[i]; s.matches(&t.Match, r.Method, r.URL.Path) {
			trickle = t
		}
	}
	var gate chan struct{}
	for i := range s.knobs.Gate {
		if g := &s.knobs.Gate[i]; s.matches(&g.Match, r.Method, r.URL.Path) {
			gate = g.Release
		}
	}
	after := s.knobs.After
	if s.inAfter {
		after = nil
	}
	if after != nil {
		s.inAfter = true
	}
	s.mu.Unlock()
	if after != nil {
		after(Request{N: n, Method: r.Method, Path: r.URL.Path, Status: a.status, Header: r.Header.Clone(), ContentLength: r.ContentLength, Body: body})
		s.mu.Lock()
		s.inAfter = false
		s.mu.Unlock()
	}
	ctx := r.Context()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return
		}
	}
	if drop || a.close {
		closeConn(w)
		return
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return
		}
	}
	for k, v := range a.header {
		w.Header().Set(k, v)
	}
	if len(a.body) > 0 && w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/json")
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(a.body)))
	w.WriteHeader(a.status)
	fl, _ := w.(http.Flusher)
	switch {
	case stall:
		if _, err := w.Write(a.body[:len(a.body)/2]); err != nil {
			return // the client has gone; nothing is left to answer
		}
		fl.Flush()
		<-ctx.Done()
	case trickle != nil && trickle.Pieces > 1:
		size := (len(a.body) + trickle.Pieces - 1) / trickle.Pieces
		for off := 0; off < len(a.body); off += size {
			if off > 0 {
				select {
				case <-time.After(trickle.Gap):
				case <-ctx.Done():
					return
				}
			}
			if _, err := w.Write(a.body[off:min(off+size, len(a.body))]); err != nil {
				return // the client has gone; nothing is left to answer
			}
			fl.Flush()
		}
	default:
		if _, err := w.Write(a.body); err != nil {
			return // the client has gone; nothing is left to answer
		}
	}
}

func closeConn(w http.ResponseWriter) {
	if hj, ok := w.(http.Hijacker); ok {
		if c, _, err := hj.Hijack(); err == nil {
			_ = c.Close() // dropping the connection is the answer: a failed close has dropped it too
		}
	}
}

// route gives the method an endpoint allows and its parts, each segment of the escaped path unescaped.
func route(path string) (allow string, p []string) {
	rest, ok := strings.CutPrefix(path, "/api/v1/cost/")
	if !ok {
		return "", nil
	}
	p = strings.Split(rest, "/")
	for i, seg := range p {
		var err error
		if p[i], err = url.PathUnescape(seg); err != nil {
			return "", nil
		}
	}
	switch {
	case len(p) == 4 && p[0] == "sources" && p[2] == "manifests":
		return http.MethodPut, p
	case len(p) == 3 && p[0] == "sources" && p[2] == "imports":
		return http.MethodPost, p
	case len(p) == 4 && p[0] == "imports" && p[2] == "parts":
		return http.MethodPut, p
	case len(p) == 3 && p[0] == "imports" && (p[2] == "commit" || p[2] == "replay"):
		return http.MethodPost, p
	case len(p) == 2 && p[0] == "imports":
		return http.MethodGet, p
	}
	return "", nil
}

func (s *Server) handle(r *http.Request, body []byte) answer {
	allow, p := route(r.URL.EscapedPath())
	if allow == "" {
		return errAnswer(404, "not_found", "no such endpoint")
	}
	if r.Method != allow {
		return answer{status: 405, header: map[string]string{"Allow": allow}}
	}
	if s.AuthUser != "" {
		u, pw, ok := r.BasicAuth()
		if !ok || u != s.AuthUser || pw != s.AuthPass {
			return answer{status: 401, header: map[string]string{"WWW-Authenticate": "Basic", "Content-Type": "text/plain"}, body: []byte("unauthorized")}
		}
	}
	ts := r.Header.Values("X-Scope-OrgID")
	if len(ts) != 1 || !tenantRE.MatchString(ts[0]) {
		return errAnswer(400, "bad_data", "invalid X-Scope-OrgID")
	}
	tenant := s.tenants[ts[0]]
	if p[0] == "sources" {
		so := tenant[p[1]]
		if so == nil {
			return errAnswer(404, "not_found", "no such source")
		}
		if p[2] == "manifests" {
			return s.manifest(so, p[3], body)
		}
		return s.create(so, body)
	}
	im := s.byID[p[1]]
	if im == nil || tenant == nil || tenant[im.src.id] != im.src {
		return errAnswer(404, "not_found", "no such import")
	}
	switch {
	case len(p) == 4:
		return s.part(im, p[3], r.Header.Values("X-Pulsus-Part-SHA256"), body)
	case len(p) == 2:
		if im.state != "receiving" && !final(im) {
			s.advance(im)
		}
		return importAnswer(200, im)
	case p[2] == "commit":
		return s.commit(im)
	default:
		return s.replay(im)
	}
}

func final(im *imp) bool {
	switch im.state {
	case "published", "superseded", "failed", "quarantined":
		return true
	case "validated":
		return im.c.ValidateOnly
	}
	return false
}

// canonicalSHA is the SHA-256 of a JSON text's RFC 8785 form.
func canonicalSHA(raw []byte) (string, error) {
	c, err := jcs.Transform(raw)
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(c)
	return hex.EncodeToString(h[:]), nil
}

func manifestElems(raw []byte) (int, error) {
	var m struct {
		SequenceElements []string `json:"sequence_elements"`
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return 0, err
	}
	return len(m.SequenceElements), nil
}

func (s *Server) manifest(so *source, vs string, body []byte) answer {
	v, err := strconv.ParseUint(vs, 10, 64)
	if err != nil {
		return errAnswer(400, "bad_data", "mapping version")
	}
	sha, err := canonicalSHA(body)
	if err != nil {
		return errAnswer(400, "bad_data", "manifest is not JSON")
	}
	elems, err := manifestElems(body)
	if err != nil {
		return errAnswer(400, "bad_data", "manifest")
	}
	ok := map[string]uint64{"mapping_version": v}
	switch {
	case !so.registered || v > so.newest:
		so.manifests[v] = manifestRec{sha: sha, elems: elems, body: body}
		so.newest, so.registered = v, true
		b, _ := json.Marshal(ok)
		return answer{status: 201, body: b}
	case v == so.newest && so.manifests[v].sha == sha:
		b, _ := json.Marshal(ok)
		return answer{status: 200, body: b}
	default:
		return errAnswer(409, "conflict", "manifest version refused")
	}
}

// cmpSeq compares element by element, the first unequal element deciding; of
// two that agree as far as the shorter goes (an unsequenced publication has no
// elements), the longer is higher.
func cmpSeq(a, b []uint64) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case len(a) > len(b):
		return 1
	case len(a) < len(b):
		return -1
	}
	return 0
}

// gate applies the version fence, then the sequence rule; "" admits.
func (so *source) gate(im *imp) string {
	if *im.c.MappingVersion < so.newest {
		return "stale_sequence"
	}
	if im.elems == 0 {
		return ""
	}
	if a := so.active[scopeKey(im.c.Dataset, im.c.Scope)]; a != nil {
		switch cmpSeq(im.c.Sequence, a.imp.c.Sequence) {
		case -1:
			return "stale_sequence"
		case 0:
			return "sequence_conflict"
		}
	}
	return ""
}

func (s *Server) create(so *source, body []byte) answer {
	var c createReq
	if err := json.Unmarshal(body, &c); err != nil || c.DeliveryID == "" || c.Dataset == "" || c.MappingVersion == nil || c.ContentHash == "" {
		return errAnswer(400, "bad_data", "create")
	}
	im := &imp{src: so, c: c, state: "receiving", parts: map[int]*part{}}
	if c.ValidateOnly {
		msha, err := canonicalSHA(c.Manifest)
		if err != nil {
			return errAnswer(400, "bad_data", "manifest")
		}
		if im.elems, err = manifestElems(c.Manifest); err != nil {
			return errAnswer(400, "bad_data", "manifest")
		}
		k, _ := json.Marshal([]any{c.Dataset, c.Scope, c.Sequence, msha, c.ContentHash})
		if held := so.byCheck[string(k)]; held != nil {
			return importAnswer(200, held)
		}
		if len(c.Sequence) != im.elems {
			return errAnswer(400, "bad_data", "sequence length")
		}
		s.record(im)
		so.byCheck[string(k)] = im
		return importAnswer(201, im)
	}
	if held := so.byDelivery[c.DeliveryID]; held != nil {
		if held.c.ContentHash == c.ContentHash {
			return importAnswer(200, held)
		}
		return quarantineAnswer(so, &c, "sequence_conflict")
	}
	m, ok := so.manifests[*c.MappingVersion]
	if !ok {
		return errAnswer(400, "bad_data", "mapping version not registered")
	}
	im.elems = m.elems
	if len(c.Sequence) != m.elems {
		return errAnswer(400, "bad_data", "sequence length")
	}
	s.record(im)
	so.byDelivery[c.DeliveryID] = im
	if reason := so.gate(im); reason != "" {
		im.state, im.reason = "quarantined", reason
		return importAnswer(409, im)
	}
	if c.SourceFailure != "" {
		im.state, im.reason = "failed", c.SourceFailure
	}
	return importAnswer(201, im)
}

func (s *Server) record(im *imp) {
	im.id = fmt.Sprintf("imp-%d", len(s.byID)+1)
	s.byID[im.id] = im
}

// wireImport is an import answer: every field of plan §3 in every answer.
type wireImport struct {
	ImportID       string            `json:"import_id"`
	State          string            `json:"state"`
	RowsPerPart    uint64            `json:"rows_per_part"`
	PartsHeld      []int             `json:"parts_held"`
	Reason         *string           `json:"reason"`
	ActiveSequence *json.RawMessage  `json:"active_sequence"`
	Failures       []Failure         `json:"failures"`
	ReplayEligible bool              `json:"replay_eligible"`
	ControlTotals  map[string]Totals `json:"control_totals"` // null until step 3 has computed them
}

func reasonOf(r string) *string {
	if r == "" {
		return nil
	}
	return &r
}

func activeSeq(so *source, dataset string, scope []string) *json.RawMessage {
	raw := json.RawMessage("null")
	if a := so.active[scopeKey(dataset, scope)]; a != nil {
		raw, _ = json.Marshal(a.imp.c.Sequence)
	}
	return &raw
}

func importAnswer(status int, im *imp) answer {
	w := wireImport{ImportID: im.id, State: im.state, RowsPerPart: im.c.RowsPerPart, PartsHeld: im.held(), Reason: reasonOf(im.reason),
		ActiveSequence: activeSeq(im.src, im.c.Dataset, im.c.Scope), Failures: im.failures,
		ReplayEligible: im.replayEligible && im.state == "failed", ControlTotals: im.totals}
	if w.Failures == nil {
		w.Failures = []Failure{} // the one place an empty collection is encoded
	}
	b, _ := json.Marshal(w)
	return answer{status: status, body: b}
}

func quarantineAnswer(so *source, c *createReq, reason string) answer {
	return importAnswer(409, &imp{src: so, c: *c, state: "quarantined", reason: reason}) // recorded nowhere: the held import stands
}

var hexRE = regexp.MustCompile(`^[0-9a-f]{64}$`)

func (s *Server) part(im *imp, ns string, hdr []string, body []byte) answer {
	n, err := strconv.Atoi(ns)
	if err != nil || n < 1 || n > im.c.PartCount || len(hdr) != 1 || !hexRE.MatchString(hdr[0]) {
		return errAnswer(400, "bad_data", "part number or X-Pulsus-Part-SHA256")
	}
	if s.knobs.Corrupt == n && len(body) > 0 {
		s.knobs.Corrupt = 0
		body = slices.Clone(body)
		body[len(body)/2] ^= 0x01
	}
	h := sha256.Sum256(body)
	if hex.EncodeToString(h[:]) != hdr[0] {
		return errAnswer(400, "bad_data", "part body does not match X-Pulsus-Part-SHA256")
	}
	ok := answer{status: 200, body: []byte(`{"part":` + ns + `}`)}
	if held := im.parts[n]; held != nil {
		if held.sha == hdr[0] {
			return ok
		}
		return errAnswer(409, "conflict", "part held with another hash")
	}
	if im.state != "receiving" {
		return errAnswer(409, "conflict", "import is not receiving")
	}
	p := &part{sha: hdr[0], sums: map[string][2]*big.Int{}}
	p.digests, err = partDigests(body, p.sums)
	p.bad = err != nil
	im.parts[n] = p
	for i, f := range s.knobs.Forget {
		if f.Part == n {
			delete(im.parts, n)
			if !f.Every {
				s.knobs.Forget = slices.Delete(slices.Clone(s.knobs.Forget), i, i+1)
			}
			break
		}
	}
	return ok
}

func (s *Server) commit(im *imp) answer {
	if im.state != "receiving" {
		return answer{status: 202, body: []byte(`{}`)}
	}
	var missing []int
	for n := 1; n <= im.c.PartCount; n++ {
		if im.parts[n] == nil {
			missing = append(missing, n)
		}
	}
	if len(missing) > 0 {
		b, _ := json.Marshal(map[string]any{"status": "error", "errorType": "conflict", "error": "parts missing", "missing_parts": missing})
		return answer{status: 409, body: b}
	}
	im.state = "staged"
	s.advance(im)
	return answer{status: 202, body: []byte(`{}`)}
}

func (s *Server) replay(im *imp) answer {
	if im.state != "failed" || !im.replayEligible {
		return errAnswer(409, "conflict", "not replay-eligible")
	}
	im.state, im.reason, im.replayEligible = "loading", "", false
	s.advance(im)
	return answer{status: 202, body: []byte(`{}`)}
}

// advance runs the import from its state to an end state or the held one.
func (s *Server) advance(im *imp) {
	hold := s.knobs.HoldAt
	if s.knobs.Release != nil && s.knobs.Release() {
		hold = ""
	}
	for {
		switch im.state {
		case "staged":
			if hold == "staged" {
				return
			}
			s.step3(im)
		case "validated":
			if im.c.ValidateOnly || hold == "validated" {
				return
			}
			im.state = "loading"
		case "loading":
			if s.knobs.LoadFailures > 0 {
				s.knobs.LoadFailures--
				im.state, im.reason, im.replayEligible = "failed", "load", true
				return
			}
			im.state = "loaded"
		case "loaded":
			if hold == "loaded" {
				return
			}
			im.state = "ready"
		case "ready":
			if hold == "ready" {
				return
			}
			s.publish(im)
		default:
			return
		}
	}
}

// step3 checks the content hash from the digests kept at receipt, the row count and the control totals.
func (s *Server) step3(im *imp) {
	outer := sha256.New()
	var rows uint64
	sums := map[string][2]*big.Int{}
	var fails []Failure
	for n := 1; n <= im.c.PartCount; n++ {
		p := im.parts[n]
		if p.bad {
			fails = append(fails, Failure{Check: "format"})
		}
		for _, d := range p.digests {
			outer.Write(d[:])
		}
		rows += uint64(len(p.digests))
		for k, v := range p.sums {
			t := sums[k]
			if t[0] == nil {
				t = [2]*big.Int{new(big.Int), new(big.Int)}
			}
			t[0].Add(t[0], v[0])
			t[1].Add(t[1], v[1])
			sums[k] = t
		}
	}
	totals := map[string]Totals{}
	for k, v := range sums {
		totals[k] = Totals{Billed: fmt12(v[0]), Effective: fmt12(v[1])}
	}
	if hex.EncodeToString(outer.Sum(nil)) != im.c.ContentHash {
		fails = append(fails, Failure{Check: "content_hash"})
	}
	if rows != im.c.RowCount {
		fails = append(fails, Failure{Check: "row_count"})
	}
	if !sameTotals(totals, im.c.ControlTotals) {
		fails = append(fails, Failure{Check: "control_totals"})
	}
	fails = append(fails, s.knobs.Failures...)
	im.totals = totals
	if len(fails) > 0 {
		im.state, im.failures = "failed", fails
		return
	}
	im.state = "validated"
}

func sameTotals(a, b map[string]Totals) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// publish is the fenced compare-and-set: the version fence and the sequence rule again.
func (s *Server) publish(im *imp) {
	so := im.src
	if reason := so.gate(im); reason != "" {
		im.state, im.reason = "quarantined", reason
		return
	}
	k := scopeKey(im.c.Dataset, im.c.Scope)
	if prev := so.active[k]; prev != nil {
		prev.imp.state = "superseded"
	}
	so.active[k] = &active{imp: im, unsequenced: im.elems == 0}
	im.state = "published"
	so.published++
}

// Do sends one raw request to a stub and returns its status and body; hdr is name, value pairs.
func Do(ctx context.Context, base, tenant, method, path string, body []byte, hdr ...string) (_ int, _ []byte, err error) {
	req, err := http.NewRequestWithContext(ctx, method, base+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	if tenant != "" {
		req.Header.Set("X-Scope-OrgID", tenant)
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Add(hdr[i], hdr[i+1])
	}
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { closing.Into(&err, r.Body) }() // the shared rule; in a closure, so bodyclose sees the body closed
	b, err := io.ReadAll(r.Body)
	return r.StatusCode, b, err
}
