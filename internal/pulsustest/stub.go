// Package pulsustest is a test PulsusDB: the endpoints that take a bill, as
// PulsusDB's docs/api.md §11 has them, with knobs for what it does not decide
// itself. What it answers is pinned by Exchanges, which also runs against a
// PulsusDB. Only tests import it.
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

// Failure is one fault; Part is null when it is the delivery's.
type Failure struct {
	Part       *int   `json:"part"`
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
	Failures     []Failure   // faults that the check finds besides its own
	LoadFailures int         // loads that fail before one succeeds
	LoadStuck    bool        // a load fails once LoadFor has passed on Server.Now since it began
	HoldAt       string      // committed or validated: an import stops there until cleared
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
	SourceReadAt  string
}

// LoadFor is how long a PulsusDB looks for a bill's lines on every server.
const LoadFor = 10 * time.Minute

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
	byDay bool // sent by day: each create says when its export was read
}

type active struct {
	imp         *imp
	unsequenced bool
}

type source struct {
	tenant, id string
	content    string   // the registration's hash, when it came by a request
	accounts   []string // the billing accounts it sends; nil: any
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
	faults  []Failure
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
	PartCount       uint64            `json:"part_count"`
	RowCount        uint64            `json:"row_count"`
	ContentHash     string            `json:"content_hash"`
	ControlTotals   map[string]Totals `json:"control_totals"`
	ValidateOnly    bool              `json:"validate_only"`
	Manifest        json.RawMessage   `json:"manifest"`
	SourceReadAt    *string           `json:"source_read_at"`
}

type imp struct {
	id         string
	src        *source
	c          createReq
	elems      int
	state      string
	reason     string
	failures   []Failure
	parts      map[int]*part
	totals     map[string]Totals
	loadFailed bool      // a load of it has failed once
	loadBegan  time.Time // when it was last set to be loaded
}

// Server is the test PulsusDB, an http.Handler.
type Server struct {
	AuthUser, AuthPass string
	Now                func() time.Time // what LoadStuck goes by; nil: the system clock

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

// AddSource registers a source of a tenant that takes any billing account; the agent registers none.
func (s *Server) AddSource(tenant, id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tenants[tenant] == nil {
		s.tenants[tenant] = map[string]*source{}
	}
	s.tenants[tenant][id] = newSource(tenant, id)
}

func newSource(tenant, id string) *source {
	return &source{tenant: tenant, id: id, manifests: map[uint64]manifestRec{},
		byDelivery: map[string]*imp{}, byCheck: map[string]*imp{}, active: map[string]*active{}}
}

// Expire ends an import as 60 days do.
func (s *Server) Expire(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if im := s.byID[id]; im != nil {
		im.state, im.reason, im.parts = "failed", "expired", map[int]*part{}
	}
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
	if im.c.SourceReadAt != nil {
		inf.SourceReadAt = *im.c.SourceReadAt
	}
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
	if rest == "sources" {
		return http.MethodPost, []string{"sources"}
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
	if len(p) == 1 {
		return s.register(ts[0], body)
	}
	tenant := s.tenants[ts[0]]
	if p[0] == "sources" {
		so := tenant[p[1]]
		if so == nil {
			return errAnswer(404, "not_found", "no source "+p[1])
		}
		if p[2] == "manifests" {
			return s.manifest(so, p[3], body)
		}
		return s.create(so, body)
	}
	im := s.byID[p[1]]
	if im == nil || tenant == nil || tenant[im.src.id] != im.src {
		return errAnswer(404, "not_found", "no import "+p[1])
	}
	switch {
	case len(p) == 4:
		return s.part(im, p[3], r.Header.Values("X-Pulsus-Part-SHA256"), body)
	case len(p) == 2:
		s.advance(im)
		return importAnswer(200, im)
	case p[2] == "commit":
		return s.commit(im)
	default:
		return s.replay(im)
	}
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

// fields reads an object whose members are all in known; the answer refuses any other.
func fields(body []byte, known string) (map[string]json.RawMessage, *answer) {
	members := map[string]json.RawMessage{}
	if err := json.Unmarshal(body, &members); err != nil {
		refusal := errAnswer(400, "bad_data", "the body is not a JSON object")
		return nil, &refusal
	}
	for name := range members {
		if !slices.Contains(strings.Fields(known), name) {
			refusal := errAnswer(400, "bad_data", name+": unknown field")
			return nil, &refusal
		}
	}
	return members, nil
}

// register takes a source (api §11.1).
func (s *Server) register(tenant string, body []byte) answer {
	if _, refusal := fields(body, "source_id account_scope expected_coverage"); refusal != nil {
		return *refusal
	}
	var sent struct {
		ID       string   `json:"source_id"`
		Accounts []string `json:"account_scope"`
	}
	sha, err := canonicalSHA(body)
	if jerr := json.Unmarshal(body, &sent); err != nil || jerr != nil || sent.ID == "" || len(sent.Accounts) == 0 {
		return errAnswer(400, "bad_data", "account_scope: must be a list of one or more non-empty texts, none twice")
	}
	if held := s.tenants[tenant][sent.ID]; held != nil {
		if held.content != sha {
			return errAnswer(409, "conflict", "IDEMPOTENCY_CONFLICT: source "+sent.ID+" is registered with other content")
		}
		return answer{status: 200, body: body}
	}
	if s.tenants[tenant] == nil {
		s.tenants[tenant] = map[string]*source{}
	}
	so := newSource(tenant, sent.ID)
	so.content, so.accounts = sha, sent.Accounts
	s.tenants[tenant][sent.ID] = so
	return answer{status: 201, body: body}
}

// manifestFields are the members of a manifest that PulsusDB takes (api §11.3).
const manifestFields = "mapping_version focus_version datasets sequence_elements correction_style connector connector_version " +
	"providers other_providers scope_keys time unsupplied resource_id conditions"

func readManifest(raw []byte) (manifestRec, *answer) {
	if _, refusal := fields(raw, manifestFields); refusal != nil {
		return manifestRec{}, refusal
	}
	var m struct {
		SequenceElements []string `json:"sequence_elements"`
		ScopeKeys        []string `json:"scope_keys"`
	}
	sha, err := canonicalSHA(raw)
	if jerr := json.Unmarshal(raw, &m); err != nil || jerr != nil {
		refusal := errAnswer(400, "bad_data", "sequence_elements: must be a list of non-empty texts, none twice")
		return manifestRec{}, &refusal
	}
	bill := slices.Contains(m.ScopeKeys, "invoice_month") || slices.Contains(m.ScopeKeys, "BillingPeriodStart")
	return manifestRec{sha: sha, elems: len(m.SequenceElements), byDay: bill && slices.Contains(m.ScopeKeys, "ChargePeriodStart")}, nil
}

func (s *Server) manifest(so *source, vs string, body []byte) answer {
	v, err := strconv.ParseUint(vs, 10, 64)
	if err != nil {
		return errAnswer(400, "bad_data", "mapping_version: must be a whole number from 0 to 9007199254740991")
	}
	m, refusal := readManifest(body)
	if refusal != nil {
		return *refusal
	}
	ok := answer{status: 200, body: fmt.Appendf(nil, `{"mapping_version":%d}`, v)}
	switch {
	case !so.registered || v > so.newest:
		so.manifests[v] = m
		so.newest, so.registered = v, true
		ok.status = 201
		return ok
	case v < so.newest:
		return errAnswer(409, "conflict", fmt.Sprintf("VERSION_CONFLICT: manifest %d is below the newest, %d", v, so.newest))
	case so.manifests[v].sha != m.sha:
		return errAnswer(409, "conflict", fmt.Sprintf("IDEMPOTENCY_CONFLICT: manifest %d is registered with other content", v))
	}
	return ok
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

// createFields are the members of a create that PulsusDB takes (api §11.4).
const createFields = "delivery_id dataset scope source_read_at correction_style sequence mapping_version focus_version format " +
	"rows_per_part row_count part_count content_hash control_totals validate_only manifest"

// maxRowsPerPart is the most lines that a part may be declared with.
const maxRowsPerPart = 1_000_000

// refused is what a create breaks of the rules that its manifest and its own counts set; "" for nothing.
func (c *createReq) refused(m manifestRec) string {
	switch {
	case c.RowsPerPart < 1 || c.RowsPerPart > maxRowsPerPart:
		return "rows_per_part: must be a whole number from 1 to 1000000"
	case c.PartCount != (c.RowCount+c.RowsPerPart-1)/c.RowsPerPart:
		return "part_count: must be row_count / rows_per_part, rounded up"
	case len(c.Sequence) != m.elems:
		return "sequence: must have as many numbers as the manifest's sequence_elements"
	case m.byDay && c.SourceReadAt == nil:
		return "source_read_at: must be given for a source that is sent by day"
	case !m.byDay && c.SourceReadAt != nil:
		return "source_read_at: is for a source that is sent by day"
	}
	return ""
}

func (s *Server) create(so *source, body []byte) answer {
	if _, refusal := fields(body, createFields); refusal != nil {
		return *refusal
	}
	var c createReq
	if err := json.Unmarshal(body, &c); err != nil || c.DeliveryID == "" || c.Dataset == "" || c.MappingVersion == nil || c.ContentHash == "" {
		return errAnswer(400, "bad_data", "delivery_id: must be 1 to 256 printable ASCII characters")
	}
	m, ok := so.manifests[*c.MappingVersion]
	if c.ValidateOnly {
		var refusal *answer
		if m, refusal = readManifest(c.Manifest); refusal != nil {
			return *refusal
		}
		ok = true
	}
	if !ok {
		return errAnswer(400, "bad_data", "mapping_version: must be a registered version of the source's manifest")
	}
	if text := c.refused(m); text != "" {
		return errAnswer(400, "bad_data", text)
	}
	if m.byDay && so.accounts != nil && (len(c.Scope) == 0 || !slices.Contains(so.accounts, c.Scope[0])) {
		return errAnswer(400, "bad_data", "scope[0]: must be one of the source's account_scope")
	}
	im := &imp{src: so, c: c, elems: m.elems, state: "receiving", parts: map[int]*part{}}
	held, key := so.byDelivery, c.DeliveryID
	if c.ValidateOnly {
		raw, _ := json.Marshal([]any{c.Dataset, c.Scope, c.Sequence, m.sha, c.ContentHash})
		held, key = so.byCheck, string(raw)
	}
	if old := held[key]; old != nil && old.reason != "expired" {
		if old.c.ContentHash == c.ContentHash {
			s.advance(old)
			return importAnswer(200, old)
		}
		return importAnswer(409, &imp{src: so, c: c, state: "quarantined", reason: "sequence_conflict"}) // recorded nowhere: the held import stands
	}
	s.record(im)
	held[key] = im
	if c.ValidateOnly {
		return importAnswer(201, im)
	}
	if reason := so.gate(im); reason != "" {
		im.state, im.reason = "quarantined", reason
		return importAnswer(409, im)
	}
	return importAnswer(201, im)
}

func (s *Server) record(im *imp) {
	im.id = fmt.Sprintf("imp-%d", len(s.byID)+1)
	s.byID[im.id] = im
}

// wireImport is an import answer: always these ten fields, in this order (api §11.7).
type wireImport struct {
	ImportID       *string           `json:"import_id"`
	State          string            `json:"state"`
	RowsPerPart    uint64            `json:"rows_per_part"`
	PartsHeld      []int             `json:"parts_held"`
	Reason         *string           `json:"reason"`
	ActiveSequence json.RawMessage   `json:"active_sequence"`
	Failures       []Failure         `json:"failures"`
	FailuresTotal  int               `json:"failures_total"`
	ReplayEligible bool              `json:"replay_eligible"`
	ControlTotals  map[string]Totals `json:"control_totals"`
}

func textOrNull(text string) *string {
	if text == "" {
		return nil
	}
	return &text
}

// activeSequence is the sequence of the bill that the import's scope has, shown in the three states that tell of it.
func (im *imp) activeSequence() json.RawMessage {
	a := im.src.active[scopeKey(im.c.Dataset, im.c.Scope)]
	if a == nil || !slices.Contains([]string{"published", "superseded", "quarantined"}, im.state) {
		return json.RawMessage("null")
	}
	raw, _ := json.Marshal(a.imp.c.Sequence)
	return raw
}

func importAnswer(status int, im *imp) answer {
	w := wireImport{ImportID: textOrNull(im.id), State: im.state, RowsPerPart: im.c.RowsPerPart, PartsHeld: im.held(), Reason: textOrNull(im.reason),
		ActiveSequence: im.activeSequence(), Failures: im.failures, FailuresTotal: len(im.failures),
		ReplayEligible: im.state == "failed" && im.reason == "load", ControlTotals: im.totals}
	if w.Failures == nil {
		w.Failures = []Failure{} // the one place an empty collection is encoded
	}
	b, _ := json.Marshal(w)
	return answer{status: status, body: b}
}

var hexRE = regexp.MustCompile(`^[0-9a-f]{64}$`)

func (s *Server) part(im *imp, ns string, hdr []string, body []byte) answer {
	n, err := strconv.Atoi(ns)
	if len(hdr) != 1 || !hexRE.MatchString(hdr[0]) {
		return errAnswer(400, "bad_data", "X-Pulsus-Part-SHA256: must be 64 lowercase hex digits")
	}
	if err != nil || n < 1 || n > im.partCount() {
		return errAnswer(400, "bad_data", fmt.Sprintf("part: must be 1 to %d", im.c.PartCount))
	}
	if s.knobs.Corrupt == n && len(body) > 0 {
		s.knobs.Corrupt = 0
		body = slices.Clone(body)
		body[len(body)/2] ^= 0x01
	}
	h := sha256.Sum256(body)
	if hex.EncodeToString(h[:]) != hdr[0] {
		return errAnswer(400, "bad_data", "X-Pulsus-Part-SHA256: the body's SHA-256 is "+hex.EncodeToString(h[:]))
	}
	ok := answer{status: 200, body: []byte(`{"part":` + ns + `}`)}
	if held := im.parts[n]; held != nil {
		if held.sha == hdr[0] {
			return ok
		}
		return errAnswer(409, "conflict", "IDEMPOTENCY_CONFLICT: part "+ns+" is held with another SHA-256")
	}
	if im.state != "receiving" {
		return errAnswer(409, "conflict", "VERSION_CONFLICT: import "+im.id+" is "+im.state)
	}
	p := &part{sha: hdr[0], sums: map[string][2]*big.Int{}}
	first := uint64(n-1)*im.c.RowsPerPart + 1 //nolint:gosec // n is 1 to part_count
	p.digests, p.faults, err = partDigests(body, n, first, p.sums)
	if err != nil {
		p.faults = []Failure{{Part: &n, Check: "format"}}
	} else if lines := uint64(len(p.digests)); lines != min(im.c.RowsPerPart, im.c.RowCount+1-first) {
		p.faults = append(p.faults, Failure{Part: &n, Check: "row_count"})
	}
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

func (im *imp) partCount() int { return int(im.c.PartCount) } //nolint:gosec // refused holds it to the rows

func (s *Server) commit(im *imp) answer {
	if im.state == "quarantined" || im.reason == "expired" {
		return errAnswer(409, "conflict", "VERSION_CONFLICT: import "+im.id+" is "+im.state)
	}
	if im.state != "receiving" {
		return importAnswer(202, im)
	}
	var missing []int
	for n := 1; n <= im.partCount(); n++ {
		if im.parts[n] == nil {
			missing = append(missing, n)
		}
	}
	if len(missing) > 0 {
		b, _ := json.Marshal(map[string]any{"status": "error", "errorType": "conflict", "missing_parts": missing,
			"error": fmt.Sprintf("%d of %d parts are missing", len(missing), im.c.PartCount)})
		return answer{status: 409, body: b}
	}
	im.state = "committed"
	return s.accepted(im)
}

func (s *Server) replay(im *imp) answer {
	if !im.loadFailed {
		return errAnswer(409, "conflict", "VERSION_CONFLICT: import "+im.id+" is "+im.state+"; only a failed load can be replayed")
	}
	if im.state == "failed" {
		im.state, im.reason = "validated", ""
		im.loadBegan = s.now()
	}
	return s.accepted(im)
}

// accepted answers with the import as it stands; what follows goes on beside the request.
func (s *Server) accepted(im *imp) answer {
	a := importAnswer(202, im)
	s.advance(im)
	return a
}

func (s *Server) now() time.Time {
	if s.Now == nil {
		return time.Now()
	}
	return s.Now()
}

// advance runs a committed import from its state to an end state or the held one.
func (s *Server) advance(im *imp) {
	hold := s.knobs.HoldAt
	if s.knobs.Release != nil && s.knobs.Release() {
		hold = ""
	}
	if im.state == "committed" && hold != "committed" {
		s.check(im)
		im.loadBegan = s.now()
	}
	if im.state != "validated" || im.c.ValidateOnly || hold == "validated" {
		return
	}
	failed := s.knobs.LoadFailures > 0
	if failed {
		s.knobs.LoadFailures--
	} else if s.knobs.LoadStuck {
		if s.now().Sub(im.loadBegan) < LoadFor {
			return
		}
		failed = true
	}
	if failed {
		im.state, im.reason, im.loadFailed = "failed", "load", true
		return
	}
	s.publish(im)
}

// check gives the verdict on the faults of the parts or, without any, on the
// content hash, from the digests kept at receipt, and the control totals.
func (s *Server) check(im *imp) {
	outer := sha256.New()
	sums := map[string][2]*big.Int{}
	var faults []Failure
	for n := 1; n <= im.partCount(); n++ {
		p := im.parts[n]
		faults = append(faults, p.faults...)
		for _, d := range p.digests {
			outer.Write(d[:])
		}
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
	faults = append(faults, s.knobs.Failures...)
	if len(faults) == 0 {
		im.totals = map[string]Totals{}
		for k, v := range sums {
			im.totals[k] = Totals{Billed: fmt12(v[0]), Effective: fmt12(v[1])}
		}
		if hex.EncodeToString(outer.Sum(nil)) != im.c.ContentHash {
			faults = append(faults, Failure{Check: "content_hash"})
		}
		faults = append(faults, totalFaults(im.totals, im.c.ControlTotals)...)
	}
	im.state = "validated"
	if len(faults) > 0 {
		im.state, im.reason, im.failures = "failed", "checks", faults
	}
}

// totalFaults names the sums of delivered and declared that differ.
func totalFaults(delivered, declared map[string]Totals) []Failure {
	currencies := map[string]bool{}
	for currency := range delivered {
		currencies[currency] = true
	}
	for currency := range declared {
		currencies[currency] = true
	}
	differ := map[string]bool{}
	for currency := range currencies {
		sum, sumHeld := delivered[currency]
		want, wantHeld := declared[currency]
		both := sumHeld && wantHeld
		differ["BilledCost"] = differ["BilledCost"] || !both || sum.Billed != want.Billed
		differ["EffectiveCost"] = differ["EffectiveCost"] || !both || sum.Effective != want.Effective
	}
	var out []Failure
	for _, column := range []string{"BilledCost", "EffectiveCost"} {
		if differ[column] {
			out = append(out, Failure{Column: column, Check: "control_totals"})
		}
	}
	return out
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
