// Package push is the PulsusDB client: every request of an import, the wire
// names, retries, delivery IDs and the one classification of every answer into
// an outcome.
package push

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/pulsusiq/costql-agent/internal/closing"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/manifest"
	"github.com/pulsusiq/costql-agent/internal/obs"
	"github.com/pulsusiq/costql-agent/internal/parquet"
)

// Defaults of the timeouts (each A20's) and of poll_timeout; the poll interval and tries.
const (
	DefaultConnectTimeout = 30 * time.Second
	DefaultHeaderTimeout  = 120 * time.Second
	DefaultBodyTimeout    = 120 * time.Second
	DefaultPollTimeout    = 30 * time.Minute
	PollEvery             = 10 * time.Second
	Tries                 = 5
)

// Clock is the time a push waits on.
type Clock interface {
	Now() time.Time
	Sleep(ctx context.Context, d time.Duration) error
	WithDeadline(ctx context.Context, t time.Time) (context.Context, context.CancelFunc)
}

// WallClock is the system clock.
var WallClock Clock = wall{}

type wall struct{}

func (wall) Now() time.Time { return time.Now() }

func (wall) Sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (wall) WithDeadline(ctx context.Context, t time.Time) (context.Context, context.CancelFunc) {
	return context.WithDeadline(ctx, t)
}

// Config is a client's PulsusDB and its timeouts; a zero duration takes its default.
type Config struct {
	URL, Tenant        string
	Username, Password string
	PollTimeout        time.Duration
	ConnectTimeout     time.Duration
	HeaderTimeout      time.Duration
	BodyTimeout        time.Duration
	Clock              Clock
	Log                *slog.Logger
}

// Client pushes deliveries to one PulsusDB tenant.
type Client struct {
	cfg     Config
	dest    Destination
	destErr error
	http    *http.Client
	log     *slog.Logger
}

func orDefault(d *time.Duration, def time.Duration) {
	if *d == 0 {
		*d = def
	}
}

// NewClient fills cfg's defaults.
func NewClient(cfg Config) *Client {
	orDefault(&cfg.PollTimeout, DefaultPollTimeout)
	orDefault(&cfg.ConnectTimeout, DefaultConnectTimeout)
	orDefault(&cfg.HeaderTimeout, DefaultHeaderTimeout)
	orDefault(&cfg.BodyTimeout, DefaultBodyTimeout)
	if cfg.Clock == nil {
		cfg.Clock = WallClock
	}
	if cfg.Log == nil {
		cfg.Log = slog.New(slog.DiscardHandler)
	}
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           (&net.Dialer{Timeout: cfg.ConnectTimeout}).DialContext,
		TLSHandshakeTimeout:   cfg.ConnectTimeout,
		ResponseHeaderTimeout: cfg.HeaderTimeout,
		// One connection per request: the transport resends an idempotent request
		// on a reused connection the server closed, which would be a try the
		// retry count of do never sees.
		DisableKeepAlives: true,
	}
	// A redirect is an answer like any other, classified by do: never followed.
	noRedirect := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	dest, err := ParseDestination(cfg.URL)
	return &Client{cfg: cfg, dest: dest, destErr: err, http: &http.Client{Transport: tr, CheckRedirect: noRedirect}, log: cfg.Log}
}

// Timeouts are the client's connect, header and body timeouts.
func (c *Client) Timeouts() (connect, header, body time.Duration) {
	return c.cfg.ConnectTimeout, c.cfg.HeaderTimeout, c.cfg.BodyTimeout
}

// Delivery is one spooled delivery.
type Delivery struct {
	Source       string
	Dataset      focus.Dataset
	Scope        []string
	Sequence     []uint64
	Manifest     manifest.Manifest
	ValidateOnly bool
	RowCount     uint64
	ContentHash  string
	Totals       map[string]focus.Totals
	Parts        *parquet.Spooled
	// Respool writes the parts again at another size (A4).
	Respool func(ctx context.Context, rowsPerPart uint64) (*parquet.Spooled, error)
}

// ID is the delivery ID (§4.4).
func (d *Delivery) ID() string {
	if d.ValidateOnly {
		return ValidationID(d.Source, d.Dataset, d.Scope, d.Sequence, d.Manifest.SHA256, d.ContentHash)
	}
	return ProductionID(d.Source, d.Dataset, d.Scope, d.Sequence)
}

// request is one request of a push and the answers it acts on; any other is retried.
type request struct {
	method, path string
	body         func() (io.ReadCloser, int64, error)
	header       [][2]string
	acted        []int
	actedAfter   []int  // acted on only once a try went unanswered
	decode       bool   // the answer is an import
	held         string // the file parts_held goes to; "" skips it
	heldFS       parquet.FS
	importID     string
}

type answer struct {
	status int
	imp    importView
}

var errExhausted = errors.New("no answer acted on after every try")

// localError is a failure on this machine, not an answer of PulsusDB's: an
// error outcome (exit 3), never retried.
type localError struct{ err error }

func (e *localError) Error() string { return e.err.Error() }
func (e *localError) Unwrap() error { return e.err }

func local(err error) error {
	if err == nil {
		return nil
	}
	return &localError{err}
}

func isLocal(err error) bool {
	var l *localError
	return errors.As(err, &l)
}

// do sends a request until an answer it acts on, at most Tries times, sleeping 1, 2, 4 and 8 s between.
func (c *Client) do(ctx context.Context, r request) (answer, error) {
	lost := false
	delay := time.Second
	for try := 1; ; try++ {
		if err := ctx.Err(); err != nil {
			return answer{}, err
		}
		a, acted, answered, err := c.try(ctx, r, lost)
		if err != nil {
			return answer{}, err
		}
		if acted {
			return a, nil
		}
		if err := ctx.Err(); err != nil {
			return answer{}, err
		}
		lost = lost || !answered
		c.log.Warn("retry", "method", r.method, "path", r.path, "try", try, "status", a.status, "answered", answered)
		if try == Tries {
			return answer{}, errExhausted
		}
		if err := c.cfg.Clock.Sleep(ctx, delay); err != nil {
			return answer{}, err
		}
		delay *= 2
	}
}

// localBody is a request body read from a local file; it keeps the file's read error apart from the network's.
type localBody struct {
	r   io.ReadCloser
	mu  sync.Mutex // the transport reads on its own goroutine, which can outlast the answer
	err error
}

func (b *localBody) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if err != nil && err != io.EOF {
		b.mu.Lock()
		b.err = err
		b.mu.Unlock()
	}
	return n, err
}

// failed is the file's read error, if it has had one.
func (b *localBody) failed() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.err
}

func (b *localBody) Close() error { return b.r.Close() }

// idleReader cancels a request when no byte of its answer arrives for a while.
type idleReader struct {
	r io.Reader
	t *time.Timer
	d time.Duration
}

func (i *idleReader) Read(p []byte) (int, error) {
	n, err := i.r.Read(p)
	if n > 0 {
		i.t.Reset(i.d)
	}
	return n, err
}

// try sends one request. An answer is acted on by its status alone, except an
// import, which must also be read whole; err is a local error.
func (c *Client) try(ctx context.Context, r request, lost bool) (a answer, acted, answered bool, err error) {
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if c.destErr != nil {
		return answer{}, false, false, local(c.destErr)
	}
	var body *localBody
	var n int64
	if r.body != nil {
		rc, size, err := r.body()
		if err != nil {
			return answer{}, false, false, local(err)
		}
		body, n = &localBody{r: rc}, size
	}
	var rb io.Reader
	if body != nil {
		rb = body
	}
	req, err := http.NewRequestWithContext(rctx, r.method, c.dest.URL(r.path), rb)
	if err != nil {
		if body != nil {
			err = closing.With(err, body)
		}
		return answer{}, false, false, local(err)
	}
	if body != nil {
		req.ContentLength = n
		if n == 0 {
			req.Body = http.NoBody
		}
	}
	req.Header.Set("X-Scope-OrgID", c.cfg.Tenant)
	if c.cfg.Username != "" {
		req.SetBasicAuth(c.cfg.Username, c.cfg.Password)
	}
	for _, h := range r.header {
		req.Header.Set(h[0], h[1])
	}
	resp, err := c.http.Do(req)
	if body != nil && body.failed() != nil {
		if resp != nil {
			c.closeAnswer(resp.Body)
		}
		return answer{}, false, false, local(body.failed()) // the request's own file failed, not the network
	}
	if err != nil {
		return answer{}, false, false, nil
	}
	defer c.closeAnswer(resp.Body) // a body other than an import's is never read
	a.status = resp.StatusCode
	if !slices.Contains(r.acted, a.status) && (!lost || !slices.Contains(r.actedAfter, a.status)) {
		return a, false, true, nil
	}
	if !r.decode {
		return a, true, true, nil
	}
	timer := time.AfterFunc(c.cfg.BodyTimeout, cancel)
	defer timer.Stop()
	a.imp, err = c.decode(&idleReader{r: resp.Body, t: timer, d: c.cfg.BodyTimeout}, r)
	if isLocal(err) {
		return a, false, true, err
	}
	if err != nil {
		return a, false, false, nil
	}
	return a, true, true, nil
}

// closeAnswer closes an answer's body. The answer has been acted on by then, so a
// failed close changes no outcome; it is logged.
func (c *Client) closeAnswer(body io.Closer) {
	if err := body.Close(); err != nil {
		c.log.Warn("answer body close", "error", err.Error())
	}
}

// decode reads an import answer as a stream: parts_held into the held file when asked, each failure logged as it is read.
func (c *Client) decode(rd io.Reader, r request) (importView, error) {
	return decodeTo(rd, r.held, r.heldFS, func(id string, f Failure) {
		if id == "" {
			id = r.importID
		}
		c.log.Error("import check", "import_id", id, "row_ordinal", f.RowOrdinal, "column", f.Column, "check", f.Check)
	})
}

// Push runs steps 0 to 4 and classifies the result.
func (c *Client) Push(ctx context.Context, d *Delivery) Outcome {
	p := &pushRun{c: c, d: d, held: filepath.Join(d.Parts.Dir, "held")}
	o := p.run(ctx)
	if o.ImportID == "" {
		o.ImportID = p.importID
	}
	return o
}

// pushRun is one push's progress.
type pushRun struct {
	c          *Client
	d          *Delivery
	held       string
	importID   string
	state      string
	sentCommit bool
}

func (p *pushRun) retryable() Outcome { return Outcome{Kind: Retryable, ImportID: p.importID} }

// ended is the outcome of a request that got no answer acted on: an error
// outcome for a local error, else retryable.
func (p *pushRun) ended(err error) Outcome {
	if isLocal(err) {
		p.c.log.Error(obs.Input, "import_id", p.importID, "error", err.Error())
		return Outcome{Kind: Error, ImportID: p.importID}
	}
	return p.retryable()
}

func (p *pushRun) failed(reason string) Outcome {
	return Outcome{Kind: Failed, ImportID: p.importID, State: p.state, Reason: reason}
}

func (p *pushRun) seen(im importView) {
	if im.ID != "" {
		p.importID = im.ID
	}
	p.state = im.State
}

// next is what follows an import's answer.
type next int

const (
	toReceive next = iota // send the parts it lacks, then commit
	toEnd                 // the outcome is decided
	toReplay              // replay it, then poll
	toWait                // poll again
)

// judge is the one decision on an import's state, for the create's answer and
// every GET alike (§4.5 A3–A9 and A14–A18); the caller says what a receiving
// import means to it.
func (p *pushRun) judge(im importView) (next, Outcome) {
	switch {
	case im.State == "receiving":
		return toReceive, Outcome{}
	case im.State == "published" || im.State == "superseded":
		kind := Unchanged
		if p.sentCommit {
			kind = Published
		}
		return toEnd, Outcome{Kind: kind, ImportID: p.importID, State: im.State}
	case im.State == "validated" && p.d.ValidateOnly:
		return toEnd, Outcome{Kind: Validated, ImportID: p.importID, State: im.State, ControlTotals: im.ControlTotals}
	case im.State == "failed" && im.ReplayEligible:
		return toReplay, Outcome{}
	case im.State == "failed" || im.State == "quarantined":
		return toEnd, Outcome{Kind: Failed, ImportID: p.importID, State: im.State, Reason: im.Reason,
			ActiveSequence: im.ActiveSequence, Failures: im.Failures, FailuresTotal: im.FailuresTotal}
	}
	return toWait, Outcome{}
}

func (p *pushRun) run(ctx context.Context) Outcome {
	c, d := p.c, p.d
	if !d.ValidateOnly {
		v := strconv.FormatUint(d.Manifest.MappingVersion, 10)
		a, err := c.do(ctx, request{method: http.MethodPut, path: "/api/v1/cost/sources/" + segment(d.Source) + "/manifests/" + v,
			body: bytesBody(d.Manifest.Bytes), acted: []int{200, 201, 409}})
		if err != nil {
			return p.ended(err)
		}
		c.log.Info("manifest", "source", d.Source, "mapping_version", d.Manifest.MappingVersion, "status", a.status)
		if a.status == 409 {
			return p.failed("manifest_refused")
		}
	}
	for attempt := 1; ; attempt++ {
		body, err := json.Marshal(createOf(d))
		if err != nil {
			return p.ended(local(err))
		}
		a, err := c.do(ctx, request{method: http.MethodPost, path: "/api/v1/cost/sources/" + segment(d.Source) + "/imports",
			body: bytesBody(body), header: [][2]string{{"Content-Type", "application/json"}},
			acted: []int{200, 201, 409}, decode: true, held: p.held, heldFS: d.Parts.FS})
		if err != nil {
			return p.ended(err)
		}
		im := a.imp
		p.seen(im)
		c.log.Info("import", "source", d.Source, "scope", d.Scope, "sequence", d.Sequence, "status", a.status, "import_id", im.ID, "state", im.State)
		if a.status == 409 {
			im.State = "quarantined" // a 409 create is a refusal whatever its body says
		}
		switch n, o := p.judge(im); n {
		case toEnd:
			return o
		case toReplay:
			return p.poll(ctx, true)
		case toWait:
			return p.poll(ctx, false)
		}
		if o, stop := p.receive(ctx, im); stop {
			return o
		}
		cm, err := c.do(ctx, request{method: http.MethodPost, path: "/api/v1/cost/imports/" + segment(p.importID) + "/commit", acted: []int{202, 409}})
		if err != nil {
			return p.ended(err)
		}
		c.log.Info("commit", "import_id", p.importID, "status", cm.status)
		if cm.status == 409 {
			if attempt == Tries {
				return p.retryable()
			}
			continue
		}
		p.sentCommit = true
		return p.poll(ctx, false)
	}
}

// receive spools again at PulsusDB's part size if it differs, then sends every part the import does not hold.
func (p *pushRun) receive(ctx context.Context, im importView) (Outcome, bool) {
	c, d := p.c, p.d
	if im.RowsPerPart != 0 && im.RowsPerPart != d.Parts.RowsPerPart {
		sp, err := d.Respool(ctx, im.RowsPerPart)
		if err != nil {
			if ctx.Err() != nil {
				return p.retryable(), true
			}
			return p.ended(local(err)), true
		}
		d.Parts = sp
	}
	var conflict bool
	err := walk(d.Parts.FS, p.held, d.Parts.Total(), func(n uint64) error {
		i, err := d.Parts.Index(n)
		if err != nil {
			return local(err)
		}
		part, err := d.Parts.Part(i)
		if err != nil {
			return local(err)
		}
		a, err := c.do(ctx, request{method: http.MethodPut, path: "/api/v1/cost/imports/" + segment(p.importID) + "/parts/" + strconv.FormatUint(n, 10),
			body: func() (io.ReadCloser, int64, error) {
				f, err := d.Parts.Open(i)
				return f, part.Size, err
			},
			header: [][2]string{{"Content-Type", "application/vnd.apache.parquet"}, {"X-Pulsus-Part-SHA256", part.SHA256}},
			acted:  []int{200, 409}})
		if err != nil {
			return err
		}
		c.log.Info("part", "import_id", p.importID, "part", n, "status", a.status)
		if a.status == 409 {
			conflict = true
			return errStop
		}
		return nil
	})
	switch {
	case conflict:
		return p.failed("part_conflict"), true
	case err != nil:
		return p.ended(err), true
	}
	return Outcome{}, false
}

var errStop = errors.New("stop")

// schedule is the one owner of when step 4's next GET is sent. A14: GETs
// keep a fixed PollEvery schedule. A15: after a replay, whoever asked for it,
// the next GET is PollEvery after the replay's answer, and the fixed schedule
// goes on from there.
type schedule struct {
	clock Clock
	from  time.Time // the time of GET 0 of the fixed schedule now running
	k     int       // the GETs sent on it
}

func newSchedule(c Clock) *schedule { return &schedule{clock: c, from: c.Now()} }

// next is when the next GET is due.
func (s *schedule) next() time.Time { return s.from.Add(time.Duration(s.k) * PollEvery) }

// sent records the GET sent at next.
func (s *schedule) sent() { s.k++ }

// replayed starts the schedule again PollEvery after a replay's answer, now.
func (s *schedule) replayed() { s.from, s.k = s.clock.Now().Add(PollEvery), 0 }

// poll is step 4: GETs on the schedule while poll_timeout from its start has
// not passed, replaying a replay-eligible failure. replay is the create's
// answer asking for a replay first (A8); a GET's is the same request (A15).
func (p *pushRun) poll(ctx context.Context, replay bool) Outcome {
	c := p.c
	clock := c.cfg.Clock
	sched := newSchedule(clock)
	deadline := clock.Now().Add(c.cfg.PollTimeout)
	pctx, cancel := clock.WithDeadline(ctx, deadline)
	defer cancel()
	for {
		if replay {
			a, err := c.do(pctx, request{method: http.MethodPost, path: "/api/v1/cost/imports/" + segment(p.importID) + "/replay", acted: []int{202}, actedAfter: []int{409}})
			if err != nil {
				return p.ended(err)
			}
			c.log.Info("replay", "import_id", p.importID, "status", a.status)
			sched.replayed()
		}
		at := sched.next()
		if at.After(deadline) {
			return p.retryable() // the next GET would come after poll_timeout (A19)
		}
		if d := at.Sub(clock.Now()); d > 0 && clock.Sleep(pctx, d) != nil {
			return p.retryable()
		}
		a, err := c.do(pctx, request{method: http.MethodGet, path: "/api/v1/cost/imports/" + segment(p.importID), acted: []int{200}, decode: true, importID: p.importID})
		if err != nil {
			return p.ended(err)
		}
		sched.sent()
		im := a.imp
		if im.State != p.state {
			c.log.Info("state", "import_id", p.importID, "state", im.State)
		}
		p.seen(im)
		n, o := p.judge(im)
		if n == toEnd {
			return o
		}
		if !clock.Now().Before(deadline) {
			return p.retryable() // not final at poll_timeout, a replay-eligible failure included (A19)
		}
		replay = n == toReplay
	}
}

func bytesBody(b []byte) func() (io.ReadCloser, int64, error) {
	return func() (io.ReadCloser, int64, error) { return io.NopCloser(bytes.NewReader(b)), int64(len(b)), nil }
}

// WalkHeld decodes an import answer, keeping its parts_held in the file held
// under dir, then calls send for each part 1…count it does not name, in order.
func WalkHeld(answer io.Reader, fs parquet.FS, dir string, count uint64, send func(n uint64) error) error {
	path := filepath.Join(dir, "held")
	if _, err := decodeTo(answer, path, fs, nil); err != nil {
		return err
	}
	return walk(fs, path, count, send)
}
