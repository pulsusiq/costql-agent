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
	"time"

	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/manifest"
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

// maxBody is how much of an answer other than an import is read.
const maxBody = 64 << 10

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
	cfg  Config
	http *http.Client
	log  *slog.Logger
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
	return &Client{cfg: cfg, http: &http.Client{Transport: tr}, log: cfg.Log}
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

// try sends one request: acted when its answer is one r acts on and was read whole.
func (c *Client) try(ctx context.Context, r request, lost bool) (a answer, acted, answered bool, err error) {
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var body io.ReadCloser
	var n int64
	if r.body != nil {
		if body, n, err = r.body(); err != nil {
			return answer{}, false, false, err
		}
	}
	req, err := http.NewRequestWithContext(rctx, r.method, c.cfg.URL+r.path, body)
	if err != nil {
		if body != nil {
			body.Close()
		}
		return answer{}, false, false, err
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
	if err != nil {
		return answer{}, false, false, nil
	}
	defer resp.Body.Close()
	timer := time.AfterFunc(c.cfg.BodyTimeout, cancel)
	defer timer.Stop()
	rd := &idleReader{r: resp.Body, t: timer, d: c.cfg.BodyTimeout}
	a.status = resp.StatusCode
	if !slices.Contains(r.acted, a.status) && !(lost && slices.Contains(r.actedAfter, a.status)) {
		io.Copy(io.Discard, io.LimitReader(rd, maxBody))
		return a, false, true, nil
	}
	if r.decode {
		a.imp, err = c.decode(rd, r)
	} else {
		_, err = io.Copy(io.Discard, io.LimitReader(rd, maxBody))
	}
	if err != nil {
		return a, false, false, nil
	}
	return a, true, true, nil
}

// decode reads an import answer as a stream: parts_held into the held file when asked, each failure logged as it is read.
func (c *Client) decode(rd io.Reader, r request) (importView, error) {
	if r.held != "" {
		r.heldFS.Remove(r.held) // an answer without parts_held holds none
	}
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

func (p *pushRun) failed(reason string) Outcome {
	return Outcome{Kind: Failed, ImportID: p.importID, State: p.state, Reason: reason}
}

// classified is a failed outcome from an import's answer.
func (p *pushRun) classified(im importView) Outcome {
	return Outcome{Kind: Failed, ImportID: p.importID, State: im.State, Reason: im.Reason,
		ActiveSequence: im.ActiveSequence, Failures: im.Failures, FailuresTotal: im.FailuresTotal}
}

func (p *pushRun) seen(im importView) {
	if im.ID != "" {
		p.importID = im.ID
	}
	p.state = im.State
}

func (p *pushRun) run(ctx context.Context) Outcome {
	c, d := p.c, p.d
	if !d.ValidateOnly {
		v := strconv.FormatUint(d.Manifest.MappingVersion, 10)
		a, err := c.do(ctx, request{method: http.MethodPut, path: "/api/v1/cost/sources/" + d.Source + "/manifests/" + v,
			body: bytesBody(d.Manifest.Bytes), acted: []int{200, 201, 409}})
		if err != nil {
			return p.retryable()
		}
		c.log.Info("manifest", "source", d.Source, "mapping_version", d.Manifest.MappingVersion, "status", a.status)
		if a.status == 409 {
			return p.failed("manifest_refused")
		}
	}
	for attempt := 1; ; attempt++ {
		body, err := json.Marshal(createOf(d))
		if err != nil {
			return Outcome{Kind: Error}
		}
		a, err := c.do(ctx, request{method: http.MethodPost, path: "/api/v1/cost/sources/" + d.Source + "/imports",
			body: bytesBody(body), header: [][2]string{{"Content-Type", "application/json"}},
			acted: []int{200, 201, 409}, decode: true, held: p.held, heldFS: d.Parts.FS})
		if err != nil {
			return p.retryable()
		}
		im := a.imp
		p.seen(im)
		c.log.Info("import", "source", d.Source, "scope", d.Scope, "sequence", d.Sequence, "status", a.status, "import_id", im.ID, "state", im.State)
		if a.status == 409 {
			return p.classified(im)
		}
		switch {
		case im.State == "receiving":
			if o, done := p.receive(ctx, im); done {
				return o
			}
			cm, err := c.do(ctx, request{method: http.MethodPost, path: "/api/v1/cost/imports/" + p.importID + "/commit", acted: []int{202, 409}})
			if err != nil {
				return p.retryable()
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
		case im.State == "published" || im.State == "superseded":
			return Outcome{Kind: Unchanged, ImportID: p.importID, State: im.State}
		case im.State == "validated" && d.ValidateOnly:
			return Outcome{Kind: Validated, ImportID: p.importID, State: im.State, ControlTotals: im.ControlTotals}
		case im.State == "failed" && im.ReplayEligible:
			return p.poll(ctx, true)
		case im.State == "failed" || im.State == "quarantined":
			return p.classified(im)
		default:
			return p.poll(ctx, false)
		}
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
			return Outcome{Kind: Error}, true
		}
		d.Parts = sp
	}
	var conflict bool
	err := walk(d.Parts.FS, p.held, uint64(d.Parts.Count), func(n uint64) error {
		part, err := d.Parts.Part(int(n))
		if err != nil {
			return err
		}
		a, err := c.do(ctx, request{method: http.MethodPut, path: "/api/v1/cost/imports/" + p.importID + "/parts/" + strconv.FormatUint(n, 10),
			body: func() (io.ReadCloser, int64, error) {
				f, err := d.Parts.Open(int(n))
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
	case err != nil && (ctx.Err() != nil || errors.Is(err, errExhausted)):
		return p.retryable(), true
	case err != nil:
		return Outcome{Kind: Error, ImportID: p.importID}, true
	}
	return Outcome{}, false
}

var errStop = errors.New("stop")

// poll is step 4: GET every PollEvery up to and including poll_timeout, replaying a replay-eligible failure.
func (p *pushRun) poll(ctx context.Context, replayFirst bool) Outcome {
	c, d := p.c, p.d
	deadline := c.cfg.Clock.Now().Add(c.cfg.PollTimeout)
	pctx, cancel := c.cfg.Clock.WithDeadline(ctx, deadline)
	defer cancel()
	replay := func() bool {
		a, err := c.do(pctx, request{method: http.MethodPost, path: "/api/v1/cost/imports/" + p.importID + "/replay", acted: []int{202}, actedAfter: []int{409}})
		if err != nil {
			return false
		}
		c.log.Info("replay", "import_id", p.importID, "status", a.status)
		return c.cfg.Clock.Sleep(pctx, PollEvery) == nil
	}
	if replayFirst && !replay() {
		return p.retryable()
	}
	for {
		a, err := c.do(pctx, request{method: http.MethodGet, path: "/api/v1/cost/imports/" + p.importID, acted: []int{200}, decode: true, importID: p.importID})
		if err != nil {
			return p.retryable()
		}
		im := a.imp
		if im.State != p.state {
			c.log.Info("state", "import_id", p.importID, "state", im.State)
		}
		p.seen(im)
		before := c.cfg.Clock.Now().Before(deadline)
		switch {
		case im.State == "published" || im.State == "superseded":
			kind := Unchanged
			if p.sentCommit {
				kind = Published
			}
			return Outcome{Kind: kind, ImportID: p.importID, State: im.State}
		case im.State == "validated" && d.ValidateOnly:
			return Outcome{Kind: Validated, ImportID: p.importID, State: im.State, ControlTotals: im.ControlTotals}
		case im.State == "failed" && im.ReplayEligible:
			if !before || !replay() {
				return p.retryable()
			}
			continue
		case im.State == "failed" || im.State == "quarantined":
			return p.classified(im)
		}
		if !before || c.cfg.Clock.Sleep(pctx, PollEvery) != nil {
			return p.retryable()
		}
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
