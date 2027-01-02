// Package push is the PulsusDB client: every request of an import, the wire
// names, retries, delivery IDs and the one classification of every answer into
// an outcome.
package push

import (
	"bytes"
	"context"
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

	"github.com/pulsusiq/costql-agent/internal/clock"
	"github.com/pulsusiq/costql-agent/internal/closing"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/manifest"
	"github.com/pulsusiq/costql-agent/internal/parquet"
)

// Defaults of the timeouts, of poll_timeout and of the largest part.
const (
	DefaultConnectTimeout = 30 * time.Second
	DefaultHeaderTimeout  = 120 * time.Second
	DefaultBodyTimeout    = 120 * time.Second
	DefaultPollTimeout    = 30 * time.Minute
	DefaultMaxPartBytes   = 2 << 30
)

// Config is a client's PulsusDB and its timeouts; a zero duration takes its default.
type Config struct {
	URL, Tenant        string
	Username, Password string
	PollTimeout        time.Duration
	ConnectTimeout     time.Duration
	HeaderTimeout      time.Duration
	BodyTimeout        time.Duration
	Clock              clock.Clock
	MaxPartBytes       int64 // the largest part that PulsusDB takes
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
	if cfg.MaxPartBytes == 0 {
		cfg.MaxPartBytes = DefaultMaxPartBytes
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.Wall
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
		// on a reused connection the server closed, which would be a try that
		// clock.Retry never counts.
		DisableKeepAlives: true,
	}
	// A redirect is an answer like any other, classified by do: never followed.
	noRedirect := func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	dest, err := ParseDestination(cfg.URL)
	return &Client{cfg: cfg, dest: dest, destErr: err, http: &http.Client{Transport: tr, CheckRedirect: noRedirect}, log: cfg.Log}
}

// Destination is where the client pushes: PulsusDB's address and the tenant.
func (c *Client) Destination() (url, tenant string) { return c.dest.URL(""), c.cfg.Tenant }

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
	SourceReadAt time.Time // when the export was read; the zero time for a source that is not sent by day
	Manifest     manifest.Manifest
	ValidateOnly bool
	NoLines      bool // a day without lines: its sequence is one that no lines have
	RowCount     uint64
	ContentHash  string
	Totals       map[string]focus.Totals
	Parts        *parquet.Spooled
	// Respool reads the source again and writes its parts at another size. Its error can be an Ended; any other is this machine's.
	Respool func(ctx context.Context, rowsPerPart uint64) (parts *parquet.Spooled, contentHash string, err error)
}

// Ended is a Respool that could not read its source: how the delivery ends, and why.
type Ended struct {
	Kind   Kind
	Reason string
}

func (e *Ended) Error() string { return e.Reason }

// ID is the delivery ID.
func (d *Delivery) ID() string {
	if d.ValidateOnly {
		return ValidationID(d.Source, d.Dataset, d.Scope, d.Sequence, d.Manifest.SHA256, d.ContentHash)
	}
	if d.SourceReadAt.IsZero() {
		return ProductionID(d.Source, d.Dataset, d.Scope, d.Sequence)
	}
	return DayID(d.Source, d.Dataset, d.Scope, d.Manifest.MappingVersion, d.Sequence)
}

// request is one request of a push and the answers that it acts on.
type request struct {
	method, path string
	body         func() (io.ReadCloser, int64, error)
	header       [][2]string
	acted        []int
	imports      []int  // the statuses among acted whose answer is an import
	held         string // the file that an import's parts_held goes to
	heldFS       parquet.FS
	onFailure    func(importID string, f Failure)
}

type answer struct {
	status int
	imp    importView
}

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

// do sends a request until an answer that it acts on or that refuses it, as often as clock.Retry has it.
func (c *Client) do(ctx context.Context, r request) (a answer, err error) {
	err = clock.Retry(ctx, c.cfg.Clock, func(number int) (acted bool, err error) {
		if a, acted, err = c.try(ctx, r); acted || err != nil {
			return acted, err
		}
		c.log.Warn("retry", "method", r.method, "path", r.path, "try", number, "status", a.status)
		return false, nil
	})
	return a, err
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
// import, which must also be read whole. Not acted on and without an error is an
// answer that says nothing, or none: a.status is 0 then. An error is a local one
// or a refusal.
func (c *Client) try(ctx context.Context, r request) (a answer, acted bool, err error) {
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if c.destErr != nil {
		return answer{}, false, local(c.destErr)
	}
	var body *localBody
	var n int64
	if r.body != nil {
		rc, size, err := r.body()
		if err != nil {
			return answer{}, false, local(err)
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
		return answer{}, false, local(err)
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
		return answer{}, false, local(body.failed()) // the request's own file failed, not the network
	}
	if err != nil {
		return answer{}, false, nil
	}
	defer c.closeAnswer(resp.Body)
	a.status = resp.StatusCode
	timer := time.AfterFunc(c.cfg.BodyTimeout, cancel)
	defer timer.Stop()
	said := &idleReader{r: resp.Body, t: timer, d: c.cfg.BodyTimeout}
	switch kind := answerKind(a.status, r.acted); {
	case kind == asksAgain:
		return a, false, nil
	case kind == refuses:
		refusal := &refusalError{status: a.status, names: names(said)}
		c.log.Error("refused", "method", r.method, "path", r.path, "status", a.status, "reason", refusal.reason(), "names", refusal.names)
		return a, false, refusal
	case !slices.Contains(r.imports, a.status):
		return a, true, nil // its body is not read
	}
	switch a.imp, err = decodeTo(said, r.held, r.heldFS, r.onFailure); {
	case isLocal(err):
		return a, false, err
	case a.status >= 400 && errors.Is(err, errAnswer):
		return a, true, nil // a refusal without an import is one too
	}
	return a, err == nil, nil
}

// closeAnswer closes an answer's body. The answer has been acted on by then, so a
// failed close changes no outcome; it is logged.
func (c *Client) closeAnswer(body io.Closer) {
	if err := body.Close(); err != nil {
		c.log.Warn("answer body close", "error", err.Error())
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

// grouped is a number with a comma between each three digits.
func grouped(number int64) string {
	text := strconv.FormatInt(number, 10)
	for at := len(text) - 3; at > 0; at -= 3 {
		text = text[:at] + "," + text[at:]
	}
	return text
}
