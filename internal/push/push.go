// Package push is the PulsusDB client: every request of an import, the wire
// names, retries, delivery IDs and the one classification of every answer into
// an outcome.
package push

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"time"

	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/manifest"
	"github.com/pulsusiq/costql-agent/internal/parquet"
)

// Defaults of the timeouts (each A20's) and of poll_timeout.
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
type Client struct{ cfg Config }

// NewClient fills cfg's defaults.
func NewClient(cfg Config) *Client { return &Client{cfg: cfg} }

// Timeouts are the client's connect, header and body timeouts.
func (c *Client) Timeouts() (connect, header, body time.Duration) { return 0, 0, 0 }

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
func (d *Delivery) ID() string { return "" }

// Push runs steps 0 to 4 and classifies the result.
func (c *Client) Push(ctx context.Context, d *Delivery) Outcome { return Outcome{} }

// WalkHeld decodes an import answer, keeping its parts_held in the file held
// under dir, then calls send for each part 1…count it does not name, in order.
func WalkHeld(answer io.Reader, fs parquet.FS, dir string, count uint64, send func(n uint64) error) error {
	return errors.New("not built")
}
