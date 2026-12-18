package pulsustest

import (
	"context"
	"sync"
	"time"
)

// Clock is a fake clock: time moves only in Sleep, which it records.
type Clock struct {
	mu        sync.Mutex
	now       time.Time
	sleeps    []time.Duration
	deadlines []deadline
}

type deadline struct {
	at     time.Time
	cancel context.CancelCauseFunc
}

// NewClock starts at 2026-11-16T00:00:00Z.
func NewClock() *Clock { return &Clock{now: time.Date(2026, 11, 16, 0, 0, 0, 0, time.UTC)} }

// Now is the fake time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Sleeps lists every sleep, in order.
func (c *Clock) Sleeps() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.sleeps...)
}

// Sleep moves the clock by d, cancelling every context whose deadline it passes.
func (c *Clock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.move(d, true)
	return ctx.Err()
}

// Advance moves the clock by d without a sleep: the time a request takes.
func (c *Clock) Advance(d time.Duration) { c.move(d, false) }

func (c *Clock) move(d time.Duration, sleep bool) {
	c.mu.Lock()
	if sleep {
		c.sleeps = append(c.sleeps, d)
	}
	c.now = c.now.Add(d)
	var fire []context.CancelCauseFunc
	kept := c.deadlines[:0]
	for _, dl := range c.deadlines {
		if c.now.After(dl.at) {
			fire = append(fire, dl.cancel)
		} else {
			kept = append(kept, dl)
		}
	}
	c.deadlines = kept
	c.mu.Unlock()
	for _, f := range fire {
		f(context.DeadlineExceeded)
	}
}

// WithDeadline is a context cancelled once the fake time passes t.
func (c *Clock) WithDeadline(parent context.Context, t time.Time) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(parent)
	c.mu.Lock()
	c.deadlines = append(c.deadlines, deadline{at: t, cancel: cancel})
	c.mu.Unlock()
	return ctx, func() { cancel(context.Canceled) }
}
