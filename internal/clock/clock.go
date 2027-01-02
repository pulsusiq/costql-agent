// Package clock is the time that the agent's clients wait by, and the one rule
// of how long they wait before they ask again.
package clock

import (
	"context"
	"errors"
	"time"
)

// Clock is the time a client waits on.
type Clock interface {
	Now() time.Time
	Sleep(ctx context.Context, d time.Duration) error
	WithDeadline(ctx context.Context, t time.Time) (context.Context, context.CancelFunc)
}

// Wall is the system clock.
var Wall Clock = wall{}

type wall struct{}

func (wall) Now() time.Time { return time.Now() }

func (wall) Sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (wall) WithDeadline(ctx context.Context, t time.Time) (context.Context, context.CancelFunc) {
	return context.WithDeadline(ctx, t)
}

// Tries is how often a request is sent that nothing acted on.
const Tries = 5

// longest is the wait that the waits grow to.
const longest = 10 * time.Second

// Waits are the times between one question and the next: 1, 2, 4 and 8 s, then
// 10 s each. The zero value begins at 1 s.
type Waits struct{ last time.Duration }

// Next is the next wait.
func (w *Waits) Next() time.Duration {
	w.last = min(max(2*w.last, time.Second), longest)
	return w.last
}

// ErrExhausted says that no try was done.
var ErrExhausted = errors.New("no answer after every try")

// Retry calls try, at most Tries times and with Waits between, until it says that
// it is done or returns an error.
func Retry(ctx context.Context, clk Clock, try func(number int) (done bool, err error)) error {
	var waits Waits
	for number := 1; ; number++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		done, err := try(number)
		if done || err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if number == Tries {
			return ErrExhausted
		}
		if err := clk.Sleep(ctx, waits.Next()); err != nil {
			return err
		}
	}
}
