// Package run is one run of a source: what it sends, in which order, and where it
// stops (design §5.2).
package run

import (
	"context"
	"errors"
	"io"
	"log/slog"

	"github.com/pulsusiq/costql-agent/internal/clock"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/obs"
	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/push"
	"github.com/pulsusiq/costql-agent/internal/state"
	"github.com/pulsusiq/costql-agent/internal/validate"
)

// Runner runs sources.
type Runner struct {
	Push        *push.Client
	State       *state.File
	FS          parquet.FS
	SpoolDir    string
	RowsPerPart uint64
	Clock       clock.Clock
	Log         *slog.Logger
}

// ending is why a run stops, and the day that it stops at if that is blocked.
type ending struct {
	kind      Kind
	reason    string
	day, bill string
}

func (e *ending) Error() string { return string(e.kind) + ": " + e.reason }

// once is one run of one source.
type once struct {
	*Runner
	log      *slog.Logger
	provider provider.Provider
	state    *state.Source
	found    provider.Found
	list     List
	next     int // the item that is sent next
	result   Result
}

// Once runs a source once.
func (r *Runner) Once(ctx context.Context, id string, p provider.Provider) Result {
	o := &once{Runner: r, log: r.Log.With("source", id), provider: p, state: r.State.Source(id), result: Result{Source: id, Kind: OK}}
	if err := o.run(ctx); err != nil {
		end := o.ending(ctx, err)
		o.result.Kind, o.result.Reason = end.kind, end.reason
		if end.kind == Blocked {
			o.result.Day, o.result.Bill = end.day, end.bill
		}
	}
	o.result.ReportedTo = o.state.ReportedTo
	return o.result
}

func (o *once) run(ctx context.Context) error {
	started := o.Clock.Now()
	registered := o.provider.Manifest()
	url, tenant := o.Push.Destination()
	at := state.PulsusDB{URL: url, Tenant: tenant}
	if err := o.state.Adopt(at, o.provider.Start(), registered.MappingVersion); err != nil {
		return &ending{kind: Refused, reason: err.Error()}
	}
	if outcome, ok := o.Push.Register(ctx, o.result.Source, registered); !ok {
		return stopped(outcome)
	}
	found, err := o.provider.Changed(ctx, started, o.state.Watermark)
	if err != nil {
		return err
	}
	for _, change := range found.Changes {
		if !o.provider.Sends(change) {
			o.log.Info("before the start, not sent", "day", change.Day, "bill", change.Bill)
		}
	}
	o.state.Saw(found)
	if o.state.NewestExportUS == 0 { // none on a bill that is sent; an account can be idle since before the first
		if o.state.NewestExportUS, err = o.provider.Newest(ctx); err != nil {
			return err
		}
	}
	if o.state.NewestExportUS == 0 {
		o.log.Warn(provider.NoLine)
	}
	o.found, o.list = found, Plan(found, o.state, o.provider, started)
	if err := o.send(ctx); err != nil {
		return err
	}
	if stop := o.list.Stop; stop != nil {
		o.log.Error("blocked", "day", stop.Day, "bill", stop.Bill, "reason", stop.Reason)
		return &ending{kind: Blocked, reason: stop.Reason, day: stop.Day, bill: stop.Bill}
	}
	if found.Until != 0 {
		o.state.Watermark = &found.Until
	}
	clear(o.state.Done)
	o.state.Blocked = nil
	o.reported(lastDay(o.state, started))
	return o.save()
}

// send sends the list: the provider reads the days with lines, and the days
// without go between its deliveries.
func (o *once) send(ctx context.Context) error {
	var changes []provider.Change
	for _, item := range o.list.Items {
		if item.hasLines() {
			changes = append(changes, item.Change)
		}
	}
	if len(changes) > 0 {
		err := o.provider.Read(ctx, changes, o.found.Until, func(d provider.Delivery) error {
			if err := o.sendEmpty(ctx); err != nil {
				return err
			}
			if o.next == len(o.list.Items) || d.Scope.String() != o.list.Items[o.next].Scope.String() {
				return errOrder
			}
			return o.deliver(ctx, d)
		})
		if err != nil {
			return err
		}
	}
	if err := o.sendEmpty(ctx); err != nil {
		return err
	}
	if o.next < len(o.list.Items) {
		return errOrder
	}
	return nil
}

var errOrder = errors.New("the export gave other days than it was asked for")

// sendEmpty sends the days without lines that come next.
func (o *once) sendEmpty(ctx context.Context) error {
	for o.next < len(o.list.Items) && !o.list.Items[o.next].hasLines() {
		err := o.deliver(ctx, provider.Delivery{Dataset: focus.CostAndUsage, Scope: o.list.Items[o.next].Scope,
			Next: func() (focus.Row, error) { return nil, io.EOF },
			End:  func() provider.End { return provider.End{Sequence: o.provider.EmptySequence()} }})
		if err != nil {
			return err
		}
	}
	return nil
}

// deliver sends the next item and writes the state.
func (o *once) deliver(ctx context.Context, d provider.Delivery) (err error) {
	item := o.list.Items[o.next]
	if err := o.FS.MkdirAll(o.SpoolDir, 0o700); err != nil {
		return err
	}
	dir, err := o.FS.MkdirTemp(o.SpoolDir, "run-")
	if err != nil {
		return err
	}
	defer func() {
		if left := o.FS.RemoveAll(dir); err == nil {
			err = left
		}
	}()
	prepared, err := o.prepare(ctx, dir, item, d)
	if err != nil {
		return o.refused(item, err)
	}
	switch outcome := o.Push.Send(ctx, prepared); outcome.Kind {
	case push.Published:
		o.result.Published++
	case push.Unchanged, push.Older:
		o.result.Unchanged++
	case push.Failed:
		o.log.Error("blocked", "day", item.Day, "bill", item.Bill, "reason", outcome.Reason)
		return o.block(item, outcome.Reason)
	default:
		return stopped(outcome)
	}
	return o.done(item)
}

// spool writes a delivery's rows into parts of a folder, checking each row on its way.
func (o *once) spool(ctx context.Context, dir string, rowsPerPart uint64, d provider.Delivery) (*parquet.Spooled, *focus.Summary, error) {
	columns := o.provider.Columns()
	summary, rows := focus.NewSummary(columns), validate.NewRows(columns)
	parts, err := parquet.Spool(ctx, o.FS, dir, columns, rowsPerPart, func() (focus.Row, error) {
		row, err := d.Next()
		if err != nil {
			return nil, err
		}
		return row, rows.Add(row)
	}, summary)
	return parts, summary, err
}

// prepare makes the delivery that push sends, if the agent's own checks hold.
func (o *once) prepare(ctx context.Context, dir string, item Item, d provider.Delivery) (*push.Delivery, error) {
	parts, summary, err := o.spool(ctx, dir, o.RowsPerPart, d)
	if err != nil {
		return nil, err
	}
	end := d.End()
	if err := validate.Totals(summary.Totals(), end.Source, o.provider.EffectiveIsBilled()); err != nil {
		return nil, err
	}
	prepared := &push.Delivery{Source: o.result.Source, Dataset: d.Dataset, Scope: d.Scope.Parts, Sequence: end.Sequence, SourceReadAt: o.found.ReadAt,
		Manifest: o.provider.Manifest(), NoLines: !item.hasLines(), RowCount: summary.Rows(), ContentHash: summary.ContentHash(), Totals: summary.Totals(), Parts: parts}
	prepared.Respool = func(ctx context.Context, rowsPerPart uint64) (again *parquet.Spooled, contentHash string, err error) {
		if err := prepared.Parts.Remove(); err != nil {
			return nil, "", err
		}
		err = o.provider.Read(ctx, []provider.Change{item.Change}, o.found.Until, func(d provider.Delivery) (err error) {
			var summary *focus.Summary
			if again, summary, err = o.spool(ctx, dir, rowsPerPart, d); err == nil {
				contentHash = summary.ContentHash()
			}
			return err
		})
		var unread *provider.Error
		if errors.As(err, &unread) {
			return nil, "", &push.Ended{Kind: pushKinds[unread.Kind], Reason: unread.Text}
		}
		if err == nil && again == nil {
			err = errOrder
		}
		return again, contentHash, err
	}
	return prepared, nil
}

// refused makes a blocked day of a fault in its lines or its rows.
func (o *once) refused(item Item, err error) error {
	log := o.log.With("day", item.Day, "bill", item.Bill)
	var check *validate.Failure
	var cell *focus.CellError
	switch {
	case errors.As(err, &check):
		log.Error("blocked", "check", check.Check, "currency", check.Currency, "row_ordinal", check.Row, "column", check.Column)
		return o.block(item, check.Check)
	case errors.As(err, &cell):
		log.Error("blocked", "reason", "line", "row_ordinal", cell.Row, "column", cell.Column, "error", cell.Err.Error())
		return o.block(item, "line")
	}
	return err
}

// block writes down that the source stops at an item until it changes.
func (o *once) block(item Item, reason string) error {
	o.state.Blocked = &state.Blocked{Scope: item.Scope.String(), Day: item.Day, Bill: item.Bill, ExportTimeUS: item.LatestExport, Reason: reason}
	if err := o.save(); err != nil {
		return err
	}
	return &ending{kind: Blocked, reason: reason, day: item.Day, bill: item.Bill}
}

// done writes down that an item is in PulsusDB.
func (o *once) done(item Item) error {
	scope, start := item.Scope.String(), o.provider.Start().Day
	o.state.Done[scope] = item.LatestExport
	if o.state.PublishedFrom == "" || start < o.state.PublishedFrom {
		o.state.PublishedFrom = start
	}
	if o.state.Blocked != nil && o.state.Blocked.Scope == scope {
		o.state.Blocked = nil
	}
	o.next++
	switch {
	case o.next < len(o.list.Items):
		o.reported(beside(o.list.Items[o.next].Day, -1))
	case o.list.Stop != nil:
		o.reported(beside(o.list.Stop.Day, -1))
	}
	return o.save()
}

// reported moves reported_to on to a day, never back and never before the start.
func (o *once) reported(day string) {
	if day >= o.provider.Start().Day {
		o.state.ReportedTo = max(o.state.ReportedTo, day)
	}
}

func (o *once) save() error { return o.State.Save(o.result.Source, o.state) }

// The kinds in which push and a provider end a run, and how a provider's end is push's.
var (
	outcomeKinds  = map[push.Kind]Kind{push.Refused: Refused, push.Retryable: Retryable, push.Error: Failed}
	providerKinds = map[provider.Kind]Kind{provider.Refused: Refused, provider.Retryable: Retryable, provider.Failed: Failed}
	pushKinds     = map[provider.Kind]push.Kind{provider.Refused: push.Refused, provider.Retryable: push.Retryable, provider.Failed: push.Error}
)

func stopped(outcome push.Outcome) *ending {
	return &ending{kind: outcomeKinds[outcome.Kind], reason: outcome.Reason}
}

// Unread is the result of a source whose export could not be read.
func Unread(source string, err error) Result {
	var unread *provider.Error
	if errors.As(err, &unread) {
		return Result{Source: source, Kind: providerKinds[unread.Kind], Reason: unread.Text}
	}
	return Result{Source: source, Kind: Failed, Reason: "local"}
}

// ending is how err ends the run.
func (o *once) ending(ctx context.Context, err error) *ending {
	var end *ending
	var unread *provider.Error
	switch {
	case errors.As(err, &end):
	case ctx.Err() != nil:
		end = &ending{kind: Retryable, reason: "interrupted"}
	default:
		if !errors.As(err, &unread) {
			o.log.Error(obs.Input, "error", err.Error())
		}
		unable := Unread(o.result.Source, err)
		end = &ending{kind: unable.Kind, reason: unable.Reason}
	}
	if end.kind != Blocked {
		o.log.Error("stopped", "result", end.kind, "reason", end.reason)
	}
	return end
}
