package gcp

import (
	"context"
	"errors"
	"io"
	"slices"
	"time"

	"github.com/pulsusiq/costql-agent/internal/dec"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp/statements"
)

// A batch is one read.sql.
const (
	batchDays  = 31        // from its first day to its last
	batchLines = 1_000_000 // it takes no more days once its new lines pass them
)

// batch is how many of the changes the next statement reads.
func batch(changes []provider.Change) int {
	after := dayBegins(changes[0].Day).AddDate(0, 0, batchDays).Format(time.DateOnly)
	var lines uint64
	for i, change := range changes {
		if change.Day >= after || lines > batchLines {
			return i
		}
		lines += change.NewLines
	}
	return len(changes)
}

// readParameters are those of read.sql for some changes: the partitions from a
// day before the first charge that they can have to the day of their last export.
func readParameters(changes []provider.Change, until int64) []parameter {
	var scopes []string
	var earliest time.Time
	var latest int64
	for _, change := range changes {
		scopes = append(scopes, change.Scope.String())
		from, _ := bounds(change.Scope.Bill())
		if day := dayBegins(change.Day); day.After(from) {
			from = day
		}
		if earliest.IsZero() || from.Before(earliest) {
			earliest = from
		}
		latest = max(latest, change.LatestExport)
	}
	const day = 24 * time.Hour
	return []parameter{
		textsParameter("scopes", scopes),
		timeParameter("low", earliest.Truncate(day).Add(-day)),
		timeParameter("high", time.UnixMicro(latest).Truncate(day).Add(day)),
		integerParameter("until", until),
	}
}

// Read gives the changes' lines as FOCUS rows, a delivery for each scope.
func (g *google) Read(ctx context.Context, changes []provider.Change, until int64, emit func(provider.Delivery) error) error {
	unknown := unknowns{}
	defer unknown.log(g.bigquery.log)
	for len(changes) > 0 {
		size := batch(changes)
		found, err := g.bigquery.run(ctx, statements.Read, lineColumns, readParameters(changes[:size], until))
		if err != nil {
			return err
		}
		if err := cut(found.next, unknown, emit); err != nil {
			return err
		}
		changes = changes[size:]
	}
	return nil
}

var errNotRead = errors.New("a delivery's rows were not read to their end")

// cut makes a delivery of each run of lines of one scope.
func cut(next func() ([]*string, error), unknown unknowns, emit func(provider.Delivery) error) error {
	ahead := &lookahead{next: next, places: placesOf(lineColumns)}
	ahead.step()
	for ahead.err == nil {
		rows := &scopeRows{ahead: ahead, scope: scopeOf(ahead.line), unknown: unknown, source: provider.Totals{}, row: make(focus.Row, len(columns))}
		if err := emit(provider.Delivery{Dataset: focus.CostAndUsage, Scope: rows.scope, Next: rows.next, End: rows.end}); err != nil {
			return err
		}
		if !rows.done {
			return errNotRead
		}
	}
	if errors.Is(ahead.err, io.EOF) {
		return nil
	}
	return ahead.err
}

func scopeOf(line record) provider.ScopeKey {
	return provider.ScopeKey{Parts: []string{line.text("billing_account_id"), line.text("invoice_month"), line.text("usage_day")}}
}

// lookahead holds the first line that no delivery has given yet.
type lookahead struct {
	next   func() ([]*string, error)
	places places
	line   record
	err    error // io.EOF after the last line
}

func (l *lookahead) step() {
	cells, err := l.next()
	l.line, l.err = record{l.places, cells}, err
}

// scopeRows are the rows of one delivery.
type scopeRows struct {
	ahead   *lookahead
	scope   provider.ScopeKey
	unknown unknowns
	row     focus.Row
	done    bool
	lines   uint64
	latest  int64
	key     string // of the line before
	equal   uint64 // how many before this line have its key
	source  provider.Totals
}

// next is the next line's row. It stands until the call after it.
func (s *scopeRows) next() (focus.Row, error) {
	if err := s.ahead.err; err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if s.done = s.done || s.ahead.err != nil || !slices.Equal(scopeOf(s.ahead.line).Parts, s.scope.Parts); s.done {
		return nil, io.EOF
	}
	line := s.ahead.line
	s.ahead.step()
	s.lines++
	s.equal++
	if key := line.text("row_key"); key != s.key || s.lines == 1 {
		s.key, s.equal = key, 0
	}
	charge, err := convert(line)
	if err == nil {
		err = s.addSource(line)
	}
	if err != nil {
		var cell *focus.CellError
		if errors.As(err, &cell) {
			cell.Row = s.lines
		}
		return nil, err
	}
	charge.number = s.equal
	s.latest = max(s.latest, charge.exported)
	for _, column := range charge.unknown {
		s.unknown.add(column, s.scope, s.lines)
	}
	for i := range columns {
		s.row[i] = columns[i].value(charge)
	}
	return s.row, nil
}

func (s *scopeRows) end() provider.End {
	return provider.End{Sequence: sequence(s.latest, s.lines), Source: s.source}
}

// addSource adds the line to what the export's own lines come to. It reads the
// line anew: a fault of the conversion is not in it, and V1 sees the difference.
func (s *scopeRows) addSource(line record) error {
	r := &reader{record: line}
	amounts := []dec.D{r.money("cost").value}
	for _, entry := range list[credit](r, "credits") {
		value, err := entry.value()
		r.fail("credits", err)
		amounts = append(amounts, value)
	}
	currency := line.text("currency")
	for _, value := range amounts {
		sum, err := s.source[currency].Add(value)
		r.fail("cost", err)
		s.source[currency] = sum
	}
	return r.err
}
