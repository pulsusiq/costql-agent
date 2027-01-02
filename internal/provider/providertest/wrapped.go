// Package providertest changes what a provider gives, for tests of what comes after it.
package providertest

import (
	"bytes"
	"context"
	"fmt"
	"slices"

	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/manifest"
	"github.com/pulsusiq/costql-agent/internal/provider"
)

// Wrapped is a provider with changes; a field that is not set changes nothing.
type Wrapped struct {
	provider.Provider
	Version uint64                                                   // another mapping version
	Without string                                                   // a column that is not in the file
	Row     func(scope provider.ScopeKey, number int, row focus.Row) // changes a row; number from 1
	End     func(end *provider.End)
}

// Manifest is the provider's, at the other version.
func (w Wrapped) Manifest() manifest.Manifest {
	m := w.Provider.Manifest()
	if w.Version != 0 {
		m.Bytes = bytes.Replace(m.Bytes, fmt.Appendf(nil, `"mapping_version": %d`, m.MappingVersion), fmt.Appendf(nil, `"mapping_version": %d`, w.Version), 1)
		m.MappingVersion = w.Version
	}
	return m
}

func (w Wrapped) missing() int {
	return slices.IndexFunc(w.Provider.Columns(), func(c focus.Column) bool { return c.Name == w.Without })
}

// Columns are the provider's without the one.
func (w Wrapped) Columns() []focus.Column {
	columns := slices.Clone(w.Provider.Columns())
	if at := w.missing(); at >= 0 {
		columns = slices.Delete(columns, at, at+1)
	}
	return columns
}

// Read gives the provider's rows, changed.
func (w Wrapped) Read(ctx context.Context, changes []provider.Change, until int64, emit func(provider.Delivery) error) error {
	missing := w.missing()
	return w.Provider.Read(ctx, changes, until, func(d provider.Delivery) error {
		next, end, number := d.Next, d.End, 0
		d.Next = func() (focus.Row, error) {
			row, err := next()
			if err != nil {
				return nil, err
			}
			row = slices.Clone(row)
			if number++; w.Row != nil {
				w.Row(d.Scope, number, row)
			}
			if missing >= 0 {
				row = slices.Delete(row, missing, missing+1)
			}
			return row, nil
		}
		d.End = func() provider.End {
			last := end()
			last.Sequence = slices.Clone(last.Sequence)
			if w.Version != 0 {
				last.Sequence[0] = w.Version
			}
			if w.End != nil {
				w.End(&last)
			}
			return last
		}
		return emit(d)
	})
}
