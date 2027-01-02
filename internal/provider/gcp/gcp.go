// Package gcp reads a Google Cloud bill from its detailed usage cost export in
// BigQuery (design §6).
package gcp

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/pulsusiq/costql-agent/internal/clock"
	"github.com/pulsusiq/costql-agent/internal/manifest"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp/statements"
)

// New makes the provider of a source from its settings.
func New(_ string, block yaml.Node, log *slog.Logger) (provider.Provider, error) {
	return newGoogle(reach{login: googleLogin(), baseURL: googleURL, clock: clock.Wall}, block, log)
}

// At is New for an address other than Google's, asked through client: for tests.
// No setting leads here.
func At(client *http.Client, baseURL string, clk clock.Clock) provider.Factory {
	login := func(context.Context) (*http.Client, error) { return client, nil }
	return func(_ string, block yaml.Node, log *slog.Logger) (provider.Provider, error) {
		return newGoogle(reach{login: login, baseURL: baseURL, clock: clk}, block, log)
	}
}

// google is one source's export.
type google struct {
	settings settings
	manifest manifest.Manifest
	bigquery *bigquery
}

func newGoogle(r reach, block yaml.Node, log *slog.Logger) (*google, error) {
	s, err := readSettings(block)
	if err != nil {
		return nil, err
	}
	m, err := ownManifest()
	if err != nil {
		return nil, err
	}
	return &google{settings: s, manifest: m, bigquery: &bigquery{reach: r, settings: s, log: log}}, nil
}

func (g *google) Manifest() manifest.Manifest { return g.manifest }

func (g *google) Start() provider.Start {
	return provider.Start{Day: g.settings.StartDay, Export: g.settings.ExportTable}
}

func (g *google) EmptySequence() provider.Sequence { return provider.Sequence{0, 0, 0} }

// EffectiveIsBilled: the export spreads no purchase over months.
func (g *google) EffectiveIsBilled() bool { return true }

// errOtherAccount: PulsusDB has one billing account for the source, and it cannot be changed.
var errOtherAccount = &provider.Error{Kind: provider.Failed, Text: "the export has lines of another billing account than billing_account"}

func (g *google) oldestBill() string { return billsOn(g.settings.StartDay)[0] }

// beginning is what is asked for without a watermark: all since the first
// instant of the oldest bill that runs on start_day.
func (g *google) beginning() int64 {
	begins, _ := bounds(g.oldestBill())
	return begins.UnixMicro()
}

func (g *google) changedParameters(after int64) []parameter {
	return []parameter{integerParameter("since", after), textParameter("oldest_bill", g.oldestBill())}
}

// Changed finds the days and bills with lines exported after since.
func (g *google) Changed(ctx context.Context, runStart time.Time, since *int64) (provider.Found, error) {
	after := g.beginning()
	if since != nil {
		after = *since
	}
	rows, err := g.bigquery.run(ctx, statements.Changed, changedColumns, g.changedParameters(after))
	if err != nil {
		return provider.Found{}, err
	}
	found := provider.Found{ReadAt: runStart}
	err = rows.each(func(row record) error {
		if row.text("billing_account_id") != g.settings.BillingAccount {
			return errOtherAccount
		}
		latest, err := row.integer("latest_export_us")
		if err != nil {
			return err
		}
		lines, err := row.integer("new_lines")
		if err != nil {
			return err
		}
		found.Changes = append(found.Changes, provider.Change{Scope: scopeOf(row), Day: row.text("usage_day"), Bill: row.text("invoice_month"), LatestExport: latest, After: after, NewLines: uint64(lines)}) //nolint:gosec // a count
		found.Until = max(found.Until, latest)
		return nil
	})
	return found, err
}

// whole is what the table has, all bills together.
func (g *google) whole(ctx context.Context) (report provider.Report, err error) {
	rows, err := g.bigquery.run(ctx, statements.First, firstColumns, []parameter{textParameter("billing_account", g.settings.BillingAccount)})
	if err != nil {
		return report, err
	}
	return report, rows.each(func(row record) error { return addFirst(&report, row) })
}

// Newest is the newest export time of the whole table.
func (g *google) Newest(ctx context.Context) (int64, error) {
	report, err := g.whole(ctx)
	return report.NewestExport, err
}

// Check asks Google about the two statements of a run without running them, and
// then where the export begins.
func (g *google) Check(ctx context.Context) (provider.Report, error) {
	now := g.bigquery.clock.Now()
	first := make([]provider.Change, 0, 2)
	for _, change := range g.Bills(g.settings.StartDay) {
		change.LatestExport = now.UnixMicro()
		first = append(first, change)
	}
	var wouldRead int64
	for _, statement := range []struct {
		name       string
		columns    []string
		parameters []parameter
	}{{statements.Changed, changedColumns, g.changedParameters(g.beginning())}, {statements.Read, lineColumns, readParameters(first, now.UnixMicro())}} {
		read, err := g.bigquery.plan(ctx, statement.name, statement.columns, statement.parameters)
		if err != nil {
			return provider.Report{}, err
		}
		wouldRead += read
	}
	report, err := g.whole(ctx)
	if err != nil {
		return provider.Report{}, err
	}
	report.StartDay, report.ReadBytes = g.settings.StartDay, wouldRead
	switch {
	case report.Lines == 0:
		report.Warnings = append(report.Warnings, provider.NoLine)
	case report.FirstDay >= report.StartDay:
		report.Warnings = append(report.Warnings, fmt.Sprintf("the first line is on or after start_day, on %s: if the export was switched on during that day, start_day is the day after", report.FirstDay))
	}
	return report, nil
}

// addFirst puts first.sql's row into a report.
func addFirst(report *provider.Report, row record) error {
	lines, err := row.integer("new_lines")
	if err != nil {
		return err
	}
	others, err := row.integer("other_accounts")
	if err != nil {
		return err
	}
	if others > 0 {
		return errOtherAccount
	}
	report.FirstDay, report.Lines = row.text("first_day"), uint64(lines) //nolint:gosec // a count
	if lines > 0 {
		report.NewestExport, err = row.integer("latest_export_us")
	}
	return err
}
