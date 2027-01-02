package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/pulsusiq/costql-agent/internal/closing"
	"github.com/pulsusiq/costql-agent/internal/config"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/manifest"
	"github.com/pulsusiq/costql-agent/internal/obs"
	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/push"
)

// inputError is an outcome of exit 3, logged without any cell value.
func inputError(log *slog.Logger, err error) push.Outcome {
	var ce *focus.CellError
	if errors.As(err, &ce) {
		log.Error(obs.Input, "row_ordinal", ce.Row, "column", ce.Column, "error", ce.Err.Error())
	} else {
		log.Error(obs.Input, "error", err.Error())
	}
	return push.Outcome{Kind: push.Error}
}

func list(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, ",")
}

// pushFile is the push command: read the file into parts, then push them.
func pushFile(ctx context.Context, args []string, e env, log *slog.Logger) int {
	return finish(e, log, pushed(ctx, args, e, log))
}

// finish writes an outcome's line and gives its exit status.
func finish(e env, log *slog.Logger, outcome push.Outcome) int {
	printed(e, log, outcome.Line())
	log.Info("outcome", "outcome", outcome.Kind, "import_id", outcome.ImportID)
	return outcome.ExitCode()
}

func pushed(ctx context.Context, args []string, e env, log *slog.Logger) push.Outcome {
	fl := flag.NewFlagSet("push", flag.ContinueOnError)
	fl.SetOutput(e.stderr)
	cfgPath := fl.String("config", "", "the configuration file")
	source := fl.String("source", "", "the PulsusDB source ID")
	manPath := fl.String("manifest", "", "the capability manifest, a JSON file")
	scopeFlag := fl.String("scope", "", "the scope keys, comma-separated")
	seqFlag := fl.String("sequence", "", "the provider sequence, comma-separated non-negative integers")
	validateOnly := fl.Bool("validate-only", false, "a validation import: the manifest inline, nothing registered or published")
	readAtFlag := fl.String("source-read-at", "", "up to when the source was read, as 2027-01-02T11:35:00Z: for a source that is sent by day")
	if err := fl.Parse(args); err != nil {
		return inputError(log, err)
	}
	for name, v := range map[string]string{"config": *cfgPath, "source": *source, "manifest": *manPath, "scope": *scopeFlag, "sequence": *seqFlag} {
		if v == "" {
			return inputError(log, fmt.Errorf("--%s is required", name))
		}
	}
	if fl.NArg() != 1 {
		return inputError(log, errors.New("one FOCUS file is required"))
	}
	var seq []uint64
	for _, s := range list(*seqFlag) {
		n, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return inputError(log, errors.New("--sequence: not a list of non-negative integers"))
		}
		seq = append(seq, n)
	}
	var readAt time.Time
	if *readAtFlag != "" {
		var err error
		if readAt, err = time.Parse(time.RFC3339, *readAtFlag); err != nil {
			return inputError(log, errors.New("--source-read-at: not a time as 2027-01-02T11:35:00Z"))
		}
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return inputError(log, err)
	}
	man, err := manifest.Load(*manPath)
	if err != nil {
		return inputError(log, err)
	}
	path := fl.Arg(0)
	rd, err := e.open(path)
	if err != nil {
		return inputError(log, err)
	}
	if err := e.fs.MkdirAll(cfg.SpoolDir, 0o700); err != nil {
		return inputError(log, closing.With(err, rd))
	}
	dir, err := e.fs.MkdirTemp(cfg.SpoolDir, "push-")
	if err != nil {
		return inputError(log, closing.With(err, rd))
	}
	defer func() {
		if err := e.fs.RemoveAll(dir); err != nil {
			log.Error(obs.Input, "spool_dir", dir, "error", err.Error())
		}
	}()
	sum := focus.NewSummary(rd.Columns())
	sp, err := parquet.Spool(ctx, e.fs, dir, rd.Columns(), cfg.MaxRowsPerPart, rd.Next, sum)
	err = closing.With(err, rd)
	if err != nil {
		if ctx.Err() != nil {
			return push.Outcome{Kind: push.Retryable}
		}
		return inputError(log, err)
	}
	d := &push.Delivery{Source: *source, Dataset: focus.CostAndUsage, Scope: list(*scopeFlag), Sequence: seq, SourceReadAt: readAt, Manifest: man,
		ValidateOnly: *validateOnly, RowCount: sum.Rows(), ContentHash: sum.ContentHash(), Totals: sum.Totals(), Parts: sp}
	d.Respool = func(ctx context.Context, rowsPerPart uint64) (out *parquet.Spooled, contentHash string, err error) {
		if err := d.Parts.Remove(); err != nil {
			return nil, "", err
		}
		rd, err := e.open(path)
		if err != nil {
			return nil, "", err
		}
		defer closing.Into(&err, rd)
		again := focus.NewSummary(rd.Columns())
		out, err = parquet.Spool(ctx, e.fs, dir, rd.Columns(), rowsPerPart, rd.Next, again)
		return out, again.ContentHash(), err
	}
	client := newClient(cfg, e, log)
	if !*validateOnly {
		if o, ok := client.Register(ctx, *source, man); !ok {
			return o
		}
	}
	return client.Send(ctx, d)
}
