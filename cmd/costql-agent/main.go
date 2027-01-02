// Command costql-agent pushes FOCUS cost data to PulsusDB.
//
//	costql-agent push --config agent.yaml --source <id> --manifest <file> \
//	    --scope <key,…> --sequence <n,…> [--validate-only] <file>.csv
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"

	"github.com/pulsusiq/costql-agent/internal/clock"
	"github.com/pulsusiq/costql-agent/internal/closing"
	"github.com/pulsusiq/costql-agent/internal/config"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/focusfile"
	"github.com/pulsusiq/costql-agent/internal/manifest"
	"github.com/pulsusiq/costql-agent/internal/obs"
	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp"
	"github.com/pulsusiq/costql-agent/internal/push"
)

func main() { os.Exit(realMain(os.Args[1:], defaultEnv())) }

// memoryLimit is the soft limit on the memory the Go runtime manages, unless
// GOMEMLIMIT sets another. Without it the collector lets the heap reach twice
// what is live before collecting, which alone takes a full-width file past the
// 64 MiB bound (plan §8); with it the collector runs sooner instead.
const memoryLimit = 32 << 20

// realMain runs a command with SIGINT and SIGTERM cancelling it.
func realMain(args []string, e env) int {
	if os.Getenv("GOMEMLIMIT") == "" {
		debug.SetMemoryLimit(memoryLimit)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return run(ctx, args, e)
}

// env is what a command reads and writes besides its arguments.
type env struct {
	stdout, stderr io.Writer
	fs             parquet.FS
	clock          clock.Clock
	open           func(path string) (focusfile.Reader, error)
	providers      map[string]provider.Factory
}

func defaultEnv() env {
	return env{stdout: os.Stdout, stderr: os.Stderr, fs: parquet.OS, clock: clock.Wall, open: focusfile.Open, providers: map[string]provider.Factory{"gcp": gcp.New}}
}

// run runs one command and returns its exit status.
func run(ctx context.Context, args []string, e env) int {
	log := obs.NewLogger(e.stderr)
	var o push.Outcome
	if len(args) == 0 || args[0] != "push" {
		if _, err := fmt.Fprintln(e.stderr, "usage: costql-agent push --config <file> --source <id> --manifest <file> --scope <keys> --sequence <numbers> [--validate-only] <file>.csv"); err != nil {
			log.Error("usage", "error", err.Error())
		}
		o = inputError(log, errors.New("no command: push is the only one"))
	} else {
		o = pushFile(ctx, args[1:], e, log)
	}
	if _, err := e.stdout.Write(o.Line()); err != nil {
		log.Error("outcome line", "error", err.Error())
	}
	log.Info("outcome", "outcome", o.Kind, "import_id", o.ImportID)
	return o.ExitCode()
}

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
func pushFile(ctx context.Context, args []string, e env, log *slog.Logger) push.Outcome {
	fl := flag.NewFlagSet("push", flag.ContinueOnError)
	fl.SetOutput(e.stderr)
	cfgPath := fl.String("config", "", "the configuration file")
	source := fl.String("source", "", "the PulsusDB source ID")
	manPath := fl.String("manifest", "", "the capability manifest, a JSON file")
	scopeFlag := fl.String("scope", "", "the scope keys, comma-separated")
	seqFlag := fl.String("sequence", "", "the provider sequence, comma-separated non-negative integers")
	validateOnly := fl.Bool("validate-only", false, "a validation import: the manifest inline, nothing registered or published")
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
	d := &push.Delivery{Source: *source, Dataset: focus.CostAndUsage, Scope: list(*scopeFlag), Sequence: seq, Manifest: man,
		ValidateOnly: *validateOnly, RowCount: sum.Rows(), ContentHash: sum.ContentHash(), Totals: sum.Totals(), Parts: sp}
	d.Respool = func(ctx context.Context, rowsPerPart uint64) (out *parquet.Spooled, err error) {
		if err := d.Parts.Remove(); err != nil {
			return nil, err
		}
		rd, err := e.open(path)
		if err != nil {
			return nil, err
		}
		defer closing.Into(&err, rd)
		return parquet.Spool(ctx, e.fs, dir, rd.Columns(), rowsPerPart, rd.Next, focus.NewSummary(rd.Columns()))
	}
	client := push.NewClient(push.Config{URL: cfg.PulsusDB.URL, Tenant: cfg.PulsusDB.Tenant, Username: cfg.PulsusDB.Username,
		Password: cfg.PulsusDB.Password, PollTimeout: cfg.PollTimeout, Clock: e.clock, Log: log})
	if o, ok := client.Register(ctx, *source, man); !ok {
		return o
	}
	return client.Send(ctx, d)
}
