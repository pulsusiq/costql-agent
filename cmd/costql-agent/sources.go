package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"

	"github.com/pulsusiq/costql-agent/internal/config"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/push"
	"github.com/pulsusiq/costql-agent/internal/run"
	"github.com/pulsusiq/costql-agent/internal/state"
)

// newClient is the client of the configured PulsusDB.
func newClient(cfg *config.Config, e env, log *slog.Logger) *push.Client {
	return push.NewClient(push.Config{URL: cfg.PulsusDB.URL, Tenant: cfg.PulsusDB.Tenant, Username: cfg.PulsusDB.Username,
		Password: cfg.PulsusDB.Password, PollTimeout: cfg.PollTimeout, Clock: e.clock, Log: log})
}

// configured is a source with its provider.
type configured struct {
	id       string
	provider provider.Provider
}

// configuredSources makes the provider of every source, or of the one named only.
// A fault in any of them is found before the first is asked.
func configuredSources(cfg *config.Config, only string, e env, log *slog.Logger) ([]configured, error) {
	var out []configured
	for _, source := range cfg.Sources {
		if only != "" && source.ID != only {
			continue
		}
		factory, ok := e.providers[source.Provider]
		if !ok {
			return nil, fmt.Errorf("source %s: provider %s is not known", source.ID, source.Provider)
		}
		made, err := factory(source.ID, source.Settings, log.With("source", source.ID))
		if err != nil {
			return nil, fmt.Errorf("source %s: %w", source.ID, err)
		}
		out = append(out, configured{source.ID, made})
	}
	switch {
	case len(out) == 0 && only != "":
		return nil, fmt.Errorf("no source %s in the configuration", only)
	case len(out) == 0:
		return nil, errors.New("no source in the configuration")
	}
	return out, nil
}

// misused is the end of a command whose arguments or configuration are at fault.
func misused(e env, log *slog.Logger, err error) int {
	inputError(log, err)
	end := run.Result{Kind: run.Failed}
	printed(e, log, lineOf(struct {
		Result run.Kind `json:"result"`
	}{end.Kind}))
	return end.ExitCode()
}

// runSources is the run command: one run of each source, one after another. Its
// exit status is the highest of theirs.
func runSources(ctx context.Context, args []string, e env, log *slog.Logger) int {
	flags := flag.NewFlagSet("run", flag.ContinueOnError)
	flags.SetOutput(e.stderr)
	path := flags.String("config", "", "the configuration file")
	only := flags.String("source", "", "the one source to run; without it all")
	once := flags.Bool("once", false, "one run, then end")
	if err := flags.Parse(args); err != nil {
		return misused(e, log, err)
	}
	if !*once {
		return misused(e, log, errors.New("run needs --once in this version"))
	}
	cfg, sources, err := opened(flags, *path, *only, e, log)
	if err != nil {
		return misused(e, log, err)
	}
	held, err := state.Load(e.fs, cfg.StateFile)
	if err != nil {
		return misused(e, log, err)
	}
	runner := run.Runner{Push: newClient(cfg, e, log), State: held, FS: e.fs, SpoolDir: cfg.SpoolDir, RowsPerPart: cfg.MaxRowsPerPart, Clock: e.clock, Log: log}
	code := 0
	for _, source := range sources {
		result := runner.Once(ctx, source.id, source.provider)
		printed(e, log, result.Line())
		code = max(code, result.ExitCode())
	}
	return code
}

// opened reads the configuration and makes its sources.
func opened(flags *flag.FlagSet, path, only string, e env, log *slog.Logger) (*config.Config, []configured, error) {
	if path == "" {
		return nil, nil, errors.New("--config is required")
	}
	if flags.NArg() > 0 {
		return nil, nil, errors.New(flags.Name() + " takes no file")
	}
	cfg, err := config.Load(path)
	if err != nil {
		return nil, nil, err
	}
	sources, err := configuredSources(cfg, only, e, log)
	return cfg, sources, err
}

// checkSource is the check command: what a run of a source would read, and whether it can. PulsusDB is not asked.
func checkSource(ctx context.Context, args []string, e env, log *slog.Logger) int {
	flags := flag.NewFlagSet("check", flag.ContinueOnError)
	flags.SetOutput(e.stderr)
	path := flags.String("config", "", "the configuration file")
	only := flags.String("source", "", "the source")
	if err := flags.Parse(args); err != nil {
		return misused(e, log, err)
	}
	if *only == "" {
		return misused(e, log, errors.New("--source is required"))
	}
	_, sources, err := opened(flags, *path, *only, e, log)
	if err != nil {
		return misused(e, log, err)
	}
	report, err := sources[0].provider.Check(ctx)
	if err != nil {
		line, code := unchecked(*only, err)
		log.Error("check", "source", *only, "reason", line.Reason)
		printed(e, log, lineOf(line))
		return code
	}
	printed(e, log, lineOf(checkedLine(*only, report)))
	return 0
}

// checked is the line of a check.
type checked struct {
	Source       string   `json:"source"`
	FirstDay     *string  `json:"first_day"`
	Lines        uint64   `json:"lines"`
	StartDay     string   `json:"start_day"`
	NewestExport *string  `json:"newest_export"`
	ReadBytes    int64    `json:"read_bytes"`
	Warnings     []string `json:"warnings"`
}

func checkedLine(id string, report provider.Report) checked {
	line := checked{Source: id, Lines: report.Lines, StartDay: report.StartDay, ReadBytes: report.ReadBytes, Warnings: append([]string{}, report.Warnings...)}
	if report.FirstDay != "" {
		line.FirstDay = &report.FirstDay
	}
	if report.NewestExport != 0 {
		newest := focus.FormatMicros(report.NewestExport)
		line.NewestExport = &newest
	}
	return line
}

// failedCheck is the line of a check that could not be made.
type failedCheck struct {
	Source string   `json:"source"`
	Result run.Kind `json:"result"`
	Reason string   `json:"reason"`
	Detail string   `json:"detail,omitempty"` // the cloud's own text
}

func unchecked(id string, err error) (failedCheck, int) {
	end := run.Unread(id, err)
	line := failedCheck{Source: id, Result: end.Kind, Reason: end.Reason}
	var unread *provider.Error
	if errors.As(err, &unread) {
		line.Detail = unread.Detail
	}
	return line, end.ExitCode()
}

func lineOf(value any) []byte {
	raw, err := json.Marshal(value)
	if err != nil {
		panic(err) // texts and counts always marshal
	}
	return append(raw, '\n')
}
