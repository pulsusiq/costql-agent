// Command costql-agent brings cloud bills to PulsusDB as FOCUS cost data.
//
//	costql-agent check --config agent.yaml --source <id>
//	costql-agent run --config agent.yaml --once [--source <id>]
//	costql-agent push --config agent.yaml --source <id> --manifest <file> \
//	    --scope <key,…> --sequence <n,…> [--source-read-at <time>] [--validate-only] <file>.csv
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"

	"github.com/pulsusiq/costql-agent/internal/clock"
	"github.com/pulsusiq/costql-agent/internal/focusfile"
	"github.com/pulsusiq/costql-agent/internal/obs"
	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp"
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
	return execute(ctx, args, e)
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

// commands are what the agent does; each writes its lines to stdout and returns its exit status.
var commands = []struct {
	name, usage string
	run         func(ctx context.Context, args []string, e env, log *slog.Logger) int
}{
	{"check", "--config <file> --source <id>", checkSource},
	{"run", "--config <file> --once [--source <id>]", runSources},
	{"push", "--config <file> --source <id> --manifest <file> --scope <keys> --sequence <numbers> [--source-read-at <time>] [--validate-only] <file>.csv", pushFile},
}

// execute runs one command and returns its exit status.
func execute(ctx context.Context, args []string, e env) int {
	log := obs.NewLogger(e.stderr)
	for _, command := range commands {
		if len(args) > 0 && args[0] == command.name {
			return command.run(ctx, args[1:], e, log)
		}
	}
	for _, command := range commands {
		if _, err := fmt.Fprintf(e.stderr, "usage: costql-agent %s %s\n", command.name, command.usage); err != nil {
			log.Error("usage", "error", err.Error())
		}
	}
	return finish(e, log, inputError(log, errors.New("no command")))
}

// printed writes a command's line to stdout.
func printed(e env, log *slog.Logger, line []byte) {
	if _, err := e.stdout.Write(line); err != nil {
		log.Error("outcome line", "error", err.Error())
	}
}
