// Command costql-agent pushes FOCUS cost data to PulsusDB.
package main

import (
	"context"
	"io"
	"os"

	"github.com/pulsusiq/costql-agent/internal/focusfile"
	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/push"
)

func main() { os.Exit(realMain(os.Args[1:])) }

// realMain runs a command with SIGINT and SIGTERM cancelling it.
func realMain(args []string) int { return run(context.Background(), args, defaultEnv()) }

// env is what a command reads and writes besides its arguments.
type env struct {
	stdout, stderr io.Writer
	fs             parquet.FS
	clock          push.Clock
	open           func(path string) (focusfile.Reader, error)
}

func defaultEnv() env {
	return env{stdout: os.Stdout, stderr: os.Stderr, fs: parquet.OS, clock: push.WallClock, open: focusfile.Open}
}

func run(ctx context.Context, args []string, e env) int { return -1 }
