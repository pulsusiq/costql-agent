// Package obs is the agent's logs; metrics and health come with the run command.
package obs

import (
	"io"
	"log/slog"
)

// Input is the event of every local error: an input, configuration or spool
// error, with exit 3 (plan §4.6).
const Input = "input"

// NewLogger writes JSON lines to w.
func NewLogger(w io.Writer) *slog.Logger { return slog.New(slog.NewJSONHandler(w, nil)) }
