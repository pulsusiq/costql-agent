// Package obs is the agent's logs; metrics and health come with the run command.
package obs

import (
	"io"
	"log/slog"
)

// NewLogger writes JSON lines to w.
func NewLogger(w io.Writer) *slog.Logger { return slog.New(slog.NewJSONHandler(w, nil)) }
