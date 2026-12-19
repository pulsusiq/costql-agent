// Package closetest closes what a test opened and fails the test if the close fails.
package closetest

import (
	"io"
	"testing"
)

// Close closes c; a failed close fails t.
func Close(t testing.TB, c io.Closer) {
	t.Helper()
	if err := c.Close(); err != nil {
		t.Error("close:", err)
	}
}
