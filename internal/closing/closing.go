// Package closing keeps a close error: it is added to the error the caller returns,
// so a failed close is never lost and never hides the error before it. When the
// close succeeds, the caller's error is returned as it was, the same value.
package closing

import (
	"errors"
	"io"
)

// Into closes c and adds its error to *errp. Use it in a defer, with a named error result.
func Into(errp *error, c io.Closer) { *errp = With(*errp, c) }

// With closes c and returns err with c's close error added. Use it on a return path.
func With(err error, c io.Closer) error {
	if cerr := c.Close(); cerr != nil {
		return errors.Join(err, cerr)
	}
	return err
}
