package closing

import (
	"errors"
	"testing"
)

type closer struct{ err error }

func (c closer) Close() error { return c.err }

func TestInto(t *testing.T) {
	first, closeErr := errors.New("first"), errors.New("close")
	for _, c := range []struct {
		name      string
		err, cerr error
		want      []error
		nilResult bool
	}{
		{"both nil", nil, nil, nil, true},
		{"only close fails", nil, closeErr, []error{closeErr}, false},
		{"only the work fails", first, nil, []error{first}, false},
		{"both fail", first, closeErr, []error{first, closeErr}, false},
	} {
		err := c.err
		Into(&err, closer{c.cerr})
		if (err == nil) != c.nilResult {
			t.Errorf("%s: Into gave %v", c.name, err)
		}
		for _, w := range c.want {
			if !errors.Is(err, w) {
				t.Errorf("%s: Into lost %v: %v", c.name, w, err)
			}
		}
		if got := With(c.err, closer{c.cerr}); (got == nil) != c.nilResult {
			t.Errorf("%s: With gave %v", c.name, got)
		}
		if c.cerr == nil && err != c.err {
			t.Errorf("%s: a successful close changed the error value: %#v, want %#v", c.name, err, c.err)
		}
	}
}
