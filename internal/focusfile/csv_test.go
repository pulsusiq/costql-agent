package focusfile

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pulsusiq/costql-agent/internal/closing"
	"github.com/pulsusiq/costql-agent/internal/closing/closetest"
	"github.com/pulsusiq/costql-agent/internal/focus"
)

func summarise(t *testing.T, path string) *focus.Summary {
	t.Helper()
	r, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer closetest.Close(t, r)
	s := focus.NewSummary(r.Columns())
	for {
		row, err := r.Next()
		if err == io.EOF {
			return s
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Add(row); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCSVHashes(t *testing.T) {
	if got := summarise(t, "../../testdata/v122.csv").ContentHash(); got != "8a9fc4843bf9531e3e27aa129a3d029f2abf90ff78a370bcf0bfc9ac8b528bb2" {
		t.Errorf("v122.csv: %s", got)
	}
	s := summarise(t, "../../testdata/push5.csv")
	if got := s.ContentHash(); got != "d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e" {
		t.Errorf("push5.csv: %s", got)
	}
	tot := s.Totals()
	if len(tot) != 1 || tot["USD"].Billed.String() != "11.691500000000" || tot["USD"].Effective.String() != "18.891500000000" || s.Rows() != 5 {
		t.Errorf("push5.csv totals %v rows %d", tot, s.Rows())
	}
}

func write(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "f.csv")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestCSVValues(t *testing.T) {
	r0, err := Open(write(t, "\ufeff\"ChargePeriodStart\",BilledCost\n2026-11-15T10:00:00Z,1\n"))
	if err != nil {
		t.Fatalf("a quoted first header after a byte-order mark: %v", err)
	}
	if c := r0.Columns(); len(c) != 2 || c[1].Name != "ChargePeriodStart" {
		t.Errorf("columns %+v", c)
	}
	closetest.Close(t, r0)
	r, err := Open(write(t, "\ufeffChargePeriodStart,BilledCost,x_A\n2026-11-15T10:00:00.5Z,,\n"))
	if err != nil {
		t.Fatal(err)
	}
	defer closetest.Close(t, r)
	cols := r.Columns()
	if len(cols) != 3 || cols[0].Name != "BilledCost" || cols[1].Name != "ChargePeriodStart" || cols[2].Name != "x_A" {
		t.Fatalf("columns %+v", cols)
	}
	row, err := r.Next()
	if err != nil {
		t.Fatal(err)
	}
	if !row[0].Null || row[1].Null || row[1].Text != "2026-11-15T10:00:00.500000Z" || !row[2].Null {
		t.Errorf("row %+v", row)
	}
	if _, err := r.Next(); err != io.EOF {
		t.Errorf("after the last row: %v", err)
	}
}

func TestCSVErrors(t *testing.T) {
	head := "BilledCost,ChargePeriodStart\n"
	good := "1,2026-11-15T10:00:00Z\n"
	for _, c := range []struct {
		name, body string
		row        uint64
		column     string
	}{
		{"zero-byte file", "", 0, ""},
		{"repeated name", "BilledCost,BilledCost\n1,2\n", 0, "BilledCost"},
		{"unknown name", "BilledCost,Foo\n1,2\n", 0, "Foo"},
		{"ragged row", head + good + "1\n", 2, ""},
		{"thirteenth place", head + good + "1.0000000000001,2026-11-15T10:00:00Z\n", 2, "BilledCost"},
		{"no Z", head + good + "1,2026-11-15T10:00:00+00:00\n", 2, "ChargePeriodStart"},
		{"nanoseconds", head + good + "1,2026-11-15T10:00:00.0000001Z\n", 2, "ChargePeriodStart"},
	} {
		t.Run(c.name, func(t *testing.T) {
			err := readAll(c.body, t)
			var ce *focus.CellError
			if !errors.As(err, &ce) {
				t.Fatalf("error %v, want a CellError", err)
			}
			if ce.Row != c.row || ce.Column != c.column {
				t.Errorf("row %d column %q, want %d %q (%v)", ce.Row, ce.Column, c.row, c.column, err)
			}
		})
	}
	txt := filepath.Join(t.TempDir(), "f.txt")
	if err := os.WriteFile(txt, []byte(head+good), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(txt); err == nil || !strings.Contains(err.Error(), ".csv") {
		t.Errorf("a file not .csv: %v", err)
	}
}

func readAll(body string, t *testing.T) (err error) {
	r, err := Open(write(t, body))
	if err != nil {
		return err
	}
	defer closing.Into(&err, r)
	for {
		if _, err := r.Next(); err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
}
