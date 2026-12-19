//go:build linux && !race

package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime/metrics"
	"strconv"
	"strings"
	"testing"

	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/pulsustest"
	"github.com/pulsusiq/costql-agent/internal/push"
)

// writeRows writes n rows of every FOCUS 1.5 Cost and Usage column, each populated: a full-width export.
func writeRows(t *testing.T, path string, n int) {
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := bufio.NewWriterSize(f, 1<<20)
	cols := focus.Columns15()
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
	}
	fmt.Fprintln(w, strings.Join(names, ","))
	for i := 0; i < n; i++ {
		for j, c := range cols {
			if j > 0 {
				w.WriteByte(',')
			}
			switch {
			case c.Kind == focus.Decimal:
				fmt.Fprintf(w, "%d.%06d", i%1000, (i*7+j)%1000000)
			case c.Kind == focus.DateTime:
				fmt.Fprintf(w, "2026-11-15T%02d:00:00Z", i%24)
			case c.Kind == focus.JSON:
				fmt.Fprintf(w, `"{""k"":""v-%d""}"`, (i+j)%50)
			case strings.HasSuffix(c.Name, "Currency"):
				w.WriteString("USD")
			default:
				fmt.Fprintf(w, "%s-%d", c.Name[:4], (i+j)%300)
			}
		}
		w.WriteByte('\n')
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	f.Close()
}

// heldAnswer generates an import answer as it is read: receiving, and parts_held the numbers next gives.
type heldAnswer struct {
	next func() (uint64, bool)
	buf  []byte
	done bool
	n    int
}

func (h *heldAnswer) Read(p []byte) (int, error) {
	for len(h.buf) < len(p) && !h.done {
		v, ok := h.next()
		if !ok {
			h.buf = append(h.buf, "]}"...)
			h.done = true
			break
		}
		if h.n > 0 {
			h.buf = append(h.buf, ',')
		}
		h.n++
		h.buf = strconv.AppendUint(h.buf, v, 10)
	}
	if len(h.buf) == 0 {
		return 0, io.EOF
	}
	n := copy(p, h.buf)
	h.buf = h.buf[n:]
	return n, nil
}

func heapAllocs() uint64 {
	s := []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}}
	metrics.Read(s)
	return s[0].Value.Uint64()
}

func init() {
	walk := func(count uint64, next func() (uint64, bool), stopAt int) int {
		dir, _ := os.MkdirTemp(os.Getenv("COSTQL_AGENT_WALKDIR"), "walk-")
		defer os.RemoveAll(dir)
		ans := bufio.NewReader(&heldAnswer{next: next, buf: []byte(`{"import_id":"imp-1","state":"receiving","rows_per_part":25000,"parts_held":[`)})
		before := heapAllocs()
		var sent []uint64
		errStop := fmt.Errorf("stop")
		err := push.WalkHeld(ans, parquet.OS, dir, count, func(n uint64) error {
			sent = append(sent, n)
			if stopAt > 0 && len(sent) == stopAt {
				return errStop
			}
			return nil
		})
		allocs := heapAllocs() - before
		if err != nil && err != errStop {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		os.WriteFile(os.Getenv("COSTQL_AGENT_VMHWM"), []byte(fmt.Sprintf("%s %d %v", vmHWM(), allocs, sent)), 0o600)
		return 0
	}
	childModes["walk-dense"] = func() int {
		n := uint64(0)
		return walk(5000000, func() (uint64, bool) { n++; return n, n <= 4999998 }, 0)
	}
	childModes["walk-sparse"] = func() int {
		held, i := [3]uint64{1, 2, 3999999999}, 0
		return walk(4000000000, func() (uint64, bool) {
			if i == len(held) {
				return 0, false
			}
			i++
			return held[i-1], true
		}, 1)
	}
}

func readHWM(t *testing.T, p string) (int, []string) {
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	f := strings.Fields(string(b))
	kib, err := strconv.Atoi(f[0])
	if err != nil {
		t.Fatalf("%q", b)
	}
	return kib, f[1:]
}

func TestPushMemoryFlat(t *testing.T) {
	f := newFixture(t)
	f.cfg = f.config(0) // the default part size, 1,000,000 rows
	run := func(rows int, knobs pulsustest.Knobs, seq string) (int, string) {
		t.Helper()
		csv := filepath.Join(f.dir, fmt.Sprintf("rows-%d.csv", rows))
		if _, err := os.Stat(csv); err != nil {
			writeRows(t, csv, rows)
		}
		f.st.SetKnobs(knobs)
		hwm := filepath.Join(f.dir, "hwm")
		args := f.args("--sequence", seq, csv)
		cmd, out := agent(t, args, "COSTQL_AGENT_VMHWM="+hwm)
		cmd.Wait()
		kib, _ := readHWM(t, hwm)
		line := strings.TrimSpace(out.String())
		t.Logf("%d rows, %s: VmHWM %d KiB, %.80s", rows, filepath.Base(f.cfg), kib, line)
		return kib, out.String()
	}
	small, out := run(50000, pulsustest.Knobs{}, "1,1,50000")
	if !strings.HasPrefix(out, `{"outcome":"published"`) {
		t.Fatalf("50,000 rows: %s", out)
	}
	large, out := run(800000, pulsustest.Knobs{}, "1,2,800000")
	if !strings.HasPrefix(out, `{"outcome":"published"`) {
		t.Fatalf("800,000 rows: %s", out)
	}
	if large > 65536 || large > small+8192 {
		t.Errorf("VmHWM 50,000 rows %d KiB, 800,000 rows %d KiB", small, large)
	}
	// Across parts: 25,000 rows a part, 2 parts and 32, so nothing carried from part to part goes unmeasured.
	defaultCfg := f.cfg
	f.cfg = f.config(25000)
	smallParts, out := run(50000, pulsustest.Knobs{}, "1,3,50000")
	if !strings.HasPrefix(out, `{"outcome":"published"`) {
		t.Fatalf("50,000 rows in 2 parts: %s", out)
	}
	largeParts, out := run(800000, pulsustest.Knobs{}, "1,4,800000")
	if !strings.HasPrefix(out, `{"outcome":"published"`) {
		t.Fatalf("800,000 rows in 32 parts: %s", out)
	}
	if largeParts > 65536 || largeParts > smallParts+8192 {
		t.Errorf("VmHWM at 25,000 rows a part: 2 parts %d KiB, 32 parts %d KiB", smallParts, largeParts)
	}
	f.cfg = defaultCfg
	fails := make([]pulsustest.Failure, 2000000)
	for i := range fails {
		fails[i] = pulsustest.Failure{RowOrdinal: uint64(i + 1), Column: "BilledCost", Check: "non_null"}
	}
	failed, out := run(50000, pulsustest.Knobs{Failures: fails}, "1,5,50000")
	fails = nil
	if !strings.HasPrefix(out, `{"outcome":"failed"`) || !strings.Contains(out, `"failures_total":2000000`) {
		t.Errorf("failures: %.300s", out)
	}
	if failed > 65536 {
		t.Errorf("2,000,000 failures: VmHWM %d KiB", failed)
	}
	for _, mode := range []string{"walk-dense", "walk-sparse"} {
		hwm := filepath.Join(f.dir, mode)
		cmd, _ := childCmd(mode, "COSTQL_AGENT_VMHWM="+hwm, "COSTQL_AGENT_WALKDIR="+f.dir)
		if err := cmd.Run(); err != nil {
			t.Fatalf("%s: %v", mode, err)
		}
		kib, rest := readHWM(t, hwm)
		allocs, _ := strconv.ParseUint(rest[0], 10, 64)
		sent := strings.Join(rest[1:], " ")
		t.Logf("%s: VmHWM %d KiB, heap allocations %d bytes, sent %s", mode, kib, allocs, sent)
		if kib > 65536 {
			t.Errorf("%s: VmHWM %d KiB", mode, kib)
		}
		switch mode {
		case "walk-dense":
			if sent != "[4999999 5000000]" {
				t.Errorf("dense: sent %s", sent)
			}
		case "walk-sparse":
			if sent != "[3]" || allocs >= 1<<20 {
				t.Errorf("sparse: sent %s, %d bytes allocated", sent, allocs)
			}
		}
	}
}
