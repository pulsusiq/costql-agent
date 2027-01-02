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
	"time"

	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/gcptest"
	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/pulsustest"
	"github.com/pulsusiq/costql-agent/internal/push"
	"github.com/pulsusiq/costql-agent/internal/testfs"
)

// writeRows writes n rows of every FOCUS 1.5 Cost and Usage column, each populated: a full-width export.
func writeRows(t *testing.T, path string, n int) {
	f, err := os.Create(filepath.Clean(path))
	if err != nil {
		t.Fatal(err)
	}
	w := bufio.NewWriterSize(f, 1<<20)
	cols := focus.Columns15()
	names := make([]string, len(cols))
	for i, c := range cols {
		names[i] = c.Name
	}
	write := func(line []byte) {
		if _, err := w.Write(line); err != nil {
			t.Fatal(err)
		}
	}
	write(append([]byte(strings.Join(names, ",")), '\n'))
	var line []byte
	for i := 0; i < n; i++ {
		line = line[:0]
		for j, c := range cols {
			if j > 0 {
				line = append(line, ',')
			}
			switch {
			case c.Kind == focus.Decimal:
				line = fmt.Appendf(line, "%d.%06d", i%1000, (i*7+j)%1000000)
			case c.Kind == focus.DateTime:
				line = fmt.Appendf(line, "2026-11-15T%02d:00:00Z", i%24)
			case c.Kind == focus.JSON:
				line = fmt.Appendf(line, `"{""k"":""v-%d""}"`, (i+j)%50)
			case strings.HasSuffix(c.Name, "Currency"):
				line = append(line, "USD"...)
			default:
				line = fmt.Appendf(line, "%s-%d", c.Name[:4], (i+j)%300)
			}
		}
		write(append(line, '\n'))
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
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
	walk := func(count uint64, next func() (uint64, bool), stopAt int) (code int) {
		base := os.Getenv("COSTQL_AGENT_WALKDIR")
		dir, err := os.MkdirTemp(base, "walk-")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		defer func() {
			if err := testfs.RemoveAll(base, filepath.Base(dir)); err != nil {
				fmt.Fprintln(os.Stderr, err)
				code = 1
			}
		}()
		ans := bufio.NewReader(&heldAnswer{next: next, buf: []byte(`{"import_id":"imp-1","state":"receiving","rows_per_part":25000,"parts_held":[`)})
		before := heapAllocs()
		var sent []uint64
		errStop := fmt.Errorf("stop")
		err = push.WalkHeld(ans, parquet.OS, dir, count, func(n uint64) error {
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
		if err := testfs.WriteFile(os.Getenv("COSTQL_AGENT_VMHWM"), []byte(fmt.Sprintf("%s %d %v", vmHWM(), allocs, sent))); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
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
	b, err := os.ReadFile(filepath.Clean(p))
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
		waitExited(t, cmd)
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
		fails[i] = pulsustest.Failure{RowOrdinal: uint64(i + 1), Column: "BilledCost", Check: "not_null"}
	}
	failed, out := run(50000, pulsustest.Knobs{Failures: fails}, "1,5,50000")
	if !strings.HasPrefix(out, `{"outcome":"failed"`) || !strings.Contains(out, `"failures_total":2000000`) {
		t.Errorf("failures: %.300s", out)
	}
	if failed > 65536 {
		t.Errorf("2,000,000 failures: VmHWM %d KiB", failed)
	}
	for _, mode := range []string{"walk-dense", "walk-sparse"} {
		hwm := filepath.Join(f.dir, mode)
		cmd, _ := childCmd(t.Context(), mode, "COSTQL_AGENT_VMHWM="+hwm, "COSTQL_AGENT_WALKDIR="+f.dir)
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

// TestRunMemoryFlat: a day of 50,000 lines, read from Google's pages, stays under what push is held to.
func TestRunMemoryFlat(t *testing.T) {
	const lines = 50_000
	f := newBillFixture(t, "2026-12-30", false)
	line := gcptest.GK()[0].With(gcptest.Line{"invoice_month": "202612", "export_us": strconv.FormatInt(gcptest.FirstBillNewest, 10)})
	all := make([]gcptest.Line, lines)
	for i := range all {
		start := gcptest.At("2026-12-30T00:00").Add(time.Duration(i%24) * time.Hour)
		all[i] = line.With(gcptest.Line{"resource_name": fmt.Sprintf("vm-%d", i), "usage_start_us": strconv.FormatInt(start.UnixMicro(), 10),
			"usage_end_us": strconv.FormatInt(start.Add(time.Hour).UnixMicro(), 10)})
	}
	f.export.Add(all...)
	hwm := filepath.Join(f.dir, "hwm")
	cmd, out := agent(t, []string{"run", "--config", f.cfg, "--once"}, "COSTQL_AGENT_VMHWM="+hwm, "COSTQL_AGENT_GOOGLE="+f.google.URL)
	waitExited(t, cmd)
	kib, _ := readHWM(t, hwm)
	t.Logf("%d lines: VmHWM %d KiB, %s", lines, kib, out)
	if !strings.Contains(out.String(), `"result":"ok","published":1,`) || kib > 65536 {
		t.Errorf("VmHWM %d KiB, %s", kib, out)
	}
}
