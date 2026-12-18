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

	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/pulsustest"
	"github.com/pulsusiq/costql-agent/internal/push"
)

// header is push5.csv's columns and 8 optional ones: 31.
var header = []string{"BilledCost", "BillingAccountId", "BillingAccountName", "BillingAccountType", "BillingCurrency", "BillingPeriodEnd", "BillingPeriodStart",
	"ChargeCategory", "ChargeClass", "ChargeDescription", "ChargePeriodEnd", "ChargePeriodStart", "ContractedCost", "EffectiveCost", "HostProviderName",
	"InvoiceIssuerName", "ListCost", "PricingQuantity", "PricingUnit", "ServiceCategory", "ServiceName", "ServiceProviderName", "SubAccountId", "Tags",
	"ConsumedQuantity", "ConsumedUnit", "ResourceId", "SkuId", "SkuPriceId", "RegionId", "x_AgentRule"}

func writeRows(t *testing.T, path string, n int) {
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := bufio.NewWriterSize(f, 1<<20)
	fmt.Fprintln(w, strings.Join(header, ","))
	for i := 0; i < n; i++ {
		fmt.Fprintf(w, "%d.%06d,A-1,Acme & Co,Billing Account,USD,2026-12-01T00:00:00Z,2026-11-01T00:00:00Z,Usage,,\"Compute, N2 core\",2026-11-15T%02d:00:00Z,2026-11-15T%02d:00:00Z,%d.5,%d.25,Google Cloud,Google Cloud,%d.75,%d,hour,Compute,Compute Engine,Google Cloud,proj-%d,\"{\"\"team\"\":\"\"pay-%d\"\"}\",%d,hour,res-%d,SKU-%d,SKU-%d:0,europe-west2,R1\n",
			i%1000, i, (i%24+1)%24, i%24, i%997, i%991, i%983, i%10, i%50, i%7, i%10, i, i%300, i%300)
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
	f.cfg = f.config(25000)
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
		t.Logf("%d rows: VmHWM %d KiB, %.80s", rows, kib, line)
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
	fails := make([]pulsustest.Failure, 2000000)
	for i := range fails {
		fails[i] = pulsustest.Failure{RowOrdinal: uint64(i + 1), Column: "BilledCost", Check: "non_null"}
	}
	failed, out := run(50000, pulsustest.Knobs{Failures: fails}, "1,3,50000")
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
