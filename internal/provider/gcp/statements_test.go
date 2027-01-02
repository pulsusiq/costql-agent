package gcp

import (
	"testing"
	"time"

	"github.com/pulsusiq/costql-agent/internal/gcptest"
	"github.com/pulsusiq/costql-agent/internal/provider/gcp/statements"
)

// TestStatements: the stand-in fails the test for a statement that is not the
// embedded text with the table's name, or that has other parameters. What the
// parameters are, the two watermarks and the answers show.
func TestStatements(t *testing.T) {
	f := newFixture(t, "2026-12-30")
	f.export.Add(gcptest.GB()...)
	all := f.readAll()
	if len(all) != 6 {
		t.Errorf("%d deliveries", len(all))
	}
	since := int64(gcptest.FirstBillNewest - 2)
	found, err := f.google.Changed(t.Context(), f.clock.Now(), &since)
	if err != nil || len(found.Changes) != 2 || found.Until != gcptest.FirstBillNewest {
		t.Errorf("after a watermark: %+v %v", found, err)
	}
	var sinces []int64
	for _, request := range f.export.Requests() {
		if request.Statement == statements.Changed {
			sinces = append(sinces, request.Since)
		}
	}
	firstBill := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC).UnixMicro()
	if len(sinces) != 2 || sinces[0] != firstBill || sinces[1] != since {
		t.Errorf("@since %v, want %d and %d", sinces, firstBill, since)
	}
}
