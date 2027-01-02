package push

import (
	"testing"

	"github.com/pulsusiq/costql-agent/internal/focus"
)

func TestDeliveryIDs(t *testing.T) {
	scope := []string{"A", "202611", "2026-11-15"}
	// Each computed outside the Go code.
	if got := ProductionID("gcp-main", focus.CostAndUsage, scope, []uint64{1, 1794758400000000, 4200}); got != "3eebbf68f4876d22ef9499b16d159ab54851af0b7d8ba0a70dffd5fa1dcc1687" {
		t.Errorf("production %s", got)
	}
	if got := ProductionID("gcp-main", focus.CostAndUsage, scope, []uint64{1, 1794736800000000, 4000}); got != "f493d2ef2bde3c66161da74ca3f401c55c69fe23f5da4a769de9fe41ca2354f2" {
		t.Errorf("production D01 %s", got)
	}
	if got := DayID("gcp-main", focus.CostAndUsage, scope, 1, []uint64{1, 1794758400000000, 4200}); got != "6dd3607436dfd3c38a2390deae8af4527499201f0ee7c958253fe347e666c714" {
		t.Errorf("by day %s", got)
	}
	// A day without lines has one sequence under every version, and an ID of its own under each.
	for version, want := range map[uint64]string{1: "0fc11d375bed2d8c397ec63ef37c7b02127e0287035c6c462c5457abdc239383",
		2: "e8714a9ce83f7450e39db6ae25d560349e7350ce9412da42b6d142b04783c8aa"} {
		if got := DayID("gcp-main", focus.CostAndUsage, scope, version, []uint64{0, 0, 0}); got != want {
			t.Errorf("no lines, version %d: %s", version, got)
		}
	}
	const (
		m1  = "32d01b6fd1587e778915240cd301cb1ebe23463f66ecf94d0deb12cee6018782"
		v22 = "8a9fc4843bf9531e3e27aa129a3d029f2abf90ff78a370bcf0bfc9ac8b528bb2"
	)
	seq := []uint64{3, 1794758400000000, 4200}
	v := ValidationID("gcp-main", focus.CostAndUsage, scope, seq, m1, v22)
	if v != "6c83caf2c3eeb91afb4ba1eb1e60abc21baf127b8a5aeee1dfbe162adef70495" {
		t.Errorf("validation %s", v)
	}
	if o := ValidationID("gcp-main", focus.CostAndUsage, scope, seq, v22, v22); o == v || len(o) != 64 {
		t.Errorf("another manifest SHA: %s", o)
	}
	if o := ValidationID("gcp-main", focus.CostAndUsage, scope, seq, m1, m1); o == v || len(o) != 64 {
		t.Errorf("another content hash: %s", o)
	}
}
