package focus

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"testing"

	"github.com/pulsusiq/costql-agent/internal/dec"
)

func text(s string) Value { return Value{Text: s} }

var null = Value{Null: true}

func TestContentHashV122(t *testing.T) {
	rows := []Row{
		{text("10.500000000000"), text("2026-11-15T10:00:00.000000Z"), text("Compute Engine"), text("R1")},
		{text("-0.010000000000"), text("2026-11-15T10:00:00.000000Z"), null, text("R2")},
	}
	lens := []int{72, 60}
	digests := []string{
		"bd1f196c2f895c91f7e5532b3d7720418d0141199eb64fb46d399022244cac59",
		"3c05b4886401db11085a015b211699324f50e5f95edd250c6a151ae1896dbdf0",
	}
	for i, r := range rows {
		l := AppendLine(nil, r)
		if len(l) != lens[i] {
			t.Errorf("line %d: %d bytes %q", i, len(l), l)
		}
		d := sha256.Sum256(l)
		if hex.EncodeToString(d[:]) != digests[i] {
			t.Errorf("line %d digest %x", i, d)
		}
	}
	cols := []Column{{Name: "BilledCost", Kind: Decimal}, {Name: "ChargePeriodStart", Kind: DateTime}, {Name: "ServiceName", Kind: String}, {Name: "x_AgentRule", Kind: String}}
	s := NewSummary(cols)
	for _, r := range rows {
		if err := s.Add(r); err != nil {
			t.Fatal(err)
		}
	}
	if got := s.ContentHash(); got != "8a9fc4843bf9531e3e27aa129a3d029f2abf90ff78a370bcf0bfc9ac8b528bb2" {
		t.Errorf("content hash %s", got)
	}
	if s.Rows() != 2 {
		t.Errorf("rows %d", s.Rows())
	}
}

func TestLineEscapes(t *testing.T) {
	row := Row{text("A&B <x>"), text("a b"), text("q\"\\"), text("\x01\t"), text("é"), null, text(`{"team":"pay"}`)}
	l := AppendLine(nil, row)
	want := "[\"A&B <x>\",\"a b\",\"q\\\"\\\\\",\"\\u0001\\t\",\"é\",null,\"{\\\"team\\\":\\\"pay\\\"}\"]\n"
	if string(l) != want {
		t.Errorf("line %q, want %q", l, want)
	}
	d := sha256.Sum256(l)
	if got := hex.EncodeToString(d[:]); got != "319d540e99310b7b25f1b2c1dcb727eca3362468e57aa4e2f3a623a3a103dbc3" {
		t.Errorf("digest %s", got)
	}
}

func money(t *testing.T, s string) Value {
	d, err := dec.Parse(s)
	if err != nil {
		t.Fatal(err)
	}
	return Value{Text: d.String(), Dec: d}
}

func TestEmptyAndTotals(t *testing.T) {
	cols := []Column{{Name: "BilledCost", Kind: Decimal}, {Name: "BillingCurrency", Kind: String}, {Name: "EffectiveCost", Kind: Decimal}}
	s := NewSummary(cols)
	if s.ContentHash() != "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" || len(s.Totals()) != 0 || s.Rows() != 0 {
		t.Errorf("empty: %s %v %d", s.ContentHash(), s.Totals(), s.Rows())
	}
	for _, r := range []Row{
		{money(t, "10.5"), text("USD"), money(t, "10.5")},
		{money(t, "-0.01"), text("USD"), null},
		{money(t, "3"), text("GBP"), money(t, "2")},
	} {
		if err := s.Add(r); err != nil {
			t.Fatal(err)
		}
	}
	got := s.Totals()
	if len(got) != 2 || got["USD"].Billed.String() != "10.490000000000" || got["USD"].Effective.String() != "10.500000000000" ||
		got["GBP"].Billed.String() != "3.000000000000" || got["GBP"].Effective.String() != "2.000000000000" {
		t.Errorf("totals %v", got)
	}
	s = NewSummary(cols)
	for i := 1; i <= 64; i++ {
		if err := s.Add(Row{money(t, "1"), text(fmt.Sprintf("C%02d", i)), money(t, "1")}); err != nil {
			t.Fatalf("currency %d: %v", i, err)
		}
	}
	err := s.Add(Row{money(t, "1"), text("C65"), money(t, "1")})
	var ce *CellError
	if !errors.As(err, &ce) || ce.Row != 65 || ce.Column != "BillingCurrency" {
		t.Fatalf("65th currency: %v", err)
	}
}
