package dec

import (
	"cmp"
	"errors"
	"math"
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	ok := []struct{ in, want string }{
		{"10.5", "10.500000000000"},
		{"-0.01", "-0.010000000000"},
		{"-0", "0.000000000000"},
		{"1E3", "1000.000000000000"},
		{"1.5e-3", "0.001500000000"},
		{"1e-12", "0.000000000001"},
		{"1.0000000000000", "1.000000000000"},
		{strings.Repeat("9", 26), strings.Repeat("9", 26) + ".000000000000"},
		{"-" + strings.Repeat("9", 26) + ".999999999999", "-" + strings.Repeat("9", 26) + ".999999999999"},
		{"0.000000000000", "0.000000000000"},
	}
	for _, c := range ok {
		d, err := Parse(c.in)
		if err != nil {
			t.Errorf("Parse(%q): %v", c.in, err)
			continue
		}
		if got := d.String(); got != c.want {
			t.Errorf("Parse(%q) = %s, want %s", c.in, got, c.want)
		}
	}
	bad := []struct {
		in   string
		want error
	}{
		{"1.0000000000001", ErrPrecision},
		{"1e-13", ErrPrecision},
		{"1" + strings.Repeat("0", 26), ErrRange},
		{"+1", ErrSyntax},
		{"1e+3", ErrSyntax},
		{"1,000", ErrSyntax},
		{".", ErrSyntax},
		{"", ErrSyntax},
		{" 1", ErrSyntax},
		{"1.2.3", ErrSyntax},
	}
	for _, c := range bad {
		if _, err := Parse(c.in); !errors.Is(err, c.want) {
			t.Errorf("Parse(%q) error %v, want %v", c.in, err, c.want)
		}
	}
	if n := testing.AllocsPerRun(100, func() { _, _ = Parse("10.5") }); n != 0 {
		t.Errorf("Parse allocates %v times per value", n)
	}
}

func TestAdd(t *testing.T) {
	a, _ := Parse("0.1")
	b, _ := Parse("0.2")
	s, err := a.Add(b)
	if err != nil || s.String() != "0.300000000000" {
		t.Fatalf("0.1+0.2 = %s, %v", s.String(), err)
	}
	n, _ := Parse("-10.5")
	if s, _ := a.Add(n); s.String() != "-10.400000000000" {
		t.Errorf("0.1 + -10.5 = %s", s.String())
	}
	max, err := Parse(strings.Repeat("9", 26) + ".999999999999")
	if err != nil {
		t.Fatal(err)
	}
	one, _ := Parse("1e-12")
	if _, err := max.Add(one); !errors.Is(err, ErrRange) {
		t.Errorf("past 38 digits: %v, want ErrRange", err)
	}
	neg, _ := Parse("-" + strings.Repeat("9", 26) + ".999999999999")
	mone, _ := Parse("-1e-12")
	if _, err := neg.Add(mone); !errors.Is(err, ErrRange) {
		t.Errorf("past 38 digits, negative: %v, want ErrRange", err)
	}
}

func TestBytes(t *testing.T) {
	d, _ := Parse("-1e-12")
	b := d.Bytes()
	for i, x := range b {
		if x != 0xff {
			t.Fatalf("-1e-12 byte %d = %x, want ff: % x", i, x, b)
		}
	}
	d, _ = Parse("1")
	want := [16]byte{10: 0x00, 11: 0xe8, 12: 0xd4, 13: 0xa5, 14: 0x10, 15: 0x00}
	if got := d.Bytes(); got != want {
		t.Fatalf("1 = % x, want % x", got, want)
	}
	d, _ = Parse("-2")
	b = d.Bytes()
	if b[0] != 0xff || b[15] != 0x00 || b[11] != 0x2e {
		t.Fatalf("-2 = % x", b)
	}
}

func number(t *testing.T, text string) D {
	t.Helper()
	d, err := Parse(text)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestFromFloat(t *testing.T) {
	for _, c := range []struct {
		in   float64
		want string
	}{
		{0.0009765625, "0.000976562500"},
		{0.1, "0.100000000000"},
		{31657138786926592, "31657138786926592.000000000000"},
		{-2.5e-13, "0.000000000000"},
		{-1.5, "-1.500000000000"},
	} {
		if d, err := FromFloat(c.in); err != nil || d.String() != c.want {
			t.Errorf("%g: %s %v, want %s", c.in, d, err, c.want)
		}
	}
	for _, in := range []float64{math.NaN(), math.Inf(-1)} {
		if _, err := FromFloat(in); !errors.Is(err, ErrSyntax) {
			t.Errorf("%g: %v", in, err)
		}
	}
	if _, err := FromFloat(1e26); !errors.Is(err, ErrRange) {
		t.Errorf("1e26: %v", err)
	}
}

func TestMulDivRound(t *testing.T) {
	for _, c := range []struct{ x, a, b, want string }{
		{"1000", "1", "150", "6.666666666667"},
		{"1e-12", "1", "2", "0.000000000000"}, // half goes to the even neighbour
		{"1e-12", "3", "2", "0.000000000002"},
		{"-1e-12", "3", "2", "-0.000000000002"},
		{"-1000", "1", "150", "-6.666666666667"},
		{"99999999999999999999999999", "3", "3", "99999999999999999999999999.000000000000"},
	} {
		got, err := MulDivRound(number(t, c.x), number(t, c.a), number(t, c.b))
		if err != nil || got.String() != c.want {
			t.Errorf("%s·%s÷%s = %s %v, want %s", c.x, c.a, c.b, got, err, c.want)
		}
	}
	if _, err := MulDivRound(number(t, "1"), number(t, "1"), D{}); err == nil {
		t.Error("÷ 0 accepted")
	}
	if _, err := MulDivRound(number(t, "1e25"), number(t, "1e25"), number(t, "1")); !errors.Is(err, ErrRange) {
		t.Errorf("1e50: %v", err)
	}
}

func TestCompare(t *testing.T) {
	order := []string{"-99999999999999999999999999", "-1", "-1e-12", "0", "1e-12", "1", "99999999999999999999999999"}
	for i, one := range order {
		for j, other := range order {
			if got, want := number(t, one).Cmp(number(t, other)), cmp.Compare(i, j); got != want {
				t.Errorf("%s against %s: %d, want %d", one, other, got, want)
			}
		}
	}
	if got := number(t, "-1").Neg(); got != number(t, "1") || !(D{}).IsZero() || got.IsZero() {
		t.Errorf("Neg %s", got)
	}
	for in, want := range map[string]string{"20": "20", "0": "0", "0.50": "0.5", "-1.25": "-1.25", "100": "100"} {
		if got := number(t, in).Short(); got != want {
			t.Errorf("%s short %s, want %s", in, got, want)
		}
	}
}
