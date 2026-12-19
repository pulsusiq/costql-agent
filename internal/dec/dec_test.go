package dec

import (
	"errors"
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
