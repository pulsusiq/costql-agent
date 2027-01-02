// Package dec is the scale-12 decimal of FOCUS money and quantities: an
// exact count of 10^-12 units held in 128 bits, the range of DECIMAL(38,12).
package dec

import (
	"encoding/binary"
	"errors"
	"math"
	"math/big"
	"math/bits"
	"strings"
)

// Scale is the number of decimal places every value carries.
const Scale = 12

// maxDigits is DECIMAL(38,12)'s precision.
const maxDigits = 38

var (
	// ErrSyntax is text outside FOCUS NumericFormat.
	ErrSyntax = errors.New("not a FOCUS numeric value")
	// ErrPrecision is a non-zero digit past the 12th decimal place.
	ErrPrecision = errors.New("non-zero digit past the 12th decimal place")
	// ErrRange is a value past 38 digits: more than 26 integer digits.
	ErrRange = errors.New("more than 26 integer digits")
)

// D is a count of 10^-12 units, 128-bit two's complement.
type D struct{ hi, lo uint64 }

// max is 10^38 - 1, the largest magnitude.
var max = D{hi: 0x4b3b4ca85a86c47a, lo: 0x098a223fffffffff}

func (d D) neg() bool { return d.hi>>63 == 1 } // the two's complement sign bit

func (d D) negate() D {
	lo, borrow := bits.Sub64(0, d.lo, 0)
	hi, _ := bits.Sub64(0, d.hi, borrow)
	return D{hi, lo}
}

func (d D) abs() D {
	if d.neg() {
		return d.negate()
	}
	return d
}

func (d D) greater(e D) bool { return d.hi > e.hi || d.hi == e.hi && d.lo > e.lo }

// mulAdd is d*10 + digit on a magnitude below 10^38.
func (d D) mulAdd(digit uint64) D {
	carry, lo := bits.Mul64(d.lo, 10)
	lo, c := bits.Add64(lo, digit, 0)
	return D{hi: d.hi*10 + carry + c, lo: lo}
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

// Parse reads FOCUS NumericFormat text exactly: an integer, a decimal, or
// either followed by e or E and an exponent; a leading "-" only.
func Parse(s string) (D, error) {
	i := 0
	neg := i < len(s) && s[i] == '-'
	if neg {
		i++
	}
	intStart := i
	for i < len(s) && isDigit(s[i]) {
		i++
	}
	intEnd, fracStart, fracEnd := i, i, i
	if i < len(s) && s[i] == '.' {
		i++
		fracStart = i
		for i < len(s) && isDigit(s[i]) {
			i++
		}
		fracEnd = i
	}
	if intEnd == intStart && fracEnd == fracStart {
		return D{}, ErrSyntax
	}
	exp := 0
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		eneg := i < len(s) && s[i] == '-'
		if eneg {
			i++
		}
		start := i
		for i < len(s) && isDigit(s[i]) {
			if exp < 1_000_000 {
				exp = exp*10 + int(s[i]-'0')
			}
			i++
		}
		if i == start {
			return D{}, ErrSyntax
		}
		if eneg {
			exp = -exp
		}
	}
	if i != len(s) {
		return D{}, ErrSyntax
	}
	nInt, nFrac := intEnd-intStart, fracEnd-fracStart
	digit := func(k int) byte {
		if k < nInt {
			return s[intStart+k]
		}
		return s[fracStart+k-nInt]
	}
	n := nInt + nFrac
	shift := Scale - nFrac + exp // the digits times 10^shift
	if shift < 0 {
		cut := min(-shift, n)
		for k := n - cut; k < n; k++ {
			if digit(k) != '0' {
				return D{}, ErrPrecision
			}
		}
		n -= cut
		shift = 0
	}
	first := 0
	for first < n && digit(first) == '0' {
		first++
	}
	if first == n {
		return D{}, nil
	}
	if n-first+shift > maxDigits {
		return D{}, ErrRange
	}
	var d D
	for k := first; k < n; k++ {
		d = d.mulAdd(uint64(digit(k) - '0'))
	}
	for ; shift > 0; shift-- {
		d = d.mulAdd(0)
	}
	if neg {
		d = d.negate()
	}
	return d, nil
}

// AppendText appends the canonical text, exactly 12 places, "-" only below zero.
func (d D) AppendText(b []byte) []byte {
	var buf [maxDigits + 3]byte
	i := len(buf)
	m := d.abs()
	for k := 0; k < Scale+1 || m.hi != 0 || m.lo != 0; k++ {
		if k == Scale {
			i--
			buf[i] = '.'
		}
		var r uint64
		hq, hr := bits.Div64(0, m.hi, 10)
		m.lo, r = bits.Div64(hr, m.lo, 10)
		m.hi = hq
		i--
		buf[i] = "0123456789"[r] // r < 10: the remainder of a division by 10
	}
	if d.neg() {
		b = append(b, '-')
	}
	return append(b, buf[i:]...)
}

// String is the canonical text, exactly 12 places.
func (d D) String() string { return string(d.AppendText(nil)) }

// Add returns d + e; ErrRange past 38 digits.
func (d D) Add(e D) (D, error) {
	lo, c := bits.Add64(d.lo, e.lo, 0)
	s := D{hi: d.hi + e.hi + c, lo: lo}
	if s.abs().greater(max) {
		return D{}, ErrRange
	}
	return s, nil
}

// Bytes is the 16-byte big-endian two's complement of the count: Parquet's DECIMAL(38,12).
func (d D) Bytes() [16]byte {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], d.hi)
	binary.BigEndian.PutUint64(b[8:], d.lo)
	return b
}

// Neg is -d.
func (d D) Neg() D { return d.negate() }

// Cmp is -1, 0 or 1 as d is below, equal to or above e.
func (d D) Cmp(e D) int {
	switch {
	case d == e:
		return 0
	case d.neg() != e.neg():
		if d.neg() {
			return -1
		}
		return 1
	case d.greater(e): // of one sign, two's complement keeps the order
		return 1
	}
	return -1
}

// IsZero says whether d is 0.
func (d D) IsZero() bool { return d == D{} }

// Short is the text without trailing zeros, for an ID.
func (d D) Short() string {
	return strings.TrimSuffix(strings.TrimRight(d.String(), "0"), ".")
}

// one is 10^12 units.
var one = big.NewInt(1_000_000_000_000)

func (d D) units() *big.Int {
	m := d.abs()
	n := new(big.Int).SetUint64(m.hi)
	n.Lsh(n, 64).Or(n, new(big.Int).SetUint64(m.lo))
	if d.neg() {
		n.Neg(n)
	}
	return n
}

// quotient is numerator÷denominator units, rounded half to even.
func quotient(numerator, denominator *big.Int) (D, error) {
	negative := numerator.Sign()*denominator.Sign() < 0
	divisor := new(big.Int).Abs(denominator)
	units, rest := new(big.Int).QuoRem(new(big.Int).Abs(numerator), divisor, new(big.Int))
	if half := rest.Lsh(rest, 1).Cmp(divisor); half > 0 || half == 0 && units.Bit(0) == 1 {
		units.Add(units, big.NewInt(1))
	}
	if units.BitLen() > 127 {
		return D{}, ErrRange
	}
	d := D{hi: new(big.Int).Rsh(units, 64).Uint64(), lo: new(big.Int).And(units, new(big.Int).SetUint64(math.MaxUint64)).Uint64()}
	if d.greater(max) {
		return D{}, ErrRange
	}
	if negative {
		d = d.negate()
	}
	return d, nil
}

// FromFloat is the float's exact value, rounded half to even at 12 places.
func FromFloat(f float64) (D, error) {
	exact := new(big.Rat).SetFloat64(f)
	if exact == nil {
		return D{}, ErrSyntax // not a number, or infinite
	}
	return quotient(new(big.Int).Mul(exact.Num(), one), exact.Denom())
}

// ErrDivision is a division by 0.
var ErrDivision = errors.New("division by 0")

// MulDivRound is x·a÷b, rounded half to even at 12 places.
func MulDivRound(x, a, b D) (D, error) {
	if b.IsZero() {
		return D{}, ErrDivision
	}
	return quotient(new(big.Int).Mul(x.units(), a.units()), b.units())
}
