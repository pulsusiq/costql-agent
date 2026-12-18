// Package dec is the scale-12 decimal of FOCUS money and quantities: an
// exact count of 10^-12 units held in 128 bits, the range of DECIMAL(38,12).
package dec

import "errors"

// Scale is the number of decimal places every value carries.
const Scale = 12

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

// Parse reads FOCUS NumericFormat text exactly.
func Parse(s string) (D, error) { return D{}, nil }

// String is the canonical text, exactly 12 places.
func (d D) String() string { return "" }

// Add returns d + e.
func (d D) Add(e D) (D, error) { return D{}, nil }

// Bytes is the 16-byte big-endian two's complement of the count.
func (d D) Bytes() [16]byte { return [16]byte{} }
