package pulsustest

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"math/big"
	"time"

	"github.com/gowebpki/jcs"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
	"github.com/pulsusiq/costql-agent/internal/closing"
)

// partDigests decodes a Parquet part with parquet-go's generic reader, never the
// agent's code, and returns each row's digest; it adds each billing currency's
// BilledCost and EffectiveCost to sums.
func partDigests(b []byte, sums map[string][2]*big.Int) (_ [][32]byte, err error) {
	f, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		return nil, err
	}
	fields := f.Schema().Fields()
	col := map[string]int{}
	for i, fl := range fields {
		col[fl.Name()] = i
	}
	bc, hasBC := col["BilledCost"]
	ec, hasEC := col["EffectiveCost"]
	cur, hasCur := col["BillingCurrency"]
	rd := parquet.NewReader(f)
	defer closing.Into(&err, rd)
	var out [][32]byte
	buf := make([]parquet.Row, 64)
	for {
		n, err := rd.ReadRows(buf)
		for _, r := range buf[:n] {
			vals := make([]any, len(fields))
			nums := make([]*big.Int, len(fields))
			for _, v := range r {
				c := v.Column()
				if v.IsNull() {
					continue
				}
				var lt format.LogicalTypeValue
				if l := fields[c].Type().LogicalType(); l != nil {
					lt = l.Value
				}
				switch lt.(type) {
				case *format.DecimalType:
					x := new(big.Int).SetBytes(v.ByteArray())
					if v.ByteArray()[0]&0x80 != 0 {
						x.Sub(x, new(big.Int).Lsh(big.NewInt(1), 128))
					}
					nums[c], vals[c] = x, fmt12(x)
				case *format.TimestampType:
					vals[c] = time.UnixMicro(v.Int64()).UTC().Format("2006-01-02T15:04:05.000000Z")
				default:
					vals[c] = string(v.ByteArray())
				}
			}
			raw, err := json.Marshal(vals)
			if err != nil {
				return nil, err
			}
			line, err := jcs.Transform(raw)
			if err != nil {
				return nil, err
			}
			out = append(out, sha256.Sum256(append(line, '\n')))
			if hasCur && vals[cur] != nil {
				k := vals[cur].(string)
				t := sums[k]
				if t[0] == nil {
					t = [2]*big.Int{new(big.Int), new(big.Int)}
				}
				if hasBC && nums[bc] != nil {
					t[0].Add(t[0], nums[bc])
				}
				if hasEC && nums[ec] != nil {
					t[1].Add(t[1], nums[ec])
				}
				sums[k] = t
			}
		}
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

func fmt12(x *big.Int) string {
	s := new(big.Int).Abs(x).String()
	for len(s) <= 12 {
		s = "0" + s
	}
	s = s[:len(s)-12] + "." + s[len(s)-12:]
	if x.Sign() < 0 {
		s = "-" + s
	}
	return s
}
