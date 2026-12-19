package parquet

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pq "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"

	"github.com/pulsusiq/costql-agent/internal/closing/closetest"
	"github.com/pulsusiq/costql-agent/internal/dec"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/focusfile"
)

// source yields n generated rows over cols: BilledCost, ChargePeriodStart, x_N.
func source(n int) ([]focus.Column, func() (focus.Row, error)) {
	cols := []focus.Column{{Name: "BilledCost", Kind: focus.Decimal}, {Name: "ChargePeriodStart", Kind: focus.DateTime}, {Name: "x_N", Kind: focus.String}}
	i := 0
	return cols, func() (focus.Row, error) {
		if i == n {
			return nil, io.EOF
		}
		i++
		d, _ := dec.Parse(fmt.Sprintf("%d.25", i))
		us := int64(1794736800000000 + i)
		return focus.Row{{Text: d.String(), Dec: d}, {Text: focus.FormatMicros(us), Micros: us}, {Text: fmt.Sprint("n", i)}}, nil
	}
}

func fileSource(t *testing.T, path string) ([]focus.Column, func() (focus.Row, error)) {
	t.Helper()
	r, err := focusfile.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closetest.Close(t, r) })
	return r.Columns(), r.Next
}

func spool(t *testing.T, cols []focus.Column, next func() (focus.Row, error), r uint64) (*Spooled, *focus.Summary) {
	t.Helper()
	s := focus.NewSummary(cols)
	sp, err := Spool(context.Background(), OS, t.TempDir(), cols, r, next, s)
	if err != nil {
		t.Fatal(err)
	}
	return sp, s
}

func TestSplit(t *testing.T) {
	for _, c := range []struct {
		rows int
		want []uint64
	}{{0, nil}, {1, []uint64{1}}, {3, []uint64{3}}, {4, []uint64{3, 1}}, {6, []uint64{3, 3}}} {
		t.Run(fmt.Sprint(c.rows), func(t *testing.T) {
			cols, next := source(c.rows)
			sp, _ := spool(t, cols, next, 3)
			var got []uint64
			for n := 1; n <= sp.Count; n++ {
				p, err := sp.Part(n)
				if err != nil {
					t.Fatal(err)
				}
				b, err := os.ReadFile(filepath.Join(sp.Dir, fmt.Sprintf("part-%d.parquet", n)))
				if err != nil {
					t.Fatal(err)
				}
				sum := sha256.Sum256(b)
				desc, err := os.ReadFile(filepath.Join(sp.Dir, fmt.Sprintf("part-%d.sha256", n)))
				if err != nil {
					t.Fatal(err)
				}
				if want := fmt.Sprintf("%s %d\n", hex.EncodeToString(sum[:]), p.Rows); string(desc) != want || p.SHA256 != hex.EncodeToString(sum[:]) || p.Size != int64(len(b)) {
					t.Errorf("part %d: descriptor %q, want %q; %+v", n, desc, want, p)
				}
				if rows := openParquet(t, b).NumRows(); rows < 0 || uint64(rows) != p.Rows {
					t.Errorf("part %d holds %d rows, descriptor %d", n, rows, p.Rows)
				}
				got = append(got, p.Rows)
			}
			if fmt.Sprint(got) != fmt.Sprint(c.want) {
				t.Errorf("parts %v, want %v", got, c.want)
			}
		})
	}
}

func openParquet(t *testing.T, b []byte) *pq.File {
	t.Helper()
	f, err := pq.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func readPart(t *testing.T, sp *Spooled, n int) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(sp.Dir, fmt.Sprintf("part-%d.parquet", n)))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRowGroupBytes(t *testing.T) {
	tags := `{"k":"` + strings.Repeat("v", 4096-8) + `"}`
	cols := []focus.Column{{Name: "Tags", Kind: focus.JSON}, {Name: "x_N", Kind: focus.String}}
	i := 0
	next := func() (focus.Row, error) {
		if i == 3000 {
			return nil, io.EOF
		}
		i++
		return focus.Row{{Text: tags}, {Text: fmt.Sprintf("%04d", i)}}, nil
	}
	sp, _ := spool(t, cols, next, 1000000)
	f := openParquet(t, readPart(t, sp, 1))
	groups := f.RowGroups()
	if len(groups) < 2 {
		t.Fatalf("%d row groups", len(groups))
	}
	total := int64(0)
	for _, g := range groups {
		if bytesOfValues := g.NumRows() * int64(len(tags)+4); bytesOfValues > 8<<20 {
			t.Errorf("row group of %d rows: %d bytes of values", g.NumRows(), bytesOfValues)
		}
		total += g.NumRows()
	}
	if total != 3000 {
		t.Errorf("%d rows", total)
	}
}

func TestDeterministic(t *testing.T) {
	cols, next := fileSource(t, "../../testdata/push5.csv")
	a, _ := spool(t, cols, next, 2)
	cols, next = fileSource(t, "../../testdata/push5.csv")
	b, _ := spool(t, cols, next, 2)
	if a.Count != 3 || b.Count != 3 {
		t.Fatalf("parts %d %d", a.Count, b.Count)
	}
	for n := 1; n <= 3; n++ {
		if !bytes.Equal(readPart(t, a, n), readPart(t, b, n)) {
			t.Errorf("part %d differs", n)
		}
	}
}

func TestSchema(t *testing.T) {
	cols, next := fileSource(t, "../../testdata/push5.csv")
	sp, _ := spool(t, cols, next, 2)
	f := openParquet(t, readPart(t, sp, 1))
	fields := f.Schema().Fields()
	if len(fields) != 23 {
		t.Fatalf("%d fields", len(fields))
	}
	for i, fl := range fields {
		if i > 0 && fields[i-1].Name() >= fl.Name() {
			t.Errorf("field %d %s after %s", i, fl.Name(), fields[i-1].Name())
		}
		if !fl.Optional() {
			t.Errorf("%s not OPTIONAL", fl.Name())
		}
		c, _ := focus.Lookup(fl.Name())
		lt := logical(fl)
		switch c.Kind {
		case focus.Decimal:
			d, ok := lt.(*format.DecimalType)
			if fl.Type().Kind() != pq.FixedLenByteArray || fl.Type().Length() != 16 || !ok || d.Precision != 38 || d.Scale != 12 {
				t.Errorf("%s: %v %v", fl.Name(), fl.Type(), lt)
			}
		case focus.DateTime:
			ts, ok := lt.(*format.TimestampType)
			if fl.Type().Kind() != pq.Int64 || !ok || !ts.IsAdjustedToUTC {
				t.Errorf("%s: %v %v", fl.Name(), fl.Type(), lt)
			} else if _, micros := ts.Unit.Value.(*format.MicroSeconds); !micros {
				t.Errorf("%s: unit %v", fl.Name(), &ts.Unit)
			}
		default:
			if _, ok := lt.(*format.StringType); fl.Type().Kind() != pq.ByteArray || !ok {
				t.Errorf("%s: %v %v", fl.Name(), fl.Type(), lt)
			}
		}
	}
	gcols, gnext := source(16385)
	sp, _ = spool(t, gcols, gnext, 1000000)
	f = openParquet(t, readPart(t, sp, 1))
	var sizes []int64
	for _, g := range f.RowGroups() {
		sizes = append(sizes, g.NumRows())
	}
	if fmt.Sprint(sizes) != "[16384 1]" {
		t.Errorf("row groups %v", sizes)
	}
	md := f.Metadata()
	for _, rg := range md.RowGroups {
		for _, cc := range rg.Columns {
			if cc.MetaData.Codec != format.Snappy {
				t.Errorf("column %v codec %v", cc.MetaData.PathInSchema, cc.MetaData.Codec)
			}
		}
	}
	if md.CreatedBy != "costql-agent "+Version {
		t.Errorf("created_by %q", md.CreatedBy)
	}
}

func logical(f pq.Field) format.LogicalTypeValue {
	if lt := f.Type().LogicalType(); lt != nil {
		return lt.Value
	}
	return nil
}

// canonical decodes a part with parquet-go alone and returns each row's cells as canonical text, "null" for a null.
func canonical(t *testing.T, b []byte) []string {
	f := openParquet(t, b)
	fields := f.Schema().Fields()
	rd := pq.NewReader(f)
	defer closetest.Close(t, rd)
	var out []string
	buf := make([]pq.Row, 16)
	for {
		n, err := rd.ReadRows(buf)
		for _, r := range buf[:n] {
			cells := make([]string, len(fields))
			for _, v := range r {
				c := v.Column()
				lt := logical(fields[c])
				_, isDec := lt.(*format.DecimalType)
				_, isTS := lt.(*format.TimestampType)
				switch {
				case v.IsNull():
					cells[c] = "null"
				case isDec:
					x := new(big.Int).SetBytes(v.ByteArray())
					if v.ByteArray()[0]&0x80 != 0 {
						x.Sub(x, new(big.Int).Lsh(big.NewInt(1), 128))
					}
					cells[c] = new(big.Rat).SetFrac(x, new(big.Int).Exp(big.NewInt(10), big.NewInt(12), nil)).FloatString(12)
				case isTS:
					cells[c] = time.UnixMicro(v.Int64()).UTC().Format("2006-01-02T15:04:05.000000Z")
				default:
					cells[c] = string(v.ByteArray())
				}
			}
			out = append(out, strings.Join(cells, "|"))
		}
		if err != nil {
			return out
		}
	}
}

// imRows is testdata/im.csv, every cell as its literal canonical text, columns in byte order of name.
const imRows = `0.058648000000|USD|Usage|2026-11-15T10:00:00.000000Z|0.058648000000|0.002923530000|Google Cloud|0.060000000000|20.060666390000|Compute Engine|R1|null
90.000000000000|USD|Usage|2026-11-15T10:00:00.000000Z|90.000000000000|1.000000000000|Google Cloud|100.000000000000|100.000000000000|Compute Engine|R1|null
10.000000000000|USD|Usage|2026-01-01T08:00:00.000000Z|10.000000000000|1.000000000000|Google Cloud|10.000000000000|10.000000000000|Compute Engine|R1|null
-10.000000000000|USD|Usage|2026-01-01T08:00:00.000000Z|-10.000000000000|1.000000000000|Google Cloud|-10.000000000000|-10.000000000000|Compute Engine|R1|null
5.000000000000|USD|Usage|2026-01-01T08:00:00.000000Z|5.000000000000|0.500000000000|Google Cloud|0.000000000000|10.000000000000|Compute Engine|R1c|null
12.000000000000|USD|Tax|2026-11-01T00:00:00.000000Z|12.000000000000|null|Google Cloud|12.000000000000|null|null|R2|null
-0.010000000000|USD|Adjustment|2026-11-01T00:00:00.000000Z|-0.010000000000|null|Google Cloud|-0.010000000000|null|null|R2|null
1.500000000000|USD|Usage|2026-11-15T10:00:00.250000Z|1.500000000000|null|null|1.500000000000|1.000000000000|Maps API|R1|THIRD_PARTY_AGENCY
100.000000000000|USD|Usage|2026-11-15T10:00:00.000000Z|100.000000000000|1.000000000000|Google Cloud|100.000000000000|100.000000000000|Compute Engine|R1|null`

func TestRoundTrip(t *testing.T) {
	cols, next := fileSource(t, "../../testdata/im.csv")
	sp, _ := spool(t, cols, next, 4)
	if sp.Count != 3 {
		t.Fatalf("%d parts", sp.Count)
	}
	var got []string
	for n := 1; n <= sp.Count; n++ {
		got = append(got, canonical(t, readPart(t, sp, n))...)
	}
	want := strings.Split(imRows, "\n")
	if len(got) != len(want) {
		t.Fatalf("%d rows, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("row %d:\n got %s\nwant %s", i+1, got[i], want[i])
		}
	}
}

func TestHashIndependentOfSplit(t *testing.T) {
	cols, next := fileSource(t, "../../testdata/push5.csv")
	a, sa := spool(t, cols, next, 1)
	cols, next = fileSource(t, "../../testdata/push5.csv")
	b, sb := spool(t, cols, next, 1000)
	if a.Count != 5 || b.Count != 1 {
		t.Fatalf("parts %d %d", a.Count, b.Count)
	}
	if sa.ContentHash() != sb.ContentHash() || sa.ContentHash() != "d28c0d1e00365aa537527fd3a7caaff51ae5fc951ec76186927f7dbb71a0a84e" {
		t.Errorf("content hashes %s %s", sa.ContentHash(), sb.ContentHash())
	}
	pa, _ := a.Part(1)
	pb, _ := b.Part(1)
	if pa.SHA256 == pb.SHA256 || pa.SHA256 == "" {
		t.Errorf("part SHA-256s %q %q", pa.SHA256, pb.SHA256)
	}
}
