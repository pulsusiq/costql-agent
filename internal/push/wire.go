package push

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"

	"github.com/pulsusiq/costql-agent/internal/closing"
	"github.com/pulsusiq/costql-agent/internal/parquet"
)

// The JSON spelling of a create and an import (PulsusDB's docs/api.md §11.4 and §11.7), decided here only.

// create is a create's body, in this field order.
type create struct {
	DeliveryID      string            `json:"delivery_id"`
	Dataset         string            `json:"dataset"`
	Scope           []string          `json:"scope"`
	SourceReadAt    string            `json:"source_read_at,omitempty"`
	CorrectionStyle string            `json:"correction_style"`
	Sequence        []uint64          `json:"sequence"`
	MappingVersion  uint64            `json:"mapping_version"`
	FocusVersion    string            `json:"focus_version"`
	Format          string            `json:"format"`
	RowsPerPart     uint64            `json:"rows_per_part"`
	PartCount       int               `json:"part_count"`
	RowCount        uint64            `json:"row_count"`
	ContentHash     string            `json:"content_hash"`
	ControlTotals   map[string]Totals `json:"control_totals"`
	ValidateOnly    bool              `json:"validate_only,omitempty"`
	Manifest        json.RawMessage   `json:"manifest,omitempty"`
}

func createOf(d *Delivery) create {
	c := create{DeliveryID: d.ID(), Dataset: string(d.Dataset), Scope: d.Scope, CorrectionStyle: "replacement",
		Sequence: d.Sequence, MappingVersion: d.Manifest.MappingVersion, FocusVersion: "1.5", Format: "parquet",
		RowsPerPart: d.Parts.RowsPerPart, PartCount: d.Parts.Count, RowCount: d.RowCount, ContentHash: d.ContentHash,
		ControlTotals: map[string]Totals{}}
	if c.Scope == nil {
		c.Scope = []string{}
	}
	if c.Sequence == nil {
		c.Sequence = []uint64{}
	}
	if !d.SourceReadAt.IsZero() {
		c.SourceReadAt = d.SourceReadAt.UTC().Truncate(time.Second).Format(time.RFC3339)
	}
	for k, v := range d.Totals {
		c.ControlTotals[k] = Totals{Billed: v.Billed.String(), Effective: v.Effective.String()}
	}
	if d.ValidateOnly {
		c.ValidateOnly, c.Manifest = true, d.Manifest.Bytes
	}
	return c
}

// importView is what an import answer tells the agent; parts_held goes to a file, and of the failures the first 100 are kept.
type importView struct {
	ID             string
	State          string
	Reason         string
	RowsPerPart    uint64
	PartsHeld      uint64 // how many
	ActiveSequence []uint64
	ReplayEligible bool
	Failures       []Failure
	FailuresTotal  int
	ControlTotals  map[string]Totals
}

var errAnswer = errors.New("an import answer that is not an object")

// decodeTo reads an import answer as a stream. parts_held, ascending, goes to
// the file held as 8-byte big-endian numbers unless held is "" or the state
// already read is not receiving; each failure of a failed import goes to
// onFailure as it is read.
func decodeTo(r io.Reader, held string, fs parquet.FS, onFailure func(id string, f Failure)) (importView, error) {
	var v importView
	if held != "" {
		// An answer without parts_held holds none: no list of an earlier answer stays.
		if err := fs.Remove(held); err != nil && !errors.Is(err, os.ErrNotExist) {
			return v, local(err)
		}
	}
	d := json.NewDecoder(r)
	d.UseNumber()
	if t, err := d.Token(); err != nil || t != json.Delim('{') {
		return v, errAnswer
	}
	for d.More() {
		t, err := d.Token()
		if err != nil {
			return v, err
		}
		key, _ := t.(string)
		switch key {
		case "import_id":
			err = d.Decode(&v.ID)
		case "state":
			err = d.Decode(&v.State)
		case "reason":
			err = d.Decode(&v.Reason)
		case "rows_per_part":
			err = d.Decode(&v.RowsPerPart)
		case "replay_eligible":
			err = d.Decode(&v.ReplayEligible)
		case "active_sequence":
			err = d.Decode(&v.ActiveSequence)
		case "control_totals":
			err = d.Decode(&v.ControlTotals)
		case "failures":
			err = eachArray(d, func() error {
				var f Failure
				if err := d.Decode(&f); err != nil {
					return err
				}
				if len(v.Failures) < MaxFailuresShown {
					v.Failures = append(v.Failures, f)
				}
				if onFailure != nil && v.State == "failed" {
					onFailure(v.ID, f)
				}
				return nil
			})
		case "failures_total":
			err = d.Decode(&v.FailuresTotal)
		case "parts_held":
			if held == "" || v.State != "" && v.State != "receiving" {
				err = skip(d)
			} else {
				v.PartsHeld, err = writeHeld(d, fs, held)
			}
		default:
			err = skip(d)
		}
		if err != nil {
			return v, err
		}
	}
	if _, err := d.Token(); err != nil {
		return v, err
	}
	return v, nil
}

// eachArray calls each for every element of an array, or not at all for null.
func eachArray(d *json.Decoder, each func() error) error {
	t, err := d.Token()
	if err != nil || t == nil {
		return err
	}
	if t != json.Delim('[') {
		return fmt.Errorf("an array was expected, not %v", t)
	}
	for d.More() {
		if err := each(); err != nil {
			return err
		}
	}
	_, err = d.Token()
	return err
}

// skip reads past one value, a token at a time.
func skip(d *json.Decoder) error {
	depth := 0
	for {
		t, err := d.Token()
		if err != nil {
			return err
		}
		switch t {
		case json.Delim('{'), json.Delim('['):
			depth++
		case json.Delim('}'), json.Delim(']'):
			depth--
		}
		if depth == 0 {
			return nil
		}
	}
}

// writeHeld streams parts_held into the held file and counts them; a file error is local, a decoding error is not.
func writeHeld(d *json.Decoder, fs parquet.FS, path string) (count uint64, err error) {
	f, err := fs.Create(path)
	if err != nil {
		return 0, local(err)
	}
	w := bufio.NewWriter(f)
	var b [8]byte
	err = eachArray(d, func() error {
		t, err := d.Token()
		if err != nil {
			return err
		}
		num, ok := t.(json.Number)
		if !ok {
			return fmt.Errorf("parts_held holds %v", t)
		}
		n, err := strconv.ParseUint(string(num), 10, 64)
		if err != nil {
			return err
		}
		binary.BigEndian.PutUint64(b[:], n)
		if _, err := w.Write(b[:]); err != nil {
			return local(err)
		}
		count++
		return nil
	})
	if err == nil {
		err = local(w.Flush())
	}
	if cerr := f.Close(); err == nil {
		err = local(cerr)
	}
	return count, err
}

// walk calls send for each part 1…count the held file does not name; the file
// is ascending, and no file holds none. A file it cannot read is a local error,
// before any part it might name is sent.
func walk(fs parquet.FS, path string, count uint64, send func(n uint64) error) (err error) {
	r := io.Reader(eofReader{})
	f, err := fs.Open(path)
	switch {
	case err == nil:
		defer func() { err = closing.With(err, localCloser{f}) }()
		r = f
	case !errors.Is(err, os.ErrNotExist):
		return local(err)
	}
	br := bufio.NewReader(r)
	var b [8]byte
	next := func() (uint64, bool, error) {
		_, err := io.ReadFull(br, b[:])
		switch {
		case err == io.EOF:
			return 0, false, nil
		case err != nil:
			return 0, false, local(fmt.Errorf("the held parts file: %w", err))
		}
		return binary.BigEndian.Uint64(b[:]), true, nil
	}
	h, ok, err := next()
	if err != nil {
		return err
	}
	for n := uint64(1); n <= count; n++ {
		for ok && h < n {
			if h, ok, err = next(); err != nil {
				return err
			}
		}
		if ok && h == n {
			continue
		}
		if err := send(n); err != nil {
			if errors.Is(err, errStop) {
				return nil
			}
			return err
		}
	}
	return nil
}

// localCloser makes a close error local: the file is the agent's own.
type localCloser struct{ c io.Closer }

func (l localCloser) Close() error { return local(l.c.Close()) }

type eofReader struct{}

func (eofReader) Read([]byte) (int, error) { return 0, io.EOF }
