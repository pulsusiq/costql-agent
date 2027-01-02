// Package state keeps what each source has sent, so that a run reads only what is
// new (design §5.3). PulsusDB needs nothing of it: without the file, all is read again.
package state

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"

	"github.com/pulsusiq/costql-agent/internal/closing"
	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/provider"
)

// fileVersion is the version of the file's form.
const fileVersion = 2

// Blocked is the day that a source stops in front of.
type Blocked struct {
	Scope        string `json:"scope"`
	Day          string `json:"day"`
	Bill         string `json:"bill"`
	ExportTimeUS int64  `json:"export_time_us"`
	Reason       string `json:"reason"`
}

// PulsusDB is where a source is sent: an address and a tenant there.
type PulsusDB struct {
	URL    string `json:"url"`
	Tenant string `json:"tenant"`
}

// Source is one source's state.
type Source struct {
	PulsusDB       PulsusDB         `json:"pulsusdb"`
	MappingVersion uint64           `json:"mapping_version"`
	StartDay       string           `json:"start_day"`
	ExportTable    string           `json:"export_table"`
	Watermark      *int64           `json:"watermark"`      // the newest export time that is sent whole
	PublishedFrom  string           `json:"published_from"` // the earliest start_day under which a day was published
	ReportedTo     string           `json:"reported_to"`    // the last day up to which every day is sent
	NewestDay      string           `json:"newest_day"`
	NewestExportUS int64            `json:"newest_export_us"`
	Done           map[string]int64 `json:"done"` // what is sent since the watermark moved; 0 for a day without lines
	Blocked        *Blocked         `json:"blocked"`
}

// clone shares nothing with s.
func (s *Source) clone() *Source {
	c := *s
	c.Done = map[string]int64{}
	maps.Copy(c.Done, s.Done)
	if s.Watermark != nil {
		watermark := *s.Watermark
		c.Watermark = &watermark
	}
	if s.Blocked != nil {
		blocked := *s.Blocked
		c.Blocked = &blocked
	}
	return &c
}

type content struct {
	Version int                `json:"version"`
	Sources map[string]*Source `json:"sources"`
}

// File is the state file.
type File struct {
	fs   parquet.FS
	path string
	held content
}

// Load reads the file; without one the state is empty.
func Load(fs parquet.FS, path string) (*File, error) {
	f := &File{fs: fs, path: path, held: content{Version: fileVersion, Sources: map[string]*Source{}}}
	raw, err := readAll(fs, path)
	if errors.Is(err, os.ErrNotExist) {
		return f, nil
	}
	if err != nil {
		return nil, err
	}
	var held content
	if err := json.Unmarshal(raw, &held); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if held.Version != fileVersion {
		return nil, fmt.Errorf("%s: version %d, want %d", path, held.Version, fileVersion)
	}
	for id, source := range held.Sources {
		if source != nil {
			f.held.Sources[id] = source
		}
	}
	return f, nil
}

func readAll(fs parquet.FS, path string) (raw []byte, err error) {
	file, err := fs.Open(path)
	if err != nil {
		return nil, err
	}
	defer closing.Into(&err, file)
	return io.ReadAll(file)
}

// Source is a copy of a source's state, empty for a new one.
func (f *File) Source(id string) *Source {
	if held := f.held.Sources[id]; held != nil {
		return held.clone()
	}
	return (&Source{}).clone()
}

// Save writes the file with one source's state: beside the old one first, so
// that one of the two is whole at any time.
func (f *File) Save(id string, source *Source) error {
	next := content{Version: fileVersion, Sources: maps.Clone(f.held.Sources)}
	next.Sources[id] = source.clone()
	var text bytes.Buffer
	if err := json.NewEncoder(&text).Encode(next); err != nil {
		return err
	}
	if err := f.fs.MkdirAll(filepath.Dir(f.path), 0o700); err != nil {
		return err
	}
	beside := f.path + ".tmp"
	if err := write(f.fs, beside, text.Bytes()); err != nil {
		return err
	}
	if err := f.fs.Rename(beside, f.path); err != nil {
		return err
	}
	f.held = next
	return nil
}

func write(fs parquet.FS, path string, text []byte) (err error) {
	file, err := fs.Create(path)
	if err != nil {
		return err
	}
	defer closing.Into(&err, file)
	if _, err := file.Write(text); err != nil {
		return err
	}
	return file.Sync()
}

// ErrExport is another export_table than the one that the source was sent from.
var ErrExport = errors.New("export_table has changed: copy the old table's partitions into the new one, then move the state file away")

// Adopt empties, keeps or refuses the state for what the configuration says now.
// Another PulsusDB, or another tenant, has nothing of the source.
func (s *Source) Adopt(at PulsusDB, start provider.Start, mappingVersion uint64) error {
	if s.PulsusDB != at {
		*s = Source{PulsusDB: at, Done: map[string]int64{}}
	}
	switch {
	case s.ExportTable != "" && s.ExportTable != start.Export:
		return ErrExport
	case s.PublishedFrom != "" && start.Day > s.PublishedFrom:
		return fmt.Errorf("start_day cannot move forward: PulsusDB has costs from %s", s.PublishedFrom)
	}
	if s.MappingVersion != mappingVersion || start.Day < s.StartDay {
		*s = Source{PulsusDB: at, PublishedFrom: s.PublishedFrom, Done: map[string]int64{}} // all is read again
	}
	s.MappingVersion, s.StartDay, s.ExportTable = mappingVersion, start.Day, start.Export
	return nil
}

// Saw notes the newest day and the newest export time that a run has found. Neither falls.
func (s *Source) Saw(found provider.Found) {
	for _, change := range found.Changes {
		s.NewestDay = max(s.NewestDay, change.Day)
	}
	s.NewestExportUS = max(s.NewestExportUS, found.Until)
}
