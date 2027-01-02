// Package state keeps what each source has sent, so that a run reads only what is
// new (design §5.3). It decides nothing that PulsusDB needs.
package state

import (
	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/provider"
)

// Blocked is the day that a source stops in front of.
type Blocked struct {
	Scope        string `json:"scope"`
	ExportTimeUS int64  `json:"export_time_us"`
	Reason       string `json:"reason"`
}

// Source is one source's state.
type Source struct {
	MappingVersion uint64           `json:"mapping_version"`
	StartDay       string           `json:"start_day"`
	ExportTable    string           `json:"export_table"`
	Watermark      *int64           `json:"watermark"`
	PublishedFrom  string           `json:"published_from"`
	ReportedTo     string           `json:"reported_to"`
	NewestDay      string           `json:"newest_day"`
	NewestExportUS int64            `json:"newest_export_us"`
	Done           map[string]int64 `json:"done"`
	Blocked        *Blocked         `json:"blocked"`
}

// File is the state file.
type File struct{}

// Load reads the file; without one the state is empty.
func Load(fs parquet.FS, path string) (*File, error) { return &File{}, nil }

// Source is a copy of a source's state, empty for a new one.
func (f *File) Source(id string) *Source { return &Source{Done: map[string]int64{}} }

// Save writes the file with one source's state.
func (f *File) Save(id string, source *Source) error { return nil }

// Adopt empties, keeps or refuses the state for what the configuration says now.
func (s *Source) Adopt(start provider.Start, mappingVersion uint64) error { return nil }

// Saw notes the newest day and the newest export time that a run has found. Neither falls.
func (s *Source) Saw(found provider.Found) {}
