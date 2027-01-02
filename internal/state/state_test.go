package state

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/pulsusiq/costql-agent/internal/parquet"
	"github.com/pulsusiq/costql-agent/internal/provider"
	"github.com/pulsusiq/costql-agent/internal/testfs"
)

// example is design §5.3's file.
const example = `{"version":2,"sources":{"gcp-a":{"pulsusdb":{"url":"https://pulsus.example.internal","tenant":"acme"},"mapping_version":1,"start_day":"2026-12-30","export_table":"p.billing.gcp_billing_export_resource_v1_A",` +
	`"watermark":null,"published_from":"2026-12-30","reported_to":"2026-12-31","newest_day":"2027-01-01","newest_export_us":1798864512329526,` +
	`"done":{"A|202612|2026-12-30":1798864512329524,"A|202612|2026-12-31":0,"A|202612|2027-01-01":1798864512329525},` +
	`"blocked":{"scope":"A|202701|2027-01-01","day":"2027-01-01","bill":"202701","export_time_us":1798864512329526,"reason":"checks"}}}}` + "\n"

func read(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestFile(t *testing.T) {
	path := testfs.Write(t, t.TempDir(), "agent.json", []byte(example))
	file, err := Load(parquet.OS, path)
	if err != nil {
		t.Fatal(err)
	}
	source := file.Source("gcp-a")
	if source.Done["A|202612|2026-12-31"] != 0 || len(source.Done) != 3 || source.Blocked == nil || source.Blocked.Reason != "checks" || source.Watermark != nil {
		t.Errorf("read %+v", source)
	}
	if err := file.Save("gcp-a", source); err != nil || read(t, path) != example {
		t.Errorf("%v, written\n%s", err, read(t, path))
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm()&0o077 != 0 {
		t.Errorf("others can read the file: %v %v", info.Mode(), err)
	}
	source.Done["x"] = 1
	if len(file.Source("gcp-a").Done) != 3 {
		t.Error("a change that is not saved shows")
	}
	if got := file.Source("gcp-b"); got.StartDay != "" || got.Done == nil {
		t.Errorf("a new source %+v", got)
	}
	// In a folder that does not exist yet.
	path = filepath.Join(t.TempDir(), "state", "agent.json")
	if file, err = Load(parquet.OS, path); err != nil {
		t.Fatal(err)
	}
	if err := file.Save("gcp-a", source); err != nil {
		t.Errorf("the first write: %v", err)
	}
	for _, body := range []string{"{", `{"version":1,"sources":{}}`} {
		if _, err := Load(parquet.OS, testfs.Write(t, t.TempDir(), "agent.json", []byte(body))); err == nil {
			t.Errorf("%s accepted", body)
		}
	}
}

// halfFS writes half of each write and then fails.
type halfFS struct{ parquet.FS }

type halfFile struct{ parquet.File }

func (f halfFS) Create(name string) (parquet.File, error) {
	file, err := f.FS.Create(name)
	return halfFile{file}, err
}

func (f halfFile) Write(p []byte) (int, error) {
	written, err := f.File.Write(p[:len(p)/2])
	return written, errors.Join(err, errors.New("write refused"))
}

func TestWriteFailsHalfWay(t *testing.T) {
	path := testfs.Write(t, t.TempDir(), "agent.json", []byte(example))
	file, err := Load(halfFS{parquet.OS}, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Save("gcp-a", &Source{}); err == nil || read(t, path) != example {
		t.Errorf("%v, the file is now\n%s", err, read(t, path))
	}
}

func TestAdopt(t *testing.T) {
	watermark := int64(5)
	here, there := PulsusDB{"https://one", "acme"}, PulsusDB{"https://one", "other"}
	published := Source{PulsusDB: here, MappingVersion: 1, StartDay: "2026-12-10", ExportTable: "p.d.one", Watermark: &watermark, PublishedFrom: "2026-12-10",
		ReportedTo: "2026-12-20", NewestDay: "2026-12-20", NewestExportUS: 5, Done: map[string]int64{"A|202612|2026-12-10": 1}, Blocked: &Blocked{Scope: "x"}}
	emptied := func(version uint64, startDay string) Source {
		return Source{PulsusDB: here, MappingVersion: version, StartDay: startDay, ExportTable: "p.d.one", PublishedFrom: "2026-12-10", Done: map[string]int64{}}
	}
	unpublished := Source{PulsusDB: here, MappingVersion: 1, StartDay: "2026-12-10", ExportTable: "p.d.one", Done: map[string]int64{}}
	elsewhere := unpublished
	elsewhere.PulsusDB = there
	later := unpublished
	later.StartDay = "2026-12-12"
	for _, c := range []struct {
		name    string
		from    Source
		start   provider.Start
		version uint64
		want    Source
		refusal string
	}{
		{"nothing changed", published, provider.Start{Day: "2026-12-10", Export: "p.d.one"}, 1, published, ""},
		{"a new source", Source{Done: map[string]int64{}}, provider.Start{Day: "2026-12-10", Export: "p.d.one"}, 1, unpublished, ""},
		{"a new conversion", published, provider.Start{Day: "2026-12-10", Export: "p.d.one"}, 2, emptied(2, "2026-12-10"), ""},
		{"an earlier start", published, provider.Start{Day: "2026-12-02", Export: "p.d.one"}, 1, emptied(1, "2026-12-02"), ""},
		{"a later start", published, provider.Start{Day: "2026-12-12", Export: "p.d.one"}, 1, published, "start_day cannot move forward: PulsusDB has costs from 2026-12-10"},
		{"a later start, nothing published", unpublished, provider.Start{Day: "2026-12-12", Export: "p.d.one"}, 1, later, ""},
		{"another export", published, provider.Start{Day: "2026-12-10", Export: "p.d.two"}, 1, published,
			"export_table has changed: copy the old table's partitions into the new one, then move the state file away"},
	} {
		got := c.from
		err := got.Adopt(here, c.start, c.version)
		if (err == nil) != (c.refusal == "") || err != nil && !strings.Contains(err.Error(), c.refusal) {
			t.Errorf("%s: %v", c.name, err)
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: %+v, want %+v", c.name, got, c.want)
		}
	}
	// Another tenant has nothing of the source, whatever the first one's state says.
	got := published
	if err := got.Adopt(there, provider.Start{Day: "2026-12-10", Export: "p.d.one"}, 1); err != nil || !reflect.DeepEqual(got, elsewhere) {
		t.Errorf("another tenant: %v %+v", err, got)
	}
}
