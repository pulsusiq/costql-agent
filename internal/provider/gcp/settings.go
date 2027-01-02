package gcp

import (
	"bytes"
	"errors"
	"fmt"
	"regexp"
	"time"

	"gopkg.in/yaml.v3"
)

// settings are a source's settings block (design §4).
type settings struct {
	ExportTable    string `yaml:"export_table"`
	JobProject     string `yaml:"job_project"`
	Location       string `yaml:"location"`
	BillingAccount string `yaml:"billing_account"`
	StartDay       string `yaml:"start_day"`
	MaxBytesBilled int64  `yaml:"max_bytes_billed"`
}

// exportTable is what may stand in a statement: nothing that could end a name.
var exportTable = regexp.MustCompile(`^[a-z0-9-]+\.[A-Za-z0-9_]+\.[A-Za-z0-9_]+$`)

// earliestStart is the first whole day on which the export has the price columns that the conversion reads.
const earliestStart = "2025-08-02"

func readSettings(block yaml.Node) (s settings, err error) {
	raw, err := yaml.Marshal(&block)
	if err != nil {
		return s, err
	}
	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	decoder.KnownFields(true)
	if err := decoder.Decode(&s); err != nil {
		return s, err
	}
	for name, value := range map[string]string{"job_project": s.JobProject, "location": s.Location, "billing_account": s.BillingAccount} {
		if value == "" {
			return s, fmt.Errorf("%s is missing", name)
		}
	}
	if !exportTable.MatchString(s.ExportTable) {
		return s, errors.New("export_table must be project.dataset.table, of letters, digits, _ and -")
	}
	if _, err := time.Parse(time.DateOnly, s.StartDay); err != nil {
		return s, errors.New("start_day must be a day as 2026-12-30")
	}
	if s.StartDay < earliestStart {
		return s, fmt.Errorf("start_day must be %s or later: before it the export has no prices", earliestStart)
	}
	if s.MaxBytesBilled <= 0 {
		return s, errors.New("max_bytes_billed must be above 0")
	}
	return s, nil
}
