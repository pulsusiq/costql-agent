package manifest

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoad(t *testing.T) {
	dir := t.TempDir()
	file := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	m, err := Load("../../testdata/m1.json")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := os.ReadFile("../../testdata/m1.json")
	if m.MappingVersion != 1 || string(m.Bytes) != string(b) || m.SHA256 != "32d01b6fd1587e778915240cd301cb1ebe23463f66ecf94d0deb12cee6018782" {
		t.Errorf("m1.json: %d %s", m.MappingVersion, m.SHA256)
	}
	m, err = Load(file("reordered.json", `{"sequence_elements":["mapping_version","export_time_us","row_count"], "datasets":["CostAndUsage"],"focus_version":"1.5","mapping_version": 1.0}`))
	if err != nil || m.MappingVersion != 1 || m.SHA256 != "32d01b6fd1587e778915240cd301cb1ebe23463f66ecf94d0deb12cee6018782" {
		t.Errorf("reordered, 1.0: %v %d %s", err, m.MappingVersion, m.SHA256)
	}
	for name, body := range map[string]string{
		"missing.json":    `{"focus_version":"1.5"}`,
		"negative.json":   `{"mapping_version":-1}`,
		"fraction.json":   `{"mapping_version":1.5}`,
		"string.json":     `{"mapping_version":"1"}`,
		"notjson.json":    `{"mapping_version":1`,
		"notobject.json":  `[1]`,
		"outofrange.json": `{"mapping_version":1,"a":1e400}`,
		"duplicate.json":  `{"mapping_version":1,"a":1,"a":2}`,
	} {
		if _, err := Load(file(name, body)); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if _, err := Load(filepath.Join(dir, "absent.json")); err == nil {
		t.Error("an absent file accepted")
	}
}
