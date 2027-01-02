package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func load(t *testing.T, body string) (*Config, error) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "agent.yaml")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return Load(p)
}

func TestLoad(t *testing.T) {
	c, err := load(t, "pulsusdb: {url: https://p.example, tenant: acme}\nsources: [{id: gcp-main, provider: gcp}]\n")
	if err != nil {
		t.Fatal(err)
	}
	if c.PulsusDB.URL != "https://p.example" || c.PulsusDB.Tenant != "acme" || c.StateFile != "state/agent.json" || c.SpoolDir != "spool" ||
		c.MaxRowsPerPart != 1000000 || c.PollTimeout != 30*time.Minute || c.Listen != "" || len(c.Sources) != 1 || c.Sources[0].Interval != 6*time.Hour {
		t.Errorf("defaults %+v", c)
	}
	pw := filepath.Join(t.TempDir(), "pw")
	if err := os.WriteFile(pw, []byte("pw\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err = load(t, `pulsusdb:
  url: https://q.example
  tenant: other
  username: agent
  password_file: `+pw+`
state_file: s.json
spool_dir: sp
listen: ":9100"
max_rows_per_part: 7
poll_timeout: 5m
sources:
  - id: gcp-main
    provider: gcp
    interval: 1h
    settings:
      export_table: p.d.gcp_billing_export_resource_v1_X
      start_month: "202601"
`)
	if err != nil {
		t.Fatal(err)
	}
	want := PulsusDB{URL: "https://q.example", Tenant: "other", Username: "agent", PasswordFile: pw, Password: "pw"}
	if c.PulsusDB != want || c.StateFile != "s.json" || c.SpoolDir != "sp" || c.Listen != ":9100" || c.MaxRowsPerPart != 7 || c.PollTimeout != 5*time.Minute {
		t.Errorf("given values %+v", c)
	}
	s := c.Sources[0]
	if s.ID != "gcp-main" || s.Provider != "gcp" || s.Interval != time.Hour {
		t.Errorf("source %+v", s)
	}
	var settings map[string]string
	if err := s.Settings.Decode(&settings); err != nil || !reflect.DeepEqual(settings, map[string]string{"export_table": "p.d.gcp_billing_export_resource_v1_X", "start_month": "202601"}) {
		t.Errorf("settings %v %v", settings, err)
	}
	if err := c.CheckRun(); err != nil {
		t.Errorf("run with listen: %v", err)
	}
	if c, err := load(t, "pulsusdb: {url: \"https://p.example/pulsus/\", tenant: t}\n"); err != nil || c.PulsusDB.URL != "https://p.example/pulsus/" {
		t.Errorf("a url with a path prefix and a trailing slash: %v", err)
	}
	c, err = load(t, "pulsusdb: {url: https://u, tenant: t}\n")
	if err != nil || len(c.Sources) != 0 {
		t.Errorf("no sources: %v", err)
	}
	if err := c.CheckRun(); err == nil || !strings.Contains(err.Error(), "listen") {
		t.Errorf("run without listen: %v", err)
	}
	if c, err := load(t, "pulsusdb: {url: https://u, tenant: t}\nmax_rows_per_part: 1000000\n"); err != nil || c.MaxRowsPerPart != 1_000_000 {
		t.Errorf("1,000,000 rows a part: %v", err)
	}
	for _, c := range []struct{ name, body string }{
		{"no url", "pulsusdb: {tenant: t}\n"},
		{"no tenant", "pulsusdb: {url: https://u}\n"},
		{"a source without id", "pulsusdb: {url: https://u, tenant: t}\nsources: [{provider: gcp}]\n"},
		{"a source without provider", "pulsusdb: {url: https://u, tenant: t}\nsources: [{id: s}]\n"},
		{"max_rows_per_part 0", "pulsusdb: {url: https://u, tenant: t}\nmax_rows_per_part: 0\n"},
		{"max_rows_per_part over what PulsusDB takes", "pulsusdb: {url: https://u, tenant: t}\nmax_rows_per_part: 1000001\n"},
		{"an unknown key", "pulsusdb: {url: https://u, tenant: t}\nspool: x\n"},
		{"an unknown nested key", "pulsusdb: {url: https://u, tenant: t, token: x}\n"},
		{"a url of only a port", "pulsusdb: {url: \"http://:9000\", tenant: t}\n"},
		{"a url with user information", "pulsusdb: {url: \"http://a:b@p.example\", tenant: t}\n"},
		{"a malformed url", "pulsusdb: {url: \"http://[::1\", tenant: t}\n"},
		{"a url without a scheme", "pulsusdb: {url: \"pulsus.example:9000\", tenant: t}\n"},
		{"a url of another scheme", "pulsusdb: {url: \"ftp://pulsus.example\", tenant: t}\n"},
		{"a missing password file", "pulsusdb: {url: https://u, tenant: t, password_file: /nonexistent/pw}\n"},
	} {
		if _, err := load(t, c.body); err == nil {
			t.Errorf("%s accepted", c.name)
		}
	}
}
