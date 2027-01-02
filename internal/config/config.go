// Package config reads the agent's configuration file (design §4).
package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/pulsusiq/costql-agent/internal/push"
)

// Defaults of design §4.
const (
	DefaultStateFile      = "state/agent.json"
	DefaultSpoolDir       = "spool"
	DefaultMaxRowsPerPart = 1_000_000 // also the most that PulsusDB takes
	DefaultInterval       = 6 * time.Hour
)

// PulsusDB is where the agent pushes.
type PulsusDB struct {
	URL          string `yaml:"url"`
	Tenant       string `yaml:"tenant"`
	Username     string `yaml:"username"`
	PasswordFile string `yaml:"password_file"`
	Password     string `yaml:"-"` // read from PasswordFile
}

// Source is one configured source.
type Source struct {
	ID       string        `yaml:"id"`
	Provider string        `yaml:"provider"`
	Interval time.Duration `yaml:"interval"`
	Settings yaml.Node     `yaml:"settings"` // the provider's block, undecoded
}

// Config is the whole file.
type Config struct {
	PulsusDB       PulsusDB      `yaml:"pulsusdb"`
	StateFile      string        `yaml:"state_file"`
	SpoolDir       string        `yaml:"spool_dir"`
	Listen         string        `yaml:"listen"`
	MaxRowsPerPart uint64        `yaml:"max_rows_per_part"`
	PollTimeout    time.Duration `yaml:"poll_timeout"`
	Sources        []Source      `yaml:"sources"`
}

// file is the YAML as written; a pointer tells a field given from one absent.
type file struct {
	PulsusDB       PulsusDB       `yaml:"pulsusdb"`
	StateFile      *string        `yaml:"state_file"`
	SpoolDir       *string        `yaml:"spool_dir"`
	Listen         string         `yaml:"listen"`
	MaxRowsPerPart *uint64        `yaml:"max_rows_per_part"`
	PollTimeout    *time.Duration `yaml:"poll_timeout"`
	Sources        []struct {
		ID       string         `yaml:"id"`
		Provider string         `yaml:"provider"`
		Interval *time.Duration `yaml:"interval"`
		Settings yaml.Node      `yaml:"settings"`
	} `yaml:"sources"`
}

// Load reads and checks a configuration file; unknown keys are refused.
func Load(path string) (*Config, error) {
	b, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	var f file
	d := yaml.NewDecoder(bytes.NewReader(b))
	d.KnownFields(true)
	if err := d.Decode(&f); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	c := &Config{PulsusDB: f.PulsusDB, Listen: f.Listen,
		StateFile: or(f.StateFile, DefaultStateFile), SpoolDir: or(f.SpoolDir, DefaultSpoolDir),
		MaxRowsPerPart: or(f.MaxRowsPerPart, DefaultMaxRowsPerPart), PollTimeout: or(f.PollTimeout, push.DefaultPollTimeout)}
	switch {
	case c.PulsusDB.URL == "":
		return nil, fmt.Errorf("%s: pulsusdb.url is required", path)
	case c.PulsusDB.Tenant == "":
		return nil, fmt.Errorf("%s: pulsusdb.tenant is required", path)
	}
	if _, err := push.ParseDestination(c.PulsusDB.URL); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if c.MaxRowsPerPart == 0 || c.MaxRowsPerPart > DefaultMaxRowsPerPart {
		return nil, fmt.Errorf("%s: max_rows_per_part must be 1 to %d", path, DefaultMaxRowsPerPart)
	}
	for i, s := range f.Sources {
		if s.ID == "" || s.Provider == "" {
			return nil, fmt.Errorf("%s: sources[%d] needs id and provider", path, i)
		}
		c.Sources = append(c.Sources, Source{ID: s.ID, Provider: s.Provider, Interval: or(s.Interval, DefaultInterval), Settings: s.Settings})
	}
	if p := c.PulsusDB.PasswordFile; p != "" {
		pw, err := os.ReadFile(filepath.Clean(p))
		if err != nil {
			return nil, fmt.Errorf("%s: pulsusdb.password_file: %w", path, err)
		}
		c.PulsusDB.Password = strings.TrimSuffix(string(pw), "\n")
	}
	return c, nil
}

func or[T any](p *T, def T) T {
	if p == nil {
		return def
	}
	return *p
}

// CheckRun checks what the run command needs beyond Load when it goes on, without --once.
func (c *Config) CheckRun() error {
	if c.Listen == "" {
		return errors.New("listen is required by run")
	}
	return nil
}
