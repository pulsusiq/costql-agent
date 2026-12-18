// Package config reads the agent's configuration file (design §4).
package config

import (
	"errors"
	"time"

	"gopkg.in/yaml.v3"
)

// PulsusDB is where the agent pushes.
type PulsusDB struct {
	URL          string `yaml:"url"`
	Tenant       string `yaml:"tenant"`
	Username     string `yaml:"username"`
	PasswordFile string `yaml:"password_file"`
	Password     string `yaml:"-"`
}

// Source is one configured source.
type Source struct {
	ID       string        `yaml:"id"`
	Provider string        `yaml:"provider"`
	Interval time.Duration `yaml:"interval"`
	Settings yaml.Node     `yaml:"settings"`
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

// Load reads and checks a configuration file.
func Load(path string) (*Config, error) { return nil, errors.New("not built") }

// CheckRun checks what the run command needs beyond Load.
func (c *Config) CheckRun() error { return nil }
