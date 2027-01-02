package gcp

import (
	_ "embed"

	"github.com/pulsusiq/costql-agent/internal/manifest"
)

// manifestText has the version of the conversion, the statements and itself,
// mapping_version. Whoever corrects one of them raises it; the next run then
// sends every day again.
//
//go:embed manifest.json
var manifestText []byte

func ownManifest() (manifest.Manifest, error) { return manifest.Parse(manifestText) }
