package gcp

import (
	_ "embed"

	"github.com/pulsusiq/costql-agent/internal/manifest"
	"github.com/pulsusiq/costql-agent/internal/provider"
)

// MappingVersion is the version of the conversion, the statements and the
// manifest. Whoever corrects one of them raises it, here and in manifest.json;
// the next run then sends every day again.
const MappingVersion = 1

//go:embed manifest.json
var manifestText []byte

// sequence is a delivery's, as manifest.json names its elements.
func sequence(latestExport int64, lines uint64) provider.Sequence {
	return provider.Sequence{MappingVersion, uint64(latestExport), lines} //nolint:gosec // a time after 1970
}

func ownManifest() (manifest.Manifest, error) { return manifest.Parse(manifestText) }
