// Package manifest reads a capability manifest file.
package manifest

import "errors"

// Manifest is a capability manifest: its bytes, as sent, its mapping version and
// the SHA-256 of its RFC 8785 form.
type Manifest struct {
	Bytes          []byte
	MappingVersion uint64
	SHA256         string
}

// Load reads a manifest file.
func Load(path string) (Manifest, error) { return Manifest{}, errors.New("not built") }
