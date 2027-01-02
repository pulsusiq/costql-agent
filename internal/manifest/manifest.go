// Package manifest reads a capability manifest file.
package manifest

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"os"
	"path/filepath"

	"github.com/gowebpki/jcs"
)

// Manifest is a capability manifest: its bytes, as sent, its mapping version, the
// SHA-256 of its RFC 8785 form, and whether a sequence begins with the version.
type Manifest struct {
	Bytes          []byte
	MappingVersion uint64
	SHA256         string
	VersionFirst   bool
}

// Load reads a manifest file.
func Load(path string) (Manifest, error) {
	b, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return Manifest{}, err
	}
	m, err := Parse(b)
	if err != nil {
		return Manifest{}, fmt.Errorf("%s: %w", path, err)
	}
	return m, nil
}

var errVersion = errors.New("mapping_version is not a non-negative integer")

// Parse reads a manifest. What the agent does not need of it, PulsusDB checks.
func Parse(b []byte) (Manifest, error) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var obj map[string]any
	if err := d.Decode(&obj); err != nil {
		return Manifest{}, err
	}
	n, ok := obj["mapping_version"].(json.Number)
	if !ok {
		return Manifest{}, errVersion
	}
	r, ok := new(big.Rat).SetString(string(n))
	if !ok || !r.IsInt() || r.Sign() < 0 || !r.Num().IsUint64() {
		return Manifest{}, errVersion
	}
	canon, err := jcs.Transform(b)
	if err != nil {
		return Manifest{}, err
	}
	sum := sha256.Sum256(canon)
	elements, _ := obj["sequence_elements"].([]any)
	return Manifest{Bytes: b, MappingVersion: r.Num().Uint64(), SHA256: hex.EncodeToString(sum[:]),
		VersionFirst: len(elements) > 0 && elements[0] == "mapping_version"}, nil
}
