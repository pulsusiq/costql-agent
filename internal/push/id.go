package push

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"

	"github.com/gowebpki/jcs"

	"github.com/pulsusiq/costql-agent/internal/focus"
)

// ProductionID is a production delivery's ID: the SHA-256 of the RFC 8785 array
// [source, dataset, [scope…], "mapping version", ["sequence element"…]]. A day
// without lines has one sequence under every version, so the version stands apart.
func ProductionID(source string, dataset focus.Dataset, scope []string, mappingVersion uint64, seq []uint64) string {
	return idOf([]any{source, string(dataset), scope, strconv.FormatUint(mappingVersion, 10), seqText(seq)})
}

// ValidationID is a validation import's ID (A13): ["validate", source, dataset,
// [scope…], [sequence…], manifest SHA-256, content hash].
func ValidationID(source string, dataset focus.Dataset, scope []string, seq []uint64, manifestSHA, contentHash string) string {
	return idOf([]any{"validate", source, string(dataset), scope, seqText(seq), manifestSHA, contentHash})
}

func seqText(seq []uint64) []string {
	out := make([]string, len(seq))
	for i, v := range seq {
		out[i] = strconv.FormatUint(v, 10)
	}
	return out
}

func idOf(v []any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err) // strings and string arrays always marshal
	}
	canon, err := jcs.Transform(raw)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(canon)
	return hex.EncodeToString(sum[:])
}
