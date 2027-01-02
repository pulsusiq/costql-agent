package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const goodColumn = "# Billed Cost\n\n## Column ID\n\nBilledCost\n\n## Content Constraints\n\n| Constraint | Value |\n| :-- | :-- |\n| Feature level | Mandatory |\n| Allows nulls | False |\n| Data type | Decimal |\n"

func specWith(t *testing.T, name, body string) string {
	root := t.TempDir()
	dir := filepath.Join(root, columnsDir)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "billedcost.md"), []byte(goodColumn), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return root
}

func TestGenRefuses(t *testing.T) {
	var out bytes.Buffer
	if err := generate(specWith(t, "other.md", strings.Replace(goodColumn, "BilledCost", "EffectiveCost", 1)), &out); err != nil {
		t.Fatalf("a good specification: %v", err)
	}
	if !strings.Contains(out.String(), `{Name: "EffectiveCost", Kind: Decimal, Level: "Mandatory", Nullable: false}`) {
		t.Fatalf("generated:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "381876ab3ede90dcf23b74ea92af70c9c044a189") {
		t.Errorf("the commit that CI fetches is not in the header:\n%.200s", out.String())
	}
	for _, c := range []struct{ name, body string }{
		{"noid.md", strings.Replace(goodColumn, "## Column ID", "## Identifier", 1)},
		{"notype.md", strings.Replace(goodColumn, "| Data type | Decimal |\n", "", 1)},
		{"boolean.md", strings.Replace(goodColumn, "| Data type | Decimal |", "| Data type | Boolean |", 1)},
	} {
		out.Reset()
		err := generate(specWith(t, c.name, c.body), &out)
		if err == nil || !strings.Contains(err.Error(), c.name) {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}
