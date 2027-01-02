// Package statements holds the statements that the agent sends to BigQuery, each
// in its own file, word for word.
package statements

import (
	"embed"
	"strings"
)

//go:embed *.sql
var files embed.FS

// The statements.
const (
	First   = "first.sql"   // where the export begins
	Changed = "changed.sql" // which days and bills have new lines
	Read    = "read.sql"    // the lines of some days and bills
)

// Text is a statement over an export table. The table's name is the one thing put
// into it, and the settings hold that to letters, digits, "_", "-" and two dots.
func Text(name, table string) string {
	raw, err := files.ReadFile(name)
	if err != nil {
		panic(err) // the three names above are embedded
	}
	return strings.ReplaceAll(string(raw), "{export_table}", table)
}
