package focus

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
)

func TestColumns15(t *testing.T) {
	var b strings.Builder
	levels := map[string]int{}
	kinds := map[Kind]int{}
	for _, c := range Columns15() {
		fmt.Fprintf(&b, "%s,%s,%s,%v\n", c.Name, c.Kind, c.Level, c.Nullable)
		levels[c.Level]++
		kinds[c.Kind]++
	}
	if !strings.HasPrefix(b.String(), "AllocatedMethodDetails,JSON,Recommended,true\n") {
		t.Errorf("first line: %.60q", b.String())
	}
	sum := sha256.Sum256([]byte(b.String()))
	// Computed from the specification's column files by a script outside the Go code.
	if got := hex.EncodeToString(sum[:]); got != "8266e63eb2761f658eb9ac6af8d5a2b10a17586f2b1f01aca30295424365209a" {
		t.Errorf("table digest %s", got)
	}
	if n := len(Columns15()); n != 69 {
		t.Errorf("%d columns, want 69", n)
	}
	if levels["Mandatory"] != 21 || levels["Conditional"] != 44 || levels["Recommended"] != 4 {
		t.Errorf("levels %v", levels)
	}
	if kinds[Decimal] != 12 || kinds[DateTime] != 4 || kinds[JSON] != 7 || kinds[String] != 46 {
		t.Errorf("kinds %v", kinds)
	}
	if c, ok := Lookup("x_Foo"); !ok || c.Kind != String || c.Name != "x_Foo" {
		t.Errorf("x_Foo: %+v %v", c, ok)
	}
	if _, ok := Lookup("Foo"); ok {
		t.Error("Foo known")
	}
	if c, ok := Lookup("BilledCost"); !ok || c.Kind != Decimal {
		t.Errorf("BilledCost: %+v %v", c, ok)
	}
}
