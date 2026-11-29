package sqliteadapter_test

import (
	"os/exec"
	"strings"
	"testing"
)

// TestSQLiteBoundary proves the SQLite driver stays in the adapter packages.
// The package list is discovered, not hand-maintained, so a new subpackage
// cannot slip past it. `cmd` and `scripts` are deployment/test harnesses that
// may assemble an adapter directly; they are excluded with the adapter itself.
func TestSQLiteBoundary(t *testing.T) {
	out, err := exec.Command("go", "list", "github.com/jixoai/keel-board/...").Output()
	if err != nil {
		t.Fatalf("go list module packages: %v", err)
	}
	packages := strings.Fields(string(out))
	if len(packages) < 10 {
		t.Fatalf("discovered only %d packages; the module list looks wrong", len(packages))
	}
	for _, pkg := range packages {
		if pkg == "github.com/jixoai/keel-board/sqliteadapter" ||
			strings.HasPrefix(pkg, "github.com/jixoai/keel-board/sqliteadapter/") ||
			strings.Contains(pkg, "/cmd/") ||
			strings.Contains(pkg, "/scripts/") {
			continue
		}
		deps, err := exec.Command("go", "list", "-deps", pkg).Output()
		if err != nil {
			t.Fatalf("go list -deps %s: %v", pkg, err)
		}
		for _, line := range strings.Split(string(deps), "\n") {
			if strings.Contains(line, "modernc.org/sqlite") {
				t.Errorf("%s depends on %s; the SQLite driver belongs only in sqliteadapter", pkg, line)
			}
		}
	}

	// The adapter's db package must still be the one that owns the driver.
	out, err = exec.Command("go", "list", "-deps", "github.com/jixoai/keel-board/sqliteadapter/db").Output()
	if err != nil {
		t.Fatalf("go list -deps sqliteadapter/db: %v", err)
	}
	if !strings.Contains(string(out), "modernc.org/sqlite") {
		t.Fatal("sqliteadapter/db no longer depends on modernc.org/sqlite; the boundary moved without updating this proof")
	}
}
