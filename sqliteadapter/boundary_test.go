package sqliteadapter_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// dollarPlaceholder matches modernc's private $N spelling. SQLite core reads
// $N as a named parameter in appearance order; the adapter uses ?N so the SQL
// keeps its positional meaning on every driver.
var dollarPlaceholder = regexp.MustCompile(`\$[0-9]+`)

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
			if strings.Contains(line, "github.com/liustack/sqlite") ||
				strings.Contains(line, "modernc.org/sqlite") {
				t.Errorf("%s depends on %s; the SQLite driver belongs only in sqliteadapter", pkg, line)
			}
		}
	}

	// The adapter's db package must still be the one that owns the driver.
	out, err = exec.Command("go", "list", "-deps", "github.com/jixoai/keel-board/sqliteadapter/db").Output()
	if err != nil {
		t.Fatalf("go list -deps sqliteadapter/db: %v", err)
	}
	if !strings.Contains(string(out), "github.com/liustack/sqlite") {
		t.Fatal("sqliteadapter/db no longer depends on github.com/liustack/sqlite; the boundary moved without updating this proof")
	}
	if strings.Contains(string(out), "modernc.org/sqlite") {
		t.Fatal("sqliteadapter/db still depends on modernc.org/sqlite; the driver cutover is incomplete")
	}
}

// TestSQLiteSQLAvoidsDollarPlaceholders is the static gate for the driver
// cutover: a $N placeholder in the SQLite adapter would be a named parameter
// to SQLite core and would not keep modernc's positional meaning. New SQL must
// use ?N, as the existing statements use ?.
func TestSQLiteSQLAvoidsDollarPlaceholders(t *testing.T) {
	err := filepath.WalkDir(".", func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		switch filepath.Ext(path) {
		case ".go", ".sql":
		default:
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, match := range dollarPlaceholder.FindAllIndex(raw, -1) {
			line := 1 + strings.Count(string(raw[:match[0]]), "\n")
			t.Errorf("%s:%d uses %s; SQLite adapter SQL uses ?N positional placeholders", path, line, raw[match[0]:match[1]])
		}
		return nil
	})
	if err != nil {
		t.Fatalf("scanning sqliteadapter for $N placeholders: %v", err)
	}
}
