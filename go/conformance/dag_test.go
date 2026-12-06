package conformance

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const moduleImportPrefix = "github.com/EpicQuest-Studios/tenant-db/go"

// TestModuleImportDAG scans production Go files with go/parser (not build tags
// or package loading side effects) and proves that the mandatory dependency
// direction is machine-enforced in this module.
func TestModuleImportDAG(t *testing.T) {
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	violations, err := scanModuleImportDAG(root)
	if err != nil {
		t.Fatalf("scan module DAG: %v", err)
	}
	if len(violations) != 0 {
		t.Fatalf("module import DAG violations:\n%s", strings.Join(violations, "\n"))
	}
}

// TestDAGCheckerRejectsSyntheticBadImport is the intentional negative control:
// the boundary proof is valid only if a deliberate forbidden import fails.
func TestDAGCheckerRejectsSyntheticBadImport(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "core"), 0o700); err != nil {
		t.Fatal(err)
	}
	bad := `package core

import _ "github.com/EpicQuest-Studios/tenant-db/go/adapters/kubernetes"
`
	if err := os.WriteFile(filepath.Join(root, "core", "bad.go"), []byte(bad), 0o600); err != nil {
		t.Fatal(err)
	}
	violations, err := scanModuleImportDAG(root)
	if err != nil {
		t.Fatalf("scan synthetic fixture: %v", err)
	}
	if len(violations) == 0 {
		t.Fatal("synthetic forbidden adapter import was not rejected")
	}
	joined := strings.Join(violations, "\n")
	if !strings.Contains(joined, "adapters/kubernetes") {
		t.Fatalf("violation does not identify forbidden adapter import: %s", joined)
	}
}

func TestDAGCheckerRejectsCloudAndSiblingViolations(t *testing.T) {
	for _, tc := range []struct {
		layer  string
		path   string
		reason string
	}{
		{"core", "k8s.io/client-go/kubernetes", "core kubernetes"},
		{"sqlite", moduleImportPrefix + "/ownership", "sqlite upward sibling"},
		{"ownership", moduleImportPrefix + "/sqlite", "ownership engine import"},
		{"reconciler", moduleImportPrefix + "/postgres", "reconciler engine import"},
		{"transfer", "github.com/aws/aws-sdk-go-v2/aws", "cloud SDK"},
		{"controlplane", "go.etcd.io/etcd/client/v3", "orchestrator dependency"},
		{"controlplane", moduleImportPrefix + "/k8s", "root kubernetes adapter"},
	} {
		if violation := validateModuleImport(tc.layer, tc.path, "synthetic.go"); violation == "" {
			t.Fatalf("%s: %s was not rejected", tc.reason, tc.path)
		}
	}
	for _, tc := range []struct {
		layer string
		path  string
	}{
		{"sqlite", moduleImportPrefix + "/core"},
		{"postgres", moduleImportPrefix + "/core"},
		{"ownership", moduleImportPrefix + "/core"},
		{"routing", moduleImportPrefix + "/placement"},
		{"controlplane", moduleImportPrefix + "/transfer"},
		{"core", "crypto/sha256"},
	} {
		if violation := validateModuleImport(tc.layer, tc.path, "synthetic.go"); violation != "" {
			t.Fatalf("allowed import %s -> %s rejected: %s", tc.layer, tc.path, violation)
		}
	}
}

func TestDAGCheckerRejectsSyntheticDriverImports(t *testing.T) {
	for _, tc := range []struct {
		name       string
		importPath string
		wantMarker string
	}{
		{"ownership imports sqlite engine", moduleImportPrefix + "/sqlite", "/sqlite"},
		{"ownership imports sqlite driver", "modernc.org/sqlite", "database driver"},
		{"ownership imports mattn driver", "github.com/mattn/go-sqlite3", "database driver"},
		{"ownership imports pgx driver", "github.com/jackc/pgx/v5", "database driver"},
		{"ownership imports lib pq driver", "github.com/lib/pq", "database driver"},
		{"ownership imports database sql", "database/sql", "database driver"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			if err := os.Mkdir(filepath.Join(root, "ownership"), 0o700); err != nil {
				t.Fatal(err)
			}
			bad := "package ownership\n\nimport _ " + strconv.Quote(tc.importPath) + "\n"
			if err := os.WriteFile(filepath.Join(root, "ownership", "bad.go"), []byte(bad), 0o600); err != nil {
				t.Fatal(err)
			}
			violations, err := scanModuleImportDAG(root)
			if err != nil {
				t.Fatalf("scan synthetic fixture: %v", err)
			}
			joined := strings.Join(violations, "\n")
			if len(violations) == 0 || !strings.Contains(joined, tc.wantMarker) {
				t.Fatalf("synthetic import %s did not produce expected violation containing %q: %q", tc.importPath, tc.wantMarker, joined)
			}
		})
	}
}

func scanModuleImportDAG(root string) ([]string, error) {
	violations := make([]string, 0)
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			name := entry.Name()
			if name == ".git" || name == "vendor" || name == "testdata" || strings.HasPrefix(name, ".") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		layer := moduleLayerForFile(rel)
		if layer == "" {
			return nil
		}
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return fmt.Errorf("%s: %w", rel, err)
		}
		for _, spec := range file.Imports {
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return fmt.Errorf("%s: malformed import: %w", rel, err)
			}
			if violation := validateModuleImport(layer, importPath, rel); violation != "" {
				violations = append(violations, violation)
			}
		}
		return nil
	})
	sort.Strings(violations)
	return violations, err
}

func moduleLayerForFile(rel string) string {
	parts := strings.Split(filepath.ToSlash(rel), "/")
	if len(parts) < 2 {
		return ""
	}
	if parts[0] == "adapters" && len(parts) >= 3 {
		return "adapters/" + parts[1]
	}
	if parts[0] == "k8s" {
		return "adapters/kubernetes"
	}
	return parts[0]
}

func validateModuleImport(layer, importPath, file string) string {
	if layer == "tck" || layer == "testing" || layer == "conformance" || layer == "integration" || layer == "benchmarks" {
		return ""
	}
	if strings.HasPrefix(layer, "adapters/") {
		// Optional adapters may depend inward and integrate deployment technology,
		// but they must never be imported by portable packages. No restriction here.
		return ""
	}
	if isForbiddenPortableDependency(importPath) {
		return fmt.Sprintf("%s: portable package %s imports forbidden deployment/cloud dependency %s", file, layer, importPath)
	}
	if isPortableNonEngineModule(layer) && isDatabaseDriverImport(importPath) {
		return fmt.Sprintf("%s: portable non-engine package %s imports database driver %s", file, layer, importPath)
	}
	if strings.HasPrefix(importPath, moduleImportPrefix+"/adapters/") || importPath == moduleImportPrefix+"/adapters" || strings.HasPrefix(importPath, moduleImportPrefix+"/k8s/") || importPath == moduleImportPrefix+"/k8s" {
		return fmt.Sprintf("%s: portable package %s imports optional adapter %s", file, layer, importPath)
	}
	if layer == "core" {
		if strings.HasPrefix(importPath, moduleImportPrefix+"/") {
			return fmt.Sprintf("%s: core imports sibling module package %s", file, importPath)
		}
		if !isStandardLibraryImport(importPath) {
			return fmt.Sprintf("%s: core imports external dependency %s", file, importPath)
		}
		return ""
	}
	if !strings.HasPrefix(importPath, moduleImportPrefix+"/") {
		return ""
	}
	target := strings.TrimPrefix(importPath, moduleImportPrefix+"/")
	targetLayer := strings.Split(target, "/")[0]
	if layer == targetLayer {
		return ""
	}
	allowed := map[string]map[string]bool{
		"sqlite":       {"core": true},
		"postgres":     {"core": true},
		"ownership":    {"core": true},
		"placement":    {"core": true},
		"transfer":     {"core": true},
		"routing":      {"core": true, "placement": true},
		"reconciler":   {"core": true},
		"controlplane": {"core": true, "sqlite": true, "postgres": true, "ownership": true, "placement": true, "transfer": true, "routing": true, "reconciler": true},
	}
	if allowed[layer][targetLayer] {
		return ""
	}
	return fmt.Sprintf("%s: package %s imports forbidden/upward module package %s", file, layer, importPath)
}

func isStandardLibraryImport(path string) bool {
	first := strings.Split(path, "/")[0]
	return !strings.Contains(first, ".")
}

func isPortableNonEngineModule(layer string) bool {
	switch layer {
	case "ownership", "placement", "transfer", "routing", "reconciler", "controlplane":
		return true
	default:
		return false
	}
}

func isDatabaseDriverImport(path string) bool {
	if path == "database/sql" {
		return true
	}
	lower := strings.ToLower(path)
	for _, marker := range []string{"modernc.org/sqlite", "github.com/mattn/go-sqlite3", "github.com/jackc/pgx", "github.com/lib/pq"} {
		if lower == marker || strings.HasPrefix(lower, marker+"/") {
			return true
		}
	}
	return false
}

func isForbiddenPortableDependency(path string) bool {
	lower := strings.ToLower(path)
	forbidden := []string{
		"k8s.io/", "sigs.k8s.io/", "go.etcd.io/", "github.com/coreos/etcd", "github.com/hashicorp/consul",
		"cloud.google.com/", "google.golang.org/api/", "github.com/aws/", "github.com/azure", "github.com/aliyun",
		"oracle.com/", "github.com/oracle",
	}
	for _, marker := range forbidden {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

// Ensure the AST type is referenced in this test package even if scanner
// branches change; parser output intentionally remains import-only.
var _ ast.Node = (*ast.File)(nil)
