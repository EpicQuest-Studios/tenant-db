package tck

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
)

func sharedPostgresVectorDir(t *testing.T) string {
	t.Helper()
	for _, candidate := range postgresVectorDirCandidates() {
		if PostgresVectorDirectoryIsPresent(candidate) {
			return candidate
		}
	}
	t.Fatalf("shared postgres vector directory is not present")
	return ""
}

func TestSharedPostgresVectorFilesUseExecutableSchema(t *testing.T) {
	loaded, err := LoadVectors(sharedPostgresVectorDir(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded) != 27 {
		t.Fatalf("postgres vector count=%d, want 27", len(loaded))
	}
	for _, item := range loaded {
		v := item.Vector
		if v.Phase != "postgres-3" || v.Backend != "postgres" || !postgresVectorAppliesToGo(v) {
			data, _ := json.Marshal(v)
			t.Fatalf("postgres vector is not executable by Go: %s", data)
		}
	}
}

func TestSharedPostgresVectorsPass(t *testing.T) {
	databaseURL := postgresDatabaseURLFromEnvironment()
	if databaseURL == "" {
		t.Skip("TENANTDB_PG_URL is unset")
	}
	report, err := RunPostgresVectors(context.Background(), sharedPostgresVectorDir(t), databaseURL)
	if err != nil {
		t.Fatalf("RunPostgresVectors: %v", err)
	}
	if report.VectorCount != 27 || report.Passed != 27 || report.Failed != 0 || report.Skipped != 0 || report.Status != OutcomePass {
		data, _ := json.Marshal(report)
		t.Fatalf("postgres-3 report mismatch: total=%d passed=%d failed=%d skipped=%d status=%s report=%s", report.VectorCount, report.Passed, report.Failed, report.Skipped, report.Status, data)
	}
	var buf strings.Builder
	if err := WriteReportJSON(&buf, report); err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(buf.String()), &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["phase"] != "postgres-3" || decoded["reportVersion"].(float64) != 1 || decoded["skipped"].(float64) != 0 {
		t.Fatalf("bad postgres-3 report envelope: %s", buf.String())
	}
	outcomes := decoded["outcomes"].([]any)
	for i := 1; i < len(outcomes); i++ {
		if outcomes[i-1].(map[string]any)["vectorId"].(string) > outcomes[i].(map[string]any)["vectorId"].(string) {
			t.Fatalf("postgres-3 outcomes are not sorted by vectorId")
		}
	}
}

func TestPostgresVectorPathHelper(t *testing.T) {
	if !PostgresVectorDirectoryIsPresent(filepath.Clean(sharedPostgresVectorDir(t))) {
		t.Fatal("postgres vector directory helper rejected a present directory")
	}
}
