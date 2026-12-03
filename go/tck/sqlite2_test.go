package tck

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
)

func sharedSqlite2VectorDir(t *testing.T) string {
	t.Helper()
	for _, candidate := range []string{
		filepath.Join("..", "spec", "conformance", "vectors", "sqlite2"),
		filepath.Join("..", "..", "spec", "conformance", "vectors", "sqlite2"),
	} {
		files, err := filepath.Glob(filepath.Join(candidate, "*.json"))
		if err == nil && len(files) > 0 {
			return candidate
		}
	}
	t.Fatalf("shared sqlite-2 vector directory is not present")
	return ""
}

func TestSharedSqlite2VectorsPass(t *testing.T) {
	report, err := RunSqlite2Vectors(context.Background(), sharedSqlite2VectorDir(t))
	if err != nil {
		t.Fatalf("RunSqlite2Vectors: %v", err)
	}
	if report.VectorCount != 38 || report.Passed != 38 || report.Failed != 0 || report.Skipped != 0 || report.Status != OutcomePass {
		data, _ := json.Marshal(report)
		t.Fatalf("sqlite-2 report mismatch: total=%d passed=%d failed=%d skipped=%d status=%s report=%s", report.VectorCount, report.Passed, report.Failed, report.Skipped, report.Status, data)
	}
	for _, outcome := range report.Outcomes {
		if outcome.Status != OutcomePass {
			t.Errorf("%s did not pass", outcome.VectorID)
		}
		for _, operation := range outcome.Operations {
			if operation.Status != OutcomePass {
				actual, _ := json.Marshal(operation.Actual)
				expected, _ := json.Marshal(operation.Expected)
				t.Errorf("%s operation %d %s: actual=%s expected=%s", outcome.VectorID, operation.Index, operation.Operation, actual, expected)
			}
		}
	}
}

func TestSqlite2ReportShapeIsDeterministic(t *testing.T) {
	report, err := RunSqlite2Vectors(context.Background(), sharedSqlite2VectorDir(t))
	if err != nil {
		t.Fatal(err)
	}
	var buf strings.Builder
	if err := WriteReportJSON(&buf, report); err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(buf.String()), &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["phase"] != "sqlite-2" || decoded["reportVersion"].(float64) != 1 || decoded["skipped"].(float64) != 0 {
		t.Fatalf("bad sqlite-2 report envelope: %s", buf.String())
	}
	outcomes := decoded["outcomes"].([]any)
	for i := 1; i < len(outcomes); i++ {
		if outcomes[i-1].(map[string]any)["vectorId"].(string) > outcomes[i].(map[string]any)["vectorId"].(string) {
			t.Fatalf("sqlite-2 outcomes are not sorted by vectorId")
		}
	}
}
