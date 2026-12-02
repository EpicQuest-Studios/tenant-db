package tck

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestCoreVectorEvaluatorEmbeddedFixtures(t *testing.T) {
	evaluator := CoreVectorEvaluator{}
	ctx := context.Background()

	canonical, err := evaluator.Evaluate(ctx, Vector{
		ID: "TDB-CORE-CANONICAL-EMBEDDED-001", Operation: "canonical-json.roundtrip",
		Input: map[string]any{"json": `{"z":1e2,"a":"x","nested":{"b":true,"a":null}}`},
	})
	if err != nil {
		t.Fatalf("canonical evaluator: %v", err)
	}
	if canonical != `{"a":"x","nested":{"a":null,"b":true},"z":100}` {
		t.Fatalf("canonical mismatch: %v", canonical)
	}

	shard, err := evaluator.Evaluate(ctx, Vector{
		ID: "TDB-CORE-HASH-EMBEDDED-001", Operation: "compute-virtual-shard",
		Input: map[string]any{"tenantId": "tenant", "virtualShardCount": jsonNumber("1024"), "queryPhysicalShardGroupSize": jsonNumber("16")},
	})
	if err != nil {
		t.Fatalf("shard evaluator: %v", err)
	}
	result := shard.(map[string]any)
	if result["shardId"] != uint32(630) || result["physicalShardIndex"] != uint32(39) || result["databaseId"] != "sq-39" {
		t.Fatalf("shard result mismatch: %#v", result)
	}

	errorJSON := `{"code":"OWNER_FENCED","op":"test","retryable":false,"message":"safe"}`
	wire, err := evaluator.Evaluate(ctx, Vector{
		ID: "TDB-CORE-ERROR-EMBEDDED-001", Operation: "error.wire-roundtrip",
		Input: map[string]any{"error": errorJSON},
	})
	if err != nil {
		t.Fatalf("error evaluator: %v", err)
	}
	wantWire := `{"code":"OWNER_FENCED","message":"safe","op":"test","retryable":false}`
	if wire != wantWire {
		t.Fatalf("error wire mismatch: %v", wire)
	}
}

func jsonNumber(s string) json.Number { return json.Number(s) }

func TestRunCore0VectorsEmbeddedFileFixtures(t *testing.T) {
	dir := t.TempDir()
	vectors := `[
 {"id":"TDB-CORE-CANONICAL-001","capability":"core-0","languages":["go","typescript"],"operation":"canonical-json.encode","input":{"value":{"z":1,"a":"x"}},"expect":{"canonicalJson":"{\"a\":\"x\",\"z\":1}"}},
 {"id":"TDB-CORE-HASH-001","capability":"core-0","languages":["go"],"operation":"compute-virtual-shard","input":{"tenantId":"tenant","virtualShardCount":1024,"queryPhysicalShardGroupSize":16},"expect":{"result":{"databaseId":"sq-39","physicalShardIndex":39,"shardId":630}}},
 {"id":"TDB-CORE-TS-SKIP-001","capability":"core-0","languages":["typescript"],"operation":"canonical-json.encode","input":{"value":{}},"expect":{"canonicalJson":"{}"}}
]`
	if err := os.WriteFile(filepath.Join(dir, "embedded.json"), []byte(vectors), 0o600); err != nil {
		t.Fatal(err)
	}
	clock := NewFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	report, err := RunCore0Vectors(context.Background(), dir, RunOptions{Clock: clock})
	if err != nil {
		t.Fatalf("RunCore0Vectors: %v", err)
	}
	if report.Total != 3 || report.Passed != 2 || report.Skipped != 1 || report.Failed != 0 {
		t.Fatalf("report mismatch: %#v", report)
	}
	for _, result := range report.Results {
		if result.Status == OutcomeFail {
			t.Fatalf("unexpected failure for %s: %s", result.ID, result.Error)
		}
	}
}

func TestRunCore0VectorsFailureInjectionAndMismatch(t *testing.T) {
	dir := t.TempDir()
	vectors := `[{"id":"TDB-CORE-CANONICAL-FAIL-001","operation":"canonical-json.encode","input":{"value":{}},"expect":{"canonicalJson":"{\"wrong\":1}"}}]`
	if err := os.WriteFile(filepath.Join(dir, "failure.json"), []byte(vectors), 0o600); err != nil {
		t.Fatal(err)
	}
	injected := errors.New("injected")
	report, err := RunCore0Vectors(context.Background(), dir, RunOptions{
		Failures: NewFailureInjector(FailureRule{Point: "vector/TDB-CORE-CANONICAL-FAIL-001/after", Err: injected, Times: 1}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if report.Failed != 1 || report.Results[0].Error != "injected" {
		t.Fatalf("failure injection did not produce deterministic failure: %#v", report.Results[0])
	}
}

func TestFakeClockBarrierAndFailureInjector(t *testing.T) {
	clock := NewFakeClock(time.Unix(0, 0).UTC())
	if got := clock.Advance(25 * time.Millisecond); got.Sub(clock.Now()) != 0 {
		t.Fatal("fake clock advance mismatch")
	}
	if clock.Now().Sub(time.Unix(0, 0).UTC()) != 25*time.Millisecond {
		t.Fatalf("fake clock now mismatch: %s", clock.Now())
	}

	barriers := NewBarrierSet(map[string]int{"rendezvous": 2})
	ctx := context.Background()
	started := make(chan struct{})
	var firstCompleted atomic.Bool
	go func() {
		close(started)
		if _, err := barriers.Wait(ctx, "rendezvous"); err == nil {
			firstCompleted.Store(true)
		}
	}()
	<-started
	if firstCompleted.Load() {
		t.Fatal("barrier completed before second party")
	}
	if _, err := barriers.Wait(ctx, "rendezvous"); err != nil {
		t.Fatalf("barrier wait: %v", err)
	}

	injector := NewFailureInjector(FailureRule{Point: "vector/*", Err: errors.New("boom"), Times: 1})
	if injector.Inject("vector/a") == nil {
		t.Fatal("prefix failure did not inject")
	}
	if injector.Inject("vector/a") != nil {
		t.Fatal("one-shot failure injected twice")
	}
}

func TestSharedCore0VectorsWhenMerged(t *testing.T) {
	var vectorDir string
	for _, candidate := range []string{
		filepath.Join("..", "spec", "conformance", "vectors", "core"),
		filepath.Join("..", "..", "spec", "conformance", "vectors", "core"),
	} {
		files, err := FindCoreVectorFiles(candidate)
		if err == nil && len(files) > 0 {
			vectorDir = candidate
			break
		}
	}
	if vectorDir == "" {
		t.Skip("shared spec/conformance vectors are not merged in this worktree")
	}
	report, err := RunCore0Vectors(context.Background(), vectorDir, RunOptions{})
	if err != nil {
		t.Fatalf("loading shared vectors: %v", err)
	}
	if report.Failed != 0 {
		for _, result := range report.Results {
			if result.Status == OutcomeFail {
				t.Errorf("%s failed: %s", result.ID, result.Error)
				for _, operation := range result.Operations {
					if operation.Status == OutcomeFail {
						t.Errorf("  operation %d %s: actual=%#v expected=%#v", operation.Index, operation.Operation, operation.Actual, operation.Expected)
					}
				}
			}
		}
	}
	if report.Total != 72 || report.Passed != 72 || report.Failed != 0 || report.Skipped != 0 {
		t.Fatalf("shared core-0 vector counts mismatch: total=%d passed=%d failed=%d skipped=%d, want 72/72/0/0", report.Total, report.Passed, report.Failed, report.Skipped)
	}
}

func TestCoreErrorInterop(t *testing.T) {
	// Keep the core import used even if evaluator fixtures change; this assertion
	// also guards the TCK's stable error-code comparison primitive.
	if !core.IsCode(core.ErrOwnerMoved, core.ErrorCodeOwnerMoved) {
		t.Fatal("core error interop mismatch")
	}
}
