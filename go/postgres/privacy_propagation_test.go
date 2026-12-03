package postgres

import (
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func propagationEntryState(t *testing.T, propagation core.JSONObject, class core.CopyClass) string {
	t.Helper()
	raw, ok := propagation[string(class)]
	if !ok {
		t.Fatalf("missing copy class %s", class)
	}
	entry, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("malformed copy class %s", class)
	}
	state, _ := entry["state"].(string)
	return state
}

func TestErasureCopyPropagationUsesEvidence(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Millisecond)
	retention := now.Add(time.Hour)
	facts := erasurePropagationFacts{
		receipts:     map[string]map[string]any{},
		externalRefs: 1, externalRefsKnown: true,
		downloadGrantsTotal: 2, downloadGrantsOpen: 1, downloadedGrants: 1,
		replicaCount: 1, replicasReplayed: false,
		controlBackupExpires: &retention, logTraceExpires: &retention,
	}
	propagation := erasureCopyPropagation(now, now.Add(24*time.Hour), artifactPropagationSummary{ByCopyClass: map[string]string{}}, facts)
	for class, want := range map[core.CopyClass]string{
		core.CopyClassQuarantine:         string(core.CopyPropagationPending),
		core.CopyClassDownloadCache:      string(core.CopyPropagationPending),
		core.CopyClassReplica:            string(core.CopyPropagationPending),
		core.CopyClassObjectVersion:      string(core.CopyPropagationPending),
		core.CopyClassControlPlaneBackup: string(core.CopyPropagationRetentionException),
		core.CopyClassLogTrace:           string(core.CopyPropagationRetentionException),
		core.CopyClassDeliveredCopy:      string(core.CopyPropagationPending),
	} {
		if got := propagationEntryState(t, propagation, class); got != want {
			t.Fatalf("%s state %q, want %q", class, got, want)
		}
	}
	if copyPropagationAcceptable(propagation, now) {
		t.Fatal("pending propagation was accepted")
	}
}

func TestCopyPropagationAcceptableRejectsUnknownState(t *testing.T) {
	now := time.Now().UTC()
	propagation := core.JSONObject{}
	for _, class := range erasureCopyClasses {
		propagation[string(class)] = map[string]any{"state": "completed", "evidenceRef": "verified-completion", "updatedAt": now.Format(time.RFC3339)}
	}
	if !copyPropagationAcceptable(propagation, now) {
		t.Fatal("completed propagation was rejected")
	}
	propagation[string(core.CopyClassReplica)] = map[string]any{"state": "self-attested", "evidenceRef": "unsupported-state"}
	if copyPropagationAcceptable(propagation, now) {
		t.Fatal("unknown propagation state was accepted")
	}
}
