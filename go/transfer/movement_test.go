package transfer

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestCopyVerifyAndActivationPurpose(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "source.db")
	if err := os.WriteFile(source, []byte("sqlite-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	evidence, err := CopyFileAtomic(t.Context(), source, filepath.Join(dir, "staged.db"))
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyCopyEvidence(t.Context(), *evidence); err != nil {
		t.Fatal(err)
	}
	evidence.ByteCount++
	if err := VerifyCopyEvidence(t.Context(), *evidence); !core.IsCode(err, core.ErrorCodeDatabaseCorrupt) {
		t.Fatalf("corrupt verify err=%v", err)
	}
	if err := ValidateActivationArtifactPurpose(core.ArtifactPurposeMovementPrefetch); !core.IsCode(err, core.ErrorCodeMovementBlocked) {
		t.Fatalf("prefetch activation err=%v", err)
	}
	if err := ValidateActivationArtifactPurpose(core.ArtifactPurposeMovementFinal); err != nil {
		t.Fatal(err)
	}
	if HandoffEvidenceSatisfied(&core.CloseReport{CloseOutcome: "verified-closed", ResourceReleaseVerified: false}) {
		t.Fatal("unverified close accepted")
	}
	if !HandoffEvidenceSatisfied(&core.CloseReport{CloseOutcome: "verified-closed", ResourceReleaseVerified: true}) {
		t.Fatal("verified close rejected")
	}
}
