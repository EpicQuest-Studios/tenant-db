package transfer

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func testManifest(id core.ArtifactId) core.TenantArtifactManifest {
	return core.TenantArtifactManifest{
		FormatVersion: 1, Envelope: core.ArtifactEnvelopeTDBA1, ArtifactId: id, Purpose: core.ArtifactPurposeBackup,
		ArtifactKind: core.ArtifactKindSQLiteDatabaseImage, Engine: core.EngineSQLite, Isolation: core.IsolationSQLiteDatabase,
		Coverage: core.ArtifactCoverageCompletePostFreeze, PayloadMediaType: "application/octet-stream", Compression: core.ArtifactCompressionNone,
		CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
	}
}

func TestLocalFSPutGetVerifyDeleteArtifact(t *testing.T) {
	ctx := context.Background()
	transport, err := NewLocalFSTransferTransport(ctx, LocalFSConfig{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	id := core.ArtifactId(core.MustNewUUIDv7())
	payload := bytes.Repeat([]byte("abc"), 100)
	base := testManifest(id)
	var envelope bytes.Buffer
	result, err := core.WriteEnvelope(ctx, &envelope, base, bytes.NewReader(payload), core.EnvelopeWriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	locator, err := transport.PutArtifact(ctx, result.Manifest, bytes.NewReader(envelope.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	// Idempotent publication of exact bytes succeeds; divergent occupancy fails.
	if _, err := transport.PutArtifact(ctx, result.Manifest, bytes.NewReader(envelope.Bytes())); err != nil {
		t.Fatalf("idempotent put: %v", err)
	}
	corrupt := append([]byte(nil), envelope.Bytes()...)
	corrupt[len(corrupt)-1] ^= 1
	if _, err := transport.PutArtifact(ctx, result.Manifest, bytes.NewReader(corrupt)); !core.IsCode(err, core.ErrorCodeArtifactCorrupt) {
		t.Fatalf("conflicting put error=%v", err)
	}
	header, stream, err := transport.GetArtifact(ctx, locator)
	if err != nil {
		t.Fatal(err)
	}
	if header.ArtifactId != id {
		t.Fatal("artifact header mismatch")
	}
	var roundTrip bytes.Buffer
	if _, err := core.ReadEnvelope(ctx, stream, &roundTrip, core.EnvelopeReadOptions{}); err != nil {
		t.Fatal(err)
	}
	_ = stream.Close()
	if !bytes.Equal(roundTrip.Bytes(), payload) {
		t.Fatal("artifact payload round-trip mismatch")
	}
	verification, err := transport.VerifyArtifact(ctx, locator, result.Manifest)
	if err != nil || !verification.Verified {
		t.Fatalf("verify: %v %+v", err, verification)
	}
	if _, err := transport.DeleteArtifact(ctx, locator, core.ArtifactDeletionRequest{Reason: "test", LegalHoldId: ptrString("hold")}); !core.IsCode(err, core.ErrorCodeLegalHoldActive) {
		t.Fatalf("legal hold deletion error=%v", err)
	}
	receipt, err := transport.DeleteArtifact(ctx, locator, core.ArtifactDeletionRequest{Reason: "test"})
	if err != nil || !receipt.Deleted || receipt.DeletedBytes == 0 {
		t.Fatalf("delete receipt: %v %+v", err, receipt)
	}
	if _, _, err := transport.GetArtifact(ctx, locator); !core.IsCode(err, core.ErrorCodeArtifactNotFound) {
		t.Fatalf("post-delete get error=%v", err)
	}
	root := filepath.Dir(filepath.Dir(filepath.Join(os.TempDir())))
	_ = root
}

func ptrString(v string) *string { return &v }
