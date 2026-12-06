package transfer

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func putObjectTestArtifact(t *testing.T, ctx context.Context, transport *ObjectTransport, payload []byte) (core.TenantArtifactManifest, core.ArtifactLocator, []byte) {
	t.Helper()
	id := core.ArtifactId(core.MustNewUUIDv7())
	base := testManifest(id)
	base.Coverage = core.ArtifactCoverageCompletePostFreeze
	var envelope bytes.Buffer
	result, err := core.WriteEnvelope(ctx, &envelope, base, bytes.NewReader(payload), core.EnvelopeWriteOptions{})
	if err != nil {
		t.Fatal(err)
	}
	locator, err := transport.PutArtifact(ctx, result.Manifest, bytes.NewReader(envelope.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	return result.Manifest, locator, envelope.Bytes()
}

func TestObjectTransportLifecycleVerificationErasureAndIdempotency(t *testing.T) {
	ctx := context.Background()
	backend := NewMemoryObjectStore("test-object-store")
	transport, err := NewObjectTransport(ObjectTransportConfig{Backend: backend, PartSize: 1024 * 1024})
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("object-artifact"), 100000) // >1MiB, exercises multipart chunking.
	manifest, locator, envelopeBytes := putObjectTestArtifact(t, ctx, transport, payload)
	if locator["transport"] != "object-storage" || locator["versionId"] == "" {
		t.Fatalf("locator lacks object publication evidence: %v", locator)
	}
	// Ambiguous retry with identical bytes is terminal success.
	if _, err := transport.PutArtifact(ctx, manifest, bytes.NewReader(envelopeBytes)); err != nil {
		t.Fatalf("idempotent object put: %v", err)
	}
	corrupt := append([]byte(nil), envelopeBytes...)
	corrupt[len(corrupt)-1] ^= 1
	if _, err := transport.PutArtifact(ctx, manifest, bytes.NewReader(corrupt)); !core.IsCode(err, core.ErrorCodeArtifactCorrupt) {
		t.Fatalf("conflicting object bytes error=%v", err)
	}
	header, stream, err := transport.GetArtifact(ctx, locator)
	if err != nil {
		t.Fatal(err)
	}
	if header.ArtifactId != manifest.ArtifactId {
		t.Fatal("artifact header mismatch")
	}
	var roundTrip bytes.Buffer
	if _, err := core.ReadEnvelope(ctx, stream, &roundTrip, core.EnvelopeReadOptions{}); err != nil {
		t.Fatal(err)
	}
	_ = stream.Close()
	if !bytes.Equal(roundTrip.Bytes(), payload) {
		t.Fatal("object payload round-trip mismatch")
	}
	verification, err := transport.VerifyArtifact(ctx, locator, manifest)
	if err != nil || !verification.Verified {
		t.Fatalf("object verification: %v %+v", err, verification)
	}
	// Staging must not remain after successful publication.
	staging, err := backend.ListObjectVersions(ctx, "staging/")
	if err != nil || len(staging) != 0 {
		t.Fatalf("staging residue versions=%d err=%v", len(staging), err)
	}
	if _, err := transport.DeleteArtifact(ctx, locator, core.ArtifactDeletionRequest{Reason: "test", LegalHoldId: ptrString("hold")}); !core.IsCode(err, core.ErrorCodeLegalHoldActive) {
		t.Fatalf("legal hold error=%v", err)
	}
	receipt, err := transport.DeleteArtifact(ctx, locator, core.ArtifactDeletionRequest{Reason: "test", IncludeVersions: true})
	if err != nil || !receipt.Deleted || receipt.DeletedBytes == 0 {
		t.Fatalf("delete receipt: %v %+v", err, receipt)
	}
	if _, _, err := transport.GetArtifact(ctx, locator); !core.IsCode(err, core.ErrorCodeArtifactNotFound) {
		t.Fatalf("post-erasure get error=%v", err)
	}
}

func TestMemoryObjectStoreVersionScopeAndIncompleteMultipartPurge(t *testing.T) {
	ctx := context.Background()
	backend := NewMemoryObjectStore("versioned")
	transport, err := NewObjectTransport(ObjectTransportConfig{Backend: backend})
	if err != nil {
		t.Fatal(err)
	}
	manifest, locator, _ := putObjectTestArtifact(t, ctx, transport, []byte("payload"))
	key := locator["key"].(string)
	// Simulate backend versioning caused by an out-of-band retry/overwrite.
	if _, err := backend.PutObject(ctx, key, []byte("other-version")); err != nil {
		t.Fatal(err)
	}
	receipt, err := transport.DeleteArtifact(ctx, locator, core.ArtifactDeletionRequest{Reason: "test"})
	if err != nil {
		t.Fatal(err)
	}
	if !receipt.Blocked || receipt.BlockReason != "object-versions-not-in-scope" {
		t.Fatalf("version-scoped delete was not blocked: %+v", receipt)
	}
	// Versioned backends must also scope delete markers, not only live versions.
	backend.mu.Lock()
	backend.objects[key] = append(backend.objects[key], ObjectVersion{Key: key, VersionId: "delete-marker-1", DeleteMarker: true, LastModified: time.Now().UTC()})
	backend.mu.Unlock()
	receipt, err = transport.DeleteArtifact(ctx, locator, core.ArtifactDeletionRequest{Reason: "erasure", IncludeVersions: true})
	if err != nil || !receipt.Deleted {
		t.Fatalf("include-version erasure: %v %+v", err, receipt)
	}
	versions, err := backend.ListObjectVersions(ctx, key)
	if err != nil || len(versions) != 0 {
		t.Fatalf("versions/delete markers remain after erasure: %d %v", len(versions), err)
	}

	upload, err := backend.CreateMultipartUpload(ctx, "staging/orphan/upload.tdba")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := backend.UploadPart(ctx, upload.Key, upload.UploadId, 1, []byte("orphan")); err != nil {
		t.Fatal(err)
	}
	backend.mu.Lock()
	for _, u := range backend.uploads {
		u.meta.InitiatedAt = time.Now().Add(-2 * time.Hour).UTC()
	}
	backend.mu.Unlock()
	count, err := transport.PurgeIncompleteMultipart(ctx, time.Now().Add(-time.Hour).UTC())
	if err != nil || count == 0 {
		t.Fatalf("multipart purge count=%d err=%v", count, err)
	}
	remaining, err := backend.ListMultipartUploads(ctx, "staging/")
	if err != nil || len(remaining) != 0 {
		t.Fatalf("orphan multipart remains: %d %v", len(remaining), err)
	}
	if manifest.ArtifactId == "" {
		t.Fatal("fixture sanity")
	}
}
