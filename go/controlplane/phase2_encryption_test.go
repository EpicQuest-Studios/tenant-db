package controlplane

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestPhase2EncryptedExportRoundTripAndTamperEvidence(t *testing.T) {
	ctx := context.Background()
	keyProvider, err := core.NewLocalKeyProvider(map[string][]byte{"artifact-main": bytes.Repeat([]byte{9}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: root, KeyProvider: keyProvider})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned := provisionPhase2Tenant(t, standalone, "tenant-encrypted")
	exported, err := standalone.ExportTenant(ctx, provisioned.Tenant.TenantKey, ExportOptions{Compression: core.ArtifactCompressionZstd, KeyID: "artifact-main"}, "encrypted-export")
	if err != nil {
		t.Fatalf("encrypted export: %v", err)
	}
	artifact, err := standalone.Store.GetArtifactRecord(ctx, exported.Artifact.ArtifactId)
	if err != nil {
		t.Fatal(err)
	}
	manifest, stream, err := standalone.Artifacts.GetArtifact(ctx, artifact.Locator)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Encryption == nil || manifest.Encryption.KeyId != "artifact-main" || manifest.PayloadSha256 != nil {
		t.Fatalf("encryption metadata invalid: %+v", manifest.Encryption)
	}
	var plaintext bytes.Buffer
	if _, err := core.ReadEnvelope(ctx, stream, &plaintext, core.EnvelopeReadOptions{KeyProvider: keyProvider}); err != nil {
		t.Fatalf("encrypted envelope read: %v", err)
	}
	_ = stream.Close()
	if len(plaintext.Bytes()) < 100 || !bytes.HasPrefix(plaintext.Bytes(), []byte("SQLite format 3\x00")) {
		t.Fatalf("decrypted payload is not sqlite image: %d bytes", len(plaintext.Bytes()))
	}
	path := filepath.Join(root, "artifact-transport", "artifacts", string(exported.Artifact.ArtifactId)+".tdba")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 1
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := standalone.Artifacts.VerifyArtifact(ctx, artifact.Locator, *manifest); !core.IsCode(err, core.ErrorCodeArtifactCorrupt) {
		t.Fatalf("tamper verification error=%v", err)
	}
	_, stream, err = standalone.Artifacts.GetArtifact(ctx, artifact.Locator)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := core.ReadEnvelope(ctx, stream, io.Discard, core.EnvelopeReadOptions{KeyProvider: keyProvider}); !core.IsCode(err, core.ErrorCodeArtifactCorrupt) {
		t.Fatalf("tamper authentication error=%v", err)
	}
	_ = stream.Close()
}
