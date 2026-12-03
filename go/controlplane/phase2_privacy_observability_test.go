package controlplane

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestPhase2AuditAndObjectKeysContainNoRawTenantID(t *testing.T) {
	ctx := context.Background()
	rawTenant := core.TenantId("rawTenantPII123")
	audit := core.NewMemoryAuditSink()
	root := t.TempDir()
	standalone, err := OpenStandalone(ctx, StandaloneConfig{StorageRoot: root, AuditSink: audit})
	if err != nil {
		t.Fatal(err)
	}
	defer standalone.Close(context.Background())
	provisioned, err := standalone.ProvisionTenant(ctx, ProvisionRequest{TenantID: rawTenant, TargetSchemaVersion: 1, IdempotencyKey: "provision-pii"})
	if err != nil {
		t.Fatal(err)
	}
	exported, err := standalone.ExportTenant(ctx, provisioned.Tenant.TenantKey, ExportOptions{Compression: core.ArtifactCompressionNone, ActorRef: "privacy-test"}, "export-pii")
	if err != nil {
		t.Fatal(err)
	}
	grant, err := standalone.CreateDownloadGrant(ctx, exported.Artifact.ArtifactId, DownloadGrantOptions{RequesterRef: "privacy-test"}, "grant-pii")
	if err != nil {
		t.Fatal(err)
	}
	_, stream, err := standalone.OpenArtifactDownload(ctx, grant.GrantId)
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.Close()
	if len(audit.Events()) == 0 {
		t.Fatal("expected audit events")
	}
	redactor := core.NewPrivacyRedactor(string(rawTenant))
	for _, event := range audit.Events() {
		if violations := redactor.ScanObservability(event); len(violations) != 0 {
			t.Fatalf("audit privacy violations: %#v event %+v", violations, event)
		}
	}
	err = filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if strings.Contains(path, string(rawTenant)) {
			t.Fatalf("raw tenant id leaks in path %q", path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
