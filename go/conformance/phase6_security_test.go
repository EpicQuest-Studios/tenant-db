package conformance

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
	"github.com/EpicQuest-Studios/tenant-db/go/postgres"
	"github.com/EpicQuest-Studios/tenant-db/go/routing"
	"github.com/EpicQuest-Studios/tenant-db/go/sqlite"
	"github.com/EpicQuest-Studios/tenant-db/go/transfer"
)

func TestPhase6PostgresRoleGrantTemplateLeastPrivilege(t *testing.T) {
	statements := postgres.RoleMigrationStatements()
	joined := strings.Join(statements, "\n")
	for _, role := range []string{"tenantdb_admin", "tenantdb_owner", "tenantdb_migrator", "tenantdb_runtime", "tenantdb_control", "tenantdb_auditor"} {
		if !strings.Contains(joined, "ALTER ROLE "+role+" NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION") {
			t.Fatalf("role %s lacks hardened ALTER ROLE template", role)
		}
	}
	for _, forbidden := range []string{"PASSWORD", "CREATE ROLE tenantdb_runtime SUPERUSER", "CREATE ROLE tenantdb_control SUPERUSER", "CREATE ROLE tenantdb_migrator SUPERUSER"} {
		if strings.Contains(joined, forbidden) {
			t.Fatalf("role template contains forbidden privilege/secret fragment %q", forbidden)
		}
	}
	if !strings.Contains(joined, "ALTER ROLE tenantdb_runtime NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS LOGIN") {
		t.Fatal("tenantdb_runtime is not explicitly NOBYPASSRLS")
	}
	if !strings.Contains(joined, "ALTER ROLE tenantdb_control NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION BYPASSRLS LOGIN") {
		t.Fatal("tenantdb_control does not carry the single reviewed BYPASSRLS exception")
	}
	for _, revocation := range []string{"REVOKE tenantdb_control FROM tenantdb_runtime", "REVOKE tenantdb_owner FROM tenantdb_runtime", "REVOKE tenantdb_migrator FROM tenantdb_runtime", "REVOKE tenantdb_admin FROM tenantdb_runtime"} {
		if !strings.Contains(joined, revocation) {
			t.Fatalf("runtime privilege revocation missing: %s", revocation)
		}
	}
}

func phase6Manifest(t *testing.T) core.TenantArtifactManifest {
	t.Helper()
	artifactUUID, err := core.NewUUIDv7()
	if err != nil {
		t.Fatal(err)
	}
	tenantKey, err := core.NewTenantKey()
	if err != nil {
		t.Fatal(err)
	}
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	return core.TenantArtifactManifest{
		FormatVersion: core.TDBA1Version, Envelope: core.ArtifactEnvelopeTDBA1, ArtifactId: core.ArtifactId(artifactUUID),
		Purpose: core.ArtifactPurposeBackup, ArtifactKind: core.ArtifactKindSQLiteDatabaseImage, Engine: core.EngineSQLite,
		Isolation: core.IsolationSQLiteDatabase, TenantKey: &tenantKey, DatabaseId: &databaseID, Coverage: core.ArtifactCoverageConsistentSnapshot,
		PayloadMediaType: "application/vnd.tenant-db.sqlite-db", Compression: core.ArtifactCompressionNone, CreatedAt: time.Now().UTC().Truncate(time.Millisecond),
	}
}

func TestPhase6TDKW1AndArtifactEncryptionKeyCustody(t *testing.T) {
	ctx := context.Background()
	provider, err := core.NewLocalKeyProvider(map[string][]byte{"phase6/key": bytes.Repeat([]byte{11}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	dataKey := bytes.Repeat([]byte{22}, 32)
	wrapped1, err := provider.WrapDataKey(ctx, "phase6/key", dataKey)
	if err != nil {
		t.Fatal(err)
	}
	wrapped2, err := provider.WrapDataKey(ctx, "phase6/key", dataKey)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(wrapped1, []byte("TDKW1")) || len(wrapped1) != len("TDKW1")+12+32+16 {
		t.Fatalf("wrapped data key is not exact TDKW1 shape: len=%d", len(wrapped1))
	}
	if bytes.Equal(wrapped1, wrapped2) {
		t.Fatal("local key wrapping reused a nonce/ciphertext for identical plaintext")
	}
	unwrapped, err := provider.UnwrapDataKey(ctx, "phase6/key", wrapped1)
	if err != nil || !bytes.Equal(unwrapped, dataKey) {
		t.Fatalf("TDKW1 unwrap mismatch: %v", err)
	}
	tampered := append([]byte(nil), wrapped1...)
	tampered[len(tampered)-1] ^= 1
	if _, err := provider.UnwrapDataKey(ctx, "phase6/key", tampered); !core.IsCode(err, core.ErrorCodeArtifactCorrupt) {
		t.Fatalf("tampered TDKW1 accepted: %v", err)
	}
	if _, err := provider.WrapDataKey(ctx, "../phase6", dataKey); !core.IsCode(err, core.ErrorCodeArtifactAccessDenied) {
		t.Fatalf("unsafe key custody reference accepted: %v", err)
	}
	if _, err := provider.WrapDataKey(ctx, "phase6/key", dataKey[:31]); !core.IsCode(err, core.ErrorCodeArtifactFormatUnsupported) {
		t.Fatalf("short data key accepted: %v", err)
	}

	plaintext := []byte("phase-six-artifact-plaintext-that-must-not-appear")
	var envelope bytes.Buffer
	written, err := core.WriteEnvelope(ctx, &envelope, phase6Manifest(t), bytes.NewReader(plaintext), core.EnvelopeWriteOptions{KeyProvider: provider, KeyID: "phase6/key"})
	if err != nil {
		t.Fatal(err)
	}
	if written.Manifest.Encryption == nil || written.Manifest.Encryption.Algorithm != core.ArtifactEncryptionAlgorithmAES256GCM || written.Manifest.Encryption.AADProfile != core.ArtifactAADProfileTDBA1v1 {
		t.Fatalf("artifact encryption metadata=%+v", written.Manifest.Encryption)
	}
	wrappedEnvelopeKey, err := base64.RawURLEncoding.DecodeString(written.Manifest.Encryption.WrappedDataKey)
	if err != nil || !bytes.HasPrefix(wrappedEnvelopeKey, []byte("TDKW1")) {
		t.Fatalf("artifact wrapped data key is not TDKW1: %v len=%d", err, len(wrappedEnvelopeKey))
	}
	if bytes.Contains(envelope.Bytes(), plaintext) {
		t.Fatal("plaintext artifact payload appeared in encrypted envelope")
	}
	var recovered bytes.Buffer
	if _, err := core.ReadEnvelope(ctx, bytes.NewReader(envelope.Bytes()), &recovered, core.EnvelopeReadOptions{KeyProvider: provider}); err != nil {
		t.Fatalf("encrypted envelope did not verify/decrypt: %v", err)
	}
	if !bytes.Equal(recovered.Bytes(), plaintext) {
		t.Fatal("encrypted artifact plaintext round trip mismatch")
	}
	corrupted := append([]byte(nil), envelope.Bytes()...)
	corrupted[len(corrupted)-1] ^= 1
	if _, err := core.ReadEnvelope(ctx, bytes.NewReader(corrupted), ioDiscard{}, core.EnvelopeReadOptions{KeyProvider: provider}); !core.IsCode(err, core.ErrorCodeArtifactCorrupt) {
		t.Fatalf("corrupt encrypted artifact did not fail authentication: %v", err)
	}
	if _, err := provider.DestroyKey(ctx, "phase6/key", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := provider.UnwrapDataKey(ctx, "phase6/key", wrapped1); !core.IsCode(err, core.ErrorCodeArtifactAccessDenied) {
		t.Fatalf("destroyed key remained usable: %v", err)
	}
}

type ioDiscard struct{}

func (ioDiscard) Write(p []byte) (int, error) { return len(p), nil }

type phase6Resolver struct {
	tenant    *core.ResolvedTenant
	placement *core.ResolvedPlacement
}

func (r phase6Resolver) ResolveTenant(context.Context, core.TenantId) (*core.ResolvedTenant, error) {
	return r.tenant, nil
}
func (r phase6Resolver) ResolvePlacement(context.Context, core.DatabaseId) (*core.ResolvedPlacement, error) {
	return r.placement, nil
}
func (r phase6Resolver) Invalidate(context.Context, core.DatabaseId, core.PlacementInvalidation) error {
	return nil
}

func phase6ForwardingFixture(t *testing.T) (*routing.Router, core.TenantContext) {
	t.Helper()
	tenantID := core.TenantId("tenant-forward-security")
	tenantKey, err := core.NewTenantKey()
	if err != nil {
		t.Fatal(err)
	}
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	resolver := phase6Resolver{
		tenant:    &core.ResolvedTenant{Tenant: core.TenantRecord{TenantId: &tenantID, TenantKey: tenantKey, Isolation: core.IsolationSQLiteDatabase, State: core.TenantActive, DatabaseId: &databaseID}, DatabaseId: &databaseID},
		placement: &core.ResolvedPlacement{Placement: core.PlacementRecord{DatabaseId: databaseID, OwnerInstanceId: "i-local", OwnerEpoch: 1, State: core.PlacementActive, DataReadiness: core.DataReadinessLocalReady}, Decision: core.OwnerDecisionLocalOwner},
	}
	router, err := routing.NewRouter(routing.RouterConfig{Resolver: resolver, LocalInstance: "i-local", ForwardingSecret: []byte("phase6-forwarding-secret-32-bytes")})
	if err != nil {
		t.Fatal(err)
	}
	return router, core.TenantContext{TenantId: tenantID, TenantKey: tenantKey}
}

func TestPhase6ForwardingHMACReplayAndInternalAuth(t *testing.T) {
	router, tenant := phase6ForwardingFixture(t)
	authCalls, handlerCalls := 0, 0
	adapter := routing.NewInProcessForwardingAdapter(routing.InProcessForwardingAdapterOptions{
		Router: router, MaxConsumedMarkers: 4,
		Authenticate: func(ctx context.Context, req *core.ForwardingRequest) error {
			authCalls++
			if req.TenantContext != tenant {
				return core.NewError(core.ErrorCodeTenantUnauthorized, "test.auth", "tenant identity mismatch", false)
			}
			return nil
		},
	})
	handler := func(context.Context, *core.ForwardingRequest) (*core.ForwardingResponse, error) {
		handlerCalls++
		return &core.ForwardingResponse{StatusCode: 200}, nil
	}
	if err := adapter.RegisterEndpoint("a", handler); err != nil {
		t.Fatal(err)
	}
	if err := adapter.RegisterEndpoint("b", handler); err != nil {
		t.Fatal(err)
	}
	mint := func(id string) core.ForwardingRequest {
		return core.ForwardingRequest{TargetEndpoint: "a", TenantContext: tenant, MarkedForwarded: true, Metadata: router.MarkForwardedForRequest(tenant, "a", core.RequestMeta{RequestId: id, Method: "query", Channel: "security"})}
	}
	ctx := context.Background()
	first := mint("forward-once")
	firstUseTransplant := first
	firstUseTransplant.TargetEndpoint = "b"
	if _, err := adapter.ForwardOnce(ctx, firstUseTransplant); !core.IsCode(err, core.ErrorCodeTenantUnauthorized) {
		t.Fatalf("unused endpoint-transplanted proof did not fail authentication first: %v", err)
	}
	if authCalls != 0 || handlerCalls != 0 {
		t.Fatalf("first-use endpoint transplant reached auth/handler auth=%d handler=%d", authCalls, handlerCalls)
	}
	// A failed transplant must not consume replay evidence: the same unused proof
	// remains valid exactly once at the endpoint cryptographically bound in its HMAC.
	if _, err := adapter.ForwardOnce(ctx, first); err != nil {
		t.Fatalf("endpoint-bound proof was consumed by failed transplant: %v", err)
	}
	if _, err := adapter.ForwardOnce(ctx, first); !core.IsCode(err, core.ErrorCodeOwnerMoved) {
		t.Fatalf("exact forwarding replay accepted: %v", err)
	}
	crossEndpoint := first
	crossEndpoint.TargetEndpoint = "b"
	if _, err := adapter.ForwardOnce(ctx, crossEndpoint); !core.IsCode(err, core.ErrorCodeTenantUnauthorized) {
		t.Fatalf("cross-endpoint forwarding transplant did not fail proof validation before replay handling: %v", err)
	}
	tamperedTenant := mint("forward-tampered")
	otherKey, err := core.NewTenantKey()
	if err != nil {
		t.Fatal(err)
	}
	tamperedTenant.TenantContext.TenantKey = otherKey
	if _, err := adapter.ForwardOnce(ctx, tamperedTenant); !core.IsCode(err, core.ErrorCodeTenantUnauthorized) {
		t.Fatalf("cross-tenant proof transplant accepted: %v", err)
	}
	tamperedMeta := mint("forward-meta-tampered")
	tamperedMeta.Metadata.Method = "mutated"
	if _, err := adapter.ForwardOnce(ctx, tamperedMeta); !core.IsCode(err, core.ErrorCodeTenantUnauthorized) {
		t.Fatalf("metadata tampering accepted: %v", err)
	}
	unmarked := mint("forward-unmarked")
	unmarked.MarkedForwarded = false
	unmarked.Metadata.Forwarded = false
	if _, err := adapter.ForwardOnce(ctx, unmarked); !core.IsCode(err, core.ErrorCodeOwnerMoved) {
		t.Fatalf("unmarked forwarding accepted: %v", err)
	}
	// First success plus two valid consumed attempts fill the bounded replay
	// cache. The next proof must fail closed with RESOURCE_EXHAUSTED, never by
	// silently evicting replay evidence.
	for _, id := range []string{"forward-fill-1", "forward-fill-2", "forward-fill-3"} {
		if _, err := adapter.ForwardOnce(ctx, mint(id)); err != nil {
			t.Fatalf("fill %s: %v", id, err)
		}
	}
	if _, err := adapter.ForwardOnce(ctx, mint("forward-capacity")); !core.IsCode(err, core.ErrorCodeResourceExhausted) {
		t.Fatalf("replay-cache capacity did not fail closed: %v", err)
	}
	if authCalls != 4 || handlerCalls != 4 {
		t.Fatalf("authentication/handler ordering calls auth=%d handler=%d", authCalls, handlerCalls)
	}
}

func TestPhase6PathAndObjectKeyTraversalPrevention(t *testing.T) {
	root := t.TempDir()
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		t.Fatal(err)
	}
	path, err := sqlite.CanonicalDatabasePath(root, 7, databaseID)
	if err != nil {
		t.Fatal(err)
	}
	cleanRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(path, cleanRoot+string(os.PathSeparator)) || strings.Contains(path, "tenant-raw-id") {
		t.Fatalf("canonical path unsafe or tenant-derived: %s", path)
	}
	for _, invalid := range []core.DatabaseId{"../tenant", "db/../../../x", "/tmp/x", "db with space"} {
		if _, err := sqlite.CanonicalDatabasePath(root, 7, invalid); err == nil {
			t.Fatalf("unsafe database id/path accepted: %q", invalid)
		}
	}
	if err := os.MkdirAll(filepath.Join(root, "sqlite"), 0o700); err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(root, "sqlite", "shards")); err != nil {
		t.Fatal(err)
	}
	if _, err := sqlite.CanonicalDatabasePath(root, 7, databaseID); err == nil {
		t.Fatal("symlinked shard path component accepted")
	}

	transportRoot := t.TempDir()
	artifacts, err := transfer.NewLocalFSTransferTransport(context.Background(), transfer.LocalFSConfig{Root: transportRoot})
	if err != nil {
		t.Fatal(err)
	}
	artifactUUID, err := core.NewUUIDv7()
	if err != nil {
		t.Fatal(err)
	}
	artifactID := core.ArtifactId(artifactUUID)
	locator, err := artifacts.LocatorForArtifact(artifactID)
	if err != nil {
		t.Fatal(err)
	}
	objectKey, _ := locator["path"].(string)
	if strings.Contains(objectKey, "..") || strings.Contains(objectKey, "tenant-raw-id") || filepath.IsAbs(objectKey) {
		t.Fatalf("artifact object key unsafe: %q", objectKey)
	}
	badLocator := core.ArtifactLocator{"transport": "local-fs", "artifactId": string(artifactID), "path": "../../escape"}
	if _, _, err := artifacts.GetArtifact(context.Background(), badLocator); err == nil {
		t.Fatal("object-key traversal locator accepted")
	}
	badID := core.ArtifactLocator{"transport": "local-fs", "artifactId": "../escape", "path": "artifacts/../escape.tdba"}
	if _, _, err := artifacts.GetArtifact(context.Background(), badID); err == nil {
		t.Fatal("artifact-id traversal locator accepted")
	}
}

func TestPhase6AuditAndErrorRedaction(t *testing.T) {
	ctx := context.Background()
	rawTenant := "raw-tenant-security-probe"
	redactor := core.NewPrivacyRedactor(rawTenant, "secret-material")
	memory := core.NewMemoryAuditSink()
	sink := core.RedactingAuditSink{Delegate: memory, Redactor: redactor}
	reason := "operator referenced " + rawTenant + " with secret-material"
	event, err := core.NewAuditEvent("phase6.security", "tester", core.AuditOutcomeSuccess, core.AuditPrivacyControlPlaneConfidential, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	event.Reason = &reason
	if err := sink.AppendAuditEvent(ctx, event); err != nil {
		t.Fatal(err)
	}
	stored := memory.Events()
	if len(stored) != 1 || stored[0].Reason == nil || strings.Contains(*stored[0].Reason, rawTenant) || strings.Contains(*stored[0].Reason, "secret-material") {
		t.Fatalf("audit event was not redacted before storage: %+v", stored)
	}
	serialized, err := json.Marshal(stored[0])
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(serialized, []byte(rawTenant)) || bytes.Contains(serialized, []byte("secret-material")) {
		t.Fatalf("serialized audit event leaks sensitive value: %s", serialized)
	}
	if violations := redactor.ScanObservability(map[string]any{"sql": "SELECT *", "bindValues": []string{"x"}, "tenantId": rawTenant}); len(violations) != 4 {
		t.Fatalf("forbidden observability keys/values were not all detected: %v", violations)
	}

	secretCause := errors.New("driver secret-material and raw tenant " + rawTenant)
	typed := core.WrapError(core.ErrorCodeTransferFailed, "phase6.security", "transfer failed", true, secretCause)
	if strings.Contains(typed.Error(), rawTenant) || strings.Contains(typed.Error(), "secret-material") {
		t.Fatalf("typed error string leaks cause details: %s", typed.Error())
	}
	errorJSON, err := json.Marshal(typed)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(errorJSON, []byte(rawTenant)) || bytes.Contains(errorJSON, []byte("secret-material")) || bytes.Contains(errorJSON, []byte("cause")) {
		t.Fatalf("typed error wire form leaks internal cause: %s", errorJSON)
	}
	if !errors.Is(typed, core.ErrTransferFailed) {
		t.Fatal("stable typed error identity broken")
	}
}
