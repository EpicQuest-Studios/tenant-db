package core

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"
)

func TestLocalKeyProviderWrapUnwrapDestroy(t *testing.T) {
	provider, err := NewLocalKeyProvider(map[string][]byte{"main": bytes.Repeat([]byte{7}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	plaintext := bytes.Repeat([]byte{3}, 32)
	wrapped, err := provider.WrapDataKey(context.Background(), "main", plaintext)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(wrapped, plaintext) {
		t.Fatal("wrapped data key contains plaintext")
	}
	unwrapped, err := provider.UnwrapDataKey(context.Background(), "main", wrapped)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(unwrapped, plaintext) {
		t.Fatal("unwrap mismatch")
	}
	receipt, err := provider.DestroyKey(context.Background(), "main", JSONObject{"reason": "test"})
	if err != nil || !receipt.Destroyed {
		t.Fatalf("destroy: %v %+v", err, receipt)
	}
	if _, err := provider.UnwrapDataKey(context.Background(), "main", wrapped); !IsCode(err, ErrorCodeArtifactAccessDenied) {
		t.Fatalf("post-destroy unwrap error=%v", err)
	}
}

func TestTDKW1CrossLanguageEnvelopeAndFailures(t *testing.T) {
	ctx := context.Background()
	provider, err := NewLocalKeyProvider(map[string][]byte{"main": bytes.Repeat([]byte{7}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	plaintext := bytes.Repeat([]byte{3}, 32)
	wrapped, err := provider.WrapDataKey(ctx, "main", plaintext)
	if err != nil {
		t.Fatal(err)
	}
	if len(wrapped) != 65 || string(wrapped[:5]) != "TDKW1" {
		t.Fatalf("TDKW1 envelope shape invalid len=%d prefix=%q", len(wrapped), wrapped[:5])
	}
	if _, err := provider.WrapDataKey(ctx, "main", plaintext[:31]); !IsCode(err, ErrorCodeArtifactFormatUnsupported) {
		t.Fatalf("short data key error=%v", err)
	}
	wrongProvider, err := NewLocalKeyProvider(map[string][]byte{"main": bytes.Repeat([]byte{8}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wrongProvider.UnwrapDataKey(ctx, "main", wrapped); !IsCode(err, ErrorCodeArtifactCorrupt) {
		t.Fatalf("wrong-key unwrap error=%v", err)
	}
	corrupted := append([]byte(nil), wrapped...)
	corrupted[len(corrupted)-1] ^= 1
	if _, err := provider.UnwrapDataKey(ctx, "main", corrupted); !IsCode(err, ErrorCodeArtifactCorrupt) {
		t.Fatalf("tag-corruption unwrap error=%v", err)
	}
	corrupted[0] = 'X'
	if _, err := provider.UnwrapDataKey(ctx, "main", corrupted); !IsCode(err, ErrorCodeArtifactCorrupt) {
		t.Fatalf("magic-corruption unwrap error=%v", err)
	}
}

func TestDeterministicTDKW1CrossLanguageVector(t *testing.T) {
	provider, err := NewDeterministicKeyProvider(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	wrapped, err := provider.WrapDataKey(context.Background(), "main", bytes.Repeat([]byte{3}, 32))
	if err != nil {
		t.Fatal(err)
	}
	const expected = "54444b573174387489f84ace89e899e023585297d06920809293215dec1ecc51d333b33b97a55d00e798bce302b105f448d40ec7f6fd08848d19e20bb17aedff64"
	got := ""
	for _, b := range wrapped {
		got += string("0123456789abcdef"[b>>4]) + string("0123456789abcdef"[b&15])
	}
	if got != expected {
		t.Fatalf("TDKW1 deterministic vector mismatch\n got %s\nwant %s", got, expected)
	}
	plain, err := provider.UnwrapDataKey(context.Background(), "main", wrapped)
	if err != nil || !bytes.Equal(plain, bytes.Repeat([]byte{3}, 32)) {
		t.Fatalf("deterministic unwrap=%x err=%v", plain, err)
	}
}

func TestPrivacyRedactorScansAndRedactsObservability(t *testing.T) {
	redactor := NewPrivacyRedactor("raw-tenant-123", "secret-value")
	if got := redactor.RedactString("tenant raw-tenant-123 secret-value"); got != "tenant [redacted] [redacted]" {
		t.Fatalf("unexpected redaction %q", got)
	}
	violations := redactor.ScanObservability(map[string]any{"sql": "SELECT *", "safe": "raw-tenant-123"})
	if len(violations) != 2 {
		t.Fatalf("expected key and value violations, got %#v", violations)
	}
	if !redactor.AllowObservabilityKey("tenantKey") || redactor.AllowObservabilityKey("tenantId") || redactor.AllowObservabilityKey("bindValues") {
		t.Fatal("observability key policy incorrect")
	}
}

func TestTDBTAR1WriterRoundTripValidation(t *testing.T) {
	var out bytes.Buffer
	err := WriteTDBTAR1(context.Background(), &out, []TDBTAR1InputMember{
		{Name: "tables/000002.csv", Size: 3, Reader: bytes.NewReader([]byte("two"))},
		{Name: "tables/000001.csv", Size: 5, Reader: bytes.NewReader([]byte("one1\n"))},
	})
	if err != nil {
		t.Fatal(err)
	}
	report, err := ValidateTDBTAR1(bytes.NewReader(out.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if len(report) != 2 || report[0].Name != "tables/000001.csv" || report[1].Name != "tables/000002.csv" {
		t.Fatalf("unexpected tar members: %+v", report)
	}
}

func TestTombstoneAndErasureReceiptCanonicalJSON(t *testing.T) {
	tenantKey := TenantKey(MustNewUUIDv7())
	now := time.UnixMilli(1767225600000).UTC()
	tombstone := TombstoneRecord{
		ErasureId: ErasureId(MustNewUUIDv7()), TenantKey: &tenantKey, Scope: ErasureScopeTenant,
		SuppressionRequiredUntil: now.Add(time.Hour), EvidenceHash: strings.Repeat("a", 64), CompletedAt: now, RecordVersion: 1,
	}
	data, err := tombstone.MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	var decoded TombstoneRecord
	if err := decoded.UnmarshalJSON(data); err != nil {
		t.Fatal(err)
	}
	if decoded.TenantKey == nil || *decoded.TenantKey != tenantKey || decoded.EvidenceHash != tombstone.EvidenceHash {
		t.Fatalf("tombstone canonical round-trip mismatch: %+v", decoded)
	}
	if err := tombstone.Validate(); err != nil {
		t.Fatal(err)
	}
	minimized, ok := TombstoneFromErasure(ErasureRecord{ErasureId: tombstone.ErasureId, TenantKey: &tenantKey, Scope: ErasureScopeTenant, State: ErasureCompleted, SuppressionRequiredUntil: tombstone.SuppressionRequiredUntil, EvidenceHash: &tombstone.EvidenceHash, CompletedAt: &now, CopyPropagation: JSONObject{string(CopyClassPrimary): map[string]any{"state": string(CopyPropagationCompleted)}}})
	if !ok || minimized.ErasureId != tombstone.ErasureId {
		t.Fatalf("erasure did not minimize to tombstone: %+v", minimized)
	}
}
