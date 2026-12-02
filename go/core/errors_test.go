package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestErrorCodeUniverseAndSentinels(t *testing.T) {
	if len(allErrorCodes) != 48 {
		t.Fatalf("got %d error codes, want 48", len(allErrorCodes))
	}
	seen := make(map[ErrorCode]bool)
	for _, code := range allErrorCodes {
		if seen[code] {
			t.Fatalf("duplicate error code %s", code)
		}
		seen[code] = true
		if err := code.Validate(); err != nil {
			t.Fatalf("%s: %v", code, err)
		}
		if sentinel, ok := SentinelForCode(code); !ok || sentinel.Code != code {
			t.Fatalf("%s: missing/mismatched sentinel", code)
		}
	}
	if err := ErrorCode("NOT_A_CODE").Validate(); err == nil {
		t.Fatal("unknown error code accepted")
	}
}

func TestErrorIsAsAndPercentWUnwrapping(t *testing.T) {
	root := errors.New("backend unavailable")
	typed := WrapError(ErrorCodeOwnerFenced, "ownership.validate", "owner generation fenced", false, root)
	wrapped := fmt.Errorf("outer: %w", typed)
	if !errors.Is(wrapped, ErrOwnerFenced) {
		t.Fatal("errors.Is does not match sentinel by code")
	}
	if !errors.Is(wrapped, root) {
		t.Fatal("errors.Is cannot reach %w cause")
	}
	var asError *Error
	if !errors.As(wrapped, &asError) {
		t.Fatal("errors.As cannot recover typed error")
	}
	if asError.Code != ErrorCodeOwnerFenced {
		t.Fatalf("wrong recovered code %s", asError.Code)
	}
	if !IsCode(wrapped, ErrorCodeOwnerFenced) {
		t.Fatal("IsCode mismatch")
	}
}

func TestErrorCanonicalWireRoundTrip(t *testing.T) {
	backend := ErrorBackendRegistry
	isolation := IsolationSQLiteDatabase
	epoch := int64(42)
	version := int64(77)
	cause := NewError(ErrorCodeStaleEpoch, "ownership.cas", "newer epoch exists", true)
	in := NewError(ErrorCodeOwnerFenced, "ownership.validate", "owner generation fenced", false).WithCause(cause)
	in.Backend = &backend
	in.Isolation = &isolation
	in.OwnerEpoch = &epoch
	in.RecordVersion = &version
	in.Details = JSONObject{"grantState": "revoked", "retryAfterMillis": json.Number("250")}

	data, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	canonical, err := CanonicalizeJSON(data)
	if err != nil {
		t.Fatalf("wire is not canonical JSON: %v", err)
	}
	if !jsonBytesEqual(data, canonical) {
		t.Fatalf("wire marshal is not canonical\n got: %s\nwant: %s", data, canonical)
	}
	text := string(data)
	for _, fragment := range []string{`"code":"OWNER_FENCED"`, `"ownerEpoch":"42"`, `"recordVersion":"77"`, `"cause":{"code":"STALE_EPOCH"`} {
		if !strings.Contains(text, fragment) {
			t.Fatalf("wire missing %s: %s", fragment, text)
		}
	}

	var out Error
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if !errors.Is(&out, ErrOwnerFenced) {
		t.Fatal("reconstructed error does not match sentinel")
	}
	if out.OwnerEpoch == nil || *out.OwnerEpoch != epoch || out.RecordVersion == nil || *out.RecordVersion != version {
		t.Fatalf("version metadata mismatch: %#v", out)
	}
	stale, ok := out.Cause.(*Error)
	if !ok || stale.Code != ErrorCodeStaleEpoch {
		t.Fatalf("cause chain not reconstructed: %#v", out.Cause)
	}
}

func TestErrorWireAcceptsLegacyGoCauseArrayAndSerializesNestedCause(t *testing.T) {
	input := []byte(`{"cause":[{"code":"STALE_EPOCH","message":"newer epoch exists","op":"ownership.cas","type":"tenantdb.Error"}],"code":"OWNER_FENCED","message":"owner generation fenced","op":"ownership.validate","retryable":false}`)
	var out Error
	if err := json.Unmarshal(input, &out); err != nil {
		t.Fatalf("legacy array-chain decode: %v", err)
	}
	cause, ok := out.Cause.(*Error)
	if !ok || cause.Code != ErrorCodeStaleEpoch {
		t.Fatalf("legacy typed cause not reconstructed: %#v", out.Cause)
	}
	data, err := json.Marshal(&out)
	if err != nil {
		t.Fatalf("reserialize: %v", err)
	}
	if !strings.Contains(string(data), `"cause":{"code":"STALE_EPOCH"`) || strings.Contains(string(data), `"type":"tenantdb.Error"`) {
		t.Fatalf("legacy cause was not migrated to nested typed wire form: %s", data)
	}
}

func TestErrorWireRejectsUnknownCodeAndField(t *testing.T) {
	for _, input := range []string{
		`{"code":"MADE_UP","op":"x","retryable":false,"message":"x"}`,
		`{"code":"OWNER_FENCED","op":"x","retryable":false,"message":"x","unknown":1}`,
	} {
		var out Error
		if err := json.Unmarshal([]byte(input), &out); err == nil {
			t.Fatalf("%s: expected rejection", input)
		}
	}
}

func TestContextErrorMapping(t *testing.T) {
	cancelled := ContextError("op", context.Canceled)
	if !errors.Is(cancelled, ErrCancelled) {
		t.Fatalf("context.Canceled mapped to %v", cancelled)
	}
	deadline := ContextError("op", context.DeadlineExceeded)
	if !errors.Is(deadline, ErrDeadlineExceeded) {
		t.Fatalf("context.DeadlineExceeded mapped to %v", deadline)
	}
	other := errors.New("other")
	if got := ContextError("op", other); got != other {
		t.Fatalf("unrelated error changed: %v", got)
	}
}

func jsonBytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
