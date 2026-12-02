package core

import (
	"errors"
	"testing"
	"time"
)

func TestCallOptionsEffectiveContextAndValidation(t *testing.T) {
	operationID := testOperation
	options := CallOptions{Deadline: 20 * time.Millisecond, OperationID: operationID, TraceID: "trace-1"}
	if err := options.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	ctx, cancel := options.EffectiveContext()
	defer cancel()
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) > 20*time.Millisecond {
		t.Fatalf("relative deadline not applied: %v %v", deadline, ok)
	}
	cancel()
	if err := options.WithContext(ctx).ContextError("test.op"); !errors.Is(err, ErrCancelled) {
		t.Fatalf("cancelled context mapped to %v", err)
	}

	bad := options
	bad.Deadline = -time.Nanosecond
	if err := bad.Validate(); err == nil {
		t.Fatal("negative deadline accepted")
	}
	bad = options
	bad.OperationID = "not-a-uuid"
	if err := bad.Validate(); err == nil {
		t.Fatal("invalid operation id accepted")
	}
}

func TestPageRequestValidationAndDefaults(t *testing.T) {
	p, err := NormalizePageRequest(PageRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if p.Limit != DefaultPageLimit {
		t.Fatalf("default limit %d want %d", p.Limit, DefaultPageLimit)
	}
	p, err = NormalizePageRequest(PageRequest{Cursor: "opaque", Limit: MaxPageLimit})
	if err != nil || p.Limit != MaxPageLimit || p.Cursor != "opaque" {
		t.Fatalf("normalized page mismatch: %#v %v", p, err)
	}
	for _, limit := range []int{-1, 1 - 1 - 1, MaxPageLimit + 1} {
		if _, err := NormalizePageRequest(PageRequest{Limit: limit}); err == nil {
			t.Fatalf("limit %d accepted", limit)
		}
	}
	page := NewPage[int](nil, "next")
	if page.Items == nil || page.NextCursor != "next" {
		t.Fatalf("page mismatch: %#v", page)
	}
	if limit := (PageRequest{Limit: 0}).EffectiveLimit(); limit != 100 {
		t.Fatalf("effective default %d", limit)
	}
}
