package core

import (
	"context"
	"errors"
	"testing"
	"time"
)

func durationPtr(d time.Duration) *time.Duration { return &d }
func intPtr(v int) *int                          { return &v }

func TestCallOptionsEffectiveContextAndValidation(t *testing.T) {
	operationID := testOperation
	options := CallOptions{Deadline: durationPtr(20 * time.Millisecond), OperationID: operationID, TraceID: "trace-1"}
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

	absent := CallOptions{}
	absentCtx, absentCancel := absent.EffectiveContext()
	defer absentCancel()
	if _, hasDeadline := absentCtx.Deadline(); hasDeadline {
		t.Fatal("absent deadline produced a context deadline")
	}

	zeroCtx, zeroCancel := (CallOptions{Deadline: durationPtr(0)}).EffectiveContext()
	defer zeroCancel()
	if err := zeroCtx.Err(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("explicit zero deadline is not immediately expired: %v", err)
	}

	bad := options
	bad.Deadline = durationPtr(-time.Nanosecond)
	if err := bad.Validate(); err == nil {
		t.Fatal("negative deadline accepted")
	}
	bad = options
	bad.OperationID = "not-a-uuid"
	if err := bad.Validate(); err == nil {
		t.Fatal("invalid operation id accepted")
	}
}

func TestAssertOperationCanStartAndOperationDeadline(t *testing.T) {
	start := time.UnixMilli(1000).UTC()
	if err := AssertOperationCanStart(context.Background(), CallOptions{}, start); err != nil {
		t.Fatalf("absent deadline rejected: %v", err)
	}
	if err := AssertOperationCanStart(context.Background(), CallOptions{Deadline: durationPtr(25 * time.Millisecond)}, start); err != nil {
		t.Fatalf("positive deadline rejected before start: %v", err)
	}
	if err := AssertOperationCanStart(context.Background(), CallOptions{Deadline: durationPtr(0)}, start); !errors.Is(err, ErrDeadlineExceeded) {
		t.Fatalf("explicit zero deadline did not fail pre-start: %v", err)
	}

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := AssertOperationCanStart(cancelled, CallOptions{Deadline: durationPtr(0)}, start); !errors.Is(err, ErrCancelled) {
		t.Fatalf("cancellation must win over deadline expiration: %v", err)
	}

	deadline, err := NewOperationDeadline(25*time.Millisecond, start)
	if err != nil {
		t.Fatal(err)
	}
	if deadline.Duration != 25*time.Millisecond || !deadline.StartedAt.Equal(start) || !deadline.ExpiresAt.Equal(start.Add(25*time.Millisecond)) {
		t.Fatalf("deadline fields mismatch: %#v", deadline)
	}
	if err := deadline.Check("test.deadline", start.Add(24*time.Millisecond)); err != nil {
		t.Fatalf("deadline expired one millisecond early: %v", err)
	}
	if got := deadline.Remaining(start.Add(24 * time.Millisecond)); got != time.Millisecond {
		t.Fatalf("remaining duration %s", got)
	}
	if err := deadline.Check("test.deadline", start.Add(25*time.Millisecond)); !errors.Is(err, ErrDeadlineExceeded) {
		t.Fatalf("deadline equality did not expire: %v", err)
	}
	if got := deadline.Remaining(start.Add(26 * time.Millisecond)); got != 0 {
		t.Fatalf("expired remaining duration %s", got)
	}
	fromOptions, err := OperationDeadlineFromOptions(CallOptions{Deadline: durationPtr(25 * time.Millisecond)}, start)
	if err != nil || fromOptions == nil || !fromOptions.ExpiresAt.Equal(deadline.ExpiresAt) {
		t.Fatalf("deadline from options mismatch: %#v %v", fromOptions, err)
	}
	if none, err := OperationDeadlineFromOptions(CallOptions{}, start); err != nil || none != nil {
		t.Fatalf("absent deadline mismatch: %#v %v", none, err)
	}
	if _, err := NewOperationDeadline(-time.Nanosecond, start); err == nil {
		t.Fatal("negative operation deadline accepted")
	}
}

func TestPageRequestValidationAndDefaults(t *testing.T) {
	p, err := NormalizePageRequest(PageRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if p.Limit == nil || *p.Limit != DefaultPageLimit {
		t.Fatalf("default limit %v want %d", p.Limit, DefaultPageLimit)
	}
	p, err = NormalizePageRequest(PageRequest{Cursor: "opaque", Limit: intPtr(MaxPageLimit)})
	if err != nil || p.Limit == nil || *p.Limit != MaxPageLimit || p.Cursor != "opaque" {
		t.Fatalf("normalized page mismatch: %#v %v", p, err)
	}
	for _, limit := range []int{-1, 0, MaxPageLimit + 1} {
		if _, err := NormalizePageRequest(PageRequest{Limit: intPtr(limit)}); err == nil {
			t.Fatalf("explicit limit %d accepted", limit)
		}
	}
	page := NewPage[int](nil, "next")
	if page.Items == nil || page.NextCursor != "next" {
		t.Fatalf("page mismatch: %#v", page)
	}
	if limit := (PageRequest{}).EffectiveLimit(); limit != 100 {
		t.Fatalf("effective default %d", limit)
	}
	if limit := (PageRequest{Limit: intPtr(0)}).EffectiveLimit(); limit != 0 {
		t.Fatalf("explicit zero was conflated with absence before validation: %d", limit)
	}
}
