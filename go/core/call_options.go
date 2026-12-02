package core

import (
	"context"
	"fmt"
	"time"
)

const (
	// DefaultPageLimit is the required default page size.
	DefaultPageLimit = 100
	// MaxPageLimit is the inclusive maximum page size.
	MaxPageLimit = 500
)

// CallOptions carries invocation-scoped cancellation, deadline, and correlation
// metadata. Context is required in spirit even when nil is accepted for
// convenience: implementations must treat a nil Context as context.Background
// only at the outermost API boundary and must never use it to bypass caller
// cancellation. Deadline is a relative maximum operation duration. A nil
// Deadline means no operation-enforced deadline; a non-nil zero Deadline is
// already expired. A context deadline remains the authoritative cancellation
// signal when both are present.
type CallOptions struct {
	Context     context.Context `json:"-"`
	Deadline    *time.Duration  `json:"-"`
	OperationID OperationId     `json:"-"`
	TraceID     string          `json:"-"`
}

// Validate checks bounded invocation metadata.
func (o CallOptions) Validate() error {
	if o.Deadline != nil && *o.Deadline < 0 {
		return fmt.Errorf("call deadline duration must not be negative")
	}
	if o.OperationID != "" {
		if err := o.OperationID.Validate(); err != nil {
			return fmt.Errorf("operation id: %w", err)
		}
	}
	return nil
}

// ContextOrBackground returns the invocation context or context.Background.
func (o CallOptions) ContextOrBackground() context.Context {
	if o.Context != nil {
		return o.Context
	}
	return context.Background()
}

// EffectiveContext applies the relative Deadline whenever one is present,
// including an explicit zero deadline that expires immediately. The caller must
// invoke the returned cancel function, even when it is nil-safe.
func (o CallOptions) EffectiveContext() (context.Context, context.CancelFunc) {
	ctx := o.ContextOrBackground()
	if o.Deadline != nil {
		return context.WithTimeout(ctx, *o.Deadline)
	}
	return ctx, func() {}
}

// OperationDeadline is the deterministic, operation-enforced relative deadline
// used by core operations. Time is injected at construction/check time so tests
// and conformance vectors never depend on wall-clock sleeps.
type OperationDeadline struct {
	Duration  time.Duration
	StartedAt time.Time
	ExpiresAt time.Time
}

// NewOperationDeadline constructs a relative deadline at now. Duration zero is
// valid and is already expired at its start instant; negative durations are
// rejected because they cannot be represented in the cross-language contract.
func NewOperationDeadline(duration time.Duration, now time.Time) (OperationDeadline, error) {
	if duration < 0 {
		return OperationDeadline{}, fmt.Errorf("operation deadline duration must not be negative")
	}
	return OperationDeadline{Duration: duration, StartedAt: now, ExpiresAt: now.Add(duration)}, nil
}

// OperationDeadlineFromOptions constructs the operation-enforced deadline when
// CallOptions explicitly carries one. It returns nil when Deadline is absent.
func OperationDeadlineFromOptions(options CallOptions, now time.Time) (*OperationDeadline, error) {
	if options.Deadline == nil {
		return nil, nil
	}
	deadline, err := NewOperationDeadline(*options.Deadline, now)
	if err != nil {
		return nil, err
	}
	return &deadline, nil
}

// Remaining returns the unexpired duration at now, clamped at zero.
func (d OperationDeadline) Remaining(now time.Time) time.Duration {
	remaining := d.ExpiresAt.Sub(now)
	if remaining < 0 {
		return 0
	}
	return remaining
}

// Expired reports whether now is at or after ExpiresAt. Equality is expired,
// matching the cross-language millisecond deadline contract.
func (d OperationDeadline) Expired(now time.Time) bool {
	return !now.Before(d.ExpiresAt)
}

// Check returns typed DEADLINE_EXCEEDED when the deadline has expired at now.
func (d OperationDeadline) Check(op string, now time.Time) error {
	if d.Expired(now) {
		return NewError(ErrorCodeDeadlineExceeded, op, "operation-enforced deadline expired", false)
	}
	return nil
}

// AssertOperationCanStart enforces pre-start cancellation and deadline rules.
// Cancellation is checked before deadline expiration so a simultaneously
// cancelled and expired invocation reports CANCELLED. A non-nil zero
// CallOptions.Deadline is expired before start; nil means no operation-enforced
// deadline. The now parameter makes the check deterministic and testable.
func AssertOperationCanStart(ctx context.Context, options CallOptions, now time.Time) error {
	if ctx == nil {
		ctx = options.ContextOrBackground()
	}
	if err := ContextError("core.operation.start", ctx.Err()); err != nil {
		return err
	}
	if err := options.Validate(); err != nil {
		return err
	}
	if options.Deadline != nil {
		deadline, err := NewOperationDeadline(*options.Deadline, now)
		if err != nil {
			return err
		}
		if err := deadline.Check("core.operation.start", now); err != nil {
			return err
		}
	}
	return nil
}

// WithContext returns a copy using ctx.
func (o CallOptions) WithContext(ctx context.Context) CallOptions {
	o.Context = ctx
	return o
}

// ContextError maps ctx cancellation using this operation's stable operation name.
func (o CallOptions) ContextError(op string) error {
	return ContextError(op, o.ContextOrBackground().Err())
}

// PageRequest is the canonical pagination input. A nil Limit means absent and
// therefore uses DefaultPageLimit; an explicit limit, including zero, is
// validated strictly in [1,MaxPageLimit].
type PageRequest struct {
	Cursor string `json:"cursor,omitempty"`
	Limit  *int   `json:"limit,omitempty"`
}

// Validate validates the pagination contract.
func (p PageRequest) Validate() error {
	if p.Limit == nil {
		return nil
	}
	if *p.Limit < 1 || *p.Limit > MaxPageLimit {
		return fmt.Errorf("page limit must be in [1,%d]", MaxPageLimit)
	}
	return nil
}

// EffectiveLimit applies the default page size.
func (p PageRequest) EffectiveLimit() int {
	if p.Limit == nil {
		return DefaultPageLimit
	}
	return *p.Limit
}

// Normalize validates p and returns the effective request.
func NormalizePageRequest(p PageRequest) (PageRequest, error) {
	if err := p.Validate(); err != nil {
		return PageRequest{}, err
	}
	limit := p.EffectiveLimit()
	p.Limit = &limit
	return p, nil
}

// Page is a stable-key opaque-cursor result page. Implementations document the
// ordering key per list method and never encode raw tenant IDs in cursors.
type Page[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"nextCursor,omitempty"`
}

// NewPage constructs a page with a non-nil Items slice.
func NewPage[T any](items []T, nextCursor string) Page[T] {
	if items == nil {
		items = make([]T, 0)
	}
	return Page[T]{Items: items, NextCursor: nextCursor}
}
