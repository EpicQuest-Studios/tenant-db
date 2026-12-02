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
// cancellation. Deadline is a relative maximum operation duration; a context
// deadline remains the authoritative cancellation signal when both are present.
type CallOptions struct {
	Context     context.Context `json:"-"`
	Deadline    time.Duration   `json:"-"`
	OperationID OperationId     `json:"-"`
	TraceID     string          `json:"-"`
}

// Validate checks bounded invocation metadata.
func (o CallOptions) Validate() error {
	if o.Deadline < 0 {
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

// EffectiveContext applies the relative Deadline when it is positive. The
// caller must invoke the returned cancel function, even when it is nil-safe.
func (o CallOptions) EffectiveContext() (context.Context, context.CancelFunc) {
	ctx := o.ContextOrBackground()
	if o.Deadline > 0 {
		return context.WithTimeout(ctx, o.Deadline)
	}
	return ctx, func() {}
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

// PageRequest is the canonical pagination input. Limit zero means absent and
// therefore uses DefaultPageLimit; explicit limits are in [1,MaxPageLimit].
type PageRequest struct {
	Cursor string `json:"cursor,omitempty"`
	Limit  int    `json:"limit"`
}

// Validate validates the pagination contract.
func (p PageRequest) Validate() error {
	if p.Limit == 0 {
		return nil
	}
	if p.Limit < 1 || p.Limit > MaxPageLimit {
		return fmt.Errorf("page limit must be in [1,%d] or zero for the default", MaxPageLimit)
	}
	return nil
}

// EffectiveLimit applies the default page size.
func (p PageRequest) EffectiveLimit() int {
	if p.Limit == 0 {
		return DefaultPageLimit
	}
	return p.Limit
}

// Normalize validates p and returns the effective request.
func NormalizePageRequest(p PageRequest) (PageRequest, error) {
	if err := p.Validate(); err != nil {
		return PageRequest{}, err
	}
	p.Limit = p.EffectiveLimit()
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
