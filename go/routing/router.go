package routing

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

// Decision is the local route-decision vocabulary used by applications. Error
// detail remains in typed tenant-db errors rather than in strings.
type Decision string

const (
	DecisionLocal       Decision = "local"
	DecisionForward     Decision = "forward"
	DecisionUnavailable Decision = "unavailable"
)

// Route is the ergonomic routing result. It intentionally mirrors, but does not
// replace, the backend-neutral core.RoutingDecision wire shape.
type Route struct {
	Decision       Decision                `json:"decision"`
	TargetEndpoint string                  `json:"targetEndpoint,omitempty"`
	Placement      *core.ResolvedPlacement `json:"placement,omitempty"`
	Err            *core.Error             `json:"error,omitempty"`
}

type RouterConfig struct {
	Resolver         core.PlacementResolver
	LocalInstance    core.InstanceId
	ForwardingSecret []byte
}

// Router implements the whole-request owner routing primitives of SPEC.md §8.5.
type Router struct {
	cfg    RouterConfig
	secret []byte
}

func NewRouter(cfg RouterConfig) (*Router, error) {
	if cfg.Resolver == nil || cfg.LocalInstance == "" {
		return nil, core.NewError(core.ErrorCodeOwnerNotFound, "routing.new", "placement resolver and local instance are required", false)
	}
	secret := cfg.ForwardingSecret
	if len(secret) < 16 {
		return nil, core.NewError(core.ErrorCodeTenantUnauthorized, "routing.new", "an explicit forwarding secret of at least 16 bytes is required for internal forwarding authentication", false)
	}
	return &Router{cfg: cfg, secret: append([]byte(nil), secret...)}, nil
}

var _ core.Router = (*Router)(nil)

func lifecycleRouteError(state core.TenantLifecycleState) *core.Error {
	op := "routing.route"
	switch state {
	case core.TenantActive:
		return nil
	case core.TenantProvisioning:
		return core.NewError(core.ErrorCodeTenantProvisioning, op, "tenant is provisioning", true)
	case core.TenantSuspended:
		return core.NewError(core.ErrorCodeTenantSuspended, op, "tenant is suspended", false)
	case core.TenantArchived:
		return core.NewError(core.ErrorCodeTenantArchived, op, "tenant is archived", false)
	case core.TenantRestoring:
		return core.NewError(core.ErrorCodeTenantRestoring, op, "tenant is restoring", true)
	case core.TenantDeleting:
		return core.NewError(core.ErrorCodeTenantDeleting, op, "tenant is deleting", true)
	case core.TenantDeleted, core.TenantPurging, core.TenantPurged:
		return core.NewError(core.ErrorCodeTenantDeleted, op, "tenant is deleted", false)
	case core.TenantErasing:
		return core.NewError(core.ErrorCodeTenantErasing, op, "tenant is erasing", true)
	case core.TenantErased:
		return core.NewError(core.ErrorCodeTenantErased, op, "tenant is erased", false)
	default:
		return core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant state does not admit routing", true)
	}
}

func placementRouteError(p *core.PlacementRecord) *core.Error {
	op := "routing.route"
	if p.DataReadiness == core.DataReadinessUnknown {
		return core.NewError(core.ErrorCodeMovementBlocked, op, "placement data readiness is unknown", true).WithOwnerEpoch(p.OwnerEpoch).WithRecordVersion(p.RecordVersion)
	}
	if p.ActivationBarrierBatchId != nil {
		return core.NewError(core.ErrorCodeProvisioningBlocked, op, "placement activation is blocked by redistribution batch barrier", true).WithOwnerEpoch(p.OwnerEpoch).WithRecordVersion(p.RecordVersion)
	}
	if p.WriteFenceId != nil || p.State == core.PlacementQuiesced {
		return core.NewError(core.ErrorCodeOwnerFenced, op, "placement writes are fenced for movement", true).WithOwnerEpoch(p.OwnerEpoch).WithRecordVersion(p.RecordVersion)
	}
	if p.State == core.PlacementActive || (p.State == core.PlacementMovingOut && p.WriteFenceId == nil) {
		return nil
	}
	return core.NewError(core.ErrorCodeMovementBlocked, op, "placement state does not admit tenant service", true).WithOwnerEpoch(p.OwnerEpoch).WithRecordVersion(p.RecordVersion)
}

// Route resolves one complete application unit of work. Expected unavailability
// is represented in the result rather than as a Go error; registry/resolution
// failures themselves are returned as errors.
func (r *Router) Route(ctx context.Context, tenantContext core.TenantContext, requestMeta core.RequestMeta) (*Route, error) {
	op := "routing.route"
	if tenantContext.TenantId == "" || tenantContext.TenantKey == "" {
		return nil, core.NewError(core.ErrorCodeTenantContextMissing, op, "tenant context is incomplete", false)
	}
	tenant, err := r.cfg.Resolver.ResolveTenant(ctx, tenantContext.TenantId)
	if err != nil {
		return nil, err
	}
	if tenant.Tenant.TenantKey != tenantContext.TenantKey {
		return nil, core.NewError(core.ErrorCodeTenantUnauthorized, op, "tenant key does not match authenticated tenant identity", false)
	}
	if typed := lifecycleRouteError(tenant.Tenant.State); typed != nil {
		return &Route{Decision: DecisionUnavailable, Err: typed}, nil
	}
	if tenant.DatabaseId == nil {
		return &Route{Decision: DecisionUnavailable, Err: core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant has no SQLite movement unit", false)}, nil
	}
	placement, err := r.cfg.Resolver.ResolvePlacement(ctx, *tenant.DatabaseId)
	if err != nil {
		return nil, err
	}
	if typed := placementRouteError(&placement.Placement); typed != nil {
		invalidateFromTypedError(ctx, r.cfg.Resolver, *tenant.DatabaseId, typed)
		return &Route{Decision: DecisionUnavailable, Placement: placement, Err: typed}, nil
	}
	if placement.Placement.OwnerInstanceId == r.cfg.LocalInstance {
		return &Route{Decision: DecisionLocal, Placement: placement}, nil
	}
	// At-most-once is enforced at the receiving/routing decision boundary: a
	// forwarded request whose current owner is elsewhere must fail closed rather
	// than becoming a forwarding loop.
	if requestMeta.Forwarded {
		typed := core.NewError(core.ErrorCodeOwnerMoved, op, "forwarded request reached a non-owner and must not be forwarded again", false).WithOwnerEpoch(placement.OwnerEpoch).WithRecordVersion(placement.RecordVersion)
		invalidateFromTypedError(ctx, r.cfg.Resolver, *tenant.DatabaseId, typed)
		return &Route{Decision: DecisionUnavailable, Placement: placement, Err: typed}, nil
	}
	if placement.Decision == core.OwnerDecisionForwardOnce && placement.Owner != nil && placement.Owner.Endpoint != nil {
		return &Route{Decision: DecisionForward, TargetEndpoint: *placement.Owner.Endpoint, Placement: placement}, nil
	}
	typed := core.NewError(core.ErrorCodeOwnerMoved, op, "current owner is remote but no eligible endpoint is available", true).WithOwnerEpoch(placement.OwnerEpoch).WithRecordVersion(placement.RecordVersion)
	return &Route{Decision: DecisionUnavailable, Placement: placement, Err: typed}, nil
}

type errorInvalidator interface {
	InvalidateFromError(context.Context, core.DatabaseId, error) (bool, error)
}

func invalidateFromTypedError(ctx context.Context, resolver core.PlacementResolver, databaseID core.DatabaseId, err error) {
	if inv, ok := resolver.(errorInvalidator); ok {
		_, _ = inv.InvalidateFromError(ctx, databaseID, err)
		return
	}
	var typed *core.Error
	if errors.As(err, &typed) && typed != nil && typed.OwnerEpoch != nil {
		epoch := *typed.OwnerEpoch + 1
		_ = resolver.Invalidate(ctx, databaseID, core.PlacementInvalidation{Kind: core.InvalidationMinimumOwnerEpoch, MinimumOwnerEpoch: &epoch})
	}
}

func (r *Router) RouteRequest(ctx context.Context, tenantContext core.TenantContext, requestMeta core.RequestMeta) (*core.RoutingDecision, error) {
	route, err := r.Route(ctx, tenantContext, requestMeta)
	if err != nil {
		return nil, err
	}
	out := &core.RoutingDecision{TargetEndpoint: route.TargetEndpoint, Placement: route.Placement, Error: route.Err}
	switch route.Decision {
	case DecisionLocal:
		out.Decision = core.OwnerDecisionLocalOwner
	case DecisionForward:
		out.Decision = core.OwnerDecisionForwardOnce
	default:
		out.Decision = core.OwnerDecisionError
	}
	return out, nil
}

func (r *Router) ValidateOwner(ctx context.Context, tenantContext core.TenantContext, presentedOwnerEpoch int64) error {
	op := "routing.validateOwner"
	tenant, err := r.cfg.Resolver.ResolveTenant(ctx, tenantContext.TenantId)
	if err != nil {
		return err
	}
	if tenant.DatabaseId == nil {
		return core.NewError(core.ErrorCodeTenantStateConflict, op, "tenant has no SQLite movement unit", false)
	}
	placement, err := r.cfg.Resolver.ResolvePlacement(ctx, *tenant.DatabaseId)
	if err != nil {
		return err
	}
	p := placement.Placement
	if p.OwnerInstanceId != r.cfg.LocalInstance {
		return core.NewError(core.ErrorCodeOwnerMoved, op, "database is owned by another instance", false).WithOwnerEpoch(p.OwnerEpoch).WithRecordVersion(p.RecordVersion)
	}
	if presentedOwnerEpoch != p.OwnerEpoch {
		if presentedOwnerEpoch < p.OwnerEpoch {
			return core.NewError(core.ErrorCodeStaleEpoch, op, "presented owner epoch is stale", false).WithOwnerEpoch(p.OwnerEpoch).WithRecordVersion(p.RecordVersion)
		}
		return core.NewError(core.ErrorCodeOwnerMoved, op, "presented owner epoch is newer than placement authority", false).WithOwnerEpoch(p.OwnerEpoch).WithRecordVersion(p.RecordVersion)
	}
	if typed := placementRouteError(&p); typed != nil {
		return typed
	}
	return nil
}

func (r *Router) legacyMarker(tenantContext core.TenantContext, meta core.RequestMeta) string {
	h := hmac.New(sha256.New, r.secret)
	_, _ = h.Write([]byte("tenant-db-forward-v1\x00"))
	_, _ = h.Write([]byte(tenantContext.TenantKey))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(meta.RequestId))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(meta.Method))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(meta.Channel))
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}

// endpointBoundMarker is length-prefixed rather than NUL-delimited so opaque
// endpoint/request strings cannot create cross-field concatenation collisions.
// The endpoint is part of the cryptographic proof scope: a proof minted for one
// endpoint is invalid when first presented to any other endpoint.
func (r *Router) endpointBoundMarker(tenantContext core.TenantContext, targetEndpoint string, meta core.RequestMeta) string {
	h := hmac.New(sha256.New, r.secret)
	writeField := func(value string) {
		var length [8]byte
		binary.BigEndian.PutUint64(length[:], uint64(len(value)))
		_, _ = h.Write(length[:])
		_, _ = h.Write([]byte(value))
	}
	_, _ = h.Write([]byte("tenant-db-forward-v2\x00"))
	writeField(string(tenantContext.TenantKey))
	writeField(targetEndpoint)
	writeField(meta.RequestId)
	writeField(meta.Method)
	writeField(meta.Channel)
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil))
}

func markForwardedWithProof(requestMeta core.RequestMeta, proof string) core.RequestMeta {
	out := requestMeta
	if out.Metadata != nil {
		out.Metadata = core.JSONObject{}
		for k, v := range requestMeta.Metadata {
			out.Metadata[k] = v
		}
	}
	if !out.Forwarded {
		out.Forwarded = true
		out.ForwardingProof = proof
	}
	return out
}

// MarkForwarded returns a copy carrying the explicit at-most-once forwarding
// marker. This legacy endpoint-unbound form exists only for the portable Router
// SPI shape. The reference forwarding adapter rejects it; composition roots
// must use MarkForwardedForRequest with the resolved target endpoint.
func (r *Router) MarkForwarded(requestMeta core.RequestMeta) core.RequestMeta {
	return r.MarkForwardedForTenant(core.TenantContext{}, requestMeta)
}

// MarkForwardedForTenant is the legacy tenant-bound but endpoint-unbound
// minting helper. The reference forwarding adapter rejects these proofs because
// they can otherwise be transplanted across endpoints before first use.
//
// Deprecated: use MarkForwardedForRequest.
func (r *Router) MarkForwardedForTenant(tenantContext core.TenantContext, requestMeta core.RequestMeta) core.RequestMeta {
	proof := ""
	if !requestMeta.Forwarded {
		proof = r.legacyMarker(tenantContext, requestMeta)
	}
	return markForwardedWithProof(requestMeta, proof)
}

// MarkForwardedForRequest returns a copy carrying an at-most-once forwarding
// proof bound to the authenticated tenant identity, target endpoint, request
// id, method, and channel. The proof is tamper-evident within the composed
// trust domain; it is not a substitute for application authentication of
// internal traffic.
func (r *Router) MarkForwardedForRequest(tenantContext core.TenantContext, targetEndpoint string, requestMeta core.RequestMeta) core.RequestMeta {
	proof := ""
	if !requestMeta.Forwarded {
		proof = r.endpointBoundMarker(tenantContext, targetEndpoint, requestMeta)
	}
	return markForwardedWithProof(requestMeta, proof)
}

func (r *Router) validateForwardedExact(tenantContext core.TenantContext, requestMeta core.RequestMeta) bool {
	unmarked := requestMeta
	unmarked.Forwarded = false
	unmarked.ForwardingProof = ""
	return hmac.Equal([]byte(requestMeta.ForwardingProof), []byte(r.legacyMarker(tenantContext, unmarked)))
}

func (r *Router) validateForwardedForRequestExact(tenantContext core.TenantContext, targetEndpoint string, requestMeta core.RequestMeta) bool {
	unmarked := requestMeta
	unmarked.Forwarded = false
	unmarked.ForwardingProof = ""
	return hmac.Equal([]byte(requestMeta.ForwardingProof), []byte(r.endpointBoundMarker(tenantContext, targetEndpoint, unmarked)))
}

// ValidateForwarded validates only the legacy endpoint-unbound proof form. It
// must not be used as a forwarding enforcement boundary.
//
// Deprecated: use ValidateForwardedForRequest.
func (r *Router) ValidateForwarded(tenantContext core.TenantContext, requestMeta core.RequestMeta) bool {
	if !requestMeta.Forwarded || requestMeta.ForwardingProof == "" {
		return false
	}
	// Tenant-unbound legacy proofs are deliberately not accepted here: accepting
	// them would let a proof minted for one tenant be transplanted onto another
	// TenantContext without invalidating the HMAC.
	return r.validateForwardedExact(tenantContext, requestMeta)
}

// ValidateForwardedForRequest verifies the endpoint-bound proof exactly at the
// receiving endpoint. Verification is deliberately independent of replay-cache
// state so a transplant fails authentication before the marker can be consumed.
func (r *Router) ValidateForwardedForRequest(tenantContext core.TenantContext, targetEndpoint string, requestMeta core.RequestMeta) bool {
	if targetEndpoint == "" || !requestMeta.Forwarded || requestMeta.ForwardingProof == "" {
		return false
	}
	return r.validateForwardedForRequestExact(tenantContext, targetEndpoint, requestMeta)
}

// InProcessForwardingAdapter is the narrow optional reference adapter for
// composition roots that already route requests inside one process. It streams
// the body (it never buffers or retries), propagates cancellation, enforces
// the explicit at-most-once forwarding marker, and authenticates internal
// traffic before invoking the endpoint handler exactly once.
type forwardingProofValidator interface {
	ValidateForwardedForRequest(core.TenantContext, string, core.RequestMeta) bool
}

type InProcessForwardingAdapter struct {
	mu                 sync.RWMutex
	handlers           map[string]InProcessHandler
	authenticate       InProcessForwardingAuthenticator
	proofValidator     forwardingProofValidator
	consumedMarkers    map[string]struct{}
	maxConsumedMarkers int
}

type InProcessHandler func(context.Context, *core.ForwardingRequest) (*core.ForwardingResponse, error)

// InProcessForwardingAuthenticator is the deployment/application internal
// authentication hook. It must validate the same authenticated tenant identity
// and tamper-evident forwarding metadata used by the router.
type InProcessForwardingAuthenticator func(context.Context, *core.ForwardingRequest) error

type InProcessForwardingAdapterOptions struct {
	Authenticate InProcessForwardingAuthenticator
	// MaxConsumedMarkers bounds replay-cache memory. When the bound is reached
	// the adapter fails closed with RESOURCE_EXHAUSTED rather than silently
	// evicting a marker and reopening a replay window. Zero uses the default.
	MaxConsumedMarkers int
	// Router is the same trust-domain router whose MarkForwardedForRequest
	// proof minted the request metadata. ForwardOnce invokes
	// Router.ValidateForwardedForRequest itself;
	// the application authentication hook is additional and can never substitute
	// for forwarding-marker validation.
	Router *Router
	// ForwardingSecret is a convenience for narrow tests/compositions that do
	// not otherwise need a router instance. It uses the identical Router proof
	// validation implementation and must be at least 16 bytes.
	ForwardingSecret []byte
}

const defaultMaxConsumedForwardingMarkers = 65536

func NewInProcessForwardingAdapter(options ...InProcessForwardingAdapterOptions) *InProcessForwardingAdapter {
	adapter := &InProcessForwardingAdapter{handlers: make(map[string]InProcessHandler), consumedMarkers: make(map[string]struct{}), maxConsumedMarkers: defaultMaxConsumedForwardingMarkers}
	if len(options) > 0 {
		adapter.authenticate = options[0].Authenticate
		if options[0].MaxConsumedMarkers > 0 {
			adapter.maxConsumedMarkers = options[0].MaxConsumedMarkers
		}
		switch {
		case options[0].Router != nil:
			adapter.proofValidator = options[0].Router
		case len(options[0].ForwardingSecret) >= 16:
			// ValidateForwardedForRequest does not use placement resolution, so a
			// secret-only Router value is sufficient for this adapter's authentication boundary.
			adapter.proofValidator = &Router{secret: append([]byte(nil), options[0].ForwardingSecret...)}
		}
	}
	return adapter
}

func (a *InProcessForwardingAdapter) RegisterEndpoint(endpoint string, handler InProcessHandler) error {
	if endpoint == "" || handler == nil {
		return fmt.Errorf("endpoint and handler are required")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.handlers[endpoint] = handler
	return nil
}

func (a *InProcessForwardingAdapter) ForwardOnce(ctx context.Context, request core.ForwardingRequest) (*core.ForwardingResponse, error) {
	if err := core.ContextError("routing.forwardOnce", ctx.Err()); err != nil {
		return nil, err
	}
	if request.TargetEndpoint == "" {
		return nil, core.NewError(core.ErrorCodeOwnerNotFound, "routing.forwardOnce", "forwarding target endpoint is empty", false)
	}
	a.mu.RLock()
	handler := a.handlers[request.TargetEndpoint]
	a.mu.RUnlock()
	if handler == nil {
		return nil, core.NewError(core.ErrorCodeOwnerNotFound, "routing.forwardOnce", "forwarding target endpoint is not registered", false)
	}
	if !request.MarkedForwarded && !request.Metadata.Forwarded {
		return nil, core.NewError(core.ErrorCodeOwnerMoved, "routing.forwardOnce", "forwarding request lacks the explicit at-most-once forwarding marker", false)
	}
	if !request.Metadata.Forwarded || a.proofValidator == nil || !a.proofValidator.ValidateForwardedForRequest(request.TenantContext, request.TargetEndpoint, request.Metadata) {
		return nil, core.NewError(core.ErrorCodeTenantUnauthorized, "routing.forwardOnce", "forwarding marker is missing or fails tamper-evident authentication proof validation", false)
	}
	// Consumption is trust-domain-wide rather than endpoint-scoped. Endpoint
	// scoping would let the same signed marker be replayed once against every
	// registered endpoint, violating the whole-request at-most-once contract.
	markerKey := request.Metadata.ForwardingProof
	a.mu.Lock()
	if _, replay := a.consumedMarkers[markerKey]; replay {
		a.mu.Unlock()
		return nil, core.NewError(core.ErrorCodeOwnerMoved, "routing.forwardOnce", "forwarding marker has already been consumed", false)
	}
	if len(a.consumedMarkers) >= a.maxConsumedMarkers {
		a.mu.Unlock()
		return nil, core.NewError(core.ErrorCodeResourceExhausted, "routing.forwardOnce", "forwarding replay cache capacity is exhausted; failing closed", true)
	}
	// Consumption is deliberately before application authentication and handler
	// execution: forwarding is at-most-once, not at-most-once-success.
	a.consumedMarkers[markerKey] = struct{}{}
	a.mu.Unlock()
	if a.authenticate == nil {
		return nil, core.NewError(core.ErrorCodeTenantUnauthorized, "routing.forwardOnce", "internal forwarding authentication hook is required", false)
	}
	if err := a.authenticate(ctx, &request); err != nil {
		return nil, err
	}
	// Deadline/cancellation propagation belongs to the caller context. Body is
	// passed through as a stream; no retry wrapper exists here by design.
	if request.Body == nil {
		request.Body = io.Reader(nil)
	}
	return handler(ctx, &request)
}

var _ core.ForwardingAdapter = (*InProcessForwardingAdapter)(nil)

// IsOwnerErrorCode reports whether err is one of the owner/fencing errors that
// route caches must consume as invalidation evidence.
func IsOwnerErrorCode(err error) bool {
	for _, code := range []core.ErrorCode{core.ErrorCodeOwnerMoved, core.ErrorCodeStaleEpoch, core.ErrorCodeOwnerFenced, core.ErrorCodeOwnerNotFound} {
		if core.IsCode(err, code) {
			return true
		}
	}
	var typed *core.Error
	return errors.As(err, &typed) && typed != nil && typed.OwnerEpoch != nil
}
