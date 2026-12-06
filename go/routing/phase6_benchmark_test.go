package routing

import (
	"context"
	"io"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

type phase6RouteResolver struct {
	tenant    *core.ResolvedTenant
	placement *core.ResolvedPlacement
}

func (r phase6RouteResolver) ResolveTenant(context.Context, core.TenantId) (*core.ResolvedTenant, error) {
	return r.tenant, nil
}

func (r phase6RouteResolver) ResolvePlacement(context.Context, core.DatabaseId) (*core.ResolvedPlacement, error) {
	return r.placement, nil
}

func (r phase6RouteResolver) Invalidate(context.Context, core.DatabaseId, core.PlacementInvalidation) error {
	return nil
}

func phase6RouteResolverFixture(b *testing.B) phase6RouteResolver {
	b.Helper()
	databaseID, err := core.NewSQLiteDatabaseId()
	if err != nil {
		b.Fatal(err)
	}
	tenantKey := forwardingTestTenant().TenantKey
	tenantID := forwardingTestTenant().TenantId
	return phase6RouteResolver{
		tenant: &core.ResolvedTenant{
			Tenant:     core.TenantRecord{TenantId: &tenantID, TenantKey: tenantKey, Isolation: core.IsolationSQLiteDatabase, State: core.TenantActive, DatabaseId: &databaseID, RecordVersion: 1},
			DatabaseId: &databaseID,
		},
		placement: &core.ResolvedPlacement{
			Placement: core.PlacementRecord{DatabaseId: databaseID, OwnerInstanceId: "i-local", OwnerEpoch: 1, State: core.PlacementActive, DataReadiness: core.DataReadinessLocalReady, RecordVersion: 1},
			Decision:  core.OwnerDecisionLocalOwner,
		},
	}
}

func benchmarkForwardingEndpoint(b *testing.B) (InProcessHandler, *atomic.Uint64) {
	calls := &atomic.Uint64{}
	return func(ctx context.Context, req *core.ForwardingRequest) (*core.ForwardingResponse, error) {
		calls.Add(1)
		if req != nil && req.Body != nil {
			_, _ = io.Copy(io.Discard, req.Body)
		}
		return &core.ForwardingResponse{StatusCode: 200}, nil
	}, calls
}

// BenchmarkForwardingOverhead compares direct in-process endpoint invocation
// with the authenticated at-most-once forwarding boundary. The forwarding path
// includes tenant-bound HMAC validation, global replay consumption, internal
// authentication, cancellation propagation, and streamed-body handoff.
func BenchmarkForwardingOverhead(b *testing.B) {
	handler, _ := benchmarkForwardingEndpoint(b)
	secret := []byte("phase6-forwarding-secret-32-bytes")
	b.Run("direct-handler", func(b *testing.B) {
		ctx := context.Background()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := handler(ctx, &core.ForwardingRequest{TargetEndpoint: "local"}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("authenticated-forward-once", func(b *testing.B) {
		adapter := NewInProcessForwardingAdapter(InProcessForwardingAdapterOptions{
			ForwardingSecret:   secret,
			MaxConsumedMarkers: 1 << 20,
			Authenticate:       func(context.Context, *core.ForwardingRequest) error { return nil },
		})
		if err := adapter.RegisterEndpoint("local", handler); err != nil {
			b.Fatal(err)
		}
		proofRouter := &Router{secret: secret}
		tenant := forwardingTestTenant()
		var sequence atomic.Uint64
		ctx := context.Background()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			requestID := "bench-forward-" + strconv.FormatUint(sequence.Add(1), 10)
			meta := proofRouter.MarkForwardedForRequest(tenant, "local", core.RequestMeta{RequestId: requestID, Method: "query", Channel: "bench"})
			_, err := adapter.ForwardOnce(ctx, core.ForwardingRequest{TargetEndpoint: "local", TenantContext: tenant, Metadata: meta, MarkedForwarded: true})
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkRouteDecision measures placement resolution and fail-closed routing
// decision construction for a locally owned active tenant.
func BenchmarkRouteDecision(b *testing.B) {
	resolver := phase6RouteResolverFixture(b)
	router, err := NewRouter(RouterConfig{Resolver: resolver, LocalInstance: "i-local", ForwardingSecret: []byte("phase6-forwarding-secret-32-bytes")})
	if err != nil {
		b.Fatal(err)
	}
	tenant := forwardingTestTenant()
	meta := core.RequestMeta{RequestId: "bench-route", Method: "query", Channel: "bench"}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		route, err := router.Route(ctx, tenant, meta)
		if err != nil {
			b.Fatal(err)
		}
		if route.Decision != DecisionLocal {
			b.Fatalf("decision=%s err=%v", route.Decision, route.Err)
		}
	}
}
