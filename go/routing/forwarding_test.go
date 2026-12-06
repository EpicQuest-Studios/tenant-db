package routing

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

var forwardingTestSecret = []byte("forwarding-test-secret-32-bytes")

func forwardingTestTenant() core.TenantContext {
	return core.TenantContext{TenantId: core.TenantId("tenant-forwarding"), TenantKey: core.TenantKey("018cc251-f400-7000-8000-0000000000ff")}
}

func validForwardingMeta(endpoint, requestID string) core.RequestMeta {
	proofRouter := &Router{secret: forwardingTestSecret}
	return proofRouter.MarkForwardedForRequest(forwardingTestTenant(), endpoint, core.RequestMeta{RequestId: requestID, Method: "query", Channel: "test"})
}

func validForwardingRequest(endpoint, requestID string) core.ForwardingRequest {
	return core.ForwardingRequest{TargetEndpoint: endpoint, TenantContext: forwardingTestTenant(), Metadata: validForwardingMeta(endpoint, requestID), MarkedForwarded: true}
}

func TestInProcessForwardingAdapterStreamsOnce(t *testing.T) {
	adapter := NewInProcessForwardingAdapter(InProcessForwardingAdapterOptions{
		ForwardingSecret: forwardingTestSecret,
		Authenticate:     func(context.Context, *core.ForwardingRequest) error { return nil },
	})
	calls := 0
	if err := adapter.RegisterEndpoint("local", func(ctx context.Context, req *core.ForwardingRequest) (*core.ForwardingResponse, error) {
		calls++
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		if string(body) != "streamed" {
			t.Errorf("body=%q", body)
		}
		return &core.ForwardingResponse{StatusCode: 200, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	}); err != nil {
		t.Fatal(err)
	}
	request := validForwardingRequest("local", "request-streams-once")
	request.Body = strings.NewReader("streamed")
	response, err := adapter.ForwardOnce(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != 200 || calls != 1 {
		t.Fatalf("response=%+v calls=%d", response, calls)
	}
	missing := validForwardingRequest("missing", "request-missing-endpoint")
	if _, err := adapter.ForwardOnce(t.Context(), missing); !core.IsCode(err, core.ErrorCodeOwnerNotFound) {
		t.Fatalf("missing endpoint err=%v", err)
	}
}

func TestInProcessForwardingAdapterRejectsLegacyUnboundRouterMarker(t *testing.T) {
	adapter := NewInProcessForwardingAdapter(InProcessForwardingAdapterOptions{
		ForwardingSecret: forwardingTestSecret,
		Authenticate:     func(context.Context, *core.ForwardingRequest) error { return nil },
	})
	calls := 0
	if err := adapter.RegisterEndpoint("local", func(context.Context, *core.ForwardingRequest) (*core.ForwardingResponse, error) {
		calls++
		return &core.ForwardingResponse{StatusCode: 200}, nil
	}); err != nil {
		t.Fatal(err)
	}
	proofRouter := &Router{secret: forwardingTestSecret}
	for _, tc := range []struct {
		name string
		meta core.RequestMeta
	}{
		{"tenant-unbound", proofRouter.MarkForwarded(core.RequestMeta{RequestId: "request-legacy-unbound", Method: "query", Channel: "test"})},
		{"tenant-bound-endpoint-unbound", proofRouter.MarkForwardedForTenant(forwardingTestTenant(), core.RequestMeta{RequestId: "request-legacy-tenant-bound", Method: "query", Channel: "test"})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := validForwardingRequest("local", "request-legacy")
			request.Metadata = tc.meta
			if _, err := adapter.ForwardOnce(t.Context(), request); !core.IsCode(err, core.ErrorCodeTenantUnauthorized) {
				t.Fatalf("legacy endpoint-unbound marker err=%v", err)
			}
		})
	}
	if calls != 0 {
		t.Fatalf("legacy endpoint-unbound marker reached handler calls=%d", calls)
	}
}

func TestInProcessForwardingAdapterRejectsFirstUseEndpointTransplantBeforeReplayConsumption(t *testing.T) {
	authCalls := 0
	adapter := NewInProcessForwardingAdapter(InProcessForwardingAdapterOptions{
		ForwardingSecret: forwardingTestSecret,
		Authenticate: func(context.Context, *core.ForwardingRequest) error {
			authCalls++
			return nil
		},
	})
	handlerCalls := map[string]int{}
	for _, endpoint := range []string{"endpoint-a", "endpoint-b"} {
		endpoint := endpoint
		if err := adapter.RegisterEndpoint(endpoint, func(context.Context, *core.ForwardingRequest) (*core.ForwardingResponse, error) {
			handlerCalls[endpoint]++
			return &core.ForwardingResponse{StatusCode: 200}, nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	proofRouter := &Router{secret: forwardingTestSecret}
	tenant := forwardingTestTenant()
	mintedForA := proofRouter.MarkForwardedForRequest(tenant, "endpoint-a", core.RequestMeta{RequestId: "request-first-use-transplant", Method: "query", Channel: "test"})
	if !proofRouter.ValidateForwardedForRequest(tenant, "endpoint-a", mintedForA) {
		t.Fatal("endpoint-bound proof did not verify at its minted endpoint")
	}
	if proofRouter.ValidateForwardedForRequest(tenant, "endpoint-b", mintedForA) {
		t.Fatal("endpoint-bound proof verified at a transplanted endpoint")
	}

	transplanted := core.ForwardingRequest{TargetEndpoint: "endpoint-b", TenantContext: tenant, Metadata: mintedForA, MarkedForwarded: true}
	if _, err := adapter.ForwardOnce(t.Context(), transplanted); !core.IsCode(err, core.ErrorCodeTenantUnauthorized) {
		t.Fatalf("first-use endpoint transplant err=%v", err)
	}
	if authCalls != 0 || handlerCalls["endpoint-a"] != 0 || handlerCalls["endpoint-b"] != 0 {
		t.Fatalf("transplanted proof reached auth/handler auth=%d handlers=%v", authCalls, handlerCalls)
	}

	// The failed transplant must not consume the marker. First presentation at
	// the cryptographically bound endpoint remains the single valid use.
	correct := core.ForwardingRequest{TargetEndpoint: "endpoint-a", TenantContext: tenant, Metadata: mintedForA, MarkedForwarded: true}
	if _, err := adapter.ForwardOnce(t.Context(), correct); err != nil {
		t.Fatalf("proof was consumed by failed endpoint transplant: %v", err)
	}
	if authCalls != 1 || handlerCalls["endpoint-a"] != 1 || handlerCalls["endpoint-b"] != 0 {
		t.Fatalf("bound endpoint did not execute exactly once auth=%d handlers=%v", authCalls, handlerCalls)
	}
	if _, err := adapter.ForwardOnce(t.Context(), correct); !core.IsCode(err, core.ErrorCodeOwnerMoved) {
		t.Fatalf("bound endpoint replay err=%v", err)
	}
	if _, err := adapter.ForwardOnce(t.Context(), transplanted); !core.IsCode(err, core.ErrorCodeTenantUnauthorized) {
		t.Fatalf("post-consumption transplant must still fail proof validation first, err=%v", err)
	}
}

func TestInProcessForwardingAdapterRejectsForgedProof(t *testing.T) {
	authCalls := 0
	adapter := NewInProcessForwardingAdapter(InProcessForwardingAdapterOptions{
		ForwardingSecret: forwardingTestSecret,
		Authenticate: func(context.Context, *core.ForwardingRequest) error {
			authCalls++
			return nil
		},
	})
	handlerCalls := 0
	if err := adapter.RegisterEndpoint("local", func(context.Context, *core.ForwardingRequest) (*core.ForwardingResponse, error) {
		handlerCalls++
		return &core.ForwardingResponse{StatusCode: 200}, nil
	}); err != nil {
		t.Fatal(err)
	}

	forged := validForwardingRequest("local", "request-forged")
	forged.Metadata.ForwardingProof = forged.Metadata.ForwardingProof + "forged"
	if _, err := adapter.ForwardOnce(t.Context(), forged); !core.IsCode(err, core.ErrorCodeTenantUnauthorized) {
		t.Fatalf("forged proof err=%v", err)
	}
	if authCalls != 0 || handlerCalls != 0 {
		t.Fatalf("forged proof reached auth/handler auth=%d handler=%d", authCalls, handlerCalls)
	}

	tampered := validForwardingRequest("local", "request-tampered")
	tampered.Metadata.Method = "mutated-method"
	if _, err := adapter.ForwardOnce(t.Context(), tampered); !core.IsCode(err, core.ErrorCodeTenantUnauthorized) {
		t.Fatalf("tampered signed metadata err=%v", err)
	}
	if authCalls != 0 || handlerCalls != 0 {
		t.Fatalf("tampered proof reached auth/handler auth=%d handler=%d", authCalls, handlerCalls)
	}
}

func TestInProcessForwardingAdapterRejectsReplay(t *testing.T) {
	authCalls := 0
	adapter := NewInProcessForwardingAdapter(InProcessForwardingAdapterOptions{
		ForwardingSecret: forwardingTestSecret,
		Authenticate: func(context.Context, *core.ForwardingRequest) error {
			authCalls++
			return nil
		},
	})
	handlerCalls := 0
	if err := adapter.RegisterEndpoint("local", func(context.Context, *core.ForwardingRequest) (*core.ForwardingResponse, error) {
		handlerCalls++
		return &core.ForwardingResponse{StatusCode: 200}, nil
	}); err != nil {
		t.Fatal(err)
	}
	request := validForwardingRequest("local", "request-replay")
	if _, err := adapter.ForwardOnce(t.Context(), request); err != nil {
		t.Fatal(err)
	}
	if _, err := adapter.ForwardOnce(t.Context(), request); !core.IsCode(err, core.ErrorCodeOwnerMoved) {
		t.Fatalf("replayed forwarding marker err=%v", err)
	}
	if authCalls != 1 || handlerCalls != 1 {
		t.Fatalf("replay reached auth/handler auth=%d handler=%d", authCalls, handlerCalls)
	}
}

func TestInProcessForwardingAdapterRejectsUnmarkedOrUnauthenticated(t *testing.T) {
	authCalls := 0
	adapter := NewInProcessForwardingAdapter(InProcessForwardingAdapterOptions{
		ForwardingSecret: forwardingTestSecret,
		Authenticate: func(context.Context, *core.ForwardingRequest) error {
			authCalls++
			return core.NewError(core.ErrorCodeTenantUnauthorized, "test.auth", "unauthorized", false)
		},
	})
	handlerCalls := 0
	if err := adapter.RegisterEndpoint("local", func(context.Context, *core.ForwardingRequest) (*core.ForwardingResponse, error) {
		handlerCalls++
		return &core.ForwardingResponse{StatusCode: 200}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := adapter.ForwardOnce(t.Context(), core.ForwardingRequest{TargetEndpoint: "local"}); !core.IsCode(err, core.ErrorCodeOwnerMoved) {
		t.Fatalf("unmarked err=%v", err)
	}
	if authCalls != 0 || handlerCalls != 0 {
		t.Fatalf("unmarked request reached auth/handler auth=%d handler=%d", authCalls, handlerCalls)
	}
	authenticatedAttempt := validForwardingRequest("local", "request-app-auth")
	if _, err := adapter.ForwardOnce(t.Context(), authenticatedAttempt); !core.IsCode(err, core.ErrorCodeTenantUnauthorized) {
		t.Fatalf("unauthorized err=%v", err)
	}
	if authCalls != 1 || handlerCalls != 0 {
		t.Fatalf("unauthenticated request reached handler auth=%d handler=%d", authCalls, handlerCalls)
	}
	unsecured := NewInProcessForwardingAdapter()
	if err := unsecured.RegisterEndpoint("local", func(context.Context, *core.ForwardingRequest) (*core.ForwardingResponse, error) {
		return &core.ForwardingResponse{StatusCode: 200}, nil
	}); err != nil {
		t.Fatal(err)
	}
	unsecuredRequest := validForwardingRequest("local", "request-unsecured")
	if _, err := unsecured.ForwardOnce(t.Context(), unsecuredRequest); !core.IsCode(err, core.ErrorCodeTenantUnauthorized) {
		t.Fatalf("missing proof validator err=%v", err)
	}
}
