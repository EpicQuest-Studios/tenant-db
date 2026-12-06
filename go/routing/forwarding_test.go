package routing

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestInProcessForwardingAdapterStreamsOnce(t *testing.T) {
	adapter := NewInProcessForwardingAdapter(InProcessForwardingAdapterOptions{Authenticate: func(context.Context, *core.ForwardingRequest) error { return nil }})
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
	response, err := adapter.ForwardOnce(t.Context(), core.ForwardingRequest{TargetEndpoint: "local", Metadata: core.RequestMeta{Forwarded: true}, MarkedForwarded: true, Body: strings.NewReader("streamed")})
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != 200 || calls != 1 {
		t.Fatalf("response=%+v calls=%d", response, calls)
	}
	if _, err := adapter.ForwardOnce(t.Context(), core.ForwardingRequest{TargetEndpoint: "missing", Metadata: core.RequestMeta{Forwarded: true}, MarkedForwarded: true}); !core.IsCode(err, core.ErrorCodeOwnerNotFound) {
		t.Fatalf("missing endpoint err=%v", err)
	}
}

func TestInProcessForwardingAdapterRejectsUnmarkedOrUnauthenticated(t *testing.T) {
	authCalls := 0
	adapter := NewInProcessForwardingAdapter(InProcessForwardingAdapterOptions{Authenticate: func(context.Context, *core.ForwardingRequest) error {
		authCalls++
		return core.NewError(core.ErrorCodeTenantUnauthorized, "test.auth", "unauthorized", false)
	}})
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
	if _, err := adapter.ForwardOnce(t.Context(), core.ForwardingRequest{TargetEndpoint: "local", MarkedForwarded: true}); !core.IsCode(err, core.ErrorCodeTenantUnauthorized) {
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
	if _, err := unsecured.ForwardOnce(t.Context(), core.ForwardingRequest{TargetEndpoint: "local", MarkedForwarded: true}); !core.IsCode(err, core.ErrorCodeTenantUnauthorized) {
		t.Fatalf("missing auth hook err=%v", err)
	}
}
