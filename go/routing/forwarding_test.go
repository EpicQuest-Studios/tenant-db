package routing

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/EpicQuest-Studios/tenant-db/go/core"
)

func TestInProcessForwardingAdapterStreamsOnce(t *testing.T) {
	adapter := NewInProcessForwardingAdapter()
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
	response, err := adapter.ForwardOnce(t.Context(), core.ForwardingRequest{TargetEndpoint: "local", Body: strings.NewReader("streamed")})
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != 200 || calls != 1 {
		t.Fatalf("response=%+v calls=%d", response, calls)
	}
	if _, err := adapter.ForwardOnce(t.Context(), core.ForwardingRequest{TargetEndpoint: "missing"}); !core.IsCode(err, core.ErrorCodeOwnerNotFound) {
		t.Fatalf("missing endpoint err=%v", err)
	}
}
