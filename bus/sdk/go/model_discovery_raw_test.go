// SPDX-License-Identifier: MIT

package sessionkit

import (
	"context"
	"errors"
	"net"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/antst/sessionbus/bus/sdk/go/internal/rpc"
	"github.com/antst/sessionbus/bus/sdk/go/protocol"
)

func TestRawOwnerNegotiatesModelDiscoveryPerConnection(t *testing.T) {
	left, right := net.Pipe()
	wire := NewConnection(left, nil)
	var server *rpc.Conn
	var available, deny atomic.Bool
	var requests atomic.Int32
	want := protocol.LaneModelsResult{
		Product: "fixture", Host: "local",
		ModelCatalog: protocol.ModelCatalog{State: "available", Models: []string{"p/m"}},
	}
	server = rpc.New(right, false, func(_ context.Context, r *rpc.Request) {
		go func() {
			switch r.Method {
			case "session.hello":
				if got := r.Params.(*protocol.PeerHello).Info[protocol.ModelDiscoveryInfoKey]; got != float64(1) {
					t.Errorf("missing raw model discovery opt-in: %v", got)
				}
				if deny.Load() {
					_ = server.Error(r, protocol.InvalidHello, nil)
					return
				}
				var hello protocol.HelloResult
				if available.Load() {
					hello.Capabilities = []string{protocol.ModelDiscoveryCapability}
				}
				_ = server.Result(r, hello)
			case protocol.ModelDiscoveryMethod:
				requests.Add(1)
				_ = server.Result(r, want)
			case "session.list":
				_ = server.Result(r, protocol.SessionListResult{Sessions: []protocol.SessionSummary{}})
			}
		}()
	})
	t.Cleanup(func() {
		_ = wire.Close()
		_ = server.Close()
	})
	transfers, _ := NewConnectionTransfers(nil)
	t.Cleanup(func() { transfers.CloseConnectionGeneration(nil) })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	identity := PeerIdentity{Product: "fixture", SessionID: "raw", Groups: []string{}}
	hello := func(seen func() error) error {
		return transfers.HelloObserved(ctx, wire.Context(), wire, identity, seen)
	}
	query := func() (protocol.LaneModelsResult, error) {
		var got protocol.LaneModelsResult
		err := wire.Call(ctx, protocol.ModelDiscoveryMethod, protocol.LaneModelsRequest{Product: "fixture"}, &got)
		return got, err
	}
	requireUnavailable := func(writes int32) {
		t.Helper()
		if _, err := query(); !errors.Is(err, ErrModelDiscoveryUnsupported) {
			t.Fatalf("unsupported catalog: %v", err)
		}
		var listed protocol.SessionListResult
		if err := wire.Call(ctx, "session.list", protocol.SessionListRequest{}, &listed); err != nil {
			t.Fatalf("model refusal closed the connection: %v", err)
		}
		if got := requests.Load(); got != writes {
			t.Fatalf("model refusal wrote an extra request: got %d, want %d", got, writes)
		}
	}
	deny.Store(true)
	var refusal *protocol.RPCError
	if err := hello(nil); !errors.As(err, &refusal) || refusal.Code != protocol.InvalidHello {
		t.Fatalf("hello denial: %v", err)
	}
	requireUnavailable(0)
	deny.Store(false)
	if err := hello(nil); err != nil {
		t.Fatal(err)
	}
	requireUnavailable(0)
	available.Store(true)
	if err := hello(nil); err != nil {
		t.Fatal(err)
	}
	if got, err := query(); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("supported catalog: %#v, %v", got, err)
	}
	available.Store(false)
	if err := hello(nil); err != nil {
		t.Fatal(err)
	}
	requireUnavailable(1)
	available.Store(true)
	rejected := errors.New("owner refused publication")
	if err := hello(func() error { return rejected }); !errors.Is(err, rejected) {
		t.Fatalf("rejected observer: %v", err)
	}
	if _, err := query(); !errors.Is(err, rpc.ErrClosed) {
		t.Fatalf("rejected observer left the connection usable: %v", err)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("rejected observer wrote an extra model request: %d", got)
	}
}
