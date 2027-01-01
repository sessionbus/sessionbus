// SPDX-License-Identifier: GPL-3.0-only

package daemon

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/antst/sessionbus/bus/internal/federation"
	"github.com/antst/sessionbus/bus/sdk/go/protocol"
	"github.com/antst/sessionbus/bus/sdk/go/testsocket"
)

type modelFixture struct{ fixtureProduct }

func (p *modelFixture) Models(ctx context.Context) ([]string, error) {
	switch {
	case strings.HasSuffix(p.product, "-held"):
		ready := os.Getenv("MODEL_QUERY_READY")
		pending := ready + ".pending"
		defer os.Remove(pending)
		if err := os.WriteFile(pending, []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
			return nil, err
		}
		if err := os.Rename(pending, ready); err != nil {
			return nil, err
		}
		<-ctx.Done()
		return nil, ctx.Err()
	case strings.HasSuffix(p.product, "-empty"):
		return []string{}, nil
	case strings.HasSuffix(p.product, "-failed"):
		return []string{"p/partial"}, errors.New("private model provider diagnostic")
	case strings.HasSuffix(p.product, "-malformed"):
		return []string{"p/model", "p/model"}, nil
	case strings.HasSuffix(p.product, "-over-limit"):
		return largeModelCatalog(), nil
	default:
		return []string{"p/model", "another/beta:latest"}, nil
	}
}

func largeModelCatalog() []string {
	selectors := make([]string, 1024)
	for i := range selectors {
		selectors[i] = fmt.Sprintf("%04d-%s", i, strings.Repeat("&", 187))
	}
	return selectors
}

func TestLaneModelsReplyFitsFrame(t *testing.T) {
	selectors := largeModelCatalog()
	catalog := protocol.ModelCatalog{State: "available", Models: selectors}
	if err := protocol.ValidateModelCatalog(catalog); err != nil {
		t.Fatal(err)
	}
	result := laneModelsResult("fixture", "example", &catalog)
	if result.State != "unavailable" || result.Models == nil || len(result.Models) != 0 ||
		result.Product != "fixture" || result.Host != "example" {
		t.Fatalf("oversized catalog result state %s with %d models", result.State, len(result.Models))
	}
	if _, err := protocol.ResultBytes(protocol.MaxRequestID, protocol.ModelDiscoveryMethod, result); err != nil {
		t.Fatal(err)
	}
	if _, err := federation.ResponseBytes(protocol.MaxRequestID, rpcReply(protocol.ModelDiscoveryMethod, answer{value: result})); err != nil {
		t.Fatal(err)
	}
	catalog.Models = selectors[:800]
	result = laneModelsResult("fixture", "example", &catalog)
	if result.State != "available" || !slices.Equal(result.Models, catalog.Models) {
		t.Fatalf("in-bound catalog result state %s with %d models", result.State, len(result.Models))
	}
}

func TestModelDiscoveryIsRowlessAndLeavesCallerUsable(t *testing.T) {
	dir := testsocket.Directory(t)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	openLog := filepath.Join(dir, "stored-open")
	t.Setenv("OPEN_LOG", openLog)
	for _, product := range []string{"model-worker", "model-worker-empty", "model-worker-failed", "model-worker-malformed", "model-worker-over-limit", "fixture-worker", "exit-worker"} {
		installFixture(t, dir, product)
	}
	d, err := Start(Config{SocketPath: filepath.Join(dir, "bus.sock"), TablePath: filepath.Join(dir, "sessions.json")})
	must(t, err)
	t.Cleanup(func() { d.Close() })
	caller := connectPeer(t, d.config.SocketPath, "catalog-client", "catalog-client", "models")
	for _, tc := range []struct {
		product string
		state   string
		models  []string
	}{
		{"model-worker", "available", []string{"p/model", "another/beta:latest"}},
		{"model-worker-empty", "available", nil},
		{"model-worker-failed", "unavailable", nil},
		{"model-worker-malformed", "unavailable", nil},
		{"model-worker-over-limit", "unavailable", nil},
		{"fixture-worker", "unsupported", nil},
	} {
		var got protocol.LaneModelsResult
		must(t, caller.call(protocol.ModelDiscoveryMethod, protocol.LaneDescribeRequest{Product: tc.product}, &got))
		if got.Product != tc.product || got.Host != "local" || got.State != tc.state ||
			got.Models == nil || !slices.Equal(got.Models, tc.models) {
			t.Fatalf("catalog for %s: %#v", tc.product, got)
		}
	}
	var got protocol.LaneModelsResult
	err = caller.call(protocol.ModelDiscoveryMethod, protocol.LaneDescribeRequest{Product: "exit-worker"}, &got)
	if rpcCode(err) != protocol.SpawnFailed || strings.Contains(err.Error(), "fixture failed before hello") {
		t.Fatalf("worker startup failure: %v", err)
	}
	err = caller.call(protocol.ModelDiscoveryMethod, protocol.LaneDescribeRequest{Product: "absent-worker"}, &got)
	if rpcCode(err) != protocol.UnknownProduct {
		t.Fatalf("unknown product: %v", err)
	}
	var listed protocol.SessionListResult
	must(t, caller.call("session.list", protocol.SessionListRequest{}, &listed))
	if len(listed.Sessions) != 1 || listed.Sessions[0].SessionID != caller.identity.SessionID+"@local" {
		t.Fatalf("catalog published a row or lost the caller: %#v", listed.Sessions)
	}
	if _, err := os.Stat(openLog); !os.IsNotExist(err) {
		t.Fatalf("catalog opened a lane, stat error %v", err)
	}
	var opened protocol.LaneSpawnResult
	must(t, caller.call("lane.spawn", protocol.LaneSpawnRequest{Product: "model-worker", Name: "later", Open: &protocol.OpenOptions{}}, &opened))
	if opened.SessionID == "" {
		t.Fatal("missing lane after catalog")
	}
}

func TestModelDiscoveryTimeoutAndShutdownReapRowlessWorker(t *testing.T) {
	for _, path := range []string{"timeout", "caller-disconnect", "shutdown"} {
		t.Run(path, func(t *testing.T) {
			dir := testsocket.Directory(t)
			ready := filepath.Join(dir, "worker-pid")
			t.Setenv("MODEL_QUERY_READY", ready)
			t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
			installFixture(t, dir, "model-worker-held")
			installFixture(t, dir, "model-worker")
			d, err := Start(Config{SocketPath: filepath.Join(dir, "bus.sock"), TablePath: filepath.Join(dir, "sessions.json")})
			must(t, err)
			t.Cleanup(func() { _ = d.Close() })
			caller := connectPeer(t, d.config.SocketPath, "catalog-client", "catalog-client", "models")
			done := make(chan error, 1)
			go func() {
				var result protocol.LaneModelsResult
				done <- caller.call(protocol.ModelDiscoveryMethod, protocol.LaneDescribeRequest{Product: "model-worker-held"}, &result)
			}()
			waitFile(t, ready)
			raw, err := os.ReadFile(ready)
			must(t, err)
			pid, err := strconv.Atoi(string(raw))
			must(t, err)
			if path == "shutdown" {
				must(t, d.Close())
			} else {
				if path == "caller-disconnect" {
					caller.peer.Shutdown()
					<-caller.peer.Closed()
				}
				d.directory.mu.Lock()
				for _, launch := range d.directory.tokens {
					if launch.purpose == queryModels {
						launch.timer.Reset(0)
					}
				}
				d.directory.mu.Unlock()
			}
			select {
			case err := <-done:
				if path == "timeout" && rpcCode(err) != protocol.Timeout || path != "timeout" && err == nil {
					t.Fatalf("%s query result: %v", path, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("model query caller did not settle")
			}
			deadline := time.Now().Add(5 * time.Second)
			for {
				d.directory.mu.Lock()
				count := len(d.directory.tokens)
				d.directory.mu.Unlock()
				if count == 0 && errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("worker or launch token remained after %s", path)
				}
				time.Sleep(10 * time.Millisecond)
			}
			if path != "shutdown" {
				next := connectPeer(t, d.config.SocketPath, "next-catalog-client", "next-catalog-client", "models")
				var result protocol.LaneModelsResult
				must(t, next.call(protocol.ModelDiscoveryMethod, protocol.LaneDescribeRequest{Product: "model-worker"}, &result))
				if result.State != "available" {
					t.Fatalf("later query: %#v", result)
				}
			}
		})
	}
}

func TestModelQueryTokenCannotBeReused(t *testing.T) {
	d := &Daemon{}
	d.directory = newDirectory(d, nil)
	start := newLaunch("model-worker", queryModels, false)
	defer start.timer.Stop()
	if code := d.directory.reserveDescribe(start); code != 0 {
		t.Fatal(code)
	}
	defer d.group.Done()
	if _, ok := d.directory.claimWorker(newSession(d), start.token, "different-worker"); ok {
		t.Fatal("query token accepted for a different product")
	}
	if got, ok := d.directory.claimWorker(newSession(d), start.token, start.product); !ok || got != start {
		t.Fatal("valid query token rejected")
	}
	if _, ok := d.directory.claimWorker(newSession(d), start.token, start.product); ok {
		t.Fatal("query token accepted twice")
	}
}

func TestFederatedModelDiscoveryReturnsDestinationCatalog(t *testing.T) {
	dir := testsocket.Directory(t)
	installFixture(t, dir, "model-worker")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	secrets := reconnectSecrets()
	_, address := reconnectHub(t, "127.0.0.1:0", secrets)
	_, origin := reconnectDaemon(t, "alpha", address, secrets["alpha"])
	_, dest := reconnectDaemon(t, "beta", address, secrets["beta"])
	caller := connectPeer(t, origin, "catalog-origin", "catalog-origin", "models")
	connectPeer(t, dest, "catalog-dest", "catalog-dest", "models")
	awaitRemotePeer(t, caller, "beta", "catalog-dest@beta")
	var result protocol.LaneModelsResult
	must(t, caller.call(protocol.ModelDiscoveryMethod, protocol.LaneDescribeRequest{Product: "model-worker", Host: "beta"}, &result))
	if result.Host != "beta" || result.Product != "model-worker" || result.State != "available" ||
		!slices.Equal(result.Models, []string{"p/model", "another/beta:latest"}) {
		t.Fatalf("remote catalog: %#v", result)
	}
}
