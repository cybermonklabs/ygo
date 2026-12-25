package websocket

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
)

func TestUnit_RoomHold_EagerUnloadWaitsForNewestDeparture(t *testing.T) {
	const name = "room"
	s := NewServer()
	flushes := make(chan chan bool)
	s.OnLoadDocument = func(_ context.Context, name string, _ *crdt.Doc) error {
		// Install the manual flush receiver before the room is published as ready.
		residentRoom(s, name).flushReq = flushes
		return nil
	}

	stopFlushing, flusherDone := make(chan struct{}), make(chan struct{})
	serveRemainingFlushes := sync.OnceFunc(func() {
		go func() {
			defer close(flusherDone)
			for {
				select {
				case ack := <-flushes:
					ack <- true
				case <-stopFlushing:
					return
				}
			}
		}()
	})
	defer serveRemainingFlushes()
	t.Cleanup(func() {
		close(stopFlushing)
		awaitRoomResidencySignal(t, flusherDone, "the manual flush receiver to stop")
	})
	cleanupRoomResidencyServer(t, s)

	bInHook, releaseBHook := make(chan struct{}), make(chan struct{})
	letBReturn := sync.OnceFunc(func() { close(releaseBHook) })
	var hookCalls atomic.Int32
	s.OnLastPeer = func(context.Context, string) {
		// A cannot reach its hook until the test acknowledges its flush.
		if hookCalls.Add(1) == 1 {
			close(bInHook)
			<-releaseBHook
		}
	}
	unloaded := make(chan struct{})
	s.OnUnloadDocument = func(_ context.Context, room string) {
		if room == name {
			close(unloaded)
		}
	}

	aDeparted := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery == "peer=a" {
			defer close(aDeparted)
		}
		s.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	t.Cleanup(letBReturn)

	a := dialWS(t, server, name+"?peer=a")
	drainWS(t, a, crdt.New())
	old := residentRoom(s, name)
	require.NotNil(t, old)
	hold := pauseRoomResidencyHold(t, captureRoomResidencyHandle(s, name), context.Background(), nil)
	require.NoError(t, a.Close())
	ackA := receiveRoomHoldDepartureFlush(t, flushes, "peer A")

	b := dialWS(t, server, name)
	drainWS(t, b, crdt.New())
	require.Same(t, old, residentRoom(s, name), "B must join the held room after A leaves")
	require.NoError(t, b.Close())
	ackB := receiveRoomHoldDepartureFlush(t, flushes, "peer B")
	ackB()
	awaitRoomResidencySignal(t, bInHook, "B's last-peer hook to start")

	ackA()
	awaitRoomResidencySignal(t, aDeparted, "A's older departure to finish while B is still in its hook")
	require.EqualValues(t, 2, hookCalls.Load(), "both departures must have entered their last-peer hooks")
	serveRemainingFlushes()

	hold.resume()
	require.NoError(t, hold.result(t))
	// WithHold registers any eviction it schedules before returning. Join that
	// work so a worker that has not been scheduled yet cannot hide early unload.
	ctx, cancel := context.WithTimeout(context.Background(), roomResidencyTimeout)
	defer cancel()
	s.eagerEvictions.wait(ctx)
	require.NoError(t, ctx.Err(), "an eviction scheduled by hold release did not finish")
	select {
	case <-unloaded:
		t.Fatal("A's older departure unloaded the room before B's last-peer hook returned")
	default:
	}
	require.Same(t, old, residentRoom(s, name), "the exact room must remain resident until B's hook returns")

	letBReturn()
	awaitRoomResidencySignal(t, unloaded, "eager unload after B's last-peer hook returns")
	require.Nil(t, residentRoom(s, name), "unload must remove the old room")
}

func receiveRoomHoldDepartureFlush(t *testing.T, flushes <-chan chan bool, peer string) func() {
	t.Helper()
	select {
	case ack := <-flushes:
		reply := sync.OnceFunc(func() { ack <- true })
		t.Cleanup(reply)
		return reply
	case <-time.After(roomResidencyTimeout):
		t.Fatalf("timed out waiting for %s's last-peer flush", peer)
		return nil
	}
}
