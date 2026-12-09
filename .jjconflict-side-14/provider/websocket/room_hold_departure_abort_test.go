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

func TestUnit_RoomHold_EvictionWaitsForDepartureHook(t *testing.T) {
	const name = "room"
	const idleTimeout = time.Hour
	for _, tc := range []struct {
		name    string
		timeout time.Duration
	}{
		{name: "failed-upgrade"},
		{name: "idle-sweep", timeout: idleTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewServerWithPersistence(NewMemoryPersistence())
			s.RoomIdleTimeout = tc.timeout
			s.idleSweepInterval = idleTimeout
			cleanupRoomResidencyServer(t, s)

			inHook, releaseHook := make(chan struct{}), make(chan struct{})
			letHookReturn := sync.OnceFunc(func() { close(releaseHook) })
			s.OnLastPeer = func(context.Context, string) {
				close(inHook)
				<-releaseHook
			}
			var unloads atomic.Int32
			s.OnUnloadDocument = func(_ context.Context, room string) {
				if room == name {
					unloads.Add(1)
				}
			}

			peerDone, failedUpgradeDone := make(chan struct{}), make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.RawQuery == "failed-upgrade" {
					defer close(failedUpgradeDone)
				} else {
					defer close(peerDone)
				}
				s.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			t.Cleanup(letHookReturn)

			peer := dialWS(t, server, name)
			drainWS(t, peer, crdt.New())
			original := residentRoom(s, name)
			require.NotNil(t, original)
			hold := pauseRoomResidencyHold(t, captureRoomResidencyHandle(s, name), context.Background(), nil)
			require.NoError(t, peer.Close())
			awaitRoomResidencySignal(t, inHook, "the last-peer hook to start")
			hold.resume()
			require.NoError(t, hold.result(t))
			require.Same(t, original, residentRoom(s, name), "the eviction attempt must target the departed peer's room")

			future := time.Now().Add(2 * idleTimeout)
			if tc.timeout == 0 {
				client := server.Client()
				client.Timeout = roomResidencyTimeout
				resp, err := client.Get(server.URL + "/" + name + "?failed-upgrade")
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				require.Equal(t, http.StatusBadRequest, resp.StatusCode)
				// The response alone does not join the provider's failed-join cleanup.
				awaitRoomResidencySignal(t, failedUpgradeDone, "the failed upgrade handler to return")
			} else {
				s.sweepIdleRooms(future)
			}
			require.Zero(t, unloads.Load(), "the room must not unload while the last-peer hook is parked")
			require.Same(t, original, residentRoom(s, name), "the exact room must stay resident while the last-peer hook is parked")

			letHookReturn()
			awaitRoomResidencySignal(t, peerDone, "the departed peer's handler to return")
			if tc.timeout == 0 {
				ctx, cancel := context.WithTimeout(context.Background(), roomResidencyTimeout)
				defer cancel()
				// The peer handler registers its deferred eviction before it returns.
				s.eagerEvictions.wait(ctx)
				require.NoError(t, ctx.Err(), "the eager eviction must finish after the hook returns")
			} else {
				require.Same(t, original, residentRoom(s, name), "the room must remain resident until the next sweep")
				s.sweepIdleRooms(future)
			}
			require.EqualValues(t, 1, unloads.Load(), "the room must unload exactly once after the hook returns")
			require.Nil(t, residentRoom(s, name), "unload must remove the original room")
		})
	}
}
