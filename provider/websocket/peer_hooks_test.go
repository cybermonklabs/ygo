package websocket

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
)

type peerHookRequestKey struct{}

func withPeerHookRequestContext(srv *Server) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := context.WithValue(r.Context(), peerHookRequestKey{}, r.URL.Query().Get("peer"))
		srv.ServeHTTP(w, r.WithContext(ctx))
	}
}

func peerHookRequestID(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(peerHookRequestKey{}).(string)
	return id
}

// Take the same locks as the peer add/remove path. TryLock reports a lock
// held by the caller without hanging its connection or the test cleanup.
func peerHookMembership(t *testing.T, srv *Server, ctx context.Context, name string) (count int, present bool) {
	t.Helper()
	if !srv.rmu.TryLock() { // An exclusive lock also detects a held read lock.
		t.Error("peer hook ran with the server room map locked")
		return -1, false
	}
	rm := srv.rooms[name]
	srv.rmu.Unlock()
	if rm == nil {
		t.Errorf("peer hook ran with room %q absent from the server", name)
		return -1, false
	}
	if !rm.mu.TryLock() {
		t.Error("peer hook ran with the room locked")
		return -1, false
	}
	defer rm.mu.Unlock()
	for p := range rm.peers {
		if p.ctx == ctx {
			return len(rm.peers), true
		}
	}
	return len(rm.peers), false
}

func waitPeerHookValue[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

func shutdownPeerHookServer(t *testing.T, srv *Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, srv.Shutdown(ctx))
}

func requirePeerHookSocketClosed(t *testing.T, conn *gws.Conn) {
	t.Helper()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, _, err := conn.ReadMessage()
	var closed *gws.CloseError
	require.ErrorAs(t, err, &closed, "expected the server to close the socket")
}

func TestOnPeerJoinRunsOnceThePeerIsInTheRoom(t *testing.T) {
	t.Run("registered peers survive hook panic", func(t *testing.T) {
		srv := NewServer()
		var calls atomic.Int32
		srv.OnPeerJoin = func(ctx context.Context, name string) {
			call := calls.Add(1)
			assert.Equal(t, "room", name)
			wantID := "first"
			if call == 2 {
				wantID = "second"
			}
			assert.Equal(t, wantID, peerHookRequestID(ctx))
			count, present := peerHookMembership(t, srv, ctx, name)
			assert.True(t, present, "joining peer is not registered")
			assert.Equal(t, int(call), count)
			panic("join hook panic")
		}
		ts := httptest.NewServer(withPeerHookRequestContext(srv))
		t.Cleanup(ts.Close)

		for i, id := range []string{"first", "second"} {
			conn := dialRoomInternal(t, ts, "room?peer="+id)
			// Receiving the server's sync reply proves this connection survived
			// the panic, not just that the HTTP upgrade completed.
			drainHandshakeFrames(t, conn)
			require.EqualValues(t, i+1, calls.Load())
		}
		shutdownPeerHookServer(t, srv)
		require.EqualValues(t, 2, calls.Load())
	})

	t.Run("rejected requests", func(t *testing.T) {
		testPeerHookRejections(t, func(srv *Server, hook func(context.Context, string)) {
			srv.OnPeerJoin = hook
		})
	})
}

func TestOnPeerLeaveRunsOnceThePeerIsRemoved(t *testing.T) {
	t.Run("disconnect before last-peer flush", func(t *testing.T) {
		store := newBlockingAdapter()
		releaseStore := sync.OnceFunc(func() { close(store.release) })
		defer releaseStore()
		srv := NewServerWithPersistence(store)
		// Keep the edit pending until the last peer disconnects.
		srv.PersistCoalesceWindow = time.Hour
		srv.PersistCoalesceMaxWait = time.Hour
		left := make(chan string, 2)
		last := make(chan string, 1)
		var calls atomic.Int32
		srv.OnPeerLeave = func(ctx context.Context, name string) {
			calls.Add(1)
			assert.Equal(t, "room", name)
			id := peerHookRequestID(ctx)
			count, present := peerHookMembership(t, srv, ctx, name)
			assert.False(t, present, "departing peer is still registered")
			wantCount := 0
			if id == "first" {
				wantCount = 1
			}
			assert.Equal(t, wantCount, count)
			select {
			case <-store.blocked:
				t.Error("OnPeerLeave ran after StoreUpdate started")
			default:
			}
			select {
			case left <- id:
			default:
				t.Error("unexpected extra OnPeerLeave call")
			}
			panic("leave hook panic")
		}
		srv.OnLastPeer = func(_ context.Context, name string) {
			select {
			case last <- name:
			default:
				t.Error("unexpected extra OnLastPeer call")
			}
		}
		ts := httptest.NewServer(withPeerHookRequestContext(srv))
		t.Cleanup(ts.Close)

		first := dialRoomInternal(t, ts, "room?peer=first")
		drainHandshakeFrames(t, first)
		second := dialRoomInternal(t, ts, "room?peer=second")
		drainHandshakeFrames(t, second)

		require.NoError(t, first.Close())
		require.Equal(t, "first", waitPeerHookValue(t, left, "the first peer to leave"))

		require.NoError(t, srv.Apply(context.Background(), "room", func(doc *crdt.Doc, transact func(func(*crdt.Transaction))) {
			text := doc.GetText("text")
			transact(func(txn *crdt.Transaction) { text.Insert(txn, 0, "pending", nil) })
		}))
		select {
		case <-store.blocked:
			t.Fatal("persistence started before the last peer disconnected")
		default:
		}
		require.NoError(t, second.Close())
		waitPeerHookValue(t, store.blocked, "StoreUpdate to start")
		select {
		case id := <-left:
			require.Equal(t, "second", id)
		default:
			t.Fatal("StoreUpdate started before OnPeerLeave")
		}

		releaseStore()
		require.Equal(t, "room", waitPeerHookValue(t, last, "OnLastPeer after the flush"))
		shutdownPeerHookServer(t, srv)
		require.EqualValues(t, 2, calls.Load())
		require.Nil(t, srv.GetDoc("room"), "the room should be evicted despite the leave hook panic")
	})

	t.Run("forced room close", func(t *testing.T) {
		srv := NewServer()
		var calls atomic.Int32
		srv.OnPeerLeave = func(ctx context.Context, name string) {
			calls.Add(1)
			assert.Equal(t, "room", name)
			assert.Equal(t, "evicted", peerHookRequestID(ctx))
		}
		ts := httptest.NewServer(withPeerHookRequestContext(srv))
		t.Cleanup(ts.Close)
		conn := dialRoomInternal(t, ts, "room?peer=evicted")
		drainHandshakeFrames(t, conn)
		require.NoError(t, srv.CloseRoom("room", true))
		require.Nil(t, srv.GetDoc("room"))
		requirePeerHookSocketClosed(t, conn)
		// CloseRoom closes the socket; Shutdown also waits for its handler.
		shutdownPeerHookServer(t, srv)
		require.EqualValues(t, 1, calls.Load())
	})

	t.Run("rejected requests", func(t *testing.T) {
		testPeerHookRejections(t, func(srv *Server, hook func(context.Context, string)) {
			srv.OnPeerLeave = hook
		})
	})
}

func testPeerHookRejections(t *testing.T, setHook func(*Server, func(context.Context, string))) {
	t.Helper()
	for _, tc := range []struct {
		name   string
		room   string
		status int
		body   string
	}{
		{"authorization", "room", http.StatusUnauthorized, "unauthorized\n"},
		{"load failure", "room", http.StatusInternalServerError, "room unavailable\n"},
		{"room cap", "room", http.StatusServiceUnavailable, "room full\n"},
		{"server cap", "other-room", http.StatusServiceUnavailable, "too many connections\n"},
		{"failed upgrade", "room", http.StatusBadRequest, "Bad Request\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := NewServer()
			switch tc.name {
			case "authorization":
				srv.Authorize = func(*http.Request) (ConnectionConfig, bool) { return ConnectionConfig{}, false }
			case "load failure":
				store := newBlockingLoadAdapter()
				store.setErr(tc.room, errors.New("load failed"))
				srv = NewServerWithPersistence(store)
			case "room cap":
				srv.MaxPeersPerRoom = 1
			case "server cap":
				srv.MaxConnections = 1
			}
			var calls atomic.Int32
			setHook(srv, func(ctx context.Context, name string) {
				calls.Add(1)
				assert.Equal(t, "room", name)
				assert.Equal(t, "incumbent", peerHookRequestID(ctx), "a rejected request ran a peer hook")
			})
			handler := withPeerHookRequestContext(srv)
			wantCalls := 0
			if tc.name == "room cap" || tc.name == "server cap" {
				ts := httptest.NewServer(handler)
				t.Cleanup(ts.Close)
				conn := dialRoomInternal(t, ts, "room?peer=incumbent")
				drainHandshakeFrames(t, conn)
				wantCalls = 1
			}

			w := httptest.NewRecorder()
			handler(w, httptest.NewRequest(http.MethodGet, "/"+tc.room+"?peer=rejected", nil))
			require.Equal(t, tc.status, w.Code)
			require.Equal(t, tc.body, w.Body.String())
			shutdownPeerHookServer(t, srv)
			require.EqualValues(t, wantCalls, calls.Load())
		})
	}

	t.Run("eviction before registration", func(t *testing.T) {
		srv := NewServer()
		var calls atomic.Int32
		setHook(srv, func(context.Context, string) { calls.Add(1) })
		srv.upgrader.CheckOrigin = func(*http.Request) bool {
			// Eviction normally refuses while a join holds an inflight reference.
			// Remove the map entry here to exercise the final identity check:
			// the handler already has the room but has yet to register its peer.
			srv.rmu.Lock()
			rm := srv.rooms["room"]
			delete(srv.rooms, "room")
			srv.rmu.Unlock()
			assert.NotNil(t, rm, "Upgrade must begin after room lookup")
			return true
		}
		ts := httptest.NewServer(withPeerHookRequestContext(srv))
		t.Cleanup(ts.Close)

		conn := dialRoomInternal(t, ts, "room?peer=rejected")
		requirePeerHookSocketClosed(t, conn)
		shutdownPeerHookServer(t, srv)
		require.Zero(t, calls.Load())
	})
}
