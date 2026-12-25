package websocket

import (
	"context"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
)

func TestUnit_RoomHold_EagerEvictsAfterLastPeer(t *testing.T) {
	for _, release := range []string{"callback_return", "context_cancel"} {
		t.Run(release, func(t *testing.T) {
			const name = "room"
			s := NewServerWithPersistence(&idleRecordAdapter{})
			cleanupRoomResidencyServer(t, s)
			waitUnloaded := newUnloadSignal(s)
			signalUnload := s.OnUnloadDocument
			var unloaded atomic.Int32
			s.OnUnloadDocument = func(ctx context.Context, room string) {
				unloaded.Add(1)
				signalUnload(ctx, room)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			hold, _ := pauseEagerRoomHoldAfterDisconnect(t, s, name, ctx, nil)
			require.Zero(t, unloaded.Load(), "the last peer leaving must not unload a held room")

			if release == "context_cancel" {
				cancel()
			} else {
				hold.resume()
				require.NoError(t, hold.result(t))
			}
			require.True(t, waitUnloaded(t, name, roomResidencyTimeout),
				"releasing the hold must eagerly unload the room its last peer left")
			require.Nil(t, residentRoom(s, name), "the original room must be removed before unload")
			if release == "context_cancel" {
				select {
				case <-hold.done:
					t.Fatal("WithHold returned while its callback was still paused")
				default:
				}
				hold.resume()
				require.NoError(t, hold.result(t))
			}
			require.EqualValues(t, 1, unloaded.Load(), "the original room must unload exactly once")
		})
	}
}

func TestUnit_RoomHold_EagerReleasePreservesPeerlessSuccessor(t *testing.T) {
	const name = "room"
	s := NewServerWithPersistence(&idleRecordAdapter{})
	cleanupRoomResidencyServer(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), roomResidencyTimeout)
	defer cancel()

	var successor *crdt.Doc
	hold, original := pauseEagerRoomHoldAfterDisconnect(t, s, name, ctx, func(held roomResidencyLease) error {
		if err := held.Close(false); err != nil {
			return err
		}
		// Install a peerless replacement before the old callback returns and releases its hold.
		return s.Apply(ctx, name, func(doc *crdt.Doc, transact func(func(*crdt.Transaction))) {
			successor = doc
			transact(func(txn *crdt.Transaction) { txn.GetText("body").Insert(txn, 0, "successor", nil) })
		})
	})
	hold.resume()
	require.NoError(t, hold.result(t))
	s.eagerEvictions.wait(ctx)
	require.NoError(t, ctx.Err())
	require.NotNil(t, successor)
	require.NotSame(t, original.doc, successor, "Apply must create a distinct room after the old room closes")
	require.Same(t, successor, s.GetDoc(name), "releasing a stale hold must not evict its same-name successor")

	var called bool
	require.NoError(t, s.LookupRoom(name).WithHold(ctx, func(*RoomHold) error {
		called = true
		return nil
	}))
	s.eagerEvictions.wait(ctx)
	require.NoError(t, ctx.Err())
	require.True(t, called, "the never-joined room's own hold must run and release")
	require.Same(t, successor, s.GetDoc(name), "releasing a hold must not evict a room that never had a peer")
}

func pauseEagerRoomHoldAfterDisconnect(t *testing.T, s *Server, name string, ctx context.Context, finish func(roomResidencyLease) error) (*roomResidencyCall, *room) {
	t.Helper()
	lastPeer := newLastPeerSignal(s)
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	conn := dialWS(t, ts, name)
	drainWS(t, conn, crdt.New())
	original := residentRoom(s, name)
	require.NotNil(t, original)
	_, peers := PeerQueuedBytes(s, name)
	require.Equal(t, 1, peers, "the client must be a registered peer before taking the hold")

	hold := pauseRoomResidencyHold(t, captureRoomResidencyHandle(s, name), ctx, finish)
	require.NoError(t, conn.Close())
	awaitRoomResidencySignal(t, lastPeer, "the provider to finish its last-peer decision")
	require.Same(t, original, residentRoom(s, name), "the exact old room must remain resident while held")
	_, peers = PeerQueuedBytes(s, name)
	require.Zero(t, peers, "the last peer must be gone before the hold releases")
	return hold, original
}
