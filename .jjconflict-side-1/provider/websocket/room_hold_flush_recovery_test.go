package websocket

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
)

func TestUnit_RoomHold_IdleSweepRetriesFailedDepartureFlush(t *testing.T) {
	const name = "room"
	ctx := context.Background()
	releaseRetry := make(chan struct{})
	finishRetry := sync.OnceFunc(func() { close(releaseRetry) })
	defer finishRetry()
	store := &roomHoldFlushRecoveryStore{
		MemoryPersistence: NewMemoryPersistence(),
		retryStarted:      make(chan struct{}),
		releaseRetry:      releaseRetry,
	}
	// Leave batching timers unfired so only the departure and forced sweep flush.
	s := newCoalesceServer(store, newFakeClock(), time.Second, 2*time.Second)
	s.RoomIdleTimeout = time.Hour
	s.idleSweepInterval = time.Hour
	cleanupRoomResidencyServer(t, s)
	lastPeer := newLastPeerSignal(s)
	var unloads atomic.Int32
	s.OnUnloadDocument = func(_ context.Context, room string) {
		if room == name {
			unloads.Add(1)
		}
	}
	ts, departed := roomResidencyHTTP(t, s)
	peer := dialWS(t, ts, name)
	drainWS(t, peer, crdt.New())
	original := residentRoom(s, name)
	require.NotNil(t, original)
	apply := func(at int, value string) {
		t.Helper()
		require.NoError(t, s.Apply(ctx, name, func(doc *crdt.Doc, transact func(func(*crdt.Transaction))) {
			require.Same(t, original.doc, doc)
			transact(func(txn *crdt.Transaction) { txn.GetText("body").Insert(txn, at, value, nil) })
		}))
	}
	apply(0, "before")
	hold := pauseRoomResidencyHold(t, captureRoomResidencyHandle(s, name), ctx, nil)
	require.NoError(t, peer.Close())
	awaitRoomResidencySignal(t, lastPeer, "OnLastPeer after the failed departure flush")
	awaitRoomResidencySignal(t, departed, "the last-peer request to return")
	require.Equal(t, int32(1), store.attempts.Load(), "departure must attempt the first store")
	data, err := store.LoadDoc(name)
	require.NoError(t, err)
	require.Empty(t, data, "the failed departure flush must not have stored the edit")
	require.Same(t, original, residentRoom(s, name), "the failed departure flush must keep the exact room resident")
	require.Zero(t, unloads.Load(), "the failed departure flush must not unload the room")
	_, peers := PeerQueuedBytes(s, name)
	require.Zero(t, peers)

	hold.resume()
	require.NoError(t, hold.result(t))
	apply(len("before"), " after")
	current, present, idleSince := roomState(s, name)
	require.True(t, present)
	require.Same(t, original, current)
	require.False(t, idleSince.IsZero(), "Apply must leave the peerless room idle")
	require.Zero(t, roomResidencyInflight(original))
	require.Equal(t, int32(1), store.attempts.Load(), "the forced sweep must be the next persistence attempt")

	swept := make(chan struct{})
	go func() {
		defer close(swept)
		s.sweepIdleRooms(idleSince.Add(s.RoomIdleTimeout))
	}()
	t.Cleanup(func() { awaitRoomResidencySignal(t, swept, "the forced idle sweep to return") })
	select {
	case <-store.retryStarted:
	case <-swept:
		t.Fatal("forced idle sweep returned without requesting a fresh flush")
	case <-time.After(roomResidencyTimeout):
		t.Fatal("forced idle sweep did not reach a fresh flush")
	}
	require.Same(t, original, residentRoom(s, name), "the exact room must remain resident until the fresh flush succeeds")
	select {
	case <-original.persistRetire:
		t.Fatal("the second store came from worker retirement, not a fresh idle flush")
	default:
	}
	finishRetry()
	awaitRoomResidencySignal(t, swept, "the forced sweep to finish the fresh flush and unload the room")
	require.Nil(t, residentRoom(s, name), "the fresh successful flush must let the sweep remove the exact room")
	require.Equal(t, int32(1), unloads.Load(), "the sweep must call the unload hook once")

	data, err = store.LoadDoc(name)
	require.NoError(t, err)
	restored := crdt.New()
	require.NoError(t, crdt.ApplyUpdateV1(restored, data, nil))
	require.Equal(t, "before after", restored.GetText("body").ToString(), "the sweep must store both edits before unload")
}

type roomHoldFlushRecoveryStore struct {
	*MemoryPersistence
	attempts     atomic.Int32
	retryStarted chan struct{}
	releaseRetry <-chan struct{}
}

func (s *roomHoldFlushRecoveryStore) StoreUpdate(room string, update []byte) error {
	switch s.attempts.Add(1) {
	case 1:
		return errors.New("injected last-peer flush failure")
	case 2:
		close(s.retryStarted)
		<-s.releaseRetry
	}
	return s.MemoryPersistence.StoreUpdate(room, update)
}
