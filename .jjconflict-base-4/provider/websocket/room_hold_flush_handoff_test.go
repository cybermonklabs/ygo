package websocket

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
)

func TestUnit_RoomHold_EagerDepartureFlushHandsOffToApply(t *testing.T) {
	const name = "room"
	ctx := context.Background()
	unblockStores := make(chan struct{})
	defer close(unblockStores)
	store := &roomHoldFlushHandoffStore{
		MemoryPersistence: NewMemoryPersistence(),
		entered:           make(chan chan struct{}),
		unblock:           unblockStores,
	}
	// Never fire the batching timers. A store must come from a flush, not a timer.
	s := newCoalesceServer(store, newFakeClock(), time.Second, 2*time.Second)
	cleanupRoomResidencyServer(t, s)

	lastPeer, unloaded, departed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	s.OnLastPeer = func(_ context.Context, room string) {
		if room == name {
			close(lastPeer)
		}
	}
	s.OnUnloadDocument = func(_ context.Context, room string) {
		if room == name {
			close(unloaded)
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(departed)
		s.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)

	awaitStore := func(flush string) chan struct{} {
		t.Helper()
		select {
		case release := <-store.entered:
			return release
		case <-time.After(roomResidencyTimeout):
			t.Fatalf("timed out waiting for %s to reach StoreUpdate", flush)
			return nil
		}
	}
	readStoredText := func() string {
		t.Helper()
		update, err := store.LoadDoc(name)
		require.NoError(t, err)
		doc := crdt.New()
		require.NoError(t, crdt.ApplyUpdateV1(doc, update, nil))
		return doc.GetText("body").ToString()
	}
	appendText := func(transact func(func(*crdt.Transaction)), value string) {
		transact(func(txn *crdt.Transaction) {
			text := txn.GetText("body")
			text.Insert(txn, text.Len(), value, nil)
		})
	}

	peer := dialWS(t, server, name)
	drainWS(t, peer, crdt.New())
	original := residentRoom(s, name)
	require.NotNil(t, original)
	require.NoError(t, s.Apply(ctx, name, func(_ *crdt.Doc, transact func(func(*crdt.Transaction))) {
		appendText(transact, "before")
	}))
	hold := pauseRoomResidencyHold(t, captureRoomResidencyHandle(s, name), ctx, nil)
	require.NoError(t, peer.Close())
	finishDepartureFlush := awaitStore("the original last-peer flush")
	_, peers := PeerQueuedBytes(s, name)
	require.Zero(t, peers, "the last peer must be gone before Apply starts")

	applyEntered, applyRelease, applyDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	letApplyCommit := sync.OnceFunc(func() { close(applyRelease) })
	var applyDoc *crdt.Doc
	var applyErr error
	go func() {
		defer close(applyDone)
		applyErr = s.Apply(ctx, name, func(doc *crdt.Doc, transact func(func(*crdt.Transaction))) {
			applyDoc = doc
			close(applyEntered)
			<-applyRelease
			appendText(transact, " after")
		})
	}()
	t.Cleanup(func() {
		letApplyCommit()
		awaitRoomResidencySignal(t, applyDone, "Apply to return during cleanup")
	})
	awaitRoomResidencySignal(t, applyEntered, "Apply to enter its callback")
	require.Same(t, original.doc, applyDoc)
	require.Equal(t, 2, roomResidencyInflight(original), "the hold and Apply must both be active")

	hold.resume()
	require.NoError(t, hold.result(t))
	require.Equal(t, 1, roomResidencyInflight(original), "only Apply may still be active")
	close(finishDepartureFlush)
	awaitRoomResidencySignal(t, lastPeer, "the real last-peer hook after the original flush")
	// Join the departure itself so Apply cannot finish before the hook and handoff.
	awaitRoomResidencySignal(t, departed, "the last-peer request to return")
	require.Same(t, original, residentRoom(s, name), "the departure must not unload a room with an active Apply")

	letApplyCommit()
	awaitRoomResidencySignal(t, applyDone, "Apply to commit and return")
	require.NoError(t, applyErr)
	finishIdleFlush := awaitStore("the fresh idle flush after Apply")
	require.Same(t, original, residentRoom(s, name), "the exact room must remain resident during the fresh flush")
	// The exit drain also stores updates, but it cannot replace an on-demand flush.
	select {
	case <-original.persistRetire:
		t.Fatal("the Apply update reached storage after the persistence worker began retiring")
	default:
	}
	require.Equal(t, "before", readStoredText(), "the original flush did not include the later Apply edit")

	close(finishIdleFlush)
	awaitRoomResidencySignal(t, unloaded, "eager unload after the fresh idle flush")
	require.Nil(t, residentRoom(s, name))
	require.Equal(t, "before after", readStoredText(), "both edits must be recoverable after unload")
}

type roomHoldFlushHandoffStore struct {
	*MemoryPersistence
	entered chan chan struct{}
	unblock <-chan struct{}
}

func (s *roomHoldFlushHandoffStore) StoreUpdate(room string, update []byte) error {
	release := make(chan struct{})
	select {
	case s.entered <- release:
		select {
		case <-release:
		case <-s.unblock:
		}
	case <-s.unblock:
	}
	return s.MemoryPersistence.StoreUpdate(room, update)
}
