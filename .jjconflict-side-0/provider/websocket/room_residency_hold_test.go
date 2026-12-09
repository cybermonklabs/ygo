package websocket

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
)

func TestUnit_RoomHold_KeepsDisconnectedRoomWhileSweepEvictsSentinel(t *testing.T) {
	f := newRoomResidencyFixture(t)
	const name = "held"
	original, disconnect := f.join(t, name)
	_, disconnectSentinel := f.join(t, "sentinel")
	disconnectSentinel()

	h := captureRoomResidencyHandle(f.server, name)
	hold := pauseRoomResidencyHold(t, h, context.Background(), nil)
	disconnect()

	f.sweep()
	require.Nil(t, f.server.GetDoc("sentinel"), "the same sweep must evict the unrelated idle room")
	require.Same(t, original.doc, f.server.GetDoc(name), "the hold must keep the captured room after its last peer leaves")

	hold.resume()
	require.NoError(t, hold.result(t))
	f.sweep()
	require.Nil(t, f.server.GetDoc(name), "the same room must become evictable when the hold returns")
}

func TestUnit_RoomHold_SecondHoldSurvivesFirstCloseAndReturn(t *testing.T) {
	f := newRoomResidencyFixture(t)
	const name = "room"
	original, disconnect := f.join(t, name)
	h := captureRoomResidencyHandle(f.server, name)
	first := pauseRoomResidencyHold(t, h, context.Background(), func(held roomResidencyLease) error {
		return held.Close(true)
	})
	second := pauseRoomResidencyHold(t, h, context.Background(), nil)
	disconnect()

	first.resume()
	require.ErrorIs(t, first.result(t), ErrRoomInUse, "force close may discount only the caller's own hold")
	f.sweep()
	require.Same(t, original.doc, f.server.GetDoc(name), "the second hold must still exclude idle eviction")

	second.resume()
	require.NoError(t, second.result(t))
	f.sweep()
	require.Nil(t, f.server.GetDoc(name), "the room must become evictable after the second hold returns")
}

func TestUnit_RoomHold_CloseCanDiscountItsOwnHold(t *testing.T) {
	f := newRoomResidencyFixture(t)
	const name = "room"
	_, disconnect := f.join(t, name)
	h := captureRoomResidencyHandle(f.server, name)
	closeRoom := pauseRoomResidencyHold(t, h, context.Background(), func(held roomResidencyLease) error {
		return held.Close(false)
	})
	disconnect()

	closeRoom.resume()
	require.NoError(t, closeRoom.result(t))
	require.Nil(t, f.server.GetDoc(name), "the only hold may close its own peerless room without waiting for a sweep")
}

func TestUnit_RoomHold_CancelReleasesOnlyItsOwnHoldBeforeCallbackReturns(t *testing.T) {
	f := newRoomResidencyFixture(t)
	const name = "room"
	original, disconnect := f.join(t, name)
	h := captureRoomResidencyHandle(f.server, name)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := pauseRoomResidencyHold(t, h, ctx, func(held roomResidencyLease) error {
		return held.Close(true)
	})
	second := pauseRoomResidencyHold(t, h, context.Background(), nil)
	disconnect()
	require.Equal(t, 2, roomResidencyInflight(original), "both paused callbacks must hold the room")

	cancel()
	require.Eventually(t, func() bool {
		return roomResidencyInflight(original) == 1
	}, roomResidencyTimeout, time.Millisecond, "cancelling the first hold must release it while its callback is still paused and the second hold is active")

	first.resume()
	require.ErrorIs(t, first.result(t), context.Canceled, "held close must use the original hold context")
	require.Equal(t, 1, roomResidencyInflight(original), "returning from the cancelled callback must not release again")
	f.sweep()
	require.Same(t, original.doc, f.server.GetDoc(name), "the uncancelled hold must keep the exact room resident")

	second.resume()
	require.NoError(t, second.result(t))
	f.sweep()
	require.Nil(t, f.server.GetDoc(name))
}

func TestUnit_RoomHold_AcquiresWhileDocumentLocked(t *testing.T) {
	f := newRoomResidencyFixture(t)
	const name = "room"
	original, disconnect := f.join(t, name)
	h := captureRoomResidencyHandle(f.server, name)
	disconnect()

	locked, unlock, unlocked := make(chan struct{}), make(chan struct{}), make(chan struct{})
	releaseDoc := sync.OnceFunc(func() { close(unlock) })
	go func() {
		defer close(unlocked)
		original.doc.Transact(func(*crdt.Transaction) {
			close(locked)
			<-unlock
		})
	}()
	t.Cleanup(func() {
		releaseDoc()
		awaitRoomResidencySignal(t, unlocked, "document transaction to exit")
	})
	awaitRoomResidencySignal(t, locked, "document transaction to acquire its lock")

	called, done := make(chan struct{}), make(chan struct{})
	var holdErr error
	go func() {
		defer close(done)
		holdErr = h.WithHold(context.Background(), func(roomResidencyLease) error {
			close(called)
			return nil
		})
	}()
	t.Cleanup(func() {
		releaseDoc()
		awaitRoomResidencySignal(t, done, "hold call to exit after document unlock")
	})
	awaitRoomResidencySignal(t, done, "hold to acquire and return while the document mutex is held")
	require.NoError(t, holdErr)
	awaitRoomResidencySignal(t, called, "hold callback to run while the document mutex is held")
}

func TestUnit_RoomHold_PanicReleasesHold(t *testing.T) {
	f := newRoomResidencyFixture(t)
	const name = "room"
	_, disconnect := f.join(t, name)
	h := captureRoomResidencyHandle(f.server, name)
	disconnect()

	const marker = "hold callback panic"
	require.PanicsWithValue(t, marker, func() {
		_ = h.WithHold(context.Background(), func(roomResidencyLease) error {
			panic(marker)
		})
	})

	f.sweep()
	require.Nil(t, f.server.GetDoc(name), "a panicking callback must leave the room evictable")
}

func TestUnit_RoomHold_RejectsZeroHandle(t *testing.T) {
	f := newRoomResidencyFixture(t)
	h := captureRoomResidencyHandle(f.server, "missing")
	called := false
	err := h.WithHold(context.Background(), func(roomResidencyLease) error {
		called = true
		return nil
	})
	require.ErrorIs(t, err, ErrRoomNotFound)
	require.False(t, called, "an absent room must not invoke the callback")
	require.Nil(t, f.server.GetDoc("missing"))
}

func TestUnit_RoomHold_RetiredHandleCannotHoldSameNameSuccessor(t *testing.T) {
	f := newRoomResidencyFixture(t)
	const name = "room"
	original, disconnect := f.join(t, name)
	h := captureRoomResidencyHandle(f.server, name)
	disconnect()
	f.sweep()
	require.Nil(t, f.server.GetDoc(name), "the captured generation must be gone before creating a successor")
	successor, disconnectSuccessor := f.join(t, name)
	require.NotSame(t, original.doc, successor.doc)
	disconnectSuccessor()

	called := false
	err := h.WithHold(context.Background(), func(held roomResidencyLease) error {
		called = true
		return held.Close(true)
	})
	require.ErrorIs(t, err, ErrRoomNotFound)
	assert.False(t, called, "a retired handle must not invoke a callback on a same-name successor")
	require.Same(t, successor.doc, f.server.GetDoc(name), "the successor must remain resident")
}

func TestUnit_RoomHandle_CloseCancelsHeldPersistenceWithDefaultFlag(t *testing.T) {
	const name = "room"
	a := newBlockingAdapter()
	s := newCoalesceServer(a, newFakeClock(), time.Second, 2*time.Second)
	cleanupRoomResidencyServer(t, s)
	releaseStore := sync.OnceFunc(func() { close(a.release) })
	t.Cleanup(releaseStore)
	require.False(t, s.CancelRoomCloseWaits)

	require.NoError(t, s.Apply(context.Background(), name, func(_ *crdt.Doc, transact func(func(*crdt.Transaction))) {
		transact(func(txn *crdt.Transaction) { txn.GetText("body").Insert(txn, 0, "kept", nil) })
	}))
	original := s.GetDoc(name)
	require.NotNil(t, original)
	h := captureRoomResidencyHandle(s, name)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var closeErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		closeErr = h.Close(ctx, false)
	}()
	t.Cleanup(func() {
		releaseStore()
		awaitRoomResidencySignal(t, done, "close to exit after persistence is released")
	})
	awaitRoomResidencySignal(t, a.blocked, "close to start a real persistence store")

	cancel()
	awaitRoomResidencySignal(t, done, "cancelled exact close to return while persistence is still blocked with the server flag off")
	require.ErrorIs(t, closeErr, context.Canceled)
	require.Same(t, original, s.GetDoc(name), "cancellation before removal must leave the old room available for retry")

	releaseStore()
	retry, stop := context.WithTimeout(context.Background(), roomResidencyTimeout)
	defer stop()
	require.NoError(t, h.Close(retry, false))
	require.Nil(t, s.GetDoc(name), "retry must remove the original generation")
	data, err := a.LoadDoc(name)
	require.NoError(t, err)
	persisted := crdt.New()
	require.NoError(t, crdt.ApplyUpdateV1(persisted, data, nil))
	require.Equal(t, "kept", persisted.GetText("body").ToString())
}

const roomResidencyTimeout = 5 * time.Second

type roomResidencyFixture struct {
	server   *Server
	http     *httptest.Server
	lastPeer <-chan struct{}
}

func newRoomResidencyFixture(t *testing.T) roomResidencyFixture {
	t.Helper()
	s := NewServerWithPersistence(&idleRecordAdapter{})
	s.RoomIdleTimeout = time.Hour
	s.idleSweepInterval = time.Hour
	cleanupRoomResidencyServer(t, s)
	ts, lastPeer := roomResidencyHTTP(t, s)
	return roomResidencyFixture{server: s, http: ts, lastPeer: lastPeer}
}

func roomResidencyHTTP(t *testing.T, s *Server) (*httptest.Server, <-chan struct{}) {
	t.Helper()
	departed := make(chan struct{}, 4)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.ServeHTTP(w, r)
		departed <- struct{}{}
	}))
	t.Cleanup(ts.Close)
	return ts, departed
}

func (f roomResidencyFixture) join(t *testing.T, name string) (*room, func()) {
	t.Helper()
	conn := dialWS(t, f.http, name)
	drainWS(t, conn, crdt.New())
	rm, present, _ := roomState(f.server, name)
	require.True(t, present, "the peer must join a resident room")
	return rm, func() {
		t.Helper()
		require.NoError(t, conn.Close())
		awaitRoomResidencySignal(t, f.lastPeer, "last peer to leave room "+name)
		current, present, idleSince := roomState(f.server, name)
		require.True(t, present, "the disconnected room must be available to sweep")
		require.Same(t, rm, current)
		require.False(t, idleSince.IsZero(), "the disconnected room must be a sweep candidate")
	}
}

func (f roomResidencyFixture) sweep() {
	f.server.sweepIdleRooms(time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC))
}

func cleanupRoomResidencyServer(t *testing.T, s *Server) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), roomResidencyTimeout)
		defer cancel()
		assert.NoError(t, s.Shutdown(ctx))
	})
}

func roomResidencyInflight(rm *room) int {
	rm.mu.Lock()
	defer rm.mu.Unlock()
	return rm.inflight
}

type roomResidencyCall struct {
	resume func()
	done   chan struct{}
	err    error
}

func (c *roomResidencyCall) result(t *testing.T) error {
	t.Helper()
	awaitRoomResidencySignal(t, c.done, "hold callback to return")
	return c.err
}

func pauseRoomResidencyHold(t *testing.T, h roomResidencyHandle, ctx context.Context, finish func(roomResidencyLease) error) *roomResidencyCall {
	t.Helper()
	entered, resume := make(chan struct{}), make(chan struct{})
	call := &roomResidencyCall{resume: sync.OnceFunc(func() { close(resume) }), done: make(chan struct{})}
	go func() {
		defer close(call.done)
		call.err = h.WithHold(ctx, func(held roomResidencyLease) error {
			close(entered)
			<-resume
			if finish != nil {
				return finish(held)
			}
			return nil
		})
	}()
	t.Cleanup(func() {
		call.resume()
		awaitRoomResidencySignal(t, call.done, "paused hold to exit")
	})
	select {
	case <-entered:
	case <-call.done:
		t.Fatalf("hold returned before entering its callback: %v", call.err)
	case <-time.After(roomResidencyTimeout):
		t.Fatal("hold did not enter its callback")
	}
	return call
}

func awaitRoomResidencySignal(t *testing.T, ch <-chan struct{}, action string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(roomResidencyTimeout):
		t.Fatalf("timed out waiting for %s", action)
	}
}

type roomResidencyHandle interface {
	WithHold(context.Context, func(roomResidencyLease) error) error
	Close(context.Context, bool) error
}

type roomResidencyLease interface {
	Close(bool) error
}

type testRoomResidencyHandle struct{ RoomHandle }

func captureRoomResidencyHandle(s *Server, name string) roomResidencyHandle {
	return testRoomResidencyHandle{s.LookupRoom(name)}
}

func (h testRoomResidencyHandle) WithHold(ctx context.Context, fn func(roomResidencyLease) error) error {
	return h.RoomHandle.WithHold(ctx, func(hold *RoomHold) error { return fn(hold) })
}
