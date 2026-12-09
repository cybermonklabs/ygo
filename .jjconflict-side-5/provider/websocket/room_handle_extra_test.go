package websocket

import (
	"context"
	"errors"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
	ygsync "github.com/reearth/ygo/sync"
)

func TestUnit_RoomHandle_CloseAfterLoadFailureLeavesSameNameSuccessor(t *testing.T) {
	const name = "room"
	s := newRoomHandleTestServer(t)
	loadFailure := errors.New("original load rejected")
	entered, release, loaded := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var first sync.Once
	s.OnLoadDocument = func(context.Context, string, *crdt.Doc) error {
		var err error
		first.Do(func() {
			close(entered)
			<-release
			err = loadFailure
		})
		return err
	}
	finishLoad := sync.OnceFunc(func() { close(release) })
	var loadErr error
	go func() {
		defer close(loaded)
		_, loadErr = loadRoomHandleTestDoc(s, name)
	}()
	t.Cleanup(func() {
		finishLoad()
		awaitRoomHandleTest(t, loaded, "original load to exit")
	})
	awaitRoomHandleTest(t, entered, "original room to enter its load hook")
	original, originalDoc := lookupRoomHandleForTest(s, name)
	require.NotZero(t, original)
	require.Nil(t, originalDoc())

	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	resume := make(chan struct{})
	resumeClose := sync.OnceFunc(func() { close(resume) })
	ctx := &roomHandleWaitContext{Context: base, waiting: make(chan struct{}), resume: resume}
	closed := make(chan error, 1)
	go func() {
		defer close(closed)
		closed <- original.Close(ctx, true)
	}()
	t.Cleanup(func() {
		resumeClose()
		awaitRoomHandleTest(t, closed, "stale close to exit")
	})
	awaitRoomHandleCloseWait(t, ctx.waiting, closed)

	finishLoad()
	awaitRoomHandleTest(t, loaded, "original room load to fail")
	require.ErrorIs(t, loadErr, loadFailure)
	require.Nil(t, originalDoc())
	missing, _ := lookupRoomHandleForTest(s, name)
	require.Zero(t, missing, "the failed load must remove the original room")

	// A lookup by name after the wait would now find the successor.
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	client := dialRoomHandleTestClient(t, ts, name)
	successor, readyDoc := lookupRoomHandleForTest(s, name)
	successorDoc := readyDoc()
	if successor == original || successorDoc == nil {
		t.Fatal("fixture did not install a distinct ready successor under the same name")
	}

	resumeClose()
	err := awaitRoomHandleTest(t, closed, "close of the failed original room")
	require.Same(t, successorDoc, s.GetDoc(name), "stale close returned %v", err)
	require.ErrorIs(t, err, ErrRoomNotFound)
	marker := roomHandleTestUpdate(crdt.New(), "successor is still live after the original load failed")
	require.NoError(t, s.BroadcastUpdate(base, name, marker))
	require.Equal(t, marker, readRoomHandleTestSync(t, client, ygsync.MsgUpdate))
}

func TestUnit_RoomHandle_BroadcastReadyWithCanceledContextAndDocumentLocked(t *testing.T) {
	const name = "room"
	s := newRoomHandleTestServer(t)
	var injectCalls atomic.Int32
	rejected := errors.New("OnInject rejects every call")
	s.OnInject = func(context.Context, InjectInfo) error {
		injectCalls.Add(1)
		return rejected
	}
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	client := dialRoomHandleTestClient(t, ts, name)
	h, readyDoc := lookupRoomHandleForTest(s, name)
	doc := readyDoc()
	require.NotNil(t, doc)
	update := roomHandleTestUpdate(crdt.New(), "ready room update with a canceled context")

	locked, unlock, unlocked := make(chan struct{}), make(chan struct{}), make(chan struct{})
	releaseDoc := sync.OnceFunc(func() { close(unlock) })
	go func() {
		defer close(unlocked)
		doc.Transact(func(*crdt.Transaction) {
			close(locked)
			<-unlock
		})
	}()
	t.Cleanup(func() {
		releaseDoc()
		awaitRoomHandleTest(t, unlocked, "document transaction to exit")
	})
	awaitRoomHandleTest(t, locked, "the ready room's document lock")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	sent := make(chan error, 1)
	go func() {
		defer close(sent)
		sent <- h.BroadcastUpdate(ctx, update)
	}()
	t.Cleanup(func() {
		releaseDoc()
		awaitRoomHandleTest(t, sent, "exact broadcast to exit")
	})
	require.NoError(t, awaitRoomHandleTest(t, sent, "exact broadcast while the document is locked"))
	require.Equal(t, update, readRoomHandleTestSync(t, client, ygsync.MsgUpdate), "the peer must receive the exact bytes before the document unlocks")
	require.Zero(t, injectCalls.Load(), "exact broadcast must not call OnInject")
}
