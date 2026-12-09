package websocket

import (
	"bytes"
	"context"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/encoding"
	ygsync "github.com/reearth/ygo/sync"
)

func TestUnit_RoomHandle_CloseLeavesSameNameSuccessor(t *testing.T) {
	const name = "room"
	s := newRoomHandleTestServer(t)
	finishLoad := holdRoomHandleTestLoad(t, s, name)
	original, originalDoc := lookupRoomHandleForTest(s, name)
	require.NotZero(t, original, "lookup must capture the loading room")
	require.Nil(t, originalDoc(), "lookup must not expose a doc before readiness")

	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	resume := make(chan struct{})
	resumeClose := sync.OnceFunc(func() { close(resume) })
	t.Cleanup(resumeClose)
	ctx := &roomHandleWaitContext{Context: base, waiting: make(chan struct{}), resume: resume}
	closed := make(chan error, 1)
	go func() { closed <- original.Close(ctx, true) }()
	awaitRoomHandleCloseWait(t, ctx.waiting, closed)

	// Keep the first close paused until a different room has claimed the name.
	loaded := finishLoad()
	require.Same(t, loaded, originalDoc(), "the captured handle must expose the original once ready")
	retired := make(chan error, 1)
	go func() { retired <- s.CloseRoomContext(base, name, true) }()
	require.NoError(t, awaitRoomHandleTest(t, retired, "independent retirement of the original"))
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	client := dialRoomHandleTestClient(t, ts, name)
	successor, doc := lookupRoomHandleForTest(s, name)
	successorDoc := doc()
	if successor == original || successorDoc == nil || successorDoc == loaded {
		t.Fatal("fixture did not install a distinct ready successor under the same name")
	}

	resumeClose()
	err := awaitRoomHandleTest(t, closed, "close of the captured original")
	if s.GetDoc(name) != successorDoc {
		t.Fatalf("closing the captured loading room removed its same-name successor (close returned %v)", err)
	}
	if err != nil {
		require.ErrorIs(t, err, ErrRoomNotFound)
	}
	marker := roomHandleTestUpdate(crdt.New(), "successor is still live")
	require.NoError(t, s.BroadcastUpdate(base, name, marker))
	require.Equal(t, marker, readRoomHandleTestSync(t, client, ygsync.MsgUpdate))
}

func TestUnit_RoomHandle_CloseCancelsWhileWaitingForLoad(t *testing.T) {
	const name = "room"
	s := newRoomHandleTestServer(t)
	absent, doc := lookupRoomHandleForTest(s, name)
	require.Zero(t, absent)
	require.Nil(t, doc())
	finishLoad := holdRoomHandleTestLoad(t, s, name)
	original, originalDoc := lookupRoomHandleForTest(s, name)
	if original == absent || originalDoc() != nil {
		t.Fatal("lookup must find the loading room without exposing its doc")
	}

	base, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx := &roomHandleWaitContext{Context: base, waiting: make(chan struct{})}
	closed := make(chan error, 1)
	go func() { closed <- original.Close(ctx, true) }()
	awaitRoomHandleCloseWait(t, ctx.waiting, closed)
	cancel()
	require.ErrorIs(t, awaitRoomHandleTest(t, closed, "cancelled close while the original is still loading"), context.Canceled)
	if stillLoading, doc := lookupRoomHandleForTest(s, name); stillLoading != original || doc() != nil {
		t.Fatal("cancelled close changed the loading room")
	}

	// Retry before readiness, but let the loader release its in-flight use before close resumes.
	retryBase, cancelRetry := context.WithCancel(context.Background())
	defer cancelRetry()
	resume := make(chan struct{})
	resumeRetry := sync.OnceFunc(func() { close(resume) })
	t.Cleanup(resumeRetry)
	retry := &roomHandleWaitContext{Context: retryBase, waiting: make(chan struct{}), resume: resume}
	go func() { closed <- original.Close(retry, true) }()
	awaitRoomHandleCloseWait(t, retry.waiting, closed)
	loaded := finishLoad()
	if ready, _ := lookupRoomHandleForTest(s, name); ready != original || originalDoc() != loaded {
		t.Fatal("the captured room changed identity or did not expose its doc after loading")
	}
	resumeRetry()
	require.NoError(t, awaitRoomHandleTest(t, closed, "retry of close on the captured original"))
	if afterClose, _ := lookupRoomHandleForTest(s, name); afterClose != absent {
		t.Fatal("closing the captured original did not remove it")
	}
}

func TestUnit_RoomHandle_BroadcastDeliversWithDocumentLocked(t *testing.T) {
	const name = "room"
	s := newRoomHandleTestServer(t)
	applyCalled := make(chan struct{}, 1)
	s.OnInject = func(_ context.Context, info InjectInfo) error {
		if info.Op == OpApply {
			select {
			case applyCalled <- struct{}{}:
			default:
			}
		}
		return nil
	}
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	client := dialRoomHandleTestClient(t, ts, name)
	h, readyDoc := lookupRoomHandleForTest(s, name)
	doc := readyDoc()
	require.NotNil(t, doc)
	update := roomHandleTestUpdate(crdt.New(), "out-of-band update")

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
	awaitRoomHandleTest(t, locked, "the original document lock")

	sent := make(chan struct{})
	var sendErr error
	go func() {
		defer close(sent)
		sendErr = h.BroadcastUpdate(context.Background(), update)
	}()
	t.Cleanup(func() {
		releaseDoc()
		awaitRoomHandleTest(t, sent, "broadcast to exit")
	})
	select {
	case <-applyCalled:
		t.Fatal("broadcast entered Server.Apply while the original document lock was held")
	case <-sent:
		require.NoError(t, sendErr)
	case <-time.After(roomHandleTestTimeout):
		t.Fatal("broadcast did not return while the original document lock was held")
	}
	require.Equal(t, update, readRoomHandleTestSync(t, client, ygsync.MsgUpdate), "the original live client must receive the exact update before the doc unlocks")
	select {
	case <-applyCalled:
		t.Fatal("broadcast entered Server.Apply while the original document lock was held")
	default:
	}
	releaseDoc()
	awaitRoomHandleTest(t, unlocked, "document transaction to exit")
	require.Empty(t, doc.GetText("body").ToString(), "broadcast must not apply the update to the room's doc")
}

func TestUnit_RoomHandle_RetiredBroadcastDoesNotReachSuccessor(t *testing.T) {
	const name = "room"
	ctx := context.Background()
	s := newRoomHandleTestServer(t)
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	dialRoomHandleTestClient(t, ts, name)
	original, originalDoc := lookupRoomHandleForTest(s, name)
	doc := originalDoc()
	require.NotNil(t, doc)
	oldUpdate := roomHandleTestUpdate(doc, "content from the original room")
	require.NoError(t, s.CloseRoomContext(ctx, name, true))

	client := dialRoomHandleTestClient(t, ts, name)
	successor, successorDoc := lookupRoomHandleForTest(s, name)
	if successor == original || successorDoc() == nil || successorDoc() == doc {
		t.Fatal("fixture did not connect the client to a distinct same-name successor")
	}
	err := original.BroadcastUpdate(ctx, oldUpdate)

	// The live peer's write queue is ordered: a stale send would precede this marker.
	marker := roomHandleTestUpdate(crdt.New(), "marker from the successor room")
	require.NoError(t, s.BroadcastUpdate(ctx, name, marker))
	got := readRoomHandleTestSync(t, client, ygsync.MsgUpdate)
	if bytes.Equal(got, oldUpdate) {
		t.Fatalf("the successor client received the retired room's update (broadcast returned %v)", err)
	}
	require.Equal(t, marker, got, "the successor client must receive its own marker first")
	if err != nil {
		require.ErrorIs(t, err, ErrRoomNotFound)
	}
}

const roomHandleTestTimeout = 5 * time.Second

func newRoomHandleTestServer(t *testing.T) *Server {
	t.Helper()
	s := NewServer()
	s.CancelRoomCloseWaits = true
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), roomHandleTestTimeout)
		defer cancel()
		if err := s.Shutdown(ctx); err != nil {
			t.Errorf("provider shutdown: %v", err)
		}
	})
	return s
}

func loadRoomHandleTestDoc(s *Server, name string) (*crdt.Doc, error) {
	rm, _, err := s.getOrCreateRoom(context.Background(), name)
	if err != nil {
		return nil, err
	}
	s.releaseInflight(rm)
	return rm.doc, nil
}

func holdRoomHandleTestLoad(t *testing.T, s *Server, name string) func() *crdt.Doc {
	t.Helper()
	entered, release, loaded := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var first sync.Once
	s.OnLoadDocument = func(context.Context, string, *crdt.Doc) error {
		first.Do(func() {
			close(entered)
			<-release
		})
		return nil
	}
	finish := sync.OnceFunc(func() { close(release) })
	var doc *crdt.Doc
	var err error
	go func() {
		defer close(loaded)
		doc, err = loadRoomHandleTestDoc(s, name)
	}()
	t.Cleanup(func() {
		finish()
		awaitRoomHandleTest(t, loaded, "original load to exit")
	})
	awaitRoomHandleTest(t, entered, "original room to enter its load hook")
	return func() *crdt.Doc {
		t.Helper()
		finish()
		awaitRoomHandleTest(t, loaded, "original room to finish loading")
		require.NoError(t, err)
		return doc
	}
}

// Done reports entry into the cancellable wait. Holding its return lets the
// test install a replacement before the close can act on readiness.
type roomHandleWaitContext struct {
	context.Context
	waiting chan struct{}
	resume  <-chan struct{}
	once    sync.Once
}

func (c *roomHandleWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	if c.resume != nil {
		<-c.resume
	}
	return c.Context.Done()
}

func awaitRoomHandleCloseWait(t *testing.T, waiting <-chan struct{}, closed <-chan error) {
	t.Helper()
	select {
	case <-waiting:
	case err := <-closed:
		t.Fatalf("close returned %v before waiting on the loading room", err)
	case <-time.After(roomHandleTestTimeout):
		t.Fatal("close did not enter the cancellable wait for the loading room")
	}
}

func awaitRoomHandleTest[T any](t *testing.T, ch <-chan T, action string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(roomHandleTestTimeout):
		t.Fatalf("timed out waiting for %s", action)
		var zero T
		return zero
	}
}

func dialRoomHandleTestClient(t *testing.T, ts *httptest.Server, name string) *gws.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), roomHandleTestTimeout)
	defer cancel()
	c, _, err := gws.DefaultDialer.DialContext(ctx, "ws"+strings.TrimPrefix(ts.URL, "http")+"/"+name, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	readRoomHandleTestSync(t, c, ygsync.MsgSyncStep1)
	return c
}

func roomHandleTestUpdate(doc *crdt.Doc, value string) []byte {
	body := doc.GetText("body")
	doc.Transact(func(txn *crdt.Transaction) { body.Insert(txn, 0, value, nil) })
	return crdt.EncodeStateAsUpdateV1(doc, nil)
}

func readRoomHandleTestSync(t *testing.T, c *gws.Conn, subtype uint64) []byte {
	t.Helper()
	require.NoError(t, c.SetReadDeadline(time.Now().Add(roomHandleTestTimeout)))
	kind, frame, err := c.ReadMessage()
	require.NoError(t, err)
	require.Equal(t, gws.BinaryMessage, kind)
	dec := encoding.NewDecoder(frame)
	outer, err := dec.ReadVarUint()
	require.NoError(t, err)
	require.Equal(t, msgSync, outer)
	inner, err := dec.ReadVarUint()
	require.NoError(t, err)
	require.Equal(t, subtype, inner)
	payload, err := dec.ReadVarBytes()
	require.NoError(t, err)
	return payload
}

func lookupRoomHandleForTest(s *Server, name string) (RoomHandle, func() *crdt.Doc) {
	h := s.LookupRoom(name)
	return h, h.Doc
}
