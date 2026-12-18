package websocket_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/cluster"
	"github.com/reearth/ygo/crdt"
	ygws "github.com/reearth/ygo/provider/websocket"
	ygsync "github.com/reearth/ygo/sync"
)

// fanoutStall stands in for a fan-out that stops partway through its
// targets, as one preempted between two targets' queues does. Its
// OnPeerSend blocks on the first Update the room offers any peer until
// release is closed, and records every Update offered to any peer
// meanwhile. A real hook must return at once; this one does not, on
// purpose.
type fanoutStall struct {
	mu      sync.Mutex
	offers  int
	stalled string   // the peer the first Update was offered to
	during  []string // the peers an Update was offered to while the first one stalled
	reached chan struct{}
	release chan struct{}
}

func (s *fanoutStall) hook(info ygws.PeerSendInfo) <-chan struct{} {
	if info.Kind != ygws.PeerSendUpdate {
		return nil
	}
	who := sendHookWho(info)
	s.mu.Lock()
	s.offers++
	first := s.offers == 1
	if first {
		s.stalled = who
	} else {
		select {
		case <-s.release:
		default:
			s.during = append(s.during, who)
		}
	}
	s.mu.Unlock()
	if first {
		close(s.reached)
		<-s.release
	}
	return nil
}

func (s *fanoutStall) seen() (stalled string, during []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stalled, append([]string(nil), s.during...)
}

// joinAs dials the y-websocket room as who, named on the request context as
// sendHookWho reads it, and syncs doc with the room.
func joinAs(t *testing.T, ts *httptest.Server, who string, doc *crdt.Doc) *gws.Conn {
	t.Helper()
	conn, _, err := gws.DefaultDialer.Dial(wsURL(ts, "room")+"?who="+who, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.WriteMessage(gws.BinaryMessage, joinFrame(false, "room", tagSync, ygsync.EncodeSyncStep1(doc))))
	for {
		f, err := readFrameSeen(conn, 3*time.Second)
		require.NoError(t, err)
		if f.tag != tagSync {
			continue
		}
		_, err = ygsync.ApplySyncMessage(doc, f.body, nil)
		require.NoError(t, err)
		if f.sub == ygsync.MsgSyncStep2 {
			return conn
		}
	}
}

// textsUntil applies each document frame conn reads to doc, until doc's text
// "t" is want, and returns the text after each frame.
func textsUntil(t *testing.T, conn *gws.Conn, doc *crdt.Doc, want string) []string {
	t.Helper()
	var texts []string
	for doc.GetText("t").ToString() != want {
		f, err := readFrameSeen(conn, 3*time.Second)
		require.NoError(t, err, "text %q arrives (has %q after %q)", want, doc.GetText("t").ToString(), texts)
		if !f.document() {
			continue
		}
		_, err = ygsync.ApplySyncMessage(doc, f.body, nil)
		require.NoError(t, err)
		texts = append(texts, doc.GetText("t").ToString())
	}
	return texts
}

// stalledRoom is a room of Carol, Alice and Bob in which Carol sent U1 and
// its fan-out stalled at the first of Alice and Bob it was offered to (first),
// before it reached the other one (other).
type stalledRoom struct {
	srv          *ygws.Server
	stall        *fanoutStall
	arrived      chan string // each peer whose update reached OnPeerUpdate, when the room sets it
	docs         map[string]*crdt.Doc
	conns        map[string]*gws.Conn
	u1           []byte
	first, other string
	release      func()
}

func newStalledRoom(t *testing.T, relayIntegratedOnly, hook bool) *stalledRoom {
	t.Helper()
	r := &stalledRoom{
		srv:     ygws.NewServer(),
		stall:   &fanoutStall{reached: make(chan struct{}), release: make(chan struct{})},
		arrived: make(chan string, 8),
		docs: map[string]*crdt.Doc{
			"carol": crdt.New(crdt.WithClientID(1)),
			"alice": crdt.New(crdt.WithClientID(2)),
			"bob":   crdt.New(crdt.WithClientID(3)),
		},
		conns: map[string]*gws.Conn{},
	}
	r.srv.RelayIntegratedOnly = relayIntegratedOnly
	r.srv.OnPeerSend = r.stall.hook
	if hook {
		r.srv.OnPeerUpdate = func(info ygws.PeerUpdateInfo, apply func() error) error {
			who, _ := info.Context.Value(sendHookContextKey{}).(string)
			r.arrived <- who
			return apply()
		}
	}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		who := req.URL.Query().Get("who")
		r.srv.ServeHTTP(w, req.WithContext(context.WithValue(req.Context(), sendHookContextKey{}, who)))
	}))
	t.Cleanup(ts.Close)
	for _, who := range []string{"carol", "alice", "bob"} {
		r.conns[who] = joinAs(t, ts, who, r.docs[who])
	}
	var once sync.Once
	r.release = func() { once.Do(func() { close(r.stall.release) }) }
	t.Cleanup(r.release)

	r.u1 = textEdit(r.docs["carol"], "a")
	require.NoError(t, r.conns["carol"].WriteMessage(gws.BinaryMessage, joinFrame(false, "room", tagSync, ygsync.EncodeUpdate(r.u1))))
	select {
	case <-r.stall.reached:
	case <-time.After(3 * time.Second):
		t.Fatal("U1's fan-out never reached a peer")
	}
	if hook {
		require.Equal(t, "carol", <-r.arrived)
	}
	r.first, _ = r.stall.seen()
	r.other = "alice"
	if r.first == "alice" {
		r.other = "bob"
	}
	return r
}

// Two updates the room commits in order, U1 then U2, reach every peer in
// that order, even when U1's fan-out stops after its first target. Carol's
// U1 is offered to one of Alice and Bob first, and the fan-out stalls there.
// That peer, which holds U1 already, sends U2, which builds on U1. The room
// must not fan U2 out while U1's fan-out is still under way: the other peer
// would receive U2 before U1, an update whose predecessor it lacks. Once the
// stall ends, the other peer receives U1 and then U2.
func TestFanout_AStalledFanoutIsNotOvertaken(t *testing.T) {
	for _, tc := range []struct {
		relayIntegratedOnly bool
		hook                bool
	}{{true, true}, {true, false}, {false, true}, {false, false}} {
		t.Run(fmt.Sprintf("integrated-only=%t/on-peer-update=%t", tc.relayIntegratedOnly, tc.hook), func(t *testing.T) {
			r := newStalledRoom(t, tc.relayIntegratedOnly, tc.hook)

			require.NoError(t, crdt.ApplyUpdateV1(r.docs[r.first], r.u1, nil))
			u2 := textEdit(r.docs[r.first], "b")
			require.NoError(t, r.conns[r.first].WriteMessage(gws.BinaryMessage, joinFrame(false, "room", tagSync, ygsync.EncodeUpdate(u2))))
			if tc.hook {
				select {
				case who := <-r.arrived:
					require.Equal(t, r.first, who)
				case <-time.After(3 * time.Second):
					t.Fatal("U2 never reached the room")
				}
			}
			// A fan-out of U2 needs no more than this once U2 is read.
			time.Sleep(300 * time.Millisecond)
			_, during := r.stall.seen()
			r.release()

			assert.Empty(t, during, "no update is offered to any peer while U1's fan-out is stalled")
			assert.Equal(t, []string{"a", "ab"}, textsUntil(t, r.conns[r.other], r.docs[r.other], "ab"),
				"%s receives U1, then U2", r.other)
		})
	}
}

// A server broadcast made while a peer's relay is stalled partway through its
// targets neither waits for that relay nor overtakes it at the targets the
// relay has not reached: the relay queues it once its own frame is queued for
// every target.
func TestFanout_ABroadcastDuringAStalledFanoutGoesOutAfterIt(t *testing.T) {
	r := newStalledRoom(t, true, false)
	wDoc := crdt.New(crdt.WithClientID(9))
	u := wDoc.GetText("u")
	wDoc.Transact(func(txn *crdt.Transaction) { u.Insert(txn, 0, "z", nil) })
	w := crdt.EncodeStateAsUpdateV1(wDoc, nil)

	returnsAtOnce(t, "BroadcastUpdate", func() error {
		return r.srv.BroadcastUpdate(context.Background(), "room", w)
	})
	_, during := r.stall.seen()
	r.release()

	assert.Empty(t, during, "nothing is offered to any peer while U1's fan-out is stalled")
	doc := r.docs[r.other]
	var seen []string
	for doc.GetText("u").ToString() != "z" {
		f, err := readFrameSeen(r.conns[r.other], 3*time.Second)
		require.NoError(t, err, "the broadcast arrives (after %q)", seen)
		if !f.document() {
			continue
		}
		_, err = ygsync.ApplySyncMessage(doc, f.body, nil)
		require.NoError(t, err)
		seen = append(seen, doc.GetText("t").ToString()+"|"+doc.GetText("u").ToString())
	}
	assert.Equal(t, []string{"a|", "a|z"}, seen, "%s receives U1, then the broadcast", r.other)
}

// guardedRoom serves a Hocuspocus-framed room whose document guards what a
// judged apply parks, and returns a predecessor p, text "P", and u, the text
// "U" that builds on it, which the room guards until p arrives.
func guardedRoom(t *testing.T, integratedOnly bool, observe func(origin any)) (s *ygws.Server, ts *httptest.Server, p, u []byte) {
	t.Helper()
	s = ygws.NewServer()
	s.HocuspocusFraming = true
	s.RelayIntegratedOnly = integratedOnly
	s.OnLoadDocument = func(_ context.Context, _ string, d *crdt.Doc) error {
		d.SetGuardedParking(true)
		d.SetJudgedOrigins(func(any) bool { return true })
		d.SetApplyCheck(func(any, *crdt.ApplyView) error { return nil })
		if observe != nil {
			d.OnUpdate(func(_ []byte, origin any) { observe(origin) })
		}
		return nil
	}
	ts = httptest.NewServer(s)
	t.Cleanup(ts.Close)
	w := crdt.New(crdt.WithClientID(10))
	p = textUpdate(w, "P")
	sv := w.StateVector()
	text := w.GetText("t")
	w.Transact(func(txn *crdt.Transaction) { text.Insert(txn, 1, "U", nil) })
	return s, ts, p, crdt.EncodeStateAsUpdateV1(w, sv)
}

// replicaTexts applies updates to a fresh document in order and returns its
// texts "t" and "x", joined by a slash, after each.
func replicaTexts(t *testing.T, updates [][]byte) []string {
	t.Helper()
	replica := crdt.New()
	var texts []string
	for _, update := range updates {
		require.NoError(t, crdt.ApplyUpdateV1(replica, update, nil))
		texts = append(texts, replica.GetText("t").ToString()+"/"+replica.GetText("x").ToString())
	}
	return texts
}

// A guarded landing is a commit of its own that the commit supplying its
// predecessor makes the room run, inside that commit's apply. Every peer is
// sent the two in the order the room committed them: the peer that did not
// send the predecessor receives its relay, then the landing, which builds on
// it, and not the landing first.
func TestFanout_ALandingFollowsTheCommitThatLandedIt(t *testing.T) {
	for _, integratedOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("integrated-only=%t", integratedOnly), func(t *testing.T) {
			s, ts, p, u := guardedRoom(t, integratedOnly, nil)
			sender := hpDial(t, ts, "room", false, crdt.New())
			other := hpDial(t, ts, "room", false, crdt.New())
			hpSend(t, other, "room", tagSync, ygsync.EncodeUpdate(u))
			require.Equal(t, []uint64{1}, syncStatuses(t, other, "room"))
			require.Equal(t, 1, s.GetDoc("room").PendingStats().Guarded)
			tagsUntilPong(t, sender, "room")

			hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(p))
			_, statuses := updatesUntilPong(t, sender, "room")
			require.Equal(t, []uint64{1}, statuses)
			require.Equal(t, "PU", s.GetDoc("room").GetText("t").ToString())

			updates, _ := updatesUntilPong(t, other, "room")
			assert.Equal(t, []string{"P/", "PU/"}, replicaTexts(t, updates), "the predecessor's relay, then the landing")
		})
	}
}

// An update Inject applies with no relay attached goes to every peer before
// the guarded landing its commit runs, which builds on it.
func TestFanout_AnInjectWithoutARelayGoesOutBeforeTheLandingItRan(t *testing.T) {
	for _, integratedOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("integrated-only=%t", integratedOnly), func(t *testing.T) {
			s, ts, p, u := guardedRoom(t, integratedOnly, nil)
			sender := hpDial(t, ts, "room", false, crdt.New())
			other := hpDial(t, ts, "room", false, crdt.New())
			hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(u))
			require.Equal(t, []uint64{1}, syncStatuses(t, sender, "room"))
			tagsUntilPong(t, other, "room")

			require.NoError(t, s.Inject(context.Background(), cluster.Inbound{Room: "room", Kind: cluster.KindSync, Data: p}))
			require.Equal(t, "PU", s.GetDoc("room").GetText("t").ToString())
			for name, conn := range map[string]*gws.Conn{"the sender of U": sender, "the other peer": other} {
				updates, _ := updatesUntilPong(t, conn, "room")
				assert.Equal(t, []string{"P/", "PU/"}, replicaTexts(t, updates), "%s receives the injected update, then the landing", name)
			}
		})
	}
}

// Two Inject calls of one room that run at once go out in the order the room
// committed them, a landing included. The first one's commit, X, stays inside
// its apply while an observer of it is held; the second one injects P, which
// supplies U's predecessor. X and P reach a peer while the first Inject is
// still held. The document runs U's landing only once no observer phase is
// under way, so it commits after the first Inject's observers return, and
// reaches the peer after X and P.
func TestFanout_TwoInjectsAtOnceGoOutInCommitOrder(t *testing.T) {
	var arm atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	free := func() { once.Do(func() { close(release) }) }
	s, ts, p, u := guardedRoom(t, true, func(any) {
		if arm.CompareAndSwap(true, false) {
			close(entered)
			<-release
		}
	})
	sender := hpDial(t, ts, "room", false, crdt.New())
	other := hpDial(t, ts, "room", false, crdt.New())
	hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(u))
	require.Equal(t, []uint64{1}, syncStatuses(t, sender, "room"))
	tagsUntilPong(t, other, "room")

	xDoc := crdt.New(crdt.WithClientID(30))
	xText := xDoc.GetText("x")
	xDoc.Transact(func(txn *crdt.Transaction) { xText.Insert(txn, 0, "X", nil) })
	x := crdt.EncodeStateAsUpdateV1(xDoc, nil)
	first := make(chan error, 1)
	t.Cleanup(free)
	arm.Store(true)
	go func() {
		first <- s.Inject(context.Background(), cluster.Inbound{Room: "room", Kind: cluster.KindSync, Data: x})
	}()
	<-entered

	require.NoError(t, s.Inject(context.Background(), cluster.Inbound{Room: "room", Kind: cluster.KindSync, Data: p}))
	held, _ := updatesUntilPong(t, other, "room")
	free()
	require.NoError(t, <-first)
	after, _ := updatesUntilPong(t, other, "room")
	assert.Equal(t, []string{"/X", "P/X"}, replicaTexts(t, held), "X, then P, while the first Inject is still held")
	assert.Equal(t, []string{"/X", "P/X", "PU/X"}, replicaTexts(t, append(held, after...)), "then the landing")
}

// Apply's commit goes out before an update an embedder builds on it and
// broadcasts before Apply returns: inside fn, after transact commits "A", the
// embedder applies D, which inserts after it, and passes D to BroadcastUpdate.
func TestFanout_AnApplyGoesOutBeforeAnUpdateBuiltOnIt(t *testing.T) {
	srv := ygws.NewServer()
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	watcherDoc := crdt.New(crdt.WithClientID(20))
	watcher := joinRoom(t, ts, watcherDoc)

	err := srv.Apply(context.Background(), "room", func(doc *crdt.Doc, transact func(func(*crdt.Transaction))) {
		txt := doc.GetText("t")
		transact(func(txn *crdt.Transaction) { txt.Insert(txn, 0, "A", nil) })
		replica := crdt.New(crdt.WithClientID(40))
		require.NoError(t, crdt.ApplyUpdateV1(replica, crdt.EncodeStateAsUpdateV1(doc, nil), nil))
		d := textEdit(replica, "D")
		require.NoError(t, crdt.ApplyUpdateV1(doc, d, "embedder"))
		require.NoError(t, srv.BroadcastUpdate(context.Background(), "room", d))
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"A", "AD"}, textsUntil(t, watcher, watcherDoc, "AD"), "Apply's commit, then the update built on it")
}

// hookedRoom is a y-websocket room whose OnPeerUpdate records each peer's
// origin by its name, and whose document has an update observer an embedder
// registered on load, ahead of the server's.
type hookedRoom struct {
	mu      sync.Mutex
	origins map[string]any
	docs    map[string]*crdt.Doc
	conns   map[string]*gws.Conn
}

func (h *hookedRoom) origin(who string) any {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.origins[who]
}

func newHookedRoom(t *testing.T, observe func(origin any), who ...string) *hookedRoom {
	t.Helper()
	h := &hookedRoom{origins: map[string]any{}, docs: map[string]*crdt.Doc{}, conns: map[string]*gws.Conn{}}
	srv := ygws.NewServer()
	srv.RelayIntegratedOnly = true
	srv.OnLoadDocument = func(_ context.Context, _ string, doc *crdt.Doc) error {
		doc.OnUpdate(func(_ []byte, origin any) { observe(origin) })
		return nil
	}
	srv.OnPeerUpdate = func(info ygws.PeerUpdateInfo, apply func() error) error {
		name, _ := info.Context.Value(sendHookContextKey{}).(string)
		h.mu.Lock()
		h.origins[name] = info.Origin
		h.mu.Unlock()
		return apply()
	}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		name := req.URL.Query().Get("who")
		srv.ServeHTTP(w, req.WithContext(context.WithValue(req.Context(), sendHookContextKey{}, name)))
	}))
	t.Cleanup(ts.Close)
	for i, name := range who {
		h.docs[name] = crdt.New(crdt.WithClientID(crdt.ClientID(10 + i)))
		h.conns[name] = joinAs(t, ts, name, h.docs[name])
	}
	return h
}

// An update whose apply panics after its commit, here because an embedder's
// observer of the commit panics, still goes to the room's other peers: the
// room keeps it, and the peers need it for whatever builds on it.
func TestFanout_AnUpdateWhoseApplyPanicsAfterItsCommitStillGoesOut(t *testing.T) {
	var h *hookedRoom
	h = newHookedRoom(t, func(origin any) {
		if origin == h.origin("x") {
			panic("the observer fails")
		}
	}, "x", "z")
	q := textEdit(h.docs["x"], "q")
	require.NoError(t, h.conns["x"].WriteMessage(gws.BinaryMessage, joinFrame(false, "room", tagSync, ygsync.EncodeUpdate(q))))
	assert.Equal(t, []string{"q"}, textsUntil(t, h.conns["z"], h.docs["z"], "q"), "Z receives X's committed update")
}

// Under RelayIntegratedOnly the sender of an update whose apply drained the
// room's pending queue receives that commit's relay, which carries what it
// landed, and it does as soon as the room's log is drained, even while an
// observer of that commit holds the sender's own apply. A parks "cd" behind
// B's "ab"; B sends "ab", and an embedder observer of B's commit is held; C's
// update then drains the log, and B receives "abcd".
func TestFanout_TheSenderGetsWhatItsCommitDrainedWhileItsApplyIsHeld(t *testing.T) {
	var (
		h    *hookedRoom
		arm  atomic.Bool
		once sync.Once
	)
	entered, release := make(chan struct{}), make(chan struct{})
	free := func() { once.Do(func() { close(release) }) }
	h = newHookedRoom(t, func(origin any) {
		if origin == h.origin("b") && arm.CompareAndSwap(true, false) {
			close(entered)
			<-release
		}
	}, "a", "b", "c")
	t.Cleanup(free)
	x := textEdit(h.docs["b"], "ab")
	require.NoError(t, crdt.ApplyUpdateV1(h.docs["a"], x, nil))
	s := textEdit(h.docs["a"], "cd")
	require.NoError(t, h.conns["a"].WriteMessage(gws.BinaryMessage, joinFrame(false, "room", tagSync, ygsync.EncodeUpdate(s))))
	framesBeforePong(t, h.conns["a"])

	arm.Store(true)
	require.NoError(t, h.conns["b"].WriteMessage(gws.BinaryMessage, joinFrame(false, "room", tagSync, ygsync.EncodeUpdate(x))))
	<-entered
	cDoc := h.docs["c"]
	cText := cDoc.GetText("x")
	sv := cDoc.StateVector()
	cDoc.Transact(func(txn *crdt.Transaction) { cText.Insert(txn, 0, "y", nil) })
	y := crdt.EncodeStateAsUpdateV1(cDoc, sv)
	require.NoError(t, h.conns["c"].WriteMessage(gws.BinaryMessage, joinFrame(false, "room", tagSync, ygsync.EncodeUpdate(y))))

	texts := textsUntil(t, h.conns["b"], h.docs["b"], "abcd")
	free()
	assert.Equal(t, "abcd", texts[len(texts)-1], "B receives its own commit's relay with A's landed text")
}

// applyDocFrames applies to doc every document frame conn is sent before the
// Pong that answers a Ping.
func applyDocFrames(t *testing.T, conn *gws.Conn, doc *crdt.Doc) {
	t.Helper()
	for _, f := range framesBeforePong(t, conn) {
		if f.document() {
			_, err := ygsync.ApplySyncMessage(doc, f.body, nil)
			require.NoError(t, err)
		}
	}
}

// Apply returns ErrUpdateTooLarge exactly when the room held back a frame of
// its commits for being longer than MaxUpdateBytes. A BroadcastUpdate inside
// fn drains the room's log, so fn's commits before and after it go out as two
// frames, each measured on its own.
func TestFanout_AnApplyIsTooLargeOnlyWhenAFrameOfItIsHeldBack(t *testing.T) {
	for _, tc := range []struct {
		name          string
		first, second int // the characters each transact inserts
		tooLarge      bool
	}{
		{name: "each frame fits, both together would not", first: 60, second: 60},
		{name: "the second frame does not fit", first: 5, second: 200, tooLarge: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := ygws.NewServer()
			srv.MaxUpdateBytes = 100
			ts := httptest.NewServer(srv)
			t.Cleanup(ts.Close)
			watcherDoc := crdt.New(crdt.WithClientID(20))
			watcher := joinRoom(t, ts, watcherDoc)
			bDoc := crdt.New(crdt.WithClientID(50))
			bText := bDoc.GetText("b")
			bDoc.Transact(func(txn *crdt.Transaction) { bText.Insert(txn, 0, "b", nil) })
			b := crdt.EncodeStateAsUpdateV1(bDoc, nil)

			err := srv.Apply(context.Background(), "room", func(doc *crdt.Doc, transact func(func(*crdt.Transaction))) {
				txt := doc.GetText("t")
				transact(func(txn *crdt.Transaction) { txt.Insert(txn, 0, strings.Repeat("x", tc.first), nil) })
				require.NoError(t, crdt.ApplyUpdateV1(doc, b, "embedder"))
				require.NoError(t, srv.BroadcastUpdate(context.Background(), "room", b))
				transact(func(txn *crdt.Transaction) { txt.Insert(txn, tc.first, strings.Repeat("y", tc.second), nil) })
			})
			applyDocFrames(t, watcher, watcherDoc)
			want := strings.Repeat("x", tc.first) + strings.Repeat("y", tc.second)
			if tc.tooLarge {
				assert.ErrorIs(t, err, ygws.ErrUpdateTooLarge)
				want = strings.Repeat("x", tc.first)
			} else {
				assert.NoError(t, err, "every frame of fn's commits was sent")
			}
			assert.Equal(t, want, watcherDoc.GetText("t").ToString(), "the watcher holds the frames that fit")
			assert.Equal(t, "b", watcherDoc.GetText("b").ToString())
		})
	}
}

// Inject returns ErrUpdateTooLarge exactly when the room held back the frame
// of what it kept, measured as that frame is: an update long only for what
// the room held already goes out, and the part a failed apply kept that is
// too long to send is reported beside the apply's error.
func TestFanout_AnInjectIsTooLargeOnlyWhenItsFrameIsHeldBack(t *testing.T) {
	setup := func(t *testing.T) (*ygws.Server, *gws.Conn, *crdt.Doc) {
		srv := ygws.NewServer()
		srv.MaxUpdateBytes = 100
		ts := httptest.NewServer(srv)
		t.Cleanup(ts.Close)
		watcherDoc := crdt.New(crdt.WithClientID(20))
		return srv, joinRoom(t, ts, watcherDoc), watcherDoc
	}
	inject := func(srv *ygws.Server, data []byte) error {
		return srv.Inject(context.Background(), cluster.Inbound{Room: "room", Kind: cluster.KindSync, Data: data})
	}

	t.Run("the room held most of it", func(t *testing.T) {
		srv, watcher, watcherDoc := setup(t)
		d := crdt.New(crdt.WithClientID(60))
		require.NoError(t, inject(srv, textEdit(d, strings.Repeat("a", 80))))
		textEdit(d, strings.Repeat("b", 30))
		whole := crdt.EncodeStateAsUpdateV1(d, nil)
		require.Greater(t, len(whole), srv.MaxUpdateBytes, "the update as sent is too long")
		assert.NoError(t, inject(srv, whole), "what the room kept of it fits, and goes out")
		applyDocFrames(t, watcher, watcherDoc)
		assert.Equal(t, strings.Repeat("a", 80)+strings.Repeat("b", 30), watcherDoc.GetText("t").ToString())
	})

	t.Run("a failed apply kept a part too long to send", func(t *testing.T) {
		srv, watcher, watcherDoc := setup(t)
		d := crdt.New(crdt.WithClientID(1))
		text := d.GetText("t")
		d.Transact(func(txn *crdt.Transaction) { text.Insert(txn, 0, "hello", nil) })
		require.NoError(t, inject(srv, crdt.EncodeStateAsUpdateV1(d, nil)))
		sv := d.StateVector()
		d.Transact(func(txn *crdt.Transaction) {
			text.Insert(txn, 5, strings.Repeat("z", 200), nil)
			text.Delete(txn, 1, 2)
		})
		whole := crdt.EncodeStateAsUpdateV1(d, sv)
		err := inject(srv, whole[:len(whole)-1]) // its struct integrates, then its delete set fails to decode
		require.ErrorIs(t, err, ygws.ErrUpdateTooLarge)
		assert.NotEqual(t, ygws.ErrUpdateTooLarge, err, "the apply's own error is kept beside it")
		assert.Equal(t, 205, srv.GetDoc("room").GetText("t").Len(), "the room keeps the part that integrated")
		applyDocFrames(t, watcher, watcherDoc)
		assert.Equal(t, "hello", watcherDoc.GetText("t").ToString(), "the part is not sent")
	})
}
