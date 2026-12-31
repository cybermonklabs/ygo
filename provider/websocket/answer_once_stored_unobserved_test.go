package websocket_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/internal/seam"
	ygws "github.com/reearth/ygo/provider/websocket"
	ygsync "github.com/reearth/ygo/sync"
)

// unbuiltOrigin is the origin of the one commit whose observer events the
// seam fails to build.
type unbuiltOrigin struct{}

// A commit whose observer events cannot be built - an embedder's commit on the
// room's document, which a seam makes the building of panic once - changes the
// document but runs no OnUpdate observer, so the room's persistence never
// stores it. Under AnswerOnceStored it holds back no later answer: a peer's
// edit after it is answered once the edit's own store is done, and answered
// 0, since the room now holds content no store holds. So is one after a commit
// whose update cannot be built, for a value that the embedder changed after it
// set it. The control, whose embedder commit's events are built and stored, has
// the edit answered 1.
func TestInteg_AnswerOnceStored_ACommitWhoseEventsCannotBeBuiltHoldsBackNoLaterAnswer(t *testing.T) {
	for name, tc := range map[string]struct {
		unbuilt     bool
		unencodable bool
		want        uint64
	}{
		"events not built":      {unbuilt: true, want: 0},
		"update not built":      {unencodable: true, want: 0},
		"control: events built": {unbuilt: false, want: 1},
	} {
		t.Run(name, func(t *testing.T) {
			gate := newGatedStore()
			docs := make(chan *crdt.Doc, 1)
			srv, ts := storeServer(t, storedGate{gate}, gate, func(srv *ygws.Server) {
				srv.AnswerOnceStored = true
				srv.OnLoadDocument = func(_ context.Context, _ string, doc *crdt.Doc) error {
					docs <- doc
					return nil
				}
			})
			editorDoc := crdt.New(crdt.WithClientID(7))
			editor := hpDial(t, ts, "room", false, editorDoc)
			room := <-docs
			embedderText, embedderMap := room.GetText("embedder"), room.GetMap("embedder map")
			commit := func() {
				room.Transact(func(txn *crdt.Transaction) {
					embedderText.Insert(txn, 0, "e", nil)
					if tc.unencodable {
						value := map[string]any{}
						embedderMap.Set(txn, "a", value)
						value["no update holds it"] = func() {}
					}
				}, unbuiltOrigin{})
			}

			switch {
			case tc.unencodable:
				require.Panics(t, commit, "the commit's update was not built")
			case tc.unbuilt:
				var once atomic.Bool
				t.Cleanup(seam.Set("crdt.buildPhase2", func(origin any) {
					if _, ok := origin.(unbuiltOrigin); ok && once.CompareAndSwap(false, true) {
						panic("events not built")
					}
				}))
				require.PanicsWithValue(t, "events not built", commit, "the commit's events were not built")
			default:
				commit()
				gate.waitStore(t)
				gate.release <- storeVerdict{stored: true}
			}
			require.Equal(t, "e", srv.GetDoc("room").GetText("embedder").ToString(), "the commit stands")

			hpSend(t, editor, "room", tagSync, ygsync.EncodeUpdate(textUpdate(editorDoc, "x")))
			gate.waitStore(t)
			assert.Empty(t, syncStatuses(t, editor, "room"), "the edit waits for its own store")
			gate.release <- storeVerdict{stored: true}
			assert.Equal(t, []uint64{tc.want}, statusesFor(t, editor, 1), "the edit is answered once it is stored")
		})
	}
}

// An answer already waiting when a commit whose observer events cannot be
// built lands goes out 0 once its own store is done: the room holds content
// no store holds from that commit on, and an answer whose verdict is read
// after it is logged does not say 1. Peer A's edit waits for its store; an
// embedder's commit B, whose events the seam fails to build, lands; A's store
// is released as stored, and nothing else commits or asks for an answer in
// between. The control, whose B's events are built, answers A 1.
func TestInteg_AnswerOnceStored_AWaitingAnswerAfterACommitWhoseEventsCannotBeBuiltIsZero(t *testing.T) {
	for name, tc := range map[string]struct {
		unbuilt bool
		want    uint64
	}{
		"events not built":      {unbuilt: true, want: 0},
		"control: events built": {unbuilt: false, want: 1},
	} {
		t.Run(name, func(t *testing.T) {
			gate := newGatedStore()
			docs := make(chan *crdt.Doc, 1)
			_, ts := storeServer(t, storedGate{gate}, gate, func(srv *ygws.Server) {
				srv.AnswerOnceStored = true
				srv.OnLoadDocument = func(_ context.Context, _ string, doc *crdt.Doc) error {
					docs <- doc
					return nil
				}
			})
			editorDoc := crdt.New(crdt.WithClientID(7))
			editor := hpDial(t, ts, "room", false, editorDoc)
			room := <-docs
			embedderText := room.GetText("embedder")

			hpSend(t, editor, "room", tagSync, ygsync.EncodeUpdate(textUpdate(editorDoc, "a")))
			gate.waitStore(t)
			require.Empty(t, syncStatuses(t, editor, "room"), "A's answer waits for its store")

			commit := func() {
				room.Transact(func(txn *crdt.Transaction) { embedderText.Insert(txn, 0, "b", nil) }, unbuiltOrigin{})
			}
			if tc.unbuilt {
				var once atomic.Bool
				t.Cleanup(seam.Set("crdt.buildPhase2", func(origin any) {
					if _, ok := origin.(unbuiltOrigin); ok && once.CompareAndSwap(false, true) {
						panic("events not built")
					}
				}))
				require.PanicsWithValue(t, "events not built", commit, "B's events were not built")
			} else {
				commit()
			}

			gate.release <- storeVerdict{stored: true}
			assert.Equal(t, []uint64{tc.want}, statusesFor(t, editor, 1), "A's answer once A is stored")
		})
	}
}

// An answer that is ready but owed behind a resync still being built goes out
// 0 when a commit whose observer events cannot be built lands before the
// resync goes out: its verdict is read again as it goes out, after the commit
// is logged, so it does not say 1, whichever path releases it. A resync's
// place in the peer's answers is taken, and held (ygws.HoldResync); the peer
// resends what the room holds, which commits nothing and is ready applied at
// once, behind it; an embedder's commit B, whose events the seam fails to
// build, lands; then the resync goes out, and the answer after it. Nothing
// else commits or asks between B and the resync. The control, whose B's
// events are built, answers 1.
func TestInteg_AnswerOnceStored_AnAnswerOwedBehindAResyncAfterACommitWhoseEventsCannotBeBuiltIsZero(t *testing.T) {
	for name, tc := range map[string]struct {
		unbuilt bool
		want    string
	}{
		"events not built":      {unbuilt: true, want: "status:0"},
		"control: events built": {unbuilt: false, want: "status:1"},
	} {
		t.Run(name, func(t *testing.T) {
			gate := newGatedStore()
			origins := make(chan any, 1)
			srv, ts := storeServer(t, storedGate{gate}, gate, func(srv *ygws.Server) {
				srv.AnswerOnceStored = true
				originHook(origins)(srv)
			})
			editorDoc := crdt.New(crdt.WithClientID(7))
			editor := hpDial(t, ts, "room", false, editorDoc)
			edit := textUpdate(editorDoc, "a")
			hpSend(t, editor, "room", tagSync, ygsync.EncodeUpdate(edit))
			gate.waitStore(t)
			gate.release <- storeVerdict{stored: true}
			require.Equal(t, []uint64{1}, statusesFor(t, editor, 1), "the edit is stored and answered")
			origin := <-origins

			resolve := ygws.HoldResync(origin)
			hpSend(t, editor, "room", tagSync, ygsync.EncodeUpdate(edit))
			require.Eventually(t, func() bool {
				owed, ready := ygws.PeerAnswersOwed(origin)
				return owed == 2 && ready == 1
			}, 5*time.Second, time.Millisecond, "the resend's answer is ready behind the held resync")

			room := srv.GetDoc("room")
			embedderText := room.GetText("embedder")
			commit := func() {
				room.Transact(func(txn *crdt.Transaction) { embedderText.Insert(txn, 0, "b", nil) }, unbuiltOrigin{})
			}
			if tc.unbuilt {
				var once atomic.Bool
				t.Cleanup(seam.Set("crdt.buildPhase2", func(origin any) {
					if _, ok := origin.(unbuiltOrigin); ok && once.CompareAndSwap(false, true) {
						panic("events not built")
					}
				}))
				require.PanicsWithValue(t, "events not built", commit, "B's events were not built")
			} else {
				commit()
				gate.waitStore(t)
			}

			resolve()
			events, _ := syncEvents(t, editor, 2)
			assert.Equal(t, []string{"step1", tc.want}, events, "the resync, then the answer owed behind it")
			if !tc.unbuilt {
				gate.release <- storeVerdict{stored: true}
			}
		})
	}
}
