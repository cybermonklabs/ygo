package websocket_test

import (
	"context"
	"sync/atomic"
	"testing"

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
// 0, since the room now holds content no store holds. The control, whose
// embedder commit's events are built and stored, has the edit answered 1.
func TestInteg_AnswerOnceStored_ACommitWhoseEventsCannotBeBuiltHoldsBackNoLaterAnswer(t *testing.T) {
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
			embedderText := room.GetText("embedder")
			commit := func() {
				room.Transact(func(txn *crdt.Transaction) { embedderText.Insert(txn, 0, "e", nil) }, unbuiltOrigin{})
			}

			if tc.unbuilt {
				var once atomic.Bool
				t.Cleanup(seam.Set("crdt.buildPhase2", func(origin any) {
					if _, ok := origin.(unbuiltOrigin); ok && once.CompareAndSwap(false, true) {
						panic("events not built")
					}
				}))
				require.PanicsWithValue(t, "events not built", commit, "the commit's events were not built")
			} else {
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
