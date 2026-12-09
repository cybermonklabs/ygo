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

// Under AnswerOnceStored, a commit whose observed text's event cannot be built
// - an embedder's commit, which a seam makes the text's prepareFire panic for
// once - still runs every other observer, the room's persistence included: the
// commit is stored, nothing marks it unobserved, and the room answers on as
// before, a peer's edit 1 once its own store is done. Only a panic elsewhere
// in building the events leaves a commit unobserved, which the room settles as
// not stored (TestInteg_AnswerOnceStored_ACommitWhoseEventsCannotBeBuiltHoldsBackNoLaterAnswer).
func TestInteg_AnswerOnceStored_ACommitWhoseTextEventCannotBeBuiltIsStoredAndAnswersStayOne(t *testing.T) {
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
	text := room.GetText("embedder")
	text.Observe(func(crdt.YTextEvent) {})
	var once atomic.Bool
	t.Cleanup(seam.Set("crdt.YText.prepareFire", func(origin any) {
		if _, ok := origin.(textEventOrigin); ok && once.CompareAndSwap(false, true) {
			panic("text event not built")
		}
	}))

	require.PanicsWithValue(t, "text event not built", func() {
		room.Transact(func(txn *crdt.Transaction) { text.Insert(txn, 0, "e", nil) }, textEventOrigin{})
	}, "the panic reaches the embedder")
	stored := gate.waitStore(t)
	replay := crdt.New()
	require.NoError(t, crdt.ApplyUpdateV1(replay, stored, nil))
	require.Equal(t, "e", replay.GetText("embedder").ToString(), "the store that began holds the commit")
	gate.release <- storeVerdict{stored: true}

	hpSend(t, editor, "room", tagSync, ygsync.EncodeUpdate(textUpdate(editorDoc, "x")))
	gate.waitStore(t)
	assert.Empty(t, syncStatuses(t, editor, "room"), "the edit waits for its own store")
	gate.release <- storeVerdict{stored: true}
	assert.Equal(t, []uint64{1}, statusesFor(t, editor, 1), "the edit is answered 1 once it is stored")
}
