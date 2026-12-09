package websocket_test

import (
	"context"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/internal/seam"
	ygws "github.com/reearth/ygo/provider/websocket"
)

// textEventOrigin is the origin of the one commit whose text event the seam
// fails to build.
type textEventOrigin struct{}

// A commit whose observed text's event cannot be built - an embedder's
// commit on the room's document, which a seam makes the text's prepareFire
// panic for once - still runs the document's other observers, so the room's
// persistence stores it, and the panic reaches the embedder afterwards. The
// text's own observer does not run.
func TestInteg_ACommitWhoseTextEventCannotBeBuiltIsStored(t *testing.T) {
	adapter := &recordingAdapter{}
	docs := make(chan *crdt.Doc, 1)
	srv := ygws.NewServerWithPersistence(adapter)
	srv.HocuspocusFraming = true
	srv.PersistCoalesceWindow = -1
	srv.OnLoadDocument = func(_ context.Context, _ string, doc *crdt.Doc) error {
		docs <- doc
		return nil
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)

	hpDial(t, ts, "room", false, crdt.New(crdt.WithClientID(6)))
	room := <-docs
	text := room.GetText("e")
	var textEvents atomic.Int32
	text.Observe(func(crdt.YTextEvent) { textEvents.Add(1) })
	var once atomic.Bool
	t.Cleanup(seam.Set("crdt.YText.prepareFire", func(origin any) {
		if _, ok := origin.(textEventOrigin); ok && once.CompareAndSwap(false, true) {
			panic("text event not built")
		}
	}))

	require.PanicsWithValue(t, "text event not built", func() {
		room.Transact(func(txn *crdt.Transaction) { text.Insert(txn, 0, "e", nil) }, textEventOrigin{})
	}, "the panic reaches the embedder")
	assert.Equal(t, int32(0), textEvents.Load(), "the text's own observer does not run")

	require.Eventually(t, func() bool { return len(adapter.stored()) == 1 }, 5*time.Second, 5*time.Millisecond,
		"the room's persistence stores the commit")
	replay := crdt.New()
	require.NoError(t, crdt.ApplyUpdateV1(replay, adapter.stored()[0], nil))
	assert.Equal(t, "e", replay.GetText("e").ToString(), "the stored update holds the commit")
}
