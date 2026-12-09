package websocket_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
	ygws "github.com/reearth/ygo/provider/websocket"
	ygsync "github.com/reearth/ygo/sync"
)

// A frame whose apply only parks - structs or a deletion whose predecessors
// the room lacks - changes nothing the room's persistence stores: the
// document logs its commit with the empty update, and calls no OnUpdate
// observer, so no store, for it. Under AnswerOnceStored the frame is answered
// at once, as a frame that commits nothing with no store running is, and it
// holds back no later answer: an edit right after it is answered once its own
// store is done, and not before.
func TestInteg_AnswerOnceStored_AFrameThatOnlyParksHoldsBackNoLaterAnswer(t *testing.T) {
	for name, tc := range map[string]struct {
		update func(*testing.T) []byte
		parked func(crdt.PendingStats) int
	}{
		"parked structs": {
			update: func(t *testing.T) []byte { return parkingUpdate(t, 2) },
			parked: func(s crdt.PendingStats) int { return s.Items },
		},
		"parked deletion": {
			update: func(*testing.T) []byte { return missingDeleteRanges(98, 2) },
			parked: func(s crdt.PendingStats) int { return s.DeleteRanges },
		},
	} {
		t.Run(name, func(t *testing.T) {
			gate := newGatedStore()
			srv, ts := storeServer(t, storedGate{gate}, gate, func(srv *ygws.Server) { srv.AnswerOnceStored = true })
			editorDoc := crdt.New(crdt.WithClientID(7))
			editor := hpDial(t, ts, "room", false, editorDoc)

			hpSend(t, editor, "room", tagSync, ygsync.EncodeUpdate(tc.update(t)))
			assert.Equal(t, []uint64{1}, syncStatuses(t, editor, "room"), "the frame that only parked is answered")
			require.Positive(t, tc.parked(srv.GetDoc("room").PendingStats()), "the frame parked")

			hpSend(t, editor, "room", tagSync, ygsync.EncodeUpdate(textUpdate(editorDoc, "x")))
			gate.waitStore(t)
			assert.Empty(t, syncStatuses(t, editor, "room"), "the edit after it waits for its own store")
			gate.release <- storeVerdict{stored: true}
			assert.Equal(t, []uint64{1}, statusesFor(t, editor, 1), "the edit is answered once it is stored")
			assert.Equal(t, "x", srv.GetDoc("room").GetText("t").ToString())
		})
	}
}
