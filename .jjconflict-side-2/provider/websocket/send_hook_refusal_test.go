package websocket_test

import (
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/encoding"
	ygws "github.com/reearth/ygo/provider/websocket"
	ygsync "github.com/reearth/ygo/sync"
)

// statelessPayload reads the payload of a Stateless frame's body.
func statelessPayload(t *testing.T, body []byte) string {
	t.Helper()
	payload, err := encoding.NewDecoder(body).ReadVarString()
	require.NoError(t, err)
	return payload
}

// A peer whose update OnPeerUpdate refuses with a PeerClose that carries
// Stateless reads that message before the close, also while OnPeerSend holds
// a document message for it: the message goes ahead of the held messages, and
// the close drops them unsent, the refusal's own SyncStatus among them. So
// the peer reads the refusal's message and the close, and never the held
// update. Both refusal paths: the answer sent at once, and AnswerOnceStored's
// answer queue.
func TestUnit_Server_OnPeerSend_ARefusalsStatelessPassesHeldMessages(t *testing.T) {
	for _, tc := range []struct {
		name   string
		server func() *ygws.Server
	}{
		{name: "answered at once", server: ygws.NewServer},
		{name: "AnswerOnceStored", server: func() *ygws.Server {
			store := newGatedStore()
			store.once.Do(func() { close(store.open) }) // every store returns at once, stored
			srv := ygws.NewServerWithPersistence(storedGate{store})
			srv.AnswerOnceStored = true
			return srv
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			t.Cleanup(func() { close(release) }) // after the close: nothing left to send
			ws := serveWho(t, tc.server(), func(srv *ygws.Server) {
				srv.OnPeerSend = holdFirst("b", ygws.PeerSendUpdate, release)
				srv.OnPeerUpdate = func(info ygws.PeerUpdateInfo, apply func() error) error {
					if who, _ := info.Context.Value(sendHookContextKey{}).(string); who == "b" {
						return &ygws.PeerClose{Code: 4413, Reason: "refused", Stateless: "refused:8:0"}
					}
					return apply()
				}
			})
			a := ws.join(t, "a")
			b := ws.join(t, "b")

			hpSendUpdate(t, a, textEdit(crdt.New(crdt.WithClientID(7)), "a"))
			hpFramesBeforePong(t, a) // a's update is relayed to b, and held, before a's Pong
			hpSendUpdate(t, b, textEdit(crdt.New(crdt.WithClientID(8)), "b"))

			var tags []uint64
			var stateless []string
			for {
				f, err := hpReadSeen(b, 3*time.Second)
				if err != nil {
					var closed *gws.CloseError
					require.ErrorAs(t, err, &closed, "b is closed")
					assert.Equal(t, 4413, closed.Code)
					break
				}
				tags = append(tags, f.tag)
				if f.tag == tagStateless {
					stateless = append(stateless, statelessPayload(t, f.body))
				}
			}
			assert.Equal(t, []string{"refused:8:0"}, stateless, "b reads the refusal's message before the close")
			assert.Equal(t, []uint64{tagStateless}, tags,
				"and nothing else: the held update and the refusal's SyncStatus, which keeps its place behind it, are dropped")
		})
	}
}

// A Stateless message that is no refusal's keeps its place behind the
// messages its peer holds: a BroadcastStateless relayed to a peer that holds
// an update reaches it only after that update.
func TestUnit_Server_OnPeerSend_ARelayedStatelessKeepsItsPlaceBehindHeldOnes(t *testing.T) {
	release := make(chan struct{})
	ws := newWhoServer(t, holdFirst("b", ygws.PeerSendUpdate, release))
	a := ws.join(t, "a")
	b := ws.join(t, "b")

	update := textEdit(crdt.New(crdt.WithClientID(7)), "a")
	hpSendUpdate(t, a, update)
	hpSend(t, a, "room", tagBroadcastStateless, encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarString("hello")
	}))
	hpFramesBeforePong(t, a) // the update and the Stateless are relayed to b before a's Pong
	assert.Empty(t, hpFramesBeforePong(t, b), "the relayed Stateless waits behind the held update; the Pong passes")

	close(release)
	var got []frameSeen
	for len(got) < 2 {
		f, err := hpReadSeen(b, 3*time.Second)
		require.NoError(t, err)
		got = append(got, f)
	}
	require.True(t, got[0].document(), "the held update first")
	_, u, err := ygsync.ReadSyncMessage(got[0].body)
	require.NoError(t, err)
	assert.Equal(t, update, u)
	require.Equal(t, tagStateless, got[1].tag, "then the relayed Stateless")
	assert.Equal(t, "hello", statelessPayload(t, got[1].body))
}
