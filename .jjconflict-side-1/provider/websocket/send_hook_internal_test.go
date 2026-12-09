package websocket

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
	ygsync "github.com/reearth/ygo/sync"
)

// heldTestPeer is a peer with no connection, enough for the held list: a
// write queue of queueSize frames and a byte budget, on a server whose
// OnPeerSend answers with *wait.
func heldTestPeer(t *testing.T, queueSize int, wait *<-chan struct{}) *peer {
	t.Helper()
	s := NewServer()
	s.OnPeerSend = func(PeerSendInfo) <-chan struct{} { return *wait }
	return &peer{
		server:      s,
		room:        &room{doc: crdt.New()},
		roomName:    "room",
		writeCh:     make(chan []byte, queueSize),
		heldKick:    make(chan struct{}, 1),
		writeBudget: 1 << 20,
		ctx:         context.Background(),
	}
}

// A held message is charged to the byte budget when it is held, and a close
// drops it and uncharges it; from then on the peer holds nothing more, while
// a message the hook lets go is still queued.
func TestUnit_Peer_ACloseDropsAndUnchargesHeldMessages(t *testing.T) {
	open := make(<-chan struct{})
	wait := open
	p := heldTestPeer(t, 4, &wait)
	frame := syncFrame(make([]byte, 40))

	p.wmu.Lock()
	defer p.wmu.Unlock()
	require.False(t, p.offerLocked(frame, nil, peerSendKindOfFrame), "held, not queued now")
	require.Len(t, p.held, 1)
	assert.Equal(t, int64(len(frame)), p.queuedBytes, "charged when held")
	select {
	case <-p.heldKick:
	default:
		t.Fatal("runWriter is woken for the first held message")
	}

	p.closeHeldLocked()
	assert.Empty(t, p.held, "a close drops the held message")
	assert.Zero(t, p.queuedBytes, "and uncharges it")

	assert.False(t, p.offerLocked(frame, nil, peerSendKindOfFrame), "a closing peer holds nothing more")
	assert.Empty(t, p.held)
	assert.Zero(t, p.queuedBytes)

	wait = nil
	assert.True(t, p.offerLocked(frame, nil, peerSendKindOfFrame), "a message the hook lets go is still queued")
}

// A released message moves into the write queue whole, in order, only once
// the queue has room for all its frames.
func TestUnit_Peer_AReleasedMessageMovesWholeOnceItFits(t *testing.T) {
	released := make(chan struct{})
	close(released)
	var wait <-chan struct{} = released
	p := heldTestPeer(t, 4, &wait)
	series := [][]byte{syncFrame([]byte{byte(ygsync.MsgUpdate), 1}), syncFrame([]byte{byte(ygsync.MsgUpdate), 2}), syncFrame([]byte{byte(ygsync.MsgSyncStep2), 3})}

	p.wmu.Lock()
	defer p.wmu.Unlock()
	p.writeCh <- []byte("a")
	p.writeCh <- []byte("b")
	require.False(t, p.offerLocked(nil, series, peerSendKindOfFrame), "held")
	p.releaseReadyLocked()
	require.Len(t, p.held, 1, "two free slots cannot take three frames")
	assert.Len(t, p.writeCh, 2, "nothing of the message is queued")

	<-p.writeCh
	p.releaseReadyLocked()
	assert.Empty(t, p.held, "three free slots take the whole message")
	require.Len(t, p.writeCh, 4)
	assert.Equal(t, []byte("b"), <-p.writeCh)
	for i, f := range series {
		assert.Equal(t, f, <-p.writeCh, "frame %d in order", i)
	}
	assert.Equal(t, uint64(3), p.enqueued, "each moved frame is numbered for the budget's credit")
}

// A refusal's Stateless message, offered as PeerSendRefusal, goes ahead of a
// held message when the hook lets it go, and the hook is told its kind; the
// same bytes offered by their own kind, PeerSendOther, keep their place
// behind the held message, as every message but awareness, a Pong and an Auth
// answer does. A refusal's message the hook holds is held like any other.
func TestUnit_Peer_ARefusalStatelessGoesAheadOfHeldMessages(t *testing.T) {
	open := make(<-chan struct{})
	wait := open
	p := heldTestPeer(t, 8, &wait)
	var kinds []PeerSendKind
	p.server.OnPeerSend = func(info PeerSendInfo) <-chan struct{} {
		kinds = append(kinds, info.Kind)
		return wait
	}
	stateless := []byte{byte(msgStateless), 1, 'x'}

	p.wmu.Lock()
	defer p.wmu.Unlock()
	require.False(t, p.offerLocked(syncFrame([]byte{byte(ygsync.MsgUpdate), 0}), nil, peerSendKindOfFrame), "the update is held")
	wait = nil
	assert.False(t, p.offerLocked(stateless, nil, peerSendKindOfFrame), "a Stateless message by its bytes keeps its place behind it")
	assert.Len(t, p.held, 2)
	assert.True(t, p.offerLocked(stateless, nil, PeerSendRefusal), "a refusal's goes ahead of both")
	assert.Len(t, p.held, 2)
	wait = open
	assert.False(t, p.offerLocked(stateless, nil, PeerSendRefusal), "held when the hook holds it")
	assert.Len(t, p.held, 3)
	assert.Equal(t, []PeerSendKind{PeerSendUpdate, PeerSendOther, PeerSendRefusal, PeerSendRefusal}, kinds)
}

func TestUnit_PeerSendKind(t *testing.T) {
	tests := []struct {
		frame []byte
		want  PeerSendKind
	}{
		{nil, PeerSendOther},
		{[]byte{byte(msgSync)}, PeerSendOther},
		{syncFrame([]byte{byte(ygsync.MsgSyncStep1), 0}), PeerSendSyncStep1},
		{syncFrame([]byte{byte(ygsync.MsgSyncStep2), 0}), PeerSendSyncStep2},
		{syncFrame([]byte{byte(ygsync.MsgUpdate), 0}), PeerSendUpdate},
		{[]byte{byte(msgSyncReply), byte(ygsync.MsgUpdate), 0}, PeerSendUpdate},
		{awarenessFrame([]byte{0}), PeerSendAwareness},
		{[]byte{byte(msgSyncStatus), 1}, PeerSendSyncStatus},
		{[]byte{byte(msgPong)}, PeerSendPong},
		{encodeAuthMessage(authTypeAuthenticated, "read-write"), PeerSendAuth},
		{[]byte{byte(msgStateless), 0}, PeerSendOther},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, peerSendKind(tt.frame), "frame %v", tt.frame)
	}
}
