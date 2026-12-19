package websocket

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A close from any goroutine - Server.ClosePeer, or the close a refusal sends
// once the answers owed before it are out (AnswerOnceStored) - drops the
// messages Server.OnPeerSend holds for the peer at once, uncharging their
// bytes, and the peer holds nothing more, as every other close does.
func TestUnit_Peer_ACloseFromAnyGoroutineDropsHeldMessages(t *testing.T) {
	open := make(<-chan struct{})
	wait := open
	p := heldTestPeer(t, 4, &wait)
	frame := syncFrame(make([]byte, 40))

	p.wmu.Lock()
	require.False(t, p.offerLocked(frame, nil, peerSendKindOfFrame), "held, not queued now")
	p.wmu.Unlock()

	require.True(t, p.closeFromAnyGoroutine(4412, "not stored"))
	p.wmu.Lock()
	defer p.wmu.Unlock()
	assert.Empty(t, p.held, "the close drops the held message at once")
	assert.Zero(t, p.queuedBytes, "and uncharges it")
	assert.False(t, p.offerLocked(frame, nil, peerSendKindOfFrame), "a closing peer holds nothing more")
	assert.Empty(t, p.held)
	assert.Zero(t, p.queuedBytes)
}
