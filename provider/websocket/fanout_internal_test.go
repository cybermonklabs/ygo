package websocket

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A panic while the room's fan-out sends one frame loses only that frame:
// the panic is recovered and logged, the peer it happened on is not left
// locked, the next frame of the batch still goes out, and the room goes on
// sending. Here closing a peer whose queue is full panics, as its connection
// is nil.
func TestUnit_Fanout_APanicSendingOneFrameLosesOnlyThatFrame(t *testing.T) {
	var buf bytes.Buffer
	srv := &Server{SlowPeerPolicy: SlowPeerDisconnect, Logger: captureDebugLogger(&buf)}
	bad := &peer{server: srv, roomName: "r", writeCh: make(chan []byte, 1)}
	bad.writeCh <- []byte{0}
	good := &peer{server: srv, roomName: "r", writeCh: make(chan []byte, 4)}
	rm := &room{peers: map[*peer]struct{}{bad: {}, good: {}}}
	rm.fanout.server, rm.fanout.room = srv, "r"
	rm.fanout.mu.Lock()
	rm.fanout.queueLocked(fanoutFrame{framed: []byte{1}, exclude: good, relay: true})
	rm.fanout.mu.Unlock()

	require.NotPanics(t, func() { rm.post([]byte{2}) })
	assert.Contains(t, buf.String(), "room fan-out frame panicked")
	require.True(t, bad.wmu.TryLock(), "the peer the panic happened on is not left locked")
	bad.wmu.Unlock()
	assert.Equal(t, []byte{2}, <-good.writeCh, "the next frame of the batch goes out")

	require.NotPanics(t, func() { rm.post([]byte{3}) })
	assert.Equal(t, []byte{3}, <-good.writeCh, "the room goes on sending")
}

// A peer's read loop waits after its apply while a sender runs and the room's
// queue holds more frames than one peer's write queue does, until the sender
// takes the queue; with no sender running it does not wait.
func TestUnit_Fanout_AReadLoopWaitsWhileTheQueueIsPastItsBound(t *testing.T) {
	srv := &Server{PeerWriteQueueSize: 1}
	rm := &room{}
	rm.fanout.server = srv
	rm.fanout.cond.L = &rm.fanout.mu
	f := &rm.fanout
	f.mu.Lock()
	f.queueLocked(fanoutFrame{framed: []byte{1}})
	f.queueLocked(fanoutFrame{framed: []byte{2}})
	f.mu.Unlock()
	rm.awaitFanout() // no sender running

	f.mu.Lock()
	f.sending = true
	f.mu.Unlock()
	done := make(chan struct{})
	go func() {
		rm.awaitFanout()
		close(done)
	}()
	select {
	case <-done:
		t.Fatal("the read loop did not wait while the queue was past its bound")
	case <-time.After(100 * time.Millisecond):
	}
	f.mu.Lock()
	f.takeBatchLocked()
	f.mu.Unlock()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the read loop still waits after the sender took the queue")
	}
}
