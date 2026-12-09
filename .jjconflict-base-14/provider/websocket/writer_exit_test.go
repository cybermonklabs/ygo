package websocket_test

import (
	"context"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/encoding"
	ygws "github.com/reearth/ygo/provider/websocket"
	ygsync "github.com/reearth/ygo/sync"
)

// shortReadWait replaces, in tests that time a peer's teardown, how long the
// server goes on reading a peer after a write to it failed
// (ygws.SetFailedWriteReadWait), so that the time they bound is the write's
// own deadline.
const shortReadWait = 100 * time.Millisecond

// TestInteg_WriterExit_TimedOutWriteTearsDownPeer checks that a peer whose
// write times out is torn down while it keeps sending: the read deadline the
// failed write sets ends the read loop however many frames the peer sends,
// and the read loop's teardown fires OnLastPeer.
func TestInteg_WriterExit_TimedOutWriteTearsDownPeer(t *testing.T) {
	// The margin covers scheduling.
	const teardownBound = ygws.DefaultPeerWriteTimeout + 5*time.Second

	srv := ygws.NewServer()
	ygws.SetFailedWriteReadWait(srv, shortReadWait)
	lastPeer := make(chan struct{}, 1)
	srv.OnLastPeer = func(_ context.Context, _ string) {
		select {
		case lastPeer <- struct{}{}:
		default:
		}
	}

	ln := newPipeListener()
	ts := httptest.NewUnstartedServer(srv)
	ts.Listener = ln
	ts.Start()
	defer ts.Close()

	conn, _, err := pipeDialer(ln).Dial("ws://pipe/writer-exit-room", nil)
	require.NoError(t, err)
	defer conn.Close()
	start := time.Now()

	// The client never reads an unbuffered net.Pipe, so the server's first write
	// times out while slow SyncStep1 frames keep the read side busy without
	// overflowing the write queue.
	step1 := encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(0) // outer msgSync
		enc.WriteRaw(ygsync.EncodeSyncStep1(crdt.New()))
	})
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		tick := time.NewTicker(250 * time.Millisecond)
		defer tick.Stop()
		for {
			if err := conn.WriteMessage(gws.BinaryMessage, step1); err != nil {
				return
			}
			select {
			case <-stop:
				return
			case <-tick.C:
			}
		}
	}()

	select {
	case <-lastPeer:
		t.Logf("peer torn down %s after connect", time.Since(start).Round(time.Millisecond))
	case <-time.After(teardownBound):
		t.Fatalf("peer with a timed-out write was not torn down within %s: "+
			"the writer exited but the connection stayed open", teardownBound)
	}
}

// A peer whose write failed leaves its room though it stays connected, once
// the server's wait for what it sent has passed: one that sends nothing, and
// one whose first frame comes only after the write failed, which makes the
// read loop clear its first-read deadline. The client never reads an
// unbuffered net.Pipe, so the server's first write fails at its deadline, and
// the first-read deadline is put out of reach, so only the deadline the failed
// write sets can end the read loop. The test waits for the peer to leave on
// its own deadline and does not time it.
func TestInteg_WriterExit_AConnectedPeerWhoseWriteFailedLeavesItsRoom(t *testing.T) {
	for _, c := range []struct {
		name      string
		sendFirst bool
		// readWait is the server's wait after the failed write; it is longer
		// where the peer's first frame has to reach the read loop within it.
		readWait time.Duration
	}{
		{name: "sending nothing", readWait: shortReadWait},
		{name: "sending its first frame after the write failed", sendFirst: true, readWait: 2 * time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			var logs serverLog
			srv := ygws.NewServer()
			srv.Logger = slog.New(slog.NewTextHandler(&logs, nil))
			srv.PeerWriteTimeout = 100 * time.Millisecond // the first write fails soon
			srv.HandshakeTimeout = time.Hour              // out of reach
			ygws.SetFailedWriteReadWait(srv, c.readWait)
			left := make(chan struct{}, 1)
			srv.OnLastPeer = func(context.Context, string) {
				select {
				case left <- struct{}{}:
				default:
				}
			}

			ln := newPipeListener()
			ts := httptest.NewUnstartedServer(srv)
			ts.Listener = ln
			ts.Start()
			t.Cleanup(ts.Close)

			conn, _, err := pipeDialer(ln).Dial("ws://pipe/connected-peer-room", nil)
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })

			if c.sendFirst {
				// Logged once the failed write's deadline is set.
				require.Eventually(t, func() bool { return strings.Contains(logs.String(), "write to peer failed") },
					closeReadWait, 5*time.Millisecond, "the server's write to a peer that reads nothing did not fail")
				step1 := encoding.EncodeBytes(func(enc *encoding.Encoder) {
					enc.WriteVarUint(0) // outer msgSync
					enc.WriteRaw(ygsync.EncodeSyncStep1(crdt.New()))
				})
				require.NoError(t, conn.WriteMessage(gws.BinaryMessage, step1),
					"the read loop ended before the peer's first frame")
			}

			select {
			case <-left:
			case <-time.After(closeReadWait):
				t.Fatal("a peer whose write failed is still in its room")
			}
		})
	}
}
