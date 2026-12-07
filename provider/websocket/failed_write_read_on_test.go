package websocket_test

import (
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
	ygws "github.com/reearth/ygo/provider/websocket"
	ygsync "github.com/reearth/ygo/sync"
)

// A peer that sends an update, then a close frame with 1001 (going away), and
// then drops its connection without waiting for the server's close, as a
// browser does when its page closes or navigates, has the update applied
// though a write to it fails before the server reads the update. The server's
// read loop is held on the peer's earlier update (OnPeerUpdate runs on the
// read loop) while another peer's edits are broadcast to it, and is let go
// once a write to it has failed. A server that closes the connection on that
// failure, and drops what the peer sent, loses the update waiting in its
// receive buffer.
func TestInteg_WriterExit_ALeavingPeersLastUpdateIsAppliedAfterAFailedWrite(t *testing.T) {
	const room = "leaving-peer-room"
	var logs serverLog
	srv := ygws.NewServer()
	srv.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	held, release := make(chan struct{}), make(chan struct{})
	var updates atomic.Int32
	srv.OnPeerUpdate = func(_ ygws.PeerUpdateInfo, apply func() error) error {
		if updates.Add(1) == 1 {
			close(held)
			<-release
		}
		return apply()
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	t.Cleanup(func() { shutdownServer(srv) })
	var releaseOnce sync.Once
	letGo := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(letGo) // runs first, so a failing test leaves no read loop held

	leaving := dial(t, ts, room)
	leavingDoc := crdt.New(crdt.WithClientID(2))
	drainHandshake(t, leaving, leavingDoc)
	staying := dial(t, ts, room)
	stayingDoc := crdt.New(crdt.WithClientID(3))
	drainHandshake(t, staying, stayingDoc)

	// The read loop takes this update and is held with it.
	sendSync(t, leaving, ygsync.EncodeUpdate(textUpdate(leavingDoc, "first ")))
	select {
	case <-held:
	case <-time.After(closeReadWait):
		t.Fatal("the server never took the leaving peer's first update")
	}

	// What a closing page sends last: its edit, its close frame, and then the
	// end of its connection.
	last := textUpdate(leavingDoc, "last ")
	sendSync(t, leaving, ygsync.EncodeUpdate(last))
	require.NoError(t, leaving.WriteControl(gws.CloseMessage,
		gws.FormatCloseMessage(gws.CloseGoingAway, ""), time.Now().Add(closeReadWait)))
	require.NoError(t, leaving.UnderlyingConn().Close())

	// The staying peer's edits are broadcast to the leaving one until a write
	// to it fails: the first can still go out, to a connection the peer has
	// closed, which answers it with a reset.
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	giveUp := time.After(closeReadWait)
	for !strings.Contains(logs.String(), "write to peer failed") {
		sendSync(t, staying, ygsync.EncodeUpdate(textUpdate(stayingDoc, "x")))
		select {
		case <-tick.C:
		case <-giveUp:
			t.Fatal("no write to the peer that left failed")
		}
	}
	letGo()

	// The leaving peer's read loop applies the update, if it does, before it
	// ends, so once the peer has left its room the room holds the update or
	// never will.
	require.Eventually(t, func() bool {
		_, peers := ygws.PeerQueuedBytes(srv, room)
		return peers == 1
	}, closeReadWait, 5*time.Millisecond, "the peer that left is still in its room")
	doc := srv.GetDoc(room)
	require.NotNil(t, doc, "the staying peer keeps the room open")
	holds, err := crdt.DocContainsUpdateV1(doc, last)
	require.NoError(t, err)
	require.True(t, holds, "the room dropped the update the peer sent before its close")
}
