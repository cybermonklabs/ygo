package websocket

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	ygsync "github.com/reearth/ygo/sync"
)

// refusalClosePair supplies a real socket, but no writer goroutine, so the
// test controls exactly how much room the peer's write queue has.
func refusalClosePair(t *testing.T) (*gws.Conn, *gws.Conn) {
	t.Helper()
	serverSide := make(chan *gws.Conn, 1)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := (&gws.Upgrader{}).Upgrade(w, r, nil)
		if err == nil {
			serverSide <- c
		}
	}))
	t.Cleanup(ts.Close)
	client, _, err := gws.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http"), nil)
	require.NoError(t, err)
	server := <-serverSide
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	return server, client
}

// A full queue must not let the refusal's Stateless write close the socket
// before the close fallback writes the refusal's code.
func TestUnit_Peer_RefusalWithFullQueueSendsClose(t *testing.T) {
	server, client := refusalClosePair(t)
	open := make(<-chan struct{})
	wait := open
	p := heldTestPeer(t, 1, &wait)
	p.conn = server
	p.wmu.Lock()
	require.False(t, p.offerLocked(syncFrame([]byte{byte(ygsync.MsgUpdate), 0}), nil, peerSendKindOfFrame))
	p.wmu.Unlock()
	p.writeCh <- []byte{1} // the writer is not running, so the queue stays full
	wait = nil
	p.answers.queue = []*peerAnswer{{ready: true, close: &PeerClose{Code: 4413, Reason: "refused", Stateless: "refused"}}}
	p.sendReadyLocked()

	require.NoError(t, client.SetReadDeadline(time.Now().Add(3*time.Second)))
	_, _, err := client.ReadMessage()
	var closeErr *gws.CloseError
	require.ErrorAs(t, err, &closeErr)
	require.Equal(t, 4413, closeErr.Code)
	require.Equal(t, "refused", closeErr.Text)
}

// A held update whose wait closes in the refusal hook must not be queued
// between the refusal's Stateless and the close that drops held messages.
func TestUnit_Peer_RefusalDropsAnUpdateReleasedDuringItsSend(t *testing.T) {
	release := make(chan struct{})
	var wait <-chan struct{} = release
	p := heldTestPeer(t, 8, &wait)
	p.hocuspocusFraming = true
	p.server.OnPeerSend = func(info PeerSendInfo) <-chan struct{} {
		switch info.Kind {
		case PeerSendUpdate:
			return release
		case PeerSendRefusal:
			close(release)
		}
		return nil
	}
	update := syncFrame([]byte{byte(ygsync.MsgUpdate), 0})
	p.wmu.Lock()
	require.False(t, p.offerLocked(update, nil, peerSendKindOfFrame))
	p.wmu.Unlock()
	p.answers.queue = []*peerAnswer{{ready: true, status: true, close: &PeerClose{Code: 4413, Reason: "refused", Stateless: "refused"}}}
	p.sendReadyLocked()

	require.Empty(t, p.held)
	require.Len(t, p.writeCh, 2, "only the refusal and close sentinel are queued")
	refusal := <-p.writeCh
	require.Equal(t, byte(msgStateless), refusal[0])
	require.Nil(t, <-p.writeCh, "the close follows the refusal")
}

// With one queue slot left, the close sentinel takes it rather than a
// refusal message that an immediate full-queue close would overtake.
func TestUnit_Peer_RefusalReservesTheLastQueueSlotForClose(t *testing.T) {
	var wait <-chan struct{}
	p := heldTestPeer(t, 2, &wait)
	p.writeCh <- []byte{1}
	p.answers.queue = []*peerAnswer{{ready: true, close: &PeerClose{Code: 4413, Reason: "refused", Stateless: "refused"}}}
	p.sendReadyLocked()
	require.Equal(t, 4413, p.closeCode)
	require.Len(t, p.writeCh, 2)
	require.Equal(t, []byte{1}, <-p.writeCh)
	require.Nil(t, <-p.writeCh)
}

// With no held messages and enough queue space, the refusal still sends its
// status after the Stateless message and before the close.
func TestUnit_Peer_RefusalWithRoomQueuesStatelessStatusAndClose(t *testing.T) {
	var wait <-chan struct{}
	p := heldTestPeer(t, 4, &wait)
	p.hocuspocusFraming = true
	p.answers.queue = []*peerAnswer{{ready: true, status: true, close: &PeerClose{Code: 4413, Reason: "refused", Stateless: "refused"}}}
	p.sendReadyLocked()
	require.Len(t, p.writeCh, 3)
	require.Equal(t, byte(msgStateless), (<-p.writeCh)[0])
	require.Equal(t, []byte{byte(msgSyncStatus), 0}, <-p.writeCh)
	require.Nil(t, <-p.writeCh)
}
