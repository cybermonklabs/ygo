package websocket

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/encoding"
)

// A peer whose write queue or byte budget cannot take the Authenticated
// message and the Stateless message after it is closed, as for any frame that
// does not fit, and nothing is queued after Authenticated: with one free slot
// in the queue the slot takes Authenticated and the Stateless message closes
// the peer, and a peer already at PeerWriteQueueBytes is closed with neither
// queued. So the peer never reads an Authenticated message without the
// Stateless message after it, nor anything after it.
func TestUnit_Peer_AuthenticatedStatelessThatDoesNotFitClosesThePeer(t *testing.T) {
	authenticated := encodeAuthMessage(authTypeAuthenticated, "read-write")
	for name, c := range map[string]struct {
		queueSize int
		queued    [][]byte // frames already in the queue
		charged   int64    // bytes already charged to the budget
		want      [][]byte // the queue after the token's answer
	}{
		"one free queue slot": {
			queueSize: 2,
			queued:    [][]byte{{1}},
			want:      [][]byte{{1}, authenticated},
		},
		"at the byte budget": {
			queueSize: 8,
			charged:   1 << 20,
		},
	} {
		t.Run(name, func(t *testing.T) {
			server, client := refusalClosePair(t)
			var wait <-chan struct{}
			p := heldTestPeer(t, c.queueSize, &wait) // its writer is not running
			p.server.OnPeerSend = nil
			p.server.OnTokenAuth = func(string, string) (ConnectionConfig, error) {
				return ConnectionConfig{AuthenticatedStateless: "held"}, nil
			}
			p.conn = server
			p.queuedBytes = c.charged
			for _, f := range c.queued {
				p.writeCh <- f
			}

			p.handleAuth(encoding.NewDecoder(encoding.EncodeBytes(func(enc *encoding.Encoder) {
				enc.WriteVarUint(authTypeToken)
				enc.WriteVarString("token")
			})))

			require.True(t, p.queueClosed, "the peer is closed")
			var got [][]byte
			for len(p.writeCh) > 0 {
				got = append(got, <-p.writeCh)
			}
			require.Equal(t, c.want, got, "nothing is queued after Authenticated")
			require.NoError(t, client.SetReadDeadline(time.Now().Add(3*time.Second)))
			_, _, err := client.ReadMessage()
			require.Error(t, err, "the peer's socket is closed")
		})
	}
}
