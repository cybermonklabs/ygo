package websocket

import (
	"bytes"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// errPeerGone is what a write to a peer that dropped its connection fails with
// in these tests.
var errPeerGone = errors.New("broken pipe")

// failingConn is the server's side of a connection whose writes fail once
// failWrites is set, as they do once the peer has dropped the connection,
// while its reads go on. It records the last read deadline set on it and
// whether it was closed.
type failingConn struct {
	net.Conn
	failWrites atomic.Bool

	mu           sync.Mutex
	readDeadline time.Time
	closed       bool
}

func (c *failingConn) Write(b []byte) (int, error) {
	if c.failWrites.Load() {
		return 0, errPeerGone
	}
	return c.Conn.Write(b)
}

func (c *failingConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	c.readDeadline = t
	c.mu.Unlock()
	return c.Conn.SetReadDeadline(t)
}

func (c *failingConn) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	return c.Conn.Close()
}

// state returns the last read deadline set on c and whether c was closed.
func (c *failingConn) state() (readDeadline time.Time, closed bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.readDeadline, c.closed
}

// failingListener hands the server failingConns.
type failingListener struct {
	net.Listener
	conns chan *failingConn
}

func (l *failingListener) Accept() (net.Conn, error) {
	nc, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	c := &failingConn{Conn: nc}
	l.conns <- c
	return c, nil
}

// failingServerConn returns the server side of a real WebSocket connection,
// and the failingConn under it.
func failingServerConn(t *testing.T) (*gws.Conn, *failingConn) {
	t.Helper()
	conns := make(chan *gws.Conn, 1)
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := (&gws.Upgrader{}).Upgrade(w, r, nil)
		if err == nil {
			conns <- c
		}
	}))
	ln := &failingListener{Listener: ts.Listener, conns: make(chan *failingConn, 1)}
	ts.Listener = ln
	ts.Start()
	t.Cleanup(ts.Close)
	client, _, err := gws.DefaultDialer.Dial("ws"+strings.TrimPrefix(ts.URL, "http"), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	c := <-conns
	t.Cleanup(func() { _ = c.Close() })
	return c, <-ln.conns
}

// A write that fails while the read loop takes the peer's input stops the
// writer and leaves the connection to the read loop: what is queued is
// dropped and nothing more is queued, but the peer's input is not dropped, the
// connection stays open, and the read deadline is set to end the read loop
// within failedWriteReadWait, which is the closing handshake's wait.
func TestUnit_Peer_WriteToConn_FailedWriteKeepsReading(t *testing.T) {
	conn, nc := failingServerConn(t)
	nc.failWrites.Store(true) // every write now fails, as to a peer that dropped the connection
	var logs bytes.Buffer
	p := &peer{server: &Server{Logger: captureDebugLogger(&logs)}, roomName: "r", conn: conn, writeCh: make(chan []byte, 1)}
	p.writeCh <- []byte{0x01} // queued behind the frame that fails
	close(p.writeCh)          // as handleDisconnect closes it, which ends the drain

	before := time.Now()
	assert.False(t, p.writeToConn([]byte{0x00}), "the writer stops on a failed write")
	after := time.Now()

	assert.False(t, p.inputClosed.Load(), "the read loop must handle what the peer already sent")
	assert.Empty(t, p.writeCh, "what was queued is dropped")
	p.wmu.Lock()
	queueClosed := p.queueClosed
	p.wmu.Unlock()
	assert.True(t, queueClosed, "nothing more is queued for the peer")

	deadline, closed := nc.state()
	assert.False(t, closed, "the connection stays open for the read loop")
	wait := p.server.failedWriteReadWait()
	require.Equal(t, closeHandshakeTimeout, wait, "the wait is the closing handshake's")
	assert.WithinRange(t, deadline, before.Add(wait), after.Add(wait), "the read loop ends within the wait")
	assert.Equal(t, deadline.UnixNano(), p.failedWriteDeadline.Load(), "the read loop keeps this deadline (setReadLoopDeadline)")
	assert.Contains(t, logs.String(), `level=WARN msg="write to peer failed`)
}

// The read loop's own deadlines do not lift the one a failed write set: the
// read loop clears its first-read deadline on the peer's first frame, which
// sets the failed write's deadline back. With no failed write, the read loop's
// own deadline holds.
func TestUnit_Peer_SetReadLoopDeadline_KeepsAFailedWritesDeadline(t *testing.T) {
	conn, nc := failingServerConn(t)
	p := &peer{server: &Server{}, roomName: "r", conn: conn, writeCh: make(chan []byte)}

	own := time.Now().Add(time.Hour)
	require.NoError(t, p.setReadLoopDeadline(own))
	deadline, _ := nc.state()
	assert.True(t, deadline.Equal(own), "with no failed write the read loop's deadline holds")

	nc.failWrites.Store(true)
	close(p.writeCh)
	require.False(t, p.writeToConn([]byte{0x00}), "the writer stops on a failed write")
	failed, _ := nc.state()

	require.NoError(t, p.setReadLoopDeadline(time.Time{})) // the clear on the peer's first frame
	deadline, _ = nc.state()
	assert.True(t, deadline.Equal(failed), "the read loop's clear must keep the failed write's deadline %v, set %v", failed, deadline)
}
