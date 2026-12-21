package websocket_test

import (
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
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

// Tests for ConnectionConfig.AuthenticatedStateless, the Stateless message
// right after the Authenticated message that answers a peer's token.

const (
	authSubAuthenticated    = uint64(2)
	authSubPermissionDenied = uint64(1)
	authStateless           = "lists: creation held"
)

// tokenBody is the body of a Hocuspocus Auth Token message carrying token.
func tokenBody(token string) []byte {
	return encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(0) // Token
		enc.WriteVarString(token)
	})
}

// authBody is the body of an Auth answer of sub-type sub carrying text.
func authBody(sub uint64, text string) []byte {
	return encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(sub)
		enc.WriteVarString(text)
	})
}

// statelessBody is the body of a Stateless message carrying payload.
func statelessBody(payload string) []byte {
	return encoding.EncodeBytes(func(enc *encoding.Encoder) { enc.WriteVarString(payload) })
}

// framesAfterToken sends token on conn, a Hocuspocus-framed connection whose
// connect frames were read, and returns every frame the server sends before
// the Pong of a Ping sent after it.
func framesAfterToken(t *testing.T, conn *gws.Conn, token string) []frameSeen {
	t.Helper()
	hpSend(t, conn, "room", tagAuth, tokenBody(token))
	return hpFramesBeforePong(t, conn)
}

// tokenServer serves a Hocuspocus-framed server whose OnTokenAuth answers a
// token with answer, and returns a connection whose connect frames were read.
func tokenServer(t *testing.T, answer func(token string) (ygws.ConnectionConfig, error), configure func(*ygws.Server)) *gws.Conn {
	t.Helper()
	_, ts := hocuspocusServer(t, func(srv *ygws.Server) {
		srv.OnTokenAuth = func(_, token string) (ygws.ConnectionConfig, error) { return answer(token) }
		if configure != nil {
			configure(srv)
		}
	})
	conn := dial(t, ts, "room")
	hpFramesBeforePong(t, conn) // the connect frames
	return conn
}

// authenticatedThen is an Authenticated answer of scope, then a Stateless
// message for each payload.
func authenticatedThen(scope string, payloads ...string) []frameSeen {
	seen := []frameSeen{{tag: tagAuth, sub: -1, body: authBody(authSubAuthenticated, scope)}}
	for _, p := range payloads {
		seen = append(seen, frameSeen{tag: tagStateless, sub: -1, body: statelessBody(p)})
	}
	return seen
}

// With the field set, the Authenticated message is followed by one Stateless
// message carrying the field, on a read-write and on a read-only answer and
// on either framing, and nothing the peer holds comes between them.
// OnPeerSend holds an update another peer sends to the room before the peer
// sends its token, as a hook that holds document messages does. The answer
// is one PeerSendAuth message, which goes ahead of held messages, so the held
// update arrives after both once the hold is released. A Stateless message
// written apart from the Authenticated message would keep its place behind
// the held update.
func TestInteg_AuthenticatedStateless_FollowsAuthenticated(t *testing.T) {
	for _, hocuspocus := range []bool{false, true} {
		t.Run(framingName(hocuspocus), func(t *testing.T) {
			for _, readOnly := range []bool{false, true} {
				scope := map[bool]string{false: "read-write", true: "readonly"}[readOnly]
				t.Run(scope, func(t *testing.T) {
					checkHeldUpdateAfterTheAnswer(t, hocuspocus, readOnly, scope)
				})
			}
		})
	}

	t.Run("a payload that is not valid UTF-8", func(t *testing.T) {
		conn := tokenServer(t, func(string) (ygws.ConnectionConfig, error) {
			return ygws.ConnectionConfig{AuthenticatedStateless: "held \xff"}, nil
		}, nil)
		assert.Equal(t, authenticatedThen("read-write", "held \uFFFD"), framesAfterToken(t, conn, "token"),
			"the payload arrives repaired, and the Pong shows the connection is still open")
	})

	t.Run("a second Auth frame", func(t *testing.T) {
		conn := tokenServer(t, func(token string) (ygws.ConnectionConfig, error) {
			return ygws.ConnectionConfig{ReadOnly: token == "second", AuthenticatedStateless: token}, nil
		}, nil)
		assert.Equal(t, authenticatedThen("read-write", "first"), framesAfterToken(t, conn, "first"))
		assert.Equal(t, authenticatedThen("readonly", "second"), framesAfterToken(t, conn, "second"),
			"each token answer with the field sends its own pair")
	})
}

// checkHeldUpdateAfterTheAnswer runs FollowsAuthenticated's hold on one
// framing and scope.
func checkHeldUpdateAfterTheAnswer(t *testing.T, hocuspocus, readOnly bool, scope string) {
	t.Helper()
	update := ygsync.EncodeUpdate(textEdit(crdt.New(crdt.WithClientID(9)), "!"))
	var (
		armed   atomic.Bool
		mu      sync.Mutex
		offered []ygws.PeerSendInfo
		release = make(chan struct{})
		held    = make(chan struct{})
		next    = make(chan struct{})
	)
	ws := newConfiguredWhoServer(t, func(srv *ygws.Server) {
		srv.HocuspocusFraming = hocuspocus
		srv.OnTokenAuth = func(string, string) (ygws.ConnectionConfig, error) {
			return ygws.ConnectionConfig{ReadOnly: readOnly, AuthenticatedStateless: authStateless}, nil
		}
		srv.OnPeerSend = func(info ygws.PeerSendInfo) <-chan struct{} {
			if sendHookWho(info) != "authed" || !armed.Load() {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			offered = append(offered, info)
			switch len(offered) {
			case 1:
				close(held)
				return release
			case 2:
				close(next)
			}
			return nil
		}
	})
	joinAs := func(who string) *gws.Conn {
		conn, _, err := gws.DefaultDialer.Dial(wsURL(ws.ts, "room")+"?who="+who, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		rawFramesBeforePong(t, conn, hocuspocus) // the connect frames
		return conn
	}
	writer := joinAs("writer")
	authed := joinAs("authed")
	wait := func(c <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-c:
		case <-time.After(5 * time.Second):
			t.Fatal(what)
		}
	}

	armed.Store(true)
	require.NoError(t, writer.WriteMessage(gws.BinaryMessage, joinFrame(hocuspocus, "room", tagSync, update)))
	wait(held, "the update's relay to the peer is never offered")
	require.NoError(t, authed.WriteMessage(gws.BinaryMessage, joinFrame(hocuspocus, "room", tagAuth, tokenBody("token"))))
	wait(next, "the answer to the token is never offered")
	close(release)

	var seen [][]byte
	for len(seen) == 0 || !relayed(t, hocuspocus, seen[len(seen)-1], update) {
		_ = authed.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, data, err := authed.ReadMessage()
		require.NoError(t, err, "the answer and the held update arrive")
		seen = append(seen, data)
	}
	seen = append(seen, rawFramesBeforePong(t, authed, hocuspocus)...)

	require.Len(t, seen, 3, "the Authenticated message, the Stateless message and the held update")
	tag, body := splitFrame(t, hocuspocus, seen[0])
	assert.Equal(t, tagAuth, tag)
	assert.Equal(t, authBody(authSubAuthenticated, scope), body, "the answer starts with Authenticated")
	tag, body = splitFrame(t, hocuspocus, seen[1])
	assert.Equal(t, tagStateless, tag, "the frame after Authenticated is a Stateless message")
	assert.Equal(t, statelessBody(authStateless), body, "it carries the field")

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, offered, 3, "the hook is asked about the held update, the answer and the Pong")
	assert.Equal(t, ygws.PeerSendUpdate, offered[0].Kind)
	assert.Equal(t, ygws.PeerSendAuth, offered[1].Kind, "the hook is asked about the answer as one Auth message")
	assert.Equal(t, 1+len(authBody(authSubAuthenticated, scope))+1+len(statelessBody(authStateless)), offered[1].Bytes,
		"the message the hook is asked about is the Authenticated message and the Stateless message")
	assert.Equal(t, ygws.PeerSendPong, offered[2].Kind)
}

// relayed reports whether frame is the relay of update.
func relayed(t *testing.T, hocuspocus bool, frame, update []byte) bool {
	t.Helper()
	tag, body := splitFrame(t, hocuspocus, frame)
	return tag == tagSync && string(body) == string(update)
}

// A token answer without the field sends exactly the frames v1.55.1-legion.28
// sends: nothing comes between Authenticated and the Pong of the Ping sent
// after the token. That holds for a read-write and a read-only answer, for an
// answer after one that set the field, and when only Authorize set it, since
// a token answer replaces the connection's ConnectionConfig. A token the hook
// denies gets PermissionDenied and the close alone, also when the hook's
// ConnectionConfig sets the field.
func TestInteg_AuthenticatedStateless_UnsetChangesNoFrame(t *testing.T) {
	answers := map[string]ygws.ConnectionConfig{
		"read-write": {},
		"readonly":   {ReadOnly: true},
		"with":       {AuthenticatedStateless: authStateless},
	}
	answer := func(token string) (ygws.ConnectionConfig, error) {
		if token == "denied" {
			return ygws.ConnectionConfig{AuthenticatedStateless: authStateless}, errors.New("denied")
		}
		return answers[token], nil
	}
	authorize := func(srv *ygws.Server) {
		srv.Authorize = func(*http.Request) (ygws.ConnectionConfig, bool) {
			return ygws.ConnectionConfig{AuthenticatedStateless: authStateless}, true
		}
	}

	for name, c := range map[string]struct {
		configure func(*ygws.Server)
		before    string // a token answered before the one checked
		token     string
	}{
		"read-write":                  {token: "read-write"},
		"read-only":                   {token: "readonly"},
		"after an answer that set it": {before: "with", token: "read-write"},
		"only Authorize set it":       {configure: authorize, token: "read-write"},
	} {
		t.Run(name, func(t *testing.T) {
			conn := tokenServer(t, answer, c.configure)
			if c.before != "" {
				require.Equal(t, authenticatedThen("read-write", authStateless), framesAfterToken(t, conn, c.before),
					"the earlier answer sets the field")
			}
			assert.Equal(t, authenticatedThen(c.token), framesAfterToken(t, conn, c.token),
				"nothing comes between Authenticated and the Pong")
		})
	}

	t.Run("denied", func(t *testing.T) {
		conn := tokenServer(t, answer, nil)
		hpSend(t, conn, "room", tagAuth, tokenBody("denied"))
		var seen []frameSeen
		for {
			f, err := hpReadSeen(conn, 3*time.Second)
			if err != nil {
				var closed *gws.CloseError
				require.ErrorAs(t, err, &closed, "the connection closes")
				assert.Equal(t, 4401, closed.Code)
				break
			}
			seen = append(seen, f)
		}
		assert.Equal(t, []frameSeen{{tag: tagAuth, sub: -1, body: authBody(authSubPermissionDenied, "denied")}}, seen,
			"PermissionDenied and then the close")
	})
}
