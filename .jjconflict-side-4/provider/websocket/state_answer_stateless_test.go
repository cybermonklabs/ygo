package websocket_test

import (
	"bytes"
	"context"
	"errors"
	"net/http/httptest"
	"strings"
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

// Tests for Server.StateAnswerStateless, the Stateless message at the head of
// every answer to a peer's SyncStep1.

const (
	tagStateless          = uint64(5)
	tagBroadcastStateless = uint64(6)
	answerMarker          = "answer-starts"
)

// answerMarkerFrame is, byte for byte, the frame StateAnswerStateless is sent
// in on room "room": the room name on the Hocuspocus framing, the Stateless
// tag, and the payload as a VarString.
func answerMarkerFrame(hocuspocus bool) []byte {
	frame := append([]byte{5, byte(len(answerMarker))}, answerMarker...)
	if hocuspocus {
		frame = append([]byte{4, 'r', 'o', 'o', 'm'}, frame...)
	}
	return frame
}

// fixedSeed is a V1 update of text written under a fixed client, so rooms
// seeded with it hold the same structs and answer a SyncStep1 with the same
// bytes.
func fixedSeed(text string) []byte {
	src := crdt.New(crdt.WithClientID(7))
	txt := src.GetText("t")
	src.Transact(func(txn *crdt.Transaction) { txt.Insert(txn, 0, text, nil) })
	return crdt.EncodeStateAsUpdateV1(src, nil)
}

// largeSeed is fixedSeed of a text whose answer is cut into several frames.
func largeSeed() []byte {
	return fixedSeed(strings.Repeat("the room's state, long enough to be cut into frames. ", 4000))
}

// seedUpdate returns an OnLoadDocument hook that applies update.
func seedUpdate(update []byte) func(context.Context, string, *crdt.Doc) error {
	return func(_ context.Context, _ string, doc *crdt.Doc) error {
		return crdt.ApplyUpdateV1(doc, update, nil)
	}
}

// rawFramesBeforePong sends a Ping and returns every frame the server sent
// before the Pong, as read off the socket.
func rawFramesBeforePong(t *testing.T, conn *gws.Conn, hocuspocus bool) [][]byte {
	t.Helper()
	require.NoError(t, conn.WriteMessage(gws.BinaryMessage, joinFrame(hocuspocus, "room", tagPing, nil)))
	pong := joinFrame(hocuspocus, "room", tagPong, nil)
	var frames [][]byte
	for {
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, data, err := conn.ReadMessage()
		_ = conn.SetReadDeadline(time.Time{})
		require.NoError(t, err, "the Pong arrives")
		if bytes.Equal(pong, data) {
			return frames
		}
		frames = append(frames, data)
	}
}

// splitFrame is the outer tag of a frame read off the socket, and its body.
func splitFrame(t *testing.T, hocuspocus bool, frame []byte) (uint64, []byte) {
	t.Helper()
	dec := encoding.NewDecoder(frame)
	if hocuspocus {
		_, err := dec.ReadVarString()
		require.NoError(t, err)
	}
	tag, err := dec.ReadVarUint()
	require.NoError(t, err)
	return tag, dec.RemainingBytes()
}

// With the field set, each answer to a SyncStep1 is the Stateless message
// and then the answer's frames, once per answer and on either framing: for
// an answer of one Update, for one cut into several, and for one that
// carries nothing but its SyncStep2. Rooms seeded with the same structs
// answer with the same bytes, so comparing a server with the field to one
// without shows that the field adds exactly that frame, and that without it
// the answer is its Updates and its SyncStep2 alone.
func TestInteg_StateAnswerStateless_HeadsEachAnswer(t *testing.T) {
	small, large := fixedSeed("the room's state"), largeSeed()
	for _, hocuspocus := range []bool{false, true} {
		t.Run(framingName(hocuspocus), func(t *testing.T) {
			for name, c := range map[string]struct {
				seed    []byte
				holds   bool // the joiner already holds the seed
				updates int  // Updates before the SyncStep2; -1 for several
			}{
				"one update":      {seed: small, updates: 1},
				"cut into frames": {seed: large, updates: -1},
				"nothing missing": {seed: small, holds: true, updates: 0},
			} {
				t.Run(name, func(t *testing.T) {
					joiner := crdt.New()
					if c.holds {
						require.NoError(t, crdt.ApplyUpdateV1(joiner, c.seed, nil))
					}
					step1 := ygsync.EncodeSyncStep1(joiner)
					answers := func(stateless string) [][][]byte {
						srv := ygws.NewServer()
						srv.HocuspocusFraming = hocuspocus
						srv.OnLoadDocument = seedUpdate(c.seed)
						srv.StateAnswerStateless = stateless
						ts := httptest.NewServer(srv)
						t.Cleanup(ts.Close)
						conn := dial(t, ts, "room")
						rawFramesBeforePong(t, conn, hocuspocus) // the connect frames
						out := make([][][]byte, 0, 2)
						for range 2 {
							require.NoError(t, conn.WriteMessage(gws.BinaryMessage,
								joinFrame(hocuspocus, "room", tagSync, step1)))
							out = append(out, rawFramesBeforePong(t, conn, hocuspocus))
						}
						return out
					}

					without, with := answers(""), answers(answerMarker)
					for i := range without {
						subs := make([]int, 0, len(without[i]))
						for _, frame := range without[i] {
							tag, body := splitFrame(t, hocuspocus, frame)
							require.Equal(t, tagSync, tag, "answer %d without the field is sync frames only", i+1)
							sub, _, err := ygsync.ReadSyncMessage(body)
							require.NoError(t, err)
							subs = append(subs, sub)
						}
						require.NotEmpty(t, subs)
						require.Equal(t, ygsync.MsgSyncStep2, subs[len(subs)-1], "answer %d ends with a SyncStep2", i+1)
						for _, sub := range subs[:len(subs)-1] {
							require.Equal(t, ygsync.MsgUpdate, sub, "answer %d is Updates before its SyncStep2", i+1)
						}
						if c.updates < 0 {
							require.Greater(t, len(subs)-1, 2, "answer %d is cut into several Updates", i+1)
						} else {
							require.Len(t, subs, c.updates+1, "answer %d is %d Updates and its SyncStep2", i+1, c.updates)
						}

						require.NotEmpty(t, with[i])
						assert.Equal(t, answerMarkerFrame(hocuspocus), with[i][0],
							"answer %d starts with the Stateless message", i+1)
						assert.Equal(t, without[i], with[i][1:],
							"answer %d is, after that message, the frames it is without the field", i+1)
					}
				})
			}
		})
	}
}

// An update another peer sends while an answer is being written lands after
// the answer, never between its Stateless message and its first frame: the
// message goes out in the same write as the answer's frames. OnPeerSend runs
// under the answering peer's write lock while that write is under way, so
// the hook holds the write there until the room has applied the other
// peer's update, whose relay to the answering peer then waits for the lock.
// The hook is asked about the answer once, the Stateless message included,
// as one message.
func TestInteg_StateAnswerStateless_AnUpdateAppliedDuringTheAnswerLandsAfterIt(t *testing.T) {
	relay := ygsync.EncodeUpdate(textEdit(crdt.New(crdt.WithClientID(9)), "!"))
	var (
		armed   atomic.Bool
		writer  *gws.Conn
		applied = make(chan struct{}, 1)
		during  = make(chan error, 1)
		offered = make(chan ygws.PeerSendInfo, 1)
	)
	ws := newConfiguredWhoServer(t, func(srv *ygws.Server) {
		srv.StateAnswerStateless = answerMarker
		srv.OnLoadDocument = seedUpdate(largeSeed())
		srv.OnPeerSend = func(info ygws.PeerSendInfo) <-chan struct{} {
			if sendHookWho(info) != "answerer" || !armed.CompareAndSwap(true, false) {
				return nil
			}
			offered <- info
			if err := writer.WriteMessage(gws.BinaryMessage, hpFrame("room", tagSync, relay)); err != nil {
				during <- err
				return nil
			}
			select {
			case <-applied:
			case <-time.After(5 * time.Second):
				during <- errors.New("the room did not apply the update while the answer was being written")
				return nil
			}
			// The update's relay to the answering peer now waits for the
			// write lock this hook runs under. The pause lets it reach the
			// lock, so that a Stateless message written apart from the
			// answer would let the relay in between; what is asserted below
			// holds without it.
			time.Sleep(100 * time.Millisecond)
			during <- nil
			return nil
		}
	})
	writer = ws.join(t, "writer")
	answerer, _, err := gws.DefaultDialer.Dial(wsURL(ws.ts, "room")+"?who=answerer", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = answerer.Close() })
	hpFramesBeforePong(t, answerer) // the connect frames

	unsubscribe := ws.srv.GetDoc("room").OnUpdate(func([]byte, any) {
		select {
		case applied <- struct{}{}:
		default:
		}
	})
	t.Cleanup(unsubscribe)

	armed.Store(true)
	hpSend(t, answerer, "room", tagSync, ygsync.EncodeSyncStep1(crdt.New()))
	var seen [][]byte
	step2At, relayAt := -1, -1
	for step2At < 0 || relayAt < 0 {
		_ = answerer.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, data, err := answerer.ReadMessage()
		require.NoError(t, err, "the answer and the relayed update arrive")
		seen = append(seen, data)
		tag, body := splitFrame(t, true, data)
		if tag != tagSync {
			continue
		}
		if relayAt < 0 && bytes.Equal(relay, body) {
			relayAt = len(seen) - 1
			continue
		}
		if sub, _, err := ygsync.ReadSyncMessage(body); err == nil && sub == ygsync.MsgSyncStep2 {
			step2At = len(seen) - 1
		}
	}
	select {
	case err := <-during:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the hook was never asked about the answer")
	}

	require.Equal(t, answerMarkerFrame(true), seen[0], "the answer starts with the Stateless message")
	require.Greater(t, step2At, 2, "the answer is cut into several frames")
	for i, frame := range seen[1:step2At] {
		_, body := splitFrame(t, true, frame)
		sub, _, err := ygsync.ReadSyncMessage(body)
		require.NoError(t, err)
		require.Equal(t, ygsync.MsgUpdate, sub, "frame %d after the Stateless message is a part of the answer", i+1)
	}
	assert.Equal(t, step2At+1, relayAt,
		"the update applied while the answer was written arrives right after the answer's SyncStep2")

	info := <-offered
	answerBytes := 0
	for _, frame := range seen[:step2At+1] {
		answerBytes += len(frame) - len("\x04room") // the Hocuspocus framing is not counted
	}
	assert.Equal(t, ygws.PeerSendSyncStep2, info.Kind, "the hook is asked about the answer as one SyncStep2 message")
	assert.Equal(t, answerBytes, info.Bytes, "the message the hook is asked about is the whole answer, the Stateless message included")
}

// The Stateless message goes out only with an answer: a SyncStep1 that
// OnStateAnswer refuses, or one that cannot be answered, is sent neither.
func TestInteg_StateAnswerStateless_NotSentWithoutTheAnswer(t *testing.T) {
	t.Run("refused", func(t *testing.T) {
		_, ts := hocuspocusServer(t, func(srv *ygws.Server) {
			srv.StateAnswerStateless = answerMarker
			srv.OnLoadDocument = seedText("the room's state")
			srv.OnStateAnswer = func(ygws.StateAnswerInfo) (func(), error) {
				return nil, errors.New("no room for this answer")
			}
		})
		conn := dial(t, ts, "room")
		hpFramesBeforePong(t, conn)
		hpSend(t, conn, "room", tagSync, ygsync.EncodeSyncStep1(crdt.New()))
		for {
			tag, _, err := hpRead(conn, "room", 2*time.Second)
			if err != nil {
				var closed *gws.CloseError
				require.ErrorAs(t, err, &closed, "the refusal closes the connection")
				break
			}
			require.NotEqual(t, tagStateless, tag, "a refused answer sends no Stateless message")
		}
	})

	t.Run("unanswerable", func(t *testing.T) {
		_, ts := hocuspocusServer(t, func(srv *ygws.Server) {
			srv.StateAnswerStateless = answerMarker
			srv.OnLoadDocument = seedText("the room's state")
		})
		conn := dial(t, ts, "room")
		hpFramesBeforePong(t, conn)
		// A step-1 message whose state vector is a truncated varuint.
		hpSend(t, conn, "room", tagSync, encoding.EncodeBytes(func(enc *encoding.Encoder) {
			enc.WriteVarUint(uint64(ygsync.MsgSyncStep1))
			enc.WriteVarBytes([]byte{0xFF})
		}))
		assert.Empty(t, hpFramesBeforePong(t, conn), "a SyncStep1 that cannot be answered is sent nothing")

		hpSend(t, conn, "room", tagSync, ygsync.EncodeSyncStep1(crdt.New()))
		answer := hpFramesBeforePong(t, conn)
		require.NotEmpty(t, answer)
		assert.Equal(t, tagStateless, answer[0].tag, "the next SyncStep1 is answered, with the Stateless message first")
	})
}

// A peer cannot make the server send another peer the Stateless message that
// heads an answer: a BroadcastStateless carrying it is not relayed, while
// one carrying any other payload is, and OnStateless is told of both. The
// server's own message still heads the next answer. Without the field both
// payloads are relayed, as before.
func TestInteg_StateAnswerStateless_APeerCannotSendIt(t *testing.T) {
	payloads := []string{answerMarker, "another payload"}
	for name, stateless := range map[string]string{"set": answerMarker, "unset": ""} {
		t.Run(name, func(t *testing.T) {
			told := make(chan ygws.StatelessInfo, len(payloads))
			_, ts := hocuspocusServer(t, func(srv *ygws.Server) {
				srv.StateAnswerStateless = stateless
				srv.OnStateless = func(info ygws.StatelessInfo) { told <- info }
			})
			sender := dial(t, ts, "room")
			hpFramesBeforePong(t, sender)
			receiver := dial(t, ts, "room")
			hpFramesBeforePong(t, receiver)

			for _, payload := range payloads {
				hpSend(t, sender, "room", tagBroadcastStateless, encoding.EncodeBytes(func(enc *encoding.Encoder) {
					enc.WriteVarString(payload)
				}))
			}
			// The sender's Pong is queued once its read loop has handled, and
			// so relayed, both frames; the receiver's queues behind them.
			hpFramesBeforePong(t, sender)
			var relayed []string
			for _, f := range hpFramesBeforePong(t, receiver) {
				require.Equal(t, tagStateless, f.tag)
				payload, err := encoding.NewDecoder(f.body).ReadVarString()
				require.NoError(t, err)
				relayed = append(relayed, payload)
			}
			if stateless == "" {
				assert.Equal(t, payloads, relayed, "without the field every payload is relayed")
			} else {
				assert.Equal(t, payloads[1:], relayed, "the field's payload is not relayed, and any other is")
			}
			for _, payload := range payloads {
				select {
				case info := <-told:
					assert.Equal(t, payload, info.Payload)
					assert.True(t, info.IsBroadcast)
				case <-time.After(2 * time.Second):
					t.Fatalf("OnStateless was not told of %q", payload)
				}
			}
			if stateless == "" {
				return
			}

			hpSend(t, receiver, "room", tagSync, ygsync.EncodeSyncStep1(crdt.New()))
			answer := rawFramesBeforePong(t, receiver, true)
			require.NotEmpty(t, answer)
			assert.Equal(t, answerMarkerFrame(true), answer[0], "the server's own message still heads the answer")
		})
	}
}
