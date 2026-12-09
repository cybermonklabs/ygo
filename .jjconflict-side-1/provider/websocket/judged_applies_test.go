package websocket_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/encoding"
	ygws "github.com/reearth/ygo/provider/websocket"
	ygsync "github.com/reearth/ygo/sync"
	"github.com/stretchr/testify/require"
)

func TestPeerClose_StatelessGoesBeforeTheStatusAndTheClose(t *testing.T) {
	for _, tc := range []struct {
		name       string
		code, want int
	}{{"application-close", 4413, 4413}, {"invalid-code-fallback", 5000, 4205}} {
		t.Run(tc.name, func(t *testing.T) {
			_, ts := hocuspocusServer(t, func(s *ygws.Server) {
				s.OnPeerUpdate = func(ygws.PeerUpdateInfo, func() error) error {
					return &ygws.PeerClose{Code: tc.code, Reason: "refused", Stateless: "refused:10:1"}
				}
			})
			d := crdt.New(crdt.WithClientID(10))
			conn := hpDial(t, ts, "room", false, d)
			hpSend(t, conn, "room", tagSync, ygsync.EncodeUpdate(textUpdate(d, "bad")))
			tag, body, err := hpRead(conn, "room", 2*time.Second)
			require.NoError(t, err)
			require.Equal(t, uint64(5), tag)
			payload, err := encoding.NewDecoder(body).ReadVarString()
			require.NoError(t, err)
			require.Equal(t, "refused:10:1", payload)
			tag, body, err = hpRead(conn, "room", 2*time.Second)
			require.NoError(t, err)
			require.Equal(t, tagSyncStatus, tag)
			require.Equal(t, []byte{0}, body)
			_, _, err = hpRead(conn, "room", 2*time.Second)
			var closeErr *gws.CloseError
			require.True(t, errors.As(err, &closeErr))
			require.Equal(t, tc.want, closeErr.Code)
		})
	}
	t.Run("answer-once-stored", func(t *testing.T) {
		gate := newGatedStore()
		refused := make(chan struct{})
		calls := 0
		_, ts := storeServer(t, storedGate{gate}, gate, func(s *ygws.Server) {
			s.AnswerOnceStored = true
			s.OnPeerUpdate = func(_ ygws.PeerUpdateInfo, apply func() error) error {
				calls++
				if calls == 1 {
					return apply()
				}
				close(refused)
				return &ygws.PeerClose{Code: 4413, Reason: "refused", Stateless: "refused:10:1"}
			}
		})
		d := crdt.New(crdt.WithClientID(10))
		conn := hpDial(t, ts, "room", false, crdt.New())
		hpSend(t, conn, "room", tagSync, ygsync.EncodeUpdate(textUpdate(d, "good")))
		gate.waitStore(t)
		hpSend(t, conn, "room", tagSync, ygsync.EncodeUpdate(textUpdate(d, "bad")))
		select {
		case <-refused:
		case <-time.After(2 * time.Second):
			t.Fatal("second update did not reach the refusal hook")
		}
		type frame struct {
			tag  uint64
			body []byte
			err  error
		}
		first := make(chan frame, 1)
		go func() {
			tag, body, err := hpRead(conn, "room", 2*time.Second)
			first <- frame{tag, body, err}
		}()
		select {
		case got := <-first:
			t.Fatalf("refusal passed the outstanding first store: %+v", got)
		case <-time.After(50 * time.Millisecond):
		}
		gate.release <- storeVerdict{stored: true}
		got := <-first
		require.NoError(t, got.err)
		require.Equal(t, tagSyncStatus, got.tag)
		require.Equal(t, []byte{1}, got.body)
		tag, body, err := hpRead(conn, "room", 2*time.Second)
		require.NoError(t, err)
		require.Equal(t, uint64(5), tag)
		payload, err := encoding.NewDecoder(body).ReadVarString()
		require.NoError(t, err)
		require.Equal(t, "refused:10:1", payload)
		tag, body, err = hpRead(conn, "room", 2*time.Second)
		require.NoError(t, err)
		require.Equal(t, tagSyncStatus, tag)
		require.Equal(t, []byte{0}, body)
		_, _, err = hpRead(conn, "room", 2*time.Second)
		var closeErr *gws.CloseError
		require.ErrorAs(t, err, &closeErr)
		require.Equal(t, 4413, closeErr.Code)
	})
}

type readyPersistence struct{ stored chan []byte }

func (*readyPersistence) LoadDoc(string) ([]byte, error) { return nil, nil }
func (p *readyPersistence) StoreUpdate(_ string, u []byte) error {
	p.stored <- append([]byte(nil), u...)
	return nil
}
func TestOnRoomReady_ACommitItMakesIsPersisted(t *testing.T) {
	p := &readyPersistence{stored: make(chan []byte, 4)}
	s := ygws.NewServerWithPersistence(p)
	s.PersistCoalesceWindow = -1
	calls := 0
	s.OnRoomReady = func(name string, d *crdt.Doc) {
		calls++
		require.Equal(t, "room", name)
		text := d.GetText("t")
		d.Transact(func(tx *crdt.Transaction) { text.Insert(tx, 0, "ready", nil) })
	}
	require.ErrorIs(t, s.Apply(context.Background(), "room", func(*crdt.Doc, func(func(*crdt.Transaction))) {}), ygws.ErrNoChanges)
	require.ErrorIs(t, s.Apply(context.Background(), "room", func(*crdt.Doc, func(func(*crdt.Transaction))) {}), ygws.ErrNoChanges)
	require.Equal(t, 1, calls)
	select {
	case u := <-p.stored:
		d := crdt.New()
		require.NoError(t, crdt.ApplyUpdateV1(d, u, nil))
		require.Equal(t, "ready", d.GetText("t").ToString())
	case <-time.After(2 * time.Second):
		t.Fatal("OnRoomReady commit was not persisted")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, s.Shutdown(ctx))

	t.Run("restored-complete-group-with-answer-once-stored", func(t *testing.T) {
		writer := crdt.New(crdt.WithClientID(10))
		predecessor := textUpdate(writer, "P")
		sv := writer.StateVector()
		text := writer.GetText("t")
		writer.Transact(func(txn *crdt.Transaction) { text.Insert(txn, 1, "U", nil) })
		guarded := crdt.EncodeStateAsUpdateV1(writer, sv)
		gate := newGatedStore()
		s, ts := storeServer(t, storedGate{gate}, gate, func(s *ygws.Server) {
			s.AnswerOnceStored = true
			s.OnLoadDocument = func(_ context.Context, _ string, d *crdt.Doc) error {
				if err := crdt.ApplyUpdateV1(d, predecessor, nil); err != nil {
					return err
				}
				d.SetGuardedParking(true)
				d.SetApplyCheck(func(any, *crdt.ApplyView) error { return nil })
				return nil
			}
			s.OnRoomReady = func(_ string, d *crdt.Doc) {
				require.NoError(t, d.ApplyGuardedUpdateV1(guarded))
			}
		})
		require.ErrorIs(t, s.Apply(context.Background(), "room", func(*crdt.Doc, func(func(*crdt.Transaction))) {}), ygws.ErrNoChanges)
		stored := gate.waitStore(t)
		copy := crdt.New()
		require.NoError(t, crdt.ApplyUpdateV1(copy, stored, nil))
		require.Zero(t, copy.StateVector().Clock(10), "the landing's store must not include its predecessor")
		require.NoError(t, crdt.ApplyUpdateV1(copy, predecessor, nil))
		require.Equal(t, "PU", copy.GetText("t").ToString())
		conn := hpDial(t, ts, "room", false, crdt.New())
		hpSend(t, conn, "room", tagSync, ygsync.EncodeUpdate(crdt.EncodeStateAsUpdateV1(writer, nil)))
		require.Empty(t, syncStatuses(t, conn, "room"), "a held update must wait for the landing's armed store")
		gate.release <- storeVerdict{stored: true}
		require.Equal(t, []uint64{1}, statusesFor(t, conn, 1), "the landing's completed store releases the answer")
	})
}

func TestALandingIsRelayedToEveryPeer(t *testing.T) {
	for _, integratedOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("integrated-only=%t", integratedOnly), func(t *testing.T) {
			s := ygws.NewServer()
			s.HocuspocusFraming = true
			s.RelayIntegratedOnly = integratedOnly
			s.OnLoadDocument = func(_ context.Context, _ string, d *crdt.Doc) error {
				d.SetGuardedParking(true)
				d.SetJudgedOrigins(func(any) bool { return true })
				d.SetApplyCheck(func(any, *crdt.ApplyView) error { return nil })
				return nil
			}
			ts := httptest.NewServer(s)
			t.Cleanup(ts.Close)
			w := crdt.New(crdt.WithClientID(10))
			p := textUpdate(w, "P")
			sv := w.StateVector()
			text := w.GetText("t")
			w.Transact(func(txn *crdt.Transaction) { text.Insert(txn, 1, "U", nil) })
			u := crdt.EncodeStateAsUpdateV1(w, sv)
			sender := hpDial(t, ts, "room", false, crdt.New())
			watcher := hpDial(t, ts, "room", false, crdt.New())
			hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(u))
			require.Equal(t, []uint64{1}, syncStatuses(t, sender, "room"))
			require.Equal(t, 1, s.GetDoc("room").PendingStats().Guarded)
			tags := tagsUntilPong(t, watcher, "room")
			if integratedOnly {
				require.NotContains(t, tags, tagSync, "no guarded bytes may reach the watcher before the predecessor")
			} else {
				require.Contains(t, tags, tagSync, "ordinary raw-frame relay remains enabled")
			}
			hpSend(t, watcher, "room", tagSync, ygsync.EncodeUpdate(p))
			// Bound the read by the predecessor sender's Pong first. Its
			// landing and predecessor relay have both been queued by then.
			for _, conn := range []*gws.Conn{watcher, sender} {
				hpSend(t, conn, "room", tagPing, nil)
				landings := 0
				for {
					tag, body, err := hpRead(conn, "room", 2*time.Second)
					require.NoError(t, err)
					if tag == tagPong {
						break
					}
					if tag != tagSync {
						continue
					}
					kind, update, err := ygsync.ReadSyncMessage(body)
					require.NoError(t, err)
					if kind != ygsync.MsgUpdate {
						continue
					}
					replica := crdt.New()
					require.NoError(t, crdt.ApplyUpdateV1(replica, update, nil))
					if replica.StateVector().Clock(10) == 0 {
						require.NoError(t, crdt.ApplyUpdateV1(replica, p, nil))
						if replica.GetText("t").ToString() == "PU" {
							landings++
						}
					}
				}
				require.Equal(t, 1, landings, "each peer must receive exactly the separate landing, not predecessor-plus-landing bytes")
			}
		})
	}
}

// updatesUntilPong sends a Ping and reads conn's frames up to its Pong. It
// returns the update of every sync Update frame and the flag of every
// SyncStatus frame on the way, each in order, so a caller sees what a peer
// was sent beside the answer to its own frame.
func updatesUntilPong(t *testing.T, conn *gws.Conn, room string) (updates [][]byte, statuses []uint64) {
	t.Helper()
	hpSend(t, conn, room, tagPing, nil)
	for {
		tag, body, err := hpRead(conn, room, 2*time.Second)
		require.NoError(t, err)
		switch tag {
		case tagPong:
			return updates, statuses
		case tagSyncStatus:
			flag, err := encoding.NewDecoder(body).ReadVarUint()
			require.NoError(t, err)
			statuses = append(statuses, flag)
		case tagSync:
			kind, update, err := ygsync.ReadSyncMessage(body)
			require.NoError(t, err)
			if kind == ygsync.MsgUpdate {
				updates = append(updates, update)
			}
		}
	}
}

// A landing and the parked work it unblocks are one commit, and every peer of
// the room is sent it in one frame: the peer that sent the guarded struct and
// its parked deletion, and the peer that sent the predecessor, which the room
// relays nothing else to. The frames a peer is sent are read up to the Pong
// that follows its own answer, so a frame that reaches the sender before its
// SyncStatus is counted and not skipped.
func TestALandingAndTheParkedWorkItUnblocksReachEveryPeerInOneFrame(t *testing.T) {
	for _, tc := range []struct {
		name      string
		configure func(*ygws.Server)
	}{
		{"every applied update is relayed", func(*ygws.Server) {}},
		{"only integrated updates are relayed", func(s *ygws.Server) { s.RelayIntegratedOnly = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &readyPersistence{stored: make(chan []byte, 16)}
			s := ygws.NewServerWithPersistence(store)
			s.PersistCoalesceWindow = -1
			s.HocuspocusFraming = true
			s.OnLoadDocument = func(_ context.Context, _ string, d *crdt.Doc) error {
				d.SetGuardedParking(true)
				d.SetJudgedOrigins(func(any) bool { return true })
				d.SetApplyCheck(func(any, *crdt.ApplyView) error { return nil })
				return nil
			}
			tc.configure(s)
			ts := httptest.NewServer(s)
			t.Cleanup(ts.Close)

			w := crdt.New(crdt.WithClientID(10), crdt.WithGC(false))
			p := textUpdate(w, "P")
			sv := w.StateVector()
			text := w.GetText("t")
			w.Transact(func(txn *crdt.Transaction) { text.Insert(txn, 1, "U", nil) })
			u := crdt.EncodeStateAsUpdateV1(w, sv)
			sv = w.StateVector()
			w.Transact(func(txn *crdt.Transaction) { text.Delete(txn, 1, 1) })
			del := crdt.EncodeStateAsUpdateV1(w, sv)

			sender := hpDial(t, ts, "room", false, crdt.New())
			other := hpDial(t, ts, "room", false, crdt.New())
			for _, parked := range [][]byte{u, del} {
				hpSend(t, other, "room", tagSync, ygsync.EncodeUpdate(parked))
				require.Equal(t, []uint64{1}, syncStatuses(t, other, "room"))
			}
			room := s.GetDoc("room")
			require.Equal(t, 1, room.PendingStats().Guarded)
			require.Equal(t, 1, room.PendingStats().DeleteRanges)
			// Whatever the room relayed of the two parked frames is read here,
			// before the predecessor is sent.
			tagsUntilPong(t, sender, "room")

			hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(p))
			sent := map[string][][]byte{}
			var statuses []uint64
			sent["the sender of the predecessor"], statuses = updatesUntilPong(t, sender, "room")
			require.Equal(t, []uint64{1}, statuses)
			sent["the other peer"], _ = updatesUntilPong(t, other, "room")
			require.Equal(t, "P", room.GetText("t").ToString())
			require.Equal(t, 0, room.PendingStats().Guarded)
			require.Equal(t, 0, room.PendingStats().DeleteRanges)

			for _, peer := range []struct {
				name   string
				relays int // frames that relay the predecessor itself
			}{{"the sender of the predecessor", 0}, {"the other peer", 1}} {
				t.Run(peer.name, func(t *testing.T) {
					var landings [][]byte
					relays := 0
					for _, update := range sent[peer.name] {
						if bytes.Equal(update, p) {
							relays++
						} else {
							landings = append(landings, update)
						}
					}
					require.Equal(t, peer.relays, relays, "relays of the predecessor")
					require.Len(t, landings, 1, "the landing must be sent, in one frame")
					replica := crdt.New(crdt.WithGC(false))
					require.NoError(t, crdt.ApplyUpdateV1(replica, p, nil))
					require.NoError(t, crdt.ApplyUpdateV1(replica, landings[0], nil))
					require.Equal(t, uint64(2), replica.StateVector().Clock(10), "the frame carries the guarded struct")
					require.Equal(t, "P", replica.GetText("t").ToString(), "the frame carries the parked deletion")
				})
			}

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			require.NoError(t, s.Shutdown(ctx))
			require.Len(t, store.stored, 2, "the predecessor's commit and the landing's are what is stored")
			persisted := crdt.New(crdt.WithGC(false))
			for range 2 {
				require.NoError(t, crdt.ApplyUpdateV1(persisted, <-store.stored, nil))
			}
			require.Equal(t, uint64(2), persisted.StateVector().Clock(10))
			require.Equal(t, "P", persisted.GetText("t").ToString())
		})
	}
}
