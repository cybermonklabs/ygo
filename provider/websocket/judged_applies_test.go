package websocket_test

import (
	"context"
	"errors"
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
}

func TestALandingIsRelayedToEveryPeer(t *testing.T) {
	s := ygws.NewServer()
	s.HocuspocusFraming = true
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
	other := hpDial(t, ts, "room", false, crdt.New())
	hpSend(t, other, "room", tagSync, ygsync.EncodeUpdate(u))
	require.Equal(t, []uint64{1}, syncStatuses(t, other, "room"))
	require.Equal(t, 1, s.GetDoc("room").PendingStats().Guarded)
	// This base has no RelayIntegratedOnly option, so the raw parked frame
	// may have reached sender. Consume it before checking the landing.
	tagsUntilPong(t, sender, "room")
	hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(p))
	for _, conn := range []*gws.Conn{sender, other} {
		hpSend(t, conn, "room", tagPing, nil)
		replica := crdt.New()
		require.NoError(t, crdt.ApplyUpdateV1(replica, p, nil))
		saw := false
		for {
			tag, body, err := hpRead(conn, "room", 2*time.Second)
			require.NoError(t, err)
			if tag == tagPong {
				break
			}
			if tag == tagSync {
				kind, update, err := ygsync.ReadSyncMessage(body)
				require.NoError(t, err)
				if kind == ygsync.MsgUpdate {
					require.NoError(t, crdt.ApplyUpdateV1(replica, update, nil))
					if replica.GetText("t").ToString() == "PU" {
						saw = true
					}
				}
			}
		}
		require.True(t, saw, "peer, including the predecessor sender, must receive the landing")
	}
}
func TestALandingPendingRetryIsPersistedAndRelayedToEveryPeer(t *testing.T) {
	persist := &readyPersistence{stored: make(chan []byte, 16)}
	s := ygws.NewServerWithPersistence(persist)
	s.PersistCoalesceWindow = -1
	s.HocuspocusFraming = true
	s.OnLoadDocument = func(_ context.Context, _ string, d *crdt.Doc) error {
		d.SetGuardedParking(true)
		d.SetJudgedOrigins(func(origin any) bool {
			return origin != "trusted"
		})
		d.SetApplyCheck(func(any, *crdt.ApplyView) error { return nil })
		return nil
	}
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)

	w := crdt.New(crdt.WithClientID(10), crdt.WithGC(false))
	p := textUpdate(w, "P")
	sv1 := w.StateVector()
	text := w.GetText("t")
	w.Transact(func(txn *crdt.Transaction) { text.Insert(txn, 1, "U", nil) })
	u := crdt.EncodeStateAsUpdateV1(w, sv1)
	sv2 := w.StateVector()
	w.Transact(func(txn *crdt.Transaction) { text.Delete(txn, 1, 1) })
	delU := crdt.EncodeStateAsUpdateV1(w, sv2)

	// Guard u and park delU as an ordinary pending delete before a second peer joins.
	sender := hpDial(t, ts, "room", false, crdt.New())
	hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(u))
	require.Equal(t, []uint64{1}, syncStatuses(t, sender, "room"))
	hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(delU))
	require.Equal(t, []uint64{1}, syncStatuses(t, sender, "room"))
	require.Equal(t, 1, s.GetDoc("room").PendingStats().Guarded)
	require.Equal(t, 1, s.GetDoc("room").PendingStats().DeleteRanges)

	// A second peer joins now, before P arrives: it receives the room's current
	// state (which excludes guarded u) and must reach "P" (not "PU") once P
	// triggers the landing + ordinary pending retry, with no further message.
	lateReplica := crdt.New(crdt.WithGC(false))
	late := hpDial(t, ts, "room", false, lateReplica)
	tagsUntilPong(t, late, "room")

	hpSend(t, sender, "room", tagSync, ygsync.EncodeUpdate(p))
	require.Equal(t, []uint64{1}, syncStatuses(t, sender, "room"))

	// Server doc must have applied both landing and pending delete immediately.
	require.Equal(t, "P", s.GetDoc("room").GetText("t").ToString())
	require.Equal(t, 0, s.GetDoc("room").PendingStats().Guarded)
	require.Equal(t, 0, s.GetDoc("room").PendingStats().DeleteRanges)

	// Late peer must receive both the landing and the retry update and converge
	// to "P" with no further message.
	hpSend(t, late, "room", tagPing, nil)
	for {
		tag, body, err := hpRead(late, "room", 2*time.Second)
		require.NoError(t, err)
		if tag == tagPong {
			break
		}
		if tag == tagSync {
			kind, upd, err := ygsync.ReadSyncMessage(body)
			require.NoError(t, err)
			if kind == ygsync.MsgUpdate {
				require.NoError(t, crdt.ApplyUpdateV1(lateReplica, upd, nil))
			}
		}
	}
	require.Equal(t, "P", lateReplica.GetText("t").ToString())

	// Sender must also receive both commits (landing + ordinary retry).
	senderReplica := crdt.New(crdt.WithGC(false))
	require.NoError(t, crdt.ApplyUpdateV1(senderReplica, p, nil))
	hpSend(t, sender, "room", tagPing, nil)
	for {
		tag, body, err := hpRead(sender, "room", 2*time.Second)
		require.NoError(t, err)
		if tag == tagPong {
			break
		}
		if tag == tagSync {
			kind, upd, err := ygsync.ReadSyncMessage(body)
			require.NoError(t, err)
			if kind == ygsync.MsgUpdate {
				require.NoError(t, crdt.ApplyUpdateV1(senderReplica, upd, nil))
			}
		}
	}
	require.Equal(t, "P", senderReplica.GetText("t").ToString())

	// Shutdown drains persistence; replaying persisted updates reproduces "P".
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, s.Shutdown(ctx))
	persistedDoc := crdt.New(crdt.WithGC(false))
	for {
		select {
		case upd := <-persist.stored:
			require.NoError(t, crdt.ApplyUpdateV1(persistedDoc, upd, nil))
		default:
			goto donePersist
		}
	}
donePersist:
	require.Equal(t, "P", persistedDoc.GetText("t").ToString())
}
