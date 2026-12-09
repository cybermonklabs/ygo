package crdt

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"testing"
)

func TestUnit_GuardedParking_TheCapCountsBothQueuesAndResendsOnce(t *testing.T) {
	for _, parkedOut := range []bool{false, true} {
		t.Run(fmt.Sprintf("parked-out=%t", parkedOut), func(t *testing.T) {
			p, u := guardedPair(t, 10, "U")
			_, other := guardedPair(t, 20, "other")
			d := newJudgedParkingDoc()
			d.SetParkedOutOfState(parkedOut)
			d.SetMaxPendingItems(1)
			judgedApply(t, d, u, "page")
			judgedApply(t, d, u, "page")
			for _, origin := range []any{"page", "load"} {
				if err := ApplyUpdateV1(d, other, origin); !errors.Is(err, ErrPendingCap) {
					t.Fatalf("origin %v: %v", origin, err)
				}
			}
			if s := d.PendingStats(); s.Guarded != 1 || s.Items != 0 {
				t.Fatalf("%+v", s)
			}
			judgedApply(t, d, p, "load")
			if d.GetText("t").ToString() != "PU" {
				t.Fatal("queue no longer lands")
			}
		})
	}
}
func TestUnit_GuardedParking_ARefusedMixedPageRollsItsGuardedPartBack(t *testing.T) {
	_, parked := guardedPair(t, 10, "parked")
	w := New(WithClientID(20))
	text := w.GetText("t")
	w.Transact(func(tx *Transaction) { text.Insert(tx, 0, "bad", nil) })
	mixed, err := MergeUpdatesV1(parked, EncodeStateAsUpdateV1(w, nil))
	if err != nil {
		t.Fatal(err)
	}
	d := newJudgedParkingDoc()
	before := EncodeStateAsUpdateV1(d, nil)
	log := d.OpenUpdateLog()
	defer log.Close()
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		return &RefusedItemsError{Items: []ID{v.Inserted(d.share["t"])[0].ID}, Cause: errCheckRefused}
	})
	out, err := ApplyUpdateV1Outcome(d, mixed, "page")
	var refusal *RefusedItemsError
	if !errors.As(err, &refusal) || !errors.Is(err, ErrApplyCheck) || d.PendingStats().Guarded != 0 || !bytes.Equal(before, EncodeStateAsUpdateV1(d, nil)) {
		t.Fatalf("err=%v pending=%+v", err, d.PendingStats())
	}
	if out.Integrated != nil || out.Landed != nil || out.Parked || out.Held {
		t.Fatalf("refused page outcome: %+v", out)
	}
	_, rows := log.Drain()
	if len(rows) != 0 {
		t.Fatalf("refused page logged %+v", rows)
	}
}
func TestUnit_GuardedLanding_ARefusedParentDropsItsChildrenButNotASibling(t *testing.T) {
	w := New(WithClientID(10), WithGC(false))
	x := w.GetXmlFragment("x")
	w.Transact(func(tx *Transaction) { x.InsertElement(tx, 0, NewYXmlElement("predecessor")) })
	p := EncodeStateAsUpdateV1(w, nil)
	sv := w.StateVector()
	w.Transact(func(tx *Transaction) {
		bad := NewYXmlElement("bad")
		x.InsertElement(tx, 1, bad)
		bad.InsertElement(tx, 0, NewYXmlElement("child"))
	})
	bad := EncodeStateAsUpdateV1(w, sv)
	goodWriter := New(WithClientID(20), WithGC(false))
	judgedApply(t, goodWriter, p, nil)
	sv = goodWriter.StateVector()
	gx := goodWriter.GetXmlFragment("x")
	goodWriter.Transact(func(tx *Transaction) { gx.InsertElement(tx, 1, NewYXmlElement("good")) })
	good := EncodeStateAsUpdateV1(goodWriter, sv)
	d := newJudgedParkingDoc()
	judgedApply(t, d, bad, "page")
	judgedApply(t, d, good, "page")
	var dropped []ID
	d.OnGuardedRefused(func(ids []ID, _ error) { dropped = append(dropped, ids...) })
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		for _, parent := range v.ChangedTypes() {
			for _, item := range v.Inserted(parent) {
				if elem, ok := item.Type.(*YXmlElement); ok && elem.NodeName == "bad" {
					return &RefusedItemsError{Items: []ID{item.ID}, Cause: errCheckRefused}
				}
			}
		}
		return nil
	})
	judgedApply(t, d, p, "load")
	if len(dropped) != 2 || d.PendingStats().Guarded != 0 {
		t.Fatalf("dropped=%v pending=%+v", dropped, d.PendingStats())
	}
	children := d.GetXmlFragment("x").Children()
	if len(children) != 2 || children[1].(*YXmlElement).NodeName != "good" {
		t.Fatalf("children=%v", children)
	}
}
func TestUnit_GuardedLanding_ConcurrentCommitObserversFinishBeforeTheLanding(t *testing.T) {
	p, u := guardedPair(t, 10, "U")
	d := newJudgedParkingDoc()
	judgedApply(t, d, u, "page")
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	d.OnUpdate(func(_ []byte, o any) {
		if o == "supply" {
			once.Do(func() { close(entered); <-release })
		}
	})
	var checked bool
	var mu sync.Mutex
	d.SetApplyCheck(func(any, *ApplyView) error { mu.Lock(); checked = true; mu.Unlock(); return nil })
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := ApplyUpdateV1(d, p, "supply"); err != nil {
			t.Error(err)
		}
	}()
	<-entered
	d.Transact(func(tx *Transaction) { tx.GetMap("other").Set(tx, "k", true) })
	mu.Lock()
	premature := checked
	mu.Unlock()
	close(release)
	<-done
	if premature {
		t.Fatal("landing overtook supplying commit's observers")
	}
	if d.GetText("t").ToString() != "PU" {
		t.Fatal("no landing after observers finished")
	}
}
func TestUnit_JudgedOrigins_TheV2UnjudgedPathAlsoTakesAMove(t *testing.T) {
	base, u := moveUpdate(t)
	v2, err := UpdateV1ToV2(u)
	if err != nil {
		t.Fatal(err)
	}
	d := New()
	judgedApply(t, d, base, nil)
	d.SetApplyCheck(refuseEverything)
	calls := 0
	d.SetJudgedOrigins(func(any) bool { calls++; return false })
	if err := ApplyUpdateV2(d, v2, "load"); err != nil || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}
func TestUnit_CutUpdate_DeletesStayWholeAndRangesAreNormalized(t *testing.T) {
	w := New(WithClientID(10), WithGC(false))
	text := w.GetText("t")
	w.Transact(func(tx *Transaction) { text.Insert(tx, 0, "abcdef", nil) })
	w.Transact(func(tx *Transaction) { text.Delete(tx, 0, 1) })
	u := EncodeStateAsUpdateV1(w, nil)
	kept, cut, err := CutUpdateV1(u, map[ClientID][]ClockRange{10: {{Clock: 3, Len: 2}, {Clock: 1, Len: 3}, {Clock: 2, Len: 0}}})
	if err != nil {
		t.Fatal(err)
	}
	_, kd, err := decodeStructsV1(New(), kept)
	if err != nil {
		t.Fatal(err)
	}
	c, cd, err := decodeStructsV1(New(), cut)
	if err != nil {
		t.Fatal(err)
	}
	if !kd.IsDeleted(ID{Client: 10}) || len(cd.clients) != 0 || len(c[10]) != 1 || c[10][0].ID.Clock != 1 || c[10][0].Content.Len() != 4 {
		t.Fatalf("cut=%+v deletes=%v/%v", c[10], kd, cd)
	}
	if _, _, err := CutUpdateV1([]byte{255}, nil); err == nil {
		t.Fatal("malformed update accepted")
	}
}

func TestUnit_GuardedParking_ASecondParkDoesNotHideAPredecessorJustIntegrated(t *testing.T) {
	p, u := guardedPair(t, 10, "U")
	_, other := guardedPair(t, 20, "other")
	d := newJudgedParkingDoc()
	judgedApply(t, d, u, "page")
	mixed, err := MergeUpdatesV1(p, other)
	if err != nil {
		t.Fatal(err)
	}
	judgedApply(t, d, mixed, "page")
	if d.GetText("t").ToString() != "PU" || d.PendingStats().Guarded != 1 {
		t.Fatalf("text=%s pending=%+v", d.GetText("t").ToString(), d.PendingStats())
	}
}

func TestUnit_GuardedLanding_OriginPublishesOnlyItsCommittedUpdate(t *testing.T) {
	for _, withObserver := range []bool{false, true} {
		name := "without-update-observer"
		if withObserver {
			name = "with-update-observer"
		}
		t.Run(name, func(t *testing.T) {
			p, u := guardedPair(t, 10, "U")
			d := newJudgedParkingDoc()
			judgedApply(t, d, u, "page")
			var captured, observed []byte
			d.OnAfterTransaction(func(txn *Transaction) {
				if landing, ok := txn.Origin.(*GuardedLanding); ok {
					captured = landing.Update
				}
			})
			if withObserver {
				d.OnUpdate(func(update []byte, origin any) {
					if _, ok := origin.(*GuardedLanding); ok {
						observed = update
					}
				})
			}
			judgedApply(t, d, p, "load")
			if len(captured) == 0 {
				t.Fatal("landing update was not published before after-transaction observers")
			}
			if withObserver && &captured[0] != &observed[0] {
				t.Fatal("landing encoded its update twice")
			}
			replica := New()
			judgedApply(t, replica, captured, nil)
			if replica.StateVector().Clock(10) != 0 {
				t.Fatal("landing metadata included the predecessor")
			}
			judgedApply(t, replica, p, nil)
			if replica.GetText("t").ToString() != "PU" {
				t.Fatal("landing metadata omitted guarded content")
			}
		})
	}
}
