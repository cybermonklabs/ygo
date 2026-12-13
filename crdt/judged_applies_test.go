package crdt

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"testing"
)

func judgedApply(t *testing.T, d *Doc, u []byte, o any) {
	t.Helper()
	if err := ApplyUpdateV1(d, u, o); err != nil {
		t.Fatal(err)
	}
}
func newJudgedParkingDoc() *Doc {
	d := New(WithGC(false))
	d.GetText("t")
	d.GetXmlFragment("x")
	d.SetApplyCheck(passEverything)
	d.SetJudgedOrigins(func(o any) bool { return o == "page" })
	d.SetGuardedParking(true)
	return d
}

// guardedPair makes U depend on P, with neither in the receiving document.
func guardedPair(t *testing.T, client ClientID, value string) (p, u []byte) {
	t.Helper()
	w := New(WithClientID(client), WithGC(false))
	text := w.GetText("t")
	w.Transact(func(tx *Transaction) { text.Insert(tx, 0, "P", nil) })
	p = EncodeStateAsUpdateV1(w, nil)
	sv := w.StateVector()
	w.Transact(func(tx *Transaction) { text.Insert(tx, 1, value, nil) })
	return p, EncodeStateAsUpdateV1(w, sv)
}
func moveUpdate(t *testing.T) (base, update []byte) {
	t.Helper()
	w := New(WithClientID(51))
	a := w.GetArray("a")
	w.Transact(func(tx *Transaction) { a.Push(tx, []any{"a", "b", "c"}) })
	base = EncodeStateAsUpdateV1(w, nil)
	sv := w.StateVector()
	w.Transact(func(tx *Transaction) { a.Move(tx, 0, 3) })
	return base, EncodeStateAsUpdateV1(w, sv)
}
func TestUnit_JudgedOrigins_AnUnjudgedApplyRunsNoCheckAndTakesAMove(t *testing.T) {
	base, u := moveUpdate(t)
	d := New()
	judgedApply(t, d, base, nil)
	d.GetArray("a")
	calls, origins := 0, 0
	d.SetApplyCheck(func(any, *ApplyView) error { calls++; return errors.New("no") })
	d.SetJudgedOrigins(func(any) bool { origins++; return false })
	judgedApply(t, d, u, "load")
	if calls != 0 || origins != 1 || !reflect.DeepEqual(d.GetArray("a").ToSlice(), []any{"b", "c", "a"}) {
		t.Fatalf("calls=%d origins=%d array=%v", calls, origins, d.GetArray("a").ToSlice())
	}
}
func TestUnit_JudgedOrigins_AJudgedApplyIsCheckedAndRefusesAMove(t *testing.T) {
	base, u := moveUpdate(t)
	d := New()
	judgedApply(t, d, base, nil)
	before := EncodeStateAsUpdateV1(d, nil)
	d.SetApplyCheck(passEverything)
	d.SetJudgedOrigins(func(any) bool { return true })
	if err := ApplyUpdateV1(d, u, "page"); !errors.Is(err, ErrInvalidUpdate) {
		t.Fatalf("move: %v", err)
	}
	if !bytes.Equal(before, EncodeStateAsUpdateV1(d, nil)) {
		t.Fatal("refused move changed state")
	}
	calls := 0
	d.SetApplyCheck(func(any, *ApplyView) error { calls++; return errCheckRefused })
	w := New(WithClientID(52))
	txt := w.GetText("t")
	w.Transact(func(tx *Transaction) { txt.Insert(tx, 0, "x", nil) })
	requireCheckRefused(t, ApplyUpdateV1(d, EncodeStateAsUpdateV1(w, nil), "page"), errCheckRefused)
	if calls != 1 {
		t.Fatalf("calls=%d", calls)
	}
}
func TestUnit_GuardedParking_APageParkedStructIsInNoEncode(t *testing.T) {
	for _, parkedOut := range []bool{false, true} {
		for _, refuse := range []bool{false, true} {
			t.Run(fmt.Sprintf("parked-out=%t/refuse=%t", parkedOut, refuse), func(t *testing.T) {
				p, u := guardedPair(t, 10, "U")
				_, ordinary := guardedPair(t, 20, "ordinary")
				d := newJudgedParkingDoc()
				d.SetParkedOutOfState(parkedOut)
				judgedApply(t, d, ordinary, "load")
				log := d.OpenUpdateLog()
				defer log.Close()
				out, err := ApplyUpdateV1Outcome(d, u, "page")
				if err != nil || !out.Parked || out.Held || out.Integrated != nil || out.Landed != nil {
					t.Fatalf("guarded park: out=%+v err=%v", out, err)
				}
				_, rows := log.Drain()
				if len(rows) != 1 || rows[0].Parked != nil || len(rows[0].Guarded) == 0 {
					t.Fatalf("guarded log row: %+v", rows)
				}
				if stats := d.PendingStats(); stats.Items != 1 || stats.Guarded != 1 {
					t.Fatalf("stats=%+v", stats)
				}
				checkGuardedCompositionEncodes(t, d, false, !parkedOut)
				d.SetApplyCheck(func(o any, _ *ApplyView) error {
					if _, landing := o.(*GuardedLanding); landing && refuse {
						return &RefusedItemsError{Items: []ID{{Client: 10, Clock: 1}}, Cause: errCheckRefused}
					}
					return nil
				})
				supplyingObserved := false
				d.OnAfterTransaction(func(txn *Transaction) {
					if txn.Origin == "supply" {
						supplyingObserved = true
						checkGuardedCompositionEncodes(t, d, false, !parkedOut)
					}
				})
				out, err = ApplyUpdateV1Outcome(d, p, "supply")
				if err != nil || !supplyingObserved || out.Parked || out.Held || out.Drained {
					t.Fatalf("supply: out=%+v err=%v observed=%t", out, err, supplyingObserved)
				}
				checkCompositionClock(t, "predecessor outcome", out.Integrated, ID{Client: 10, Clock: 1}, false)
				checkGuardedCompositionEncodes(t, d, !refuse, !parkedOut)
				if stats := d.PendingStats(); stats.Guarded != 0 || stats.Items != 1 {
					t.Fatalf("after landing: %+v", stats)
				}
			})
		}
	}
}
func TestUnit_GuardedParking_LoggedUpdateReportsTheGuardedBytes(t *testing.T) {
	p, u := guardedPair(t, 10, "U")
	d := newJudgedParkingDoc()
	log := d.OpenUpdateLog()
	defer log.Close()
	judgedApply(t, d, u, "page")
	_, rows := log.Drain()
	if len(rows) != 1 || len(rows[0].Guarded) == 0 || rows[0].Parked != nil {
		t.Fatalf("rows=%+v", rows)
	}
	copy := New()
	judgedApply(t, copy, p, nil)
	judgedApply(t, copy, rows[0].Guarded, nil)
	if got := copy.GetText("t").ToString(); got != "PU" {
		t.Fatal(got)
	}
}
func TestUnit_GuardedParking_AnUnjudgedDrainNeverLandsAGuardedStruct(t *testing.T) {
	p, u := guardedPair(t, 10, "U")
	d := newJudgedParkingDoc()
	judgedApply(t, d, u, "page")
	d.OnUpdate(func(_ []byte, o any) {
		if o == "catch-up" && d.GetText("t").ToString() != "P" {
			t.Error("guarded struct landed in catch-up")
		}
	})
	d.SetApplyCheck(func(o any, v *ApplyView) error {
		if _, ok := o.(*GuardedLanding); !ok {
			t.Errorf("checked %T", o)
		}
		return &RefusedItemsError{Items: []ID{{Client: 10, Clock: 1}}, Cause: errCheckRefused}
	})
	judgedApply(t, d, p, "catch-up")
	if got := d.GetText("t").ToString(); got != "P" {
		t.Fatal(got)
	}
}
func TestUnit_GuardedParking_AParkedDeleteRangeIsOrdinary(t *testing.T) {
	p, _ := guardedPair(t, 10, "U")
	w := New()
	judgedApply(t, w, p, nil)
	text := w.GetText("t")
	sv := w.StateVector()
	w.Transact(func(tx *Transaction) { text.Delete(tx, 0, 1) })
	d := newJudgedParkingDoc()
	log := d.OpenUpdateLog()
	defer log.Close()
	judgedApply(t, d, EncodeStateAsUpdateV1(w, sv), "page")
	_, rows := log.Drain()
	if s := d.PendingStats(); s.DeleteRanges != 1 || s.Guarded != 0 {
		t.Fatalf("%+v", s)
	}
	if len(rows) != 1 || len(rows[0].Parked) == 0 || len(rows[0].Guarded) != 0 {
		t.Fatalf("%+v", rows)
	}
	judgedApply(t, d, p, "load")
	if d.GetText("t").ToString() != "" {
		t.Fatal("ordinary delete did not drain")
	}
}
func TestUnit_GuardedLanding_ACatchUpThatSuppliesThePredecessorLandsTheGroupInItsOwnJudgedCommit(t *testing.T) {
	p, u := guardedPair(t, 10, "U")
	d := newJudgedParkingDoc()
	judgedApply(t, d, u, "page")
	log := d.OpenUpdateLog()
	defer log.Close()
	checks := 0
	observed := false
	d.OnUpdate(func(_ []byte, o any) {
		if o == "catch-up" {
			observed = true
		}
	})
	d.SetApplyCheck(func(o any, v *ApplyView) error {
		if _, ok := o.(*GuardedLanding); !ok || !observed || v.Drained() {
			t.Error("not a post-observer landing")
		}
		checks++
		return nil
	})
	judgedApply(t, d, p, "catch-up")
	_, rows := log.Drain()
	if len(rows) != 2 || rows[0].Origin != "catch-up" {
		t.Fatalf("rows=%+v", rows)
	}
	if _, ok := rows[1].Origin.(*GuardedLanding); !ok {
		t.Fatalf("origin %T", rows[1].Origin)
	}
	c := New()
	judgedApply(t, c, rows[0].Update, nil)
	if c.GetText("t").ToString() != "P" {
		t.Fatal("catch-up contains U")
	}
	judgedApply(t, c, rows[1].Update, nil)
	if c.GetText("t").ToString() != "PU" || checks != 1 || d.PendingStats().Guarded != 0 {
		t.Fatalf("state=%s checks=%d pending=%+v", c.GetText("t").ToString(), checks, d.PendingStats())
	}
}
func TestUnit_GuardedLanding_ARefusedItemAloneIsDroppedAndItsValidSiblingGroupsLand(t *testing.T) {
	p, bad := guardedPair(t, 10, "bad")
	_, good := guardedPair(t, 20, "good")
	q, _ := guardedPair(t, 20, "good")
	d := newJudgedParkingDoc()
	judgedApply(t, d, bad, "page")
	judgedApply(t, d, good, "page")
	checks, refused := 0, 0
	d.OnGuardedRefused(func(ids []ID, cause error) {
		_ = d.StateVector()
		if len(ids) != 1 || ids[0] != (ID{Client: 10, Clock: 1}) || !errors.Is(cause, errCheckRefused) {
			t.Errorf("ids=%v cause=%v", ids, cause)
		}
		refused++
	})
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		checks++
		for _, i := range v.Inserted(d.share["t"]) {
			if i.ID.Client == 10 {
				return &RefusedItemsError{Items: []ID{i.ID}, Cause: errCheckRefused}
			}
		}
		return nil
	})
	merged, err := MergeUpdatesV1(p, q)
	if err != nil {
		t.Fatal(err)
	}
	log := d.OpenUpdateLog()
	defer log.Close()
	judgedApply(t, d, merged, "load")
	_, rows := log.Drain()
	if checks != 2 || refused != 1 || len(rows) != 2 || d.PendingStats().Guarded != 0 {
		t.Fatalf("checks=%d refused=%d rows=%d pending=%+v", checks, refused, len(rows), d.PendingStats())
	}
	if got := d.GetText("t").ToString(); !bytes.Contains([]byte(got), []byte("good")) || bytes.Contains([]byte(got), []byte("bad")) {
		t.Fatal(got)
	}
}
func TestUnit_GuardedLanding_TheRefusedClientsLaterItemsStayGuarded(t *testing.T) {
	p, u := guardedPair(t, 10, "bad")
	d := newJudgedParkingDoc()
	judgedApply(t, d, u, "page")
	d.SetApplyCheck(func(any, *ApplyView) error {
		return &RefusedItemsError{Items: []ID{{Client: 10, Clock: 1}}, Cause: errCheckRefused}
	})
	judgedApply(t, d, p, "load")
	// Continue the original client's clock through a wire-level text suffix.
	later := encodeStructStoreV1(map[ClientID][]*Item{10: {{ID: ID{Client: 10, Clock: 4}, Origin: &ID{Client: 10, Clock: 3}, Content: NewContentString("later")}}}, newDeleteSet(), nil)
	judgedApply(t, d, later, "page")
	if s := d.PendingStats(); s.Guarded != 1 || s.Items != 0 {
		t.Fatalf("%+v", s)
	}
	if d.GetText("t").ToString() != "P" {
		t.Fatal("refused suffix integrated")
	}
}
func TestUnit_GuardedLanding_AGroupTheDocumentAlreadyHoldsLeavesAsHeld(t *testing.T) {
	p, u := guardedPair(t, 10, "U")
	d := newJudgedParkingDoc()
	judgedApply(t, d, u, "page")
	all, err := MergeUpdatesV1(p, u)
	if err != nil {
		t.Fatal(err)
	}
	checks := 0
	d.SetApplyCheck(func(any, *ApplyView) error { checks++; return nil })
	judgedApply(t, d, all, "load")
	if s := d.PendingStats(); s.Guarded != 0 || checks != 0 {
		t.Fatalf("stats=%+v checks=%d", s, checks)
	}
}
func TestUnit_ApplyGuardedUpdate_StoredGuardedBytesLandOnlyThroughTheJudgedLanding(t *testing.T) {
	p, u := guardedPair(t, 10, "U")
	d := newJudgedParkingDoc()
	if err := d.ApplyGuardedUpdateV1(u); err != nil {
		t.Fatal(err)
	}
	if d.StructCount() != 0 || d.PendingStats().Guarded != 1 {
		t.Fatal("stored bytes integrated before predecessor")
	}
	checked := false
	d.SetApplyCheck(func(o any, _ *ApplyView) error { _, checked = o.(*GuardedLanding); return nil })
	judgedApply(t, d, p, "load")
	if !checked || d.GetText("t").ToString() != "PU" {
		t.Fatal("stored bytes did not land through check")
	}
}
func TestUnit_ApplyGuardedUpdate_ACompleteGroupLandsAtOnceInAJudgedCommit(t *testing.T) {
	p, u := guardedPair(t, 10, "U")
	d := newJudgedParkingDoc()
	judgedApply(t, d, p, "load")
	checked := false
	d.SetApplyCheck(func(o any, _ *ApplyView) error { _, checked = o.(*GuardedLanding); return nil })
	if err := d.ApplyGuardedUpdateV1(u); err != nil {
		t.Fatal(err)
	}
	if !checked || d.GetText("t").ToString() != "PU" || d.PendingStats().Guarded != 0 {
		t.Fatal("complete stored group did not land")
	}
}
func TestUnit_ApplyView_InsertedNamesAnEmptyNewElement(t *testing.T) {
	w := New(WithClientID(10))
	x := w.GetXmlFragment("x")
	w.Transact(func(tx *Transaction) { x.InsertElement(tx, 0, NewYXmlElement("empty")) })
	d := newJudgedParkingDoc()
	checked := false
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		got := v.Inserted(d.share["x"])
		if len(got) != 1 {
			t.Fatalf("inserted=%+v", got)
		}
		ct, ok := got[0].Content.(*ContentType)
		if !ok || ct.Type.owner.(*YXmlElement).NodeName != "empty" || got[0].ID != (ID{Client: 10}) {
			t.Fatalf("item=%+v", got[0])
		}
		checked = true
		return nil
	})
	judgedApply(t, d, EncodeStateAsUpdateV1(w, nil), "page")
	if !checked {
		t.Fatal("no check")
	}
	d.View(func(v *ApplyView) {
		if v.Inserted(d.share["x"]) != nil {
			t.Fatal("inserted outside check")
		}
	})
}
func TestUnit_ApplyView_InsertedNamesTheFormatsAndAttributesAnApplyAdds(t *testing.T) {
	base := checkBase(t)
	d := checkedDoc(t, base)
	text := d.GetText("t")
	x := d.GetXmlFragment("x")
	p := x.Children()[0].(*YXmlElement)
	u := peerEdit(t, base, 22, func(tx *Transaction) {
		tx.GetText("t").Insert(tx, 0, "new", Attributes{"italic": true})
		paragraph(tx).SetAttribute(tx, "added", "yes")
	})
	seen := false
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		formats, strings := 0, 0
		for _, i := range v.Inserted(text) {
			if i.ID.Client != 22 {
				t.Fatal("old item")
			}
			switch i.Content.(type) {
			case *ContentFormat:
				formats++
			case *ContentString:
				strings++
			}
		}
		attrs := v.Inserted(p)
		if len(attrs) != 1 || attrs[0].Key != "added" || attrs[0].Content != "yes" || formats != 2 || strings != 1 {
			t.Fatalf("attrs=%v formats=%d strings=%d", attrs, formats, strings)
		}
		seen = true
		return nil
	})
	judgedApply(t, d, u, nil)
	if !seen {
		t.Fatal("no check")
	}
}
func TestUnit_ApplyView_DeletedOfADeletedAndALiveElement(t *testing.T) {
	w := New(WithClientID(10), WithGC(false))
	x := w.GetXmlFragment("x")
	w.Transact(func(tx *Transaction) {
		x.InsertElement(tx, 0, NewYXmlElement("a"))
		x.InsertElement(tx, 1, NewYXmlElement("b"))
	})
	d := newJudgedParkingDoc()
	judgedApply(t, d, EncodeStateAsUpdateV1(w, nil), "load")
	children := d.GetXmlFragment("x").Children()
	sv := w.StateVector()
	w.Transact(func(tx *Transaction) { x.Delete(tx, 0, 1) })
	seen := false
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		if !v.Deleted(children[0].(*YXmlElement)) || v.Deleted(children[1].(*YXmlElement)) || v.Deleted(d.share["x"]) {
			t.Error("wrong deletion answers")
		}
		seen = true
		return nil
	})
	judgedApply(t, d, EncodeStateAsUpdateV1(w, sv), "page")
	if !seen {
		t.Fatal("no check")
	}
}
func TestUnit_CutUpdate_KeptAndCutMergeBackToTheUpdate(t *testing.T) {
	p, u := guardedPair(t, 10, "abcdef")
	all, err := MergeUpdatesV1(p, u)
	if err != nil {
		t.Fatal(err)
	}
	kept, cut, err := CutUpdateV1(all, map[ClientID][]ClockRange{10: {{Clock: 2, Len: 3}}})
	if err != nil {
		t.Fatal(err)
	}
	merged, err := MergeUpdatesV1(kept, cut)
	if err != nil {
		t.Fatal(err)
	}
	a, b := New(), New()
	judgedApply(t, a, all, nil)
	judgedApply(t, b, merged, nil)
	if !bytes.Equal(EncodeStateAsUpdateV1(a, nil), EncodeStateAsUpdateV1(b, nil)) {
		t.Fatal("cut/kept did not reconstruct update")
	}
}
func TestUnit_CutUpdate_ASplitStructIsCutAtTheBoundary(t *testing.T) {
	_, u := guardedPair(t, 10, "abcdef")
	kept, cut, err := CutUpdateV1(u, map[ClientID][]ClockRange{10: {{Clock: 2, Len: 3}}})
	if err != nil {
		t.Fatal(err)
	}
	k, _, err := decodeStructsV1(New(), kept)
	if err != nil {
		t.Fatal(err)
	}
	c, _, err := decodeStructsV1(New(), cut)
	if err != nil {
		t.Fatal(err)
	}
	if len(k[10]) != 2 || len(c[10]) != 1 || c[10][0].ID.Clock != 2 || c[10][0].Content.(*ContentString).Str != "bcd" || k[10][1].ID.Clock != 5 {
		t.Fatalf("kept=%+v cut=%+v", k[10], c[10])
	}
}
func TestUnit_CutUpdate_KeptDecodesWithTheCutStructsAbsent(t *testing.T) {
	p, u := guardedPair(t, 10, "abcdef")
	all, err := MergeUpdatesV1(p, u)
	if err != nil {
		t.Fatal(err)
	}
	kept, cut, err := CutUpdateV1(all, map[ClientID][]ClockRange{10: {{Clock: 0, Len: 2}, {Clock: 5, Len: 2}}})
	if err != nil {
		t.Fatal(err)
	}
	k, _, err := decodeStructsV1(New(), kept)
	if err != nil {
		t.Fatal(err)
	}
	if len(k[10]) != 1 || k[10][0].ID.Clock != 2 || k[10][0].Content.Len() != 3 || len(cut) == 0 {
		t.Fatalf("kept=%+v", k[10])
	}
}
