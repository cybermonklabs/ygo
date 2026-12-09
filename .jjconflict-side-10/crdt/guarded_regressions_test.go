package crdt

import (
	"errors"
	"testing"
)

// TestUnit_GuardedLanding_AParkedWriteKeepsItsOwnSendersPermissions reproduces
// the guarded-queue analog of
// TestUnit_AllowedRoots_AParkedWriteKeepsItsOwnSendersPermissions: a page
// allowed only "public" parks a child whose container has not arrived, and a
// later trusted apply brings that container under "private" while the landing
// itself allows "private". The forged child must be refused rather than
// integrated, without dropping a valid guarded sibling under "public".
func TestUnit_GuardedLanding_AParkedWriteKeepsItsOwnSendersPermissions(t *testing.T) {
	d := newJudgedParkingDoc()
	d.GetText("public")
	d.SetAllowedRoots(func(o any) []string {
		if o == "page" {
			return []string{"public"}
		}
		return []string{"public", "private"}
	})

	// Client 2 writes a child into container (5, 0) before the container arrives.
	judgedApply(t, d, forgedChildUpdate("forged"), "page")
	// A legitimate sibling under "public" waits for its own predecessor.
	w := New(WithClientID(30), WithGC(false))
	pub := w.GetText("public")
	w.Transact(func(tx *Transaction) { pub.Insert(tx, 0, "A", nil) })
	pPub := EncodeStateAsUpdateV1(w, nil)
	sv := w.StateVector()
	w.Transact(func(tx *Transaction) { pub.Insert(tx, 1, "B", nil) })
	uPub := EncodeStateAsUpdateV1(w, sv)
	judgedApply(t, d, uPub, "page")

	if got := d.PendingStats().Guarded; got != 2 {
		t.Fatalf("guarded=%d, want 2", got)
	}

	var refused []ID
	var refusedCause error
	d.OnGuardedRefused(func(ids []ID, cause error) {
		refused = append(refused, ids...)
		refusedCause = cause
	})

	// Supply both predecessors in one trusted apply.
	supply, err := MergeUpdatesV1(privateContainerUpdate("private"), pPub)
	if err != nil {
		t.Fatal(err)
	}
	judgedApply(t, d, supply, "load")

	if got := len(d.store.clients[2]); got != 0 {
		t.Fatalf("guarded landing integrated %d structs from a page forbidden from \"private\"", got)
	}
	if got := d.GetText("public").ToString(); got != "AB" {
		t.Fatalf("public sibling did not land: got %q, want %q", got, "AB")
	}
	if got := d.PendingStats().Guarded; got != 0 {
		t.Fatalf("guarded=%d after landing, want 0", got)
	}
	if len(refused) != 1 || refused[0] != (ID{Client: 2, Clock: 0}) || !errors.Is(refusedCause, ErrRootNotAllowed) {
		t.Fatalf("refused=%v cause=%v, want [{2 0}] ErrRootNotAllowed", refused, refusedCause)
	}

	// Control: when the parking sender is allowed "private", the parked child lands.
	open := newJudgedParkingDoc()
	open.GetText("public")
	open.SetAllowedRoots(func(any) []string { return []string{"public", "private"} })
	judgedApply(t, open, forgedChildUpdate("allowed"), "page")
	judgedApply(t, open, privateContainerUpdate("private"), "load")
	if got := len(open.store.clients[2]); got != 1 {
		t.Fatalf("allowed sender's guarded child left %d structs, want 1", got)
	}
	if got := open.PendingStats().Guarded; got != 0 {
		t.Fatalf("open guarded=%d, want 0", got)
	}
}

// TestUnit_GuardedLanding_OnlyReadyGroupsConsumeTheLandingBudget reproduces
// two independent one-struct parks under ApplyBudget.Decoded = 1: supplying
// one predecessor must land that ready group without decoding or tripping on
// the still-blocked group; supplying the second predecessor later lands the
// second group.
func TestUnit_GuardedLanding_OnlyReadyGroupsConsumeTheLandingBudget(t *testing.T) {
	p1, u1 := guardedPair(t, 10, "A")
	p2, u2 := guardedPair(t, 20, "B")

	d := newJudgedParkingDoc()
	d.SetApplyBudget(func(any) ApplyBudget {
		return ApplyBudget{Decoded: 1, Structs: -1, Bytes: -1, Split: -1}
	})

	judgedApply(t, d, u1, "page")
	judgedApply(t, d, u2, "page")
	if got := d.PendingStats().Guarded; got != 2 {
		t.Fatalf("guarded=%d, want 2", got)
	}

	judgedApply(t, d, p1, "load")
	if got := d.GetText("t").ToString(); got != "PA" {
		t.Fatalf("after p1: text=%q, want %q (guarded=%d)", got, "PA", d.PendingStats().Guarded)
	}
	if got := d.PendingStats().Guarded; got != 1 {
		t.Fatalf("after p1: guarded=%d, want 1", got)
	}

	judgedApply(t, d, p2, "load")
	if got := d.GetText("t").ToString(); len(got) != 4 || d.PendingStats().Guarded != 0 {
		t.Fatalf("after p2: text=%q guarded=%d, want length 4 and guarded 0", got, d.PendingStats().Guarded)
	}
	if got := d.StateVector(); got.Clock(10) != 2 || got.Clock(20) != 2 {
		t.Fatalf("after p2: sv=%v", got)
	}
}

// TestUnit_GuardedLanding_ReadyClosureIncludesCrossClientDependents verifies
// that partitioning ready groups keeps cross-client dependency closure in one
// landing while still excluding an unrelated blocked group from the budget.
func TestUnit_GuardedLanding_ReadyClosureIncludesCrossClientDependents(t *testing.T) {
	// Client 10 writes "P" (clock 0) then "A" (clock 1).
	// Client 20 writes "B" (clock 0) with Origin=(10, 1).
	// Client 30 has an unrelated blocked struct waiting on (30, 0).
	w1 := New(WithClientID(10), WithGC(false))
	t1 := w1.GetText("t")
	w1.Transact(func(tx *Transaction) { t1.Insert(tx, 0, "P", nil) })
	p1 := EncodeStateAsUpdateV1(w1, nil)
	sv1 := w1.StateVector()
	w1.Transact(func(tx *Transaction) { t1.Insert(tx, 1, "A", nil) })
	u1 := EncodeStateAsUpdateV1(w1, sv1)

	w2 := New(WithClientID(20), WithGC(false))
	judgedApply(t, w2, EncodeStateAsUpdateV1(w1, nil), nil)
	sv2 := w2.StateVector()
	t2 := w2.GetText("t")
	w2.Transact(func(tx *Transaction) { t2.Insert(tx, 2, "B", nil) })
	u2 := EncodeStateAsUpdateV1(w2, sv2)

	p3, u3 := guardedPair(t, 30, "C")

	d := newJudgedParkingDoc()
	d.SetApplyBudget(func(any) ApplyBudget {
		return ApplyBudget{Decoded: 2, Structs: -1, Bytes: -1, Split: -1}
	})

	judgedApply(t, d, u1, "page")
	judgedApply(t, d, u2, "page")
	judgedApply(t, d, u3, "page")

	checks := 0
	d.SetApplyCheck(func(o any, _ *ApplyView) error {
		if _, ok := o.(*GuardedLanding); ok {
			checks++
		}
		return nil
	})

	judgedApply(t, d, p1, "load")
	if got := d.GetText("t").ToString(); got != "PAB" {
		t.Fatalf("after p1: text=%q, want %q", got, "PAB")
	}
	if checks != 1 {
		t.Fatalf("cross-client closure checks=%d, want 1 landing", checks)
	}
	if got := d.PendingStats().Guarded; got != 1 {
		t.Fatalf("after p1: guarded=%d, want 1", got)
	}

	judgedApply(t, d, p3, "load")
	if got := d.PendingStats().Guarded; got != 0 {
		t.Fatalf("after p3: guarded=%d, want 0", got)
	}
}
