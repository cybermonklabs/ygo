package crdt

import (
	"errors"
	"reflect"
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

// TestUnit_GuardedLanding_RetriesOrdinaryPendingDeleteAfterLanding reproduces
// a guarded item whose deletion arrived earlier into ordinary pendingDs. After
// the landing integrates the item, the pending deletion must apply in a
// separate ordinary phase after the landing's observers without waiting for
// another remote update, and a second peer applying the emitted updates must
// reach the deleted state.
func TestUnit_GuardedLanding_RetriesOrdinaryPendingDeleteAfterLanding(t *testing.T) {
	w := New(WithClientID(10), WithGC(false))
	text := w.GetText("t")
	w.Transact(func(tx *Transaction) { text.Insert(tx, 0, "P", nil) })
	p := EncodeStateAsUpdateV1(w, nil)
	sv1 := w.StateVector()
	w.Transact(func(tx *Transaction) { text.Insert(tx, 1, "U", nil) })
	u := EncodeStateAsUpdateV1(w, sv1)
	sv2 := w.StateVector()
	w.Transact(func(tx *Transaction) { text.Delete(tx, 1, 1) })
	delU := EncodeStateAsUpdateV1(w, sv2)

	d := newJudgedParkingDoc()
	judgedApply(t, d, u, "page")
	judgedApply(t, d, delU, "page")
	if s := d.PendingStats(); s.Guarded != 1 || s.DeleteRanges != 1 {
		t.Fatalf("before supply: stats=%+v", s)
	}

	var checkOrigins []any
	d.SetApplyCheck(func(o any, _ *ApplyView) error {
		checkOrigins = append(checkOrigins, o)
		return nil
	})
	var emitted [][]byte
	var origins []any
	var textAtLandingObserver string
	d.OnUpdate(func(upd []byte, o any) {
		emitted = append(emitted, append([]byte(nil), upd...))
		origins = append(origins, o)
		if _, ok := o.(*GuardedLanding); ok {
			textAtLandingObserver = d.GetText("t").ToString()
		}
	})
	log := d.OpenUpdateLog()
	defer log.Close()

	judgedApply(t, d, p, "load")

	if got := d.GetText("t").ToString(); got != "P" {
		t.Fatalf("after landing+retry: text=%q, want %q (pending=%+v)", got, "P", d.PendingStats())
	}
	if s := d.PendingStats(); s.Guarded != 0 || s.DeleteRanges != 0 || s.Items != 0 {
		t.Fatalf("pending not cleared: %+v", s)
	}
	if textAtLandingObserver != "PU" {
		t.Fatalf("landing observer saw %q, want %q before ordinary pending retry", textAtLandingObserver, "PU")
	}
	if len(checkOrigins) != 1 {
		t.Fatalf("apply check ran %d times (%v), want 1 (landing only)", len(checkOrigins), checkOrigins)
	}
	if _, ok := checkOrigins[0].(*GuardedLanding); !ok {
		t.Fatalf("check origin=%T, want *GuardedLanding", checkOrigins[0])
	}
	if len(origins) != 3 || origins[0] != "load" {
		t.Fatalf("emitted origins=%v, want [load, *GuardedLanding, ordinary-retry]", origins)
	}
	if _, ok := origins[1].(*GuardedLanding); !ok {
		t.Fatalf("second origin=%T, want *GuardedLanding", origins[1])
	}
	if _, ok := origins[2].(*GuardedLanding); ok {
		t.Fatalf("third origin must not be *GuardedLanding")
	}

	// Second peer applying only the emitted commits reaches the same state
	// without any extra message.
	peer := New(WithGC(false))
	for _, upd := range emitted {
		judgedApply(t, peer, upd, nil)
	}
	if got := peer.GetText("t").ToString(); got != "P" {
		t.Fatalf("second peer text=%q, want %q", got, "P")
	}

	// UpdateLog records the landing and the ordinary retry separately.
	_, rows := log.Drain()
	if len(rows) != 3 {
		t.Fatalf("logged rows=%d, want 3", len(rows))
	}
}

// TestUnit_GuardedLanding_RetriesOrdinaryPendingStructUnjudgedAfterLanding
// verifies that an ordinary pending struct (including a move) waiting on a
// guarded struct integrates in a separate unjudged ordinary phase after the
// guarded landing, without entering the membership check or hitting bounded
// move refusal.
func TestUnit_GuardedLanding_RetriesOrdinaryPendingStructUnjudgedAfterLanding(t *testing.T) {
	w := New(WithClientID(10), WithGC(false))
	a := w.GetArray("a")
	w.Transact(func(tx *Transaction) { a.Push(tx, []any{"a", "b"}) })
	p := EncodeStateAsUpdateV1(w, nil)
	sv1 := w.StateVector()
	w.Transact(func(tx *Transaction) { a.Push(tx, []any{"c"}) })
	u := EncodeStateAsUpdateV1(w, sv1)
	sv2 := w.StateVector()
	w.Transact(func(tx *Transaction) { a.Move(tx, 0, 3) })
	moveAfterU := EncodeStateAsUpdateV1(w, sv2)

	d := newJudgedParkingDoc()
	d.GetArray("a")
	judgedApply(t, d, u, "page")
	// Unjudged apply parks the move in the ordinary pending queue because it
	// depends on client 10's clock 2 (held in the guarded queue).
	judgedApply(t, d, moveAfterU, "load")
	if s := d.PendingStats(); s.Guarded != 1 || s.Items != 1 {
		t.Fatalf("before supply: stats=%+v", s)
	}

	checkCalls := 0
	d.SetApplyCheck(func(o any, _ *ApplyView) error {
		checkCalls++
		if _, ok := o.(*GuardedLanding); !ok {
			t.Errorf("unexpected check origin %T", o)
		}
		return nil
	})
	var emitted [][]byte
	d.OnUpdate(func(upd []byte, _ any) {
		emitted = append(emitted, append([]byte(nil), upd...))
	})

	judgedApply(t, d, p, "load")

	if got := d.GetArray("a").ToSlice(); !reflect.DeepEqual(got, []any{"b", "c", "a"}) {
		t.Fatalf("array=%v, want [b c a] (pending=%+v)", got, d.PendingStats())
	}
	if s := d.PendingStats(); s.Guarded != 0 || s.Items != 0 {
		t.Fatalf("pending not empty: %+v", s)
	}
	if checkCalls != 1 {
		t.Fatalf("checkCalls=%d, want 1", checkCalls)
	}
	peer := New(WithGC(false))
	for _, upd := range emitted {
		judgedApply(t, peer, upd, nil)
	}
	if got := peer.GetArray("a").ToSlice(); !reflect.DeepEqual(got, []any{"b", "c", "a"}) {
		t.Fatalf("second peer array=%v, want [b c a]", got)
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

// TestUnit_GuardedLanding_OrdinaryPendingRetryKeepsDefaultCheckWhenParkingTurnsOff
// covers the transition where guarded parking is turned off while guarded work
// remains, and a judged ordinary parked struct depends on the landing. When
// SetJudgedOrigins is nil (or selects the retry), the retry keeps the default
// apply-check contract rather than bypassing it.
func TestUnit_GuardedLanding_OrdinaryPendingRetryKeepsDefaultCheckWhenParkingTurnsOff(t *testing.T) {
	w := New(WithClientID(10), WithGC(false))
	text := w.GetText("t")
	w.Transact(func(tx *Transaction) { text.Insert(tx, 0, "P", nil) })
	p := EncodeStateAsUpdateV1(w, nil)
	sv1 := w.StateVector()
	w.Transact(func(tx *Transaction) { text.Insert(tx, 1, "U", nil) })
	u := EncodeStateAsUpdateV1(w, sv1)
	sv2 := w.StateVector()
	w.Transact(func(tx *Transaction) { text.Insert(tx, 2, "EVIL", nil) })
	evil := EncodeStateAsUpdateV1(w, sv2)

	d := New(WithGC(false))
	d.GetText("t")
	d.SetApplyCheck(passEverything)
	d.SetGuardedParking(true)
	// No SetJudgedOrigins: every remote apply is judged.
	judgedApply(t, d, u, "page")
	if got := d.PendingStats().Guarded; got != 1 {
		t.Fatalf("guarded=%d, want 1", got)
	}

	// Turn guarded parking off while u stays guarded, then park evil in the
	// ordinary pending queue depending on u.
	d.SetGuardedParking(false)
	judgedApply(t, d, evil, "page")
	if s := d.PendingStats(); s.Guarded != 1 || s.Items != 1 {
		t.Fatalf("after turning off parking: stats=%+v, want Guarded=1 Items=1", s)
	}

	// Refuse EVIL whenever the apply check sees it.
	var checked []any
	var sawDrain bool
	d.SetApplyCheck(func(o any, v *ApplyView) error {
		checked = append(checked, o)
		if v.Drained() {
			sawDrain = true
		}
		for _, item := range v.Inserted(d.share["t"]) {
			if cs, ok := item.Content.(*ContentString); ok && cs.Str == "EVIL" {
				return errCheckRefused
			}
		}
		return nil
	})

	judgedApply(t, d, p, "load")

	if got := d.GetText("t").ToString(); got != "PU" {
		t.Fatalf("text=%q, want %q (EVIL must be refused by default apply check)", got, "PU")
	}
	if !sawDrain {
		t.Fatalf("expected default apply check to run on ordinary retry drain (checked=%v)", checked)
	}
	if s := d.PendingStats(); s.Guarded != 0 || s.Items != 1 {
		t.Fatalf("stats=%+v, want Guarded=0 Items=1 (refused ordinary drain stays parked)", s)
	}
}

// TestUnit_OnGuardedCommit_FiresOnlyForGuardedPhaseCommitsAndUnsubscribes
// verifies OnGuardedCommit ignores ordinary transactions, fires for both
// guarded landings and post-landing ordinary pending retries, shares the
// committed V1 diff with OnUpdate, and respects unsubscribe and Destroy.
func TestUnit_OnGuardedCommit_FiresOnlyForGuardedPhaseCommitsAndUnsubscribes(t *testing.T) {
	w := New(WithClientID(10), WithGC(false))
	text := w.GetText("t")
	w.Transact(func(tx *Transaction) { text.Insert(tx, 0, "P", nil) })
	p := EncodeStateAsUpdateV1(w, nil)
	sv1 := w.StateVector()
	w.Transact(func(tx *Transaction) { text.Insert(tx, 1, "U", nil) })
	u := EncodeStateAsUpdateV1(w, sv1)
	sv2 := w.StateVector()
	w.Transact(func(tx *Transaction) { text.Delete(tx, 1, 1) })
	delU := EncodeStateAsUpdateV1(w, sv2)

	d := newJudgedParkingDoc()
	var seenOrigins []any
	var seenUpdates [][]byte
	unsub := d.OnGuardedCommit(func(upd []byte, origin any) {
		seenOrigins = append(seenOrigins, origin)
		seenUpdates = append(seenUpdates, upd)
	})
	var ordinaryUpdates [][]byte
	d.OnUpdate(func(upd []byte, origin any) {
		if _, ok := origin.(*GuardedLanding); ok {
			ordinaryUpdates = append(ordinaryUpdates, upd)
		}
	})

	// Ordinary local and remote transactions must not trigger OnGuardedCommit.
	d.Transact(func(tx *Transaction) { tx.GetMap("m").Set(tx, "k", 1) })
	judgedApply(t, d, u, "page")
	judgedApply(t, d, delU, "page")
	if len(seenOrigins) != 0 {
		t.Fatalf("ordinary txns fired OnGuardedCommit: %v", seenOrigins)
	}

	judgedApply(t, d, p, "load")
	if len(seenOrigins) != 2 {
		t.Fatalf("got %d guarded commits (%v), want 2 (landing + ordinary retry)", len(seenOrigins), seenOrigins)
	}
	if _, ok := seenOrigins[0].(*GuardedLanding); !ok {
		t.Fatalf("first origin=%T, want *GuardedLanding", seenOrigins[0])
	}
	if _, ok := seenOrigins[1].(*GuardedLanding); ok {
		t.Fatalf("second origin must be ordinary retry, not *GuardedLanding")
	}
	if len(ordinaryUpdates) != 1 || &seenUpdates[0][0] != &ordinaryUpdates[0][0] {
		t.Fatal("landing OnGuardedCommit did not reuse OnUpdate bytes")
	}

	// Unsubscribe stops further notifications.
	unsub()
	p2, u2 := guardedPair(t, 20, "V")
	judgedApply(t, d, u2, "page")
	judgedApply(t, d, p2, "load")
	if len(seenOrigins) != 2 {
		t.Fatalf("unsubscribed callback still fired: %d", len(seenOrigins))
	}

	// Destroy clears guarded commit observers.
	d.OnGuardedCommit(func([]byte, any) {})
	d.Destroy()
	if len(d.onGuardedCommit) != 0 {
		t.Fatalf("Destroy left %d onGuardedCommit observers", len(d.onGuardedCommit))
	}
}
