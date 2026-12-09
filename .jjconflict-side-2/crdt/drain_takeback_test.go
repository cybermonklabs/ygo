package crdt

import (
	"errors"
	"reflect"
	"testing"
)

// requireDrainLinksSound checks what a drain taken back must leave behind:
// the winning move of every target is nil or a struct the store holds; every
// live subdocument holder in the store holds a registered, attached
// subdocument; every registered subdocument is attached to a live holder the
// store holds; and the subdocument of every parked holder is attached to
// nothing, so that a retry attaches it once.
func requireDrainLinksSound(t *testing.T, d *Doc) {
	t.Helper()
	d.mu.RLock()
	defer d.mu.RUnlock()
	for _, items := range d.store.clients {
		for _, it := range items {
			if m := it.MovedBy; m != nil && d.store.Find(m.ID) != m {
				t.Errorf("%v is moved by %v, which the store does not hold", it.ID, m.ID)
			}
			if cd, ok := it.Content.(*ContentDoc); ok && cd.Doc != nil && !it.Deleted {
				if d.subdocs[cd.Doc.guid] != cd.Doc || cd.Doc.item != it || cd.Doc.parent != d || cd.Doc.detached {
					t.Errorf("the live holder %v holds subdocument %s, which is not registered and attached to it", it.ID, cd.Doc.guid)
				}
			}
		}
	}
	for guid, sd := range d.subdocs {
		if sd.item == nil || d.store.Find(sd.item.ID) != sd.item || sd.item.Deleted || sd.parent != d {
			t.Errorf("subdocument %s is registered without a live holder the store holds", guid)
		}
	}
	if p := d.store.pending; p != nil {
		for _, it := range p.heldItems() {
			if cd, ok := it.Content.(*ContentDoc); ok && cd.Doc != nil && (cd.Doc.item != nil || cd.Doc.parent != nil || cd.Doc.detached) {
				t.Errorf("the subdocument %s of the parked holder %v is linked", cd.Doc.guid, it.ID)
			}
		}
	}
}

// drainPaths are the two judged drains a trusted struct can be taken back
// from: an ordinary judged apply's, and the one a guarded landing runs in its
// own transaction.
var drainPaths = []struct {
	name    string
	landing bool
}{{"ordinary judged apply", false}, {"guarded landing", true}}

// trustedDrainDoc is a document that judges every origin but "trusted", the
// drain a landing runs included, with a check that passes everything.
func trustedDrainDoc(landing bool) *Doc {
	d := New(WithGC(false))
	d.SetJudgedOrigins(func(o any) bool { return o != "trusted" })
	d.SetApplyCheck(passEverything)
	d.SetGuardedParking(landing)
	return d
}

// supplyRefusingTheDrain applies supply under a judged origin with a check
// that refuses the drain, and requires the supply to stand and the drain to
// be judged once. The supply's own error is ErrApplyCheckDrain; a landing's
// drain has no caller, so the supply that triggered the landing returns nil.
func supplyRefusingTheDrain(t *testing.T, d *Doc, landing bool, supply []byte) {
	t.Helper()
	drains := 0
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		if v.Drained() {
			drains++
			return errCheckRefused
		}
		return nil
	})
	var err error
	if r := func() (r any) {
		defer func() { r = recover() }()
		err = ApplyUpdateV1(d, supply, "supply")
		return nil
	}(); r != nil {
		t.Fatalf("the supply panicked: %v", r)
	}
	if landing && err != nil || !landing && !errors.Is(err, ErrApplyCheckDrain) {
		t.Fatalf("the supply returned %v", err)
	}
	if drains != 1 {
		t.Fatalf("the drain was judged %d times, want once", drains)
	}
	d.SetApplyCheck(passEverything)
}

// applyAll is a document holding every update, applied in order, unbounded.
func applyAll(t *testing.T, updates ...[]byte) *Doc {
	t.Helper()
	return seeded(t, NewClientID(), updates...)
}

// seeded is a document of client holding every update, applied in order.
func seeded(t *testing.T, client ClientID, updates ...[]byte) *Doc {
	t.Helper()
	d := New(WithClientID(client), WithGC(false))
	for _, u := range updates {
		judgedApply(t, d, u, nil)
	}
	return d
}

// A trusted move parked behind a struct a judged apply supplies is taken back
// with the drain that integrated it: the target is moved by nothing again, so
// the array renders and counts as before the drain, and the move stays parked
// for a later drain, which lands it as a document that never refused it does.
func TestUnit_DrainTakeBack_ARefusedDrainTakesBackATrustedMove(t *testing.T) {
	for _, path := range drainPaths {
		t.Run(path.name, func(t *testing.T) {
			w := New(WithClientID(10), WithGC(false))
			wa := w.GetArray("a")
			w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"a", "b"}) })
			p := EncodeStateAsUpdateV1(w, nil)
			sv := w.StateVector()
			w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"c"}) })
			u := EncodeStateAsUpdateV1(w, sv)
			abc := EncodeStateAsUpdateV1(w, nil)
			mover := seeded(t, 20, abc)
			sv = mover.StateVector()
			ma := mover.GetArray("a")
			mover.Transact(func(tx *Transaction) { ma.Move(tx, 0, 3) })
			move := EncodeStateAsUpdateV1(mover, sv)

			d := trustedDrainDoc(path.landing)
			da := d.GetArray("a")
			judgedApply(t, d, move, "trusted")
			supply := abc
			if path.landing {
				judgedApply(t, d, u, "page")
				supply = p
			}
			supplyRefusingTheDrain(t, d, path.landing, supply)

			if got := da.ToSlice(); !reflect.DeepEqual(got, []any{"a", "b", "c"}) || da.Len() != 3 {
				t.Fatalf("the array reads %v of length %d, want [a b c] of 3 as before the drain", got, da.Len())
			}
			if s := d.PendingStats(); s.Items != 1 || s.Guarded != 0 {
				t.Fatalf("pending %+v, want the move parked again", s)
			}
			requireDrainLinksSound(t, d)

			sv = w.StateVector()
			w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"d"}) })
			follow := EncodeStateAsUpdateV1(w, sv)
			judgedApply(t, d, follow, "supply")
			want := applyAll(t, abc, move, follow).GetArray("a").ToSlice()
			if got := da.ToSlice(); !reflect.DeepEqual(got, want) || d.PendingStats().Items != 0 {
				t.Fatalf("after the retry the array reads %v (pending %+v), want %v", got, d.PendingStats(), want)
			}
			requireDrainLinksSound(t, d)
		})
	}
}

// A drain taken back gives a target back the move that held it when the
// drain began, not the one that held it when the transaction began: the
// supply, or the landing before its drain, made that earlier move win, and
// that stands with it. M1 waits for its target and wins it as the target
// arrives; M2, which beats M1, parks behind the target's successor and wins
// it in the drain.
func TestUnit_DrainTakeBack_ARefusedDrainKeepsTheMoveItsTransactionMadeEarlier(t *testing.T) {
	for _, path := range drainPaths {
		t.Run(path.name, func(t *testing.T) {
			base := New(WithClientID(30), WithGC(false))
			ba := base.GetArray("a")
			base.Transact(func(tx *Transaction) { ba.Push(tx, []any{"p"}) })
			ps := EncodeStateAsUpdateV1(base, nil)

			w := seeded(t, 10, ps)
			wa, wm := w.GetArray("a"), w.GetMap("m")
			w.Transact(func(tx *Transaction) { wm.Set(tx, "z", 1) })
			z := EncodeStateAsUpdateV1(w, StateVector{30: 1})
			w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"a"}) })
			w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"b"}) })
			ab := EncodeStateAsUpdateV1(w, StateVector{30: 1, 10: 1})
			whole := EncodeStateAsUpdateV1(w, StateVector{30: 1})

			mover := func(client ClientID, from, to int) []byte {
				m := seeded(t, client, ps, whole)
				sv := m.StateVector()
				ma := m.GetArray("a")
				m.Transact(func(tx *Transaction) { ma.Move(tx, from, to) })
				return EncodeStateAsUpdateV1(m, sv)
			}
			m1 := mover(20, 1, 0) // a to the front: [a p b]
			m2 := mover(15, 1, 3) // a to the end, and 15 beats 20: [p b a]

			d := trustedDrainDoc(path.landing)
			da := d.GetArray("a")
			judgedApply(t, d, ps, "trusted")
			judgedApply(t, d, m1, "trusted") // integrated, its target pending
			judgedApply(t, d, m2, "trusted") // parked behind b
			supply := whole
			if path.landing {
				judgedApply(t, d, ab, "page") // guarded behind z
				supply = z
			}
			supplyRefusingTheDrain(t, d, path.landing, supply)

			target := d.store.Find(ID{Client: 10, Clock: 1})
			won := d.store.Find(ID{Client: 20, Clock: 0})
			if target == nil || won == nil || target.MovedBy != won {
				t.Fatalf("a is moved by %v, want M1, which won it before the drain", target.MovedBy)
			}
			if got := da.ToSlice(); !reflect.DeepEqual(got, []any{"a", "p", "b"}) || da.Len() != 3 {
				t.Fatalf("the array reads %v of length %d, want [a p b] of 3 as before the drain", got, da.Len())
			}
			if s := d.PendingStats(); s.Items != 1 || s.Guarded != 0 {
				t.Fatalf("pending %+v, want M2 parked again", s)
			}
			requireDrainLinksSound(t, d)

			sv := w.StateVector()
			w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"c"}) })
			follow := EncodeStateAsUpdateV1(w, sv)
			judgedApply(t, d, follow, "supply")
			want := applyAll(t, ps, whole, m1, m2, follow).GetArray("a").ToSlice()
			if got := da.ToSlice(); !reflect.DeepEqual(got, want) || d.PendingStats().Items != 0 {
				t.Fatalf("after the retry the array reads %v (pending %+v), want %v", got, d.PendingStats(), want)
			}
			requireDrainLinksSound(t, d)
		})
	}
}

// subdocEvents records the documents each OnSubdocs event names.
type subdocEvents struct{ added, removed, loaded []*Doc }

func watchSubdocs(d *Doc) *subdocEvents {
	e := &subdocEvents{}
	d.OnSubdocs(func(ev SubdocsEvent) {
		e.added = append(e.added, ev.Added...)
		e.removed = append(e.removed, ev.Removed...)
		e.loaded = append(e.loaded, ev.Loaded...)
	})
	return e
}

// parkedSubdoc is the subdocument the parked holder id carries.
func parkedSubdoc(t *testing.T, d *Doc, id ID) (*Item, *Doc) {
	t.Helper()
	for _, it := range d.store.pending.heldItems() {
		if it.ID == id {
			if cd, ok := it.Content.(*ContentDoc); ok && cd.Doc != nil {
				return it, cd.Doc
			}
		}
	}
	t.Fatalf("no parked holder %v carries a subdocument", id)
	return nil, nil
}

// A trusted subdocument parked behind the map value it replaces is taken back
// with the drain that attached it: no subdocument is registered or reported,
// the key reads its old value, and the parked holder carries the same
// subdocument, attached to nothing, which a later drain attaches once.
func TestUnit_DrainTakeBack_ARefusedDrainTakesBackATrustedSubdocument(t *testing.T) {
	for _, path := range drainPaths {
		t.Run(path.name, func(t *testing.T) {
			w := New(WithClientID(10), WithGC(false))
			wa, wm := w.GetArray("a"), w.GetMap("m")
			w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"a", "b"}) })
			p := EncodeStateAsUpdateV1(w, nil)
			sv := w.StateVector()
			w.Transact(func(tx *Transaction) { wm.Set(tx, "doc", "old") }) // 10:2
			u := EncodeStateAsUpdateV1(w, sv)
			whole := EncodeStateAsUpdateV1(w, nil)
			trusted := seeded(t, 20, whole)
			sv = trusted.StateVector()
			tm := trusted.GetMap("m")
			trusted.Transact(func(tx *Transaction) { tm.Set(tx, "doc", New(WithGUID("child"), WithAutoLoad(true))) })
			holder := EncodeStateAsUpdateV1(trusted, sv)

			d := trustedDrainDoc(path.landing)
			dm := d.GetMap("m")
			judgedApply(t, d, holder, "trusted")
			parked, child := parkedSubdoc(t, d, ID{Client: 20, Clock: 0})
			supply := whole
			if path.landing {
				judgedApply(t, d, u, "page")
				supply = p
			}
			events := watchSubdocs(d)
			supplyRefusingTheDrain(t, d, path.landing, supply)

			if subs := d.GetSubdocs(); len(subs) != 0 || len(events.added)+len(events.removed)+len(events.loaded) != 0 {
				t.Fatalf("%d subdocuments registered and events %+v, want none", len(subs), events)
			}
			if v, _ := dm.Get("doc"); v != "old" {
				t.Fatalf("the key reads %v, want its old value", v)
			}
			again, carried := parkedSubdoc(t, d, ID{Client: 20, Clock: 0})
			if again != parked || carried != child {
				t.Fatal("the parked holder does not carry the subdocument it parked with")
			}
			if child.item != nil || child.parent != nil || child.detached {
				t.Fatalf("the parked subdocument is linked: item %v, parent %v, detached %v", child.item != nil, child.parent != nil, child.detached)
			}
			requireDrainLinksSound(t, d)

			sv = w.StateVector()
			w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"c"}) })
			judgedApply(t, d, EncodeStateAsUpdateV1(w, sv), "supply")
			if v, _ := dm.Get("doc"); v != child {
				t.Fatalf("after the retry the key reads %v, want the parked subdocument", v)
			}
			if !reflect.DeepEqual(events.added, []*Doc{child}) || !reflect.DeepEqual(events.loaded, []*Doc{child}) || len(events.removed) != 0 {
				t.Fatalf("events %+v, want the parked subdocument added and loaded once", events)
			}
			if subs := d.GetSubdocs(); len(subs) != 1 || subs[0] != child || child.item != parked || child.parent != d {
				t.Fatal("after the retry the parked subdocument is not the one registered and attached")
			}
			requireDrainLinksSound(t, d)
		})
	}
}

// A drain that replaces a held subdocument's key, taken back, leaves the
// subdocument registered and attached to its holder, and reports no removal.
func TestUnit_DrainTakeBack_ARefusedDrainKeepsTheHeldSubdocumentItReplaced(t *testing.T) {
	for _, path := range drainPaths {
		t.Run(path.name, func(t *testing.T) {
			w := New(WithClientID(10), WithGC(false))
			wa, wm := w.GetArray("a"), w.GetMap("m")
			w.Transact(func(tx *Transaction) { wm.Set(tx, "doc", New(WithGUID("held"))) }) // 10:0
			first := EncodeStateAsUpdateV1(w, nil)
			sv := w.StateVector()
			w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"x"}) }) // 10:1
			x := EncodeStateAsUpdateV1(w, sv)
			trusted := seeded(t, 20, first, x)
			sv = trusted.StateVector()
			ta, tm := trusted.GetArray("a"), trusted.GetMap("m")
			trusted.Transact(func(tx *Transaction) { ta.Push(tx, []any{"y"}) }) // 20:0
			y := EncodeStateAsUpdateV1(trusted, sv)
			sv = trusted.StateVector()
			trusted.Transact(func(tx *Transaction) { tm.Set(tx, "doc", "new") }) // 20:1
			// The replacing struct alone: its sender's delete set, which names
			// the held holder, would delete it without any drain.
			_, replace, err := CutUpdateV1(EncodeStateAsUpdateV1(trusted, sv), map[ClientID][]ClockRange{20: {{Clock: 1, Len: 1}}})
			if err != nil {
				t.Fatal(err)
			}

			d := trustedDrainDoc(path.landing)
			dm := d.GetMap("m")
			judgedApply(t, d, first, "trusted")
			held := d.GetSubdocs()
			if len(held) != 1 {
				t.Fatalf("%d subdocuments held, want one", len(held))
			}
			holder := held[0].item
			judgedApply(t, d, replace, "trusted") // parked behind 20:0
			supply := y
			if path.landing {
				judgedApply(t, d, y, "page") // guarded behind x
				supply = x
			} else {
				judgedApply(t, d, x, "trusted")
			}
			events := watchSubdocs(d)
			supplyRefusingTheDrain(t, d, path.landing, supply)

			if subs := d.GetSubdocs(); len(subs) != 1 || subs[0] != held[0] || len(events.removed) != 0 {
				t.Fatalf("%d subdocuments held and %d removed, want the held one kept", len(subs), len(events.removed))
			}
			if held[0].item != holder || held[0].parent != d || held[0].detached || holder.Deleted {
				t.Fatal("the held subdocument is not attached to its live holder")
			}
			if v, _ := dm.Get("doc"); v != held[0] {
				t.Fatalf("the key reads %v, want the held subdocument", v)
			}
			if s := d.PendingStats(); s.Items != 1 || s.Guarded != 0 {
				t.Fatalf("pending %+v, want the replacing value parked again", s)
			}
			requireDrainLinksSound(t, d)

			// The sender of the replacing value sends it again: the apply
			// carries it and lands it.
			judgedApply(t, d, replace, "trusted")
			if v, _ := dm.Get("doc"); v != "new" || len(d.GetSubdocs()) != 0 || !reflect.DeepEqual(events.removed, []*Doc{held[0]}) {
				t.Fatalf("after the resend the key reads %v with %d subdocuments and removals %v", v, len(d.GetSubdocs()), events.removed)
			}
			requireDrainLinksSound(t, d)
		})
	}
}
