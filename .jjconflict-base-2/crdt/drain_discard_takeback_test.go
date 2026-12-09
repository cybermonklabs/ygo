package crdt

import (
	"fmt"
	"reflect"
	"testing"
)

// A document that discards refused drains restores the moves a taken-back
// drain landed before it discards what the fill released, so the discarded
// move holds no target and nothing lands it later. This holds for an
// ordinary judged apply's drain and for a guarded landing's, whatever
// SetParkedOutOfState says.
func TestUnit_DrainTakeBack_ADiscardedDrainLeavesNoTargetHeldByItsMove(t *testing.T) {
	for _, path := range drainPaths {
		for _, parkedOut := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/parked-out=%t", path.name, parkedOut), func(t *testing.T) {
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
				d.SetParkedOutOfState(parkedOut)
				d.SetDiscardRefusedDrain(true)
				da := d.GetArray("a")
				judgedApply(t, d, move, "trusted")
				supply := abc
				if path.landing {
					judgedApply(t, d, u, "page")
					supply = p
				}
				supplyRefusingTheDrain(t, d, path.landing, supply)

				if got := da.ToSlice(); !reflect.DeepEqual(got, []any{"a", "b", "c"}) || da.Len() != 3 {
					t.Fatalf("the array reads %v of length %d, want [a b c] of 3", got, da.Len())
				}
				if s := d.PendingStats(); s.Items != 0 || s.Guarded != 0 {
					t.Fatalf("pending %+v, want the move discarded", s)
				}
				if target := d.store.Find(ID{Client: 10, Clock: 0}); target == nil || target.MovedBy != nil {
					t.Fatalf("the target of the discarded move is moved by %v", target.MovedBy)
				}
				requireDrainLinksSound(t, d)

				sv = w.StateVector()
				w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"d"}) })
				judgedApply(t, d, EncodeStateAsUpdateV1(w, sv), "supply")
				if got := da.ToSlice(); !reflect.DeepEqual(got, []any{"a", "b", "c", "d"}) {
					t.Fatalf("after a later apply the array reads %v, want the discarded move absent", got)
				}
				requireDrainLinksSound(t, d)
			})
		}
	}
}

// A discarded subdocument holder leaves its subdocument registered nowhere
// and attached to nothing, and reports no subdocument event, on both drain
// paths and either parked-out-of-state setting.
func TestUnit_DrainTakeBack_ADiscardedDrainLeavesNoSubdocumentOfItsHolder(t *testing.T) {
	for _, path := range drainPaths {
		for _, parkedOut := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/parked-out=%t", path.name, parkedOut), func(t *testing.T) {
				w := New(WithClientID(10), WithGC(false))
				wa, wm := w.GetArray("a"), w.GetMap("m")
				w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"a", "b"}) })
				p := EncodeStateAsUpdateV1(w, nil)
				sv := w.StateVector()
				w.Transact(func(tx *Transaction) { wm.Set(tx, "doc", "old") })
				u := EncodeStateAsUpdateV1(w, sv)
				whole := EncodeStateAsUpdateV1(w, nil)
				trusted := seeded(t, 20, whole)
				sv = trusted.StateVector()
				tm := trusted.GetMap("m")
				trusted.Transact(func(tx *Transaction) { tm.Set(tx, "doc", New(WithGUID("child"), WithAutoLoad(true))) })
				holder := EncodeStateAsUpdateV1(trusted, sv)

				d := trustedDrainDoc(path.landing)
				d.SetParkedOutOfState(parkedOut)
				d.SetDiscardRefusedDrain(true)
				dm := d.GetMap("m")
				judgedApply(t, d, holder, "trusted")
				_, child := parkedSubdoc(t, d, ID{Client: 20, Clock: 0})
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
				if s := d.PendingStats(); s.Items != 0 || s.Guarded != 0 {
					t.Fatalf("pending %+v, want the holder discarded", s)
				}
				if child.item != nil || child.parent != nil || child.detached {
					t.Fatalf("the discarded holder's subdocument is linked: item %v, parent %v, detached %v", child.item != nil, child.parent != nil, child.detached)
				}
				requireDrainLinksSound(t, d)

				sv = w.StateVector()
				w.Transact(func(tx *Transaction) { wa.Push(tx, []any{"c"}) })
				judgedApply(t, d, EncodeStateAsUpdateV1(w, sv), "supply")
				if v, _ := dm.Get("doc"); v != "old" || len(d.GetSubdocs()) != 0 || len(events.added) != 0 {
					t.Fatalf("after a later apply the key reads %v with %d subdocuments and %d added", v, len(d.GetSubdocs()), len(events.added))
				}
				requireDrainLinksSound(t, d)
			})
		}
	}
}
