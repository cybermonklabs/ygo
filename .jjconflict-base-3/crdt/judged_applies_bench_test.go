package crdt

import (
	"fmt"
	"testing"
)

// Each sample applies one new character to the same 5,000-block, 1,000-client
// document. Setup and the writer's encoding are outside the timed region.
func BenchmarkApplyUpdateV1_UnjudgedOriginOnACheckedDocument(b *testing.B) {
	seed := New(WithClientID(1))
	x := seed.GetXmlFragment("x")
	seed.Transact(func(tx *Transaction) {
		for range 5000 {
			x.InsertElement(tx, x.Len(), NewYXmlElement("paragraph"))
		}
	})
	// The block author plus 999 other authors gives exactly 1,000 clients.
	for i := range 999 {
		w := New(WithClientID(ClientID(i + 2)))
		m := w.GetMap("clients")
		w.Transact(func(tx *Transaction) { m.Set(tx, fmt.Sprint(i), true) })
		if err := ApplyUpdateV1(seed, EncodeStateAsUpdateV1(w, nil), nil); err != nil {
			b.Fatal(err)
		}
	}
	state := EncodeStateAsUpdateV1(seed, nil)
	for _, checked := range []bool{false, true} {
		name := "unbounded"
		if checked {
			name = "checked-unjudged"
		}
		b.Run(name, func(b *testing.B) {
			d := New()
			if err := ApplyUpdateV1(d, state, nil); err != nil {
				b.Fatal(err)
			}
			w := New(WithClientID(5000))
			text := w.GetText("t")
			updates := make([][]byte, b.N)
			for i := range updates {
				sv := w.StateVector()
				w.Transact(func(tx *Transaction) { text.Insert(tx, text.Len(), "x", nil) })
				updates[i] = EncodeStateAsUpdateV1(w, sv)
			}
			if checked {
				d.SetApplyCheck(func(any, *ApplyView) error { panic("unjudged check") })
				d.SetJudgedOrigins(func(any) bool { return false })
				d.SetGuardedParking(true)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for _, u := range updates {
				if err := ApplyUpdateV1(d, u, "catch-up"); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
