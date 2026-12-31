package crdt

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUnit_Transact_APanicInTheEncodeOfACommitUnlocksAndIsLoggedUnobserved(t *testing.T) {
	for name, fnPanics := range map[string]bool{"the callback returned": false, "the callback panicked too": true} {
		t.Run(name, func(t *testing.T) {
			doc := newTestDoc(1)
			m := doc.GetMap("m")
			var observed []any
			doc.OnUpdate(func(_ []byte, origin any) { observed = append(observed, origin) })
			doc.OnAfterTransaction(func(txn *Transaction) { observed = append(observed, txn.Origin) })
			log := doc.OpenUpdateLog()
			defer log.Close()

			assert.Panics(t, func() {
				doc.Transact(func(txn *Transaction) {
					value := map[string]any{}
					m.Set(txn, "a", value)
					value["no peer can read it"] = func() {}
					if fnPanics {
						panic("callback failed")
					}
				}, "unencodable")
			})
			require.True(t, doc.mu.TryLock(), "the document stays locked")
			doc.mu.Unlock()
			doc.Transact(func(txn *Transaction) { m.Set(txn, "b", 1) }, "plain")

			_, updates := log.Drain()
			require.Len(t, updates, 2)
			assert.Equal(t, LoggedUpdate{Origin: "unencodable", Unobserved: true}, updates[0])
			assert.False(t, updates[1].Unobserved)
			assert.Equal(t, []any{"plain", "plain"}, observed)
		})
	}
}

func TestUnit_ApplyUpdateV1_APanicInTheEncodeOfACommitRunsNoFormatCleanup(t *testing.T) {
	for name, encodes := range map[string]bool{"the encode returns": true, "the encode panics": false} {
		t.Run(name, func(t *testing.T) {
			a, b := newTestDoc(1), newTestDoc(2)
			text, entries := a.GetText("t"), a.GetMap("m")
			a.Transact(func(txn *Transaction) {
				text.Insert(txn, 0, "abc", Attributes{"bold": true})
				entries.Set(txn, "a", map[string]any{})
			})
			b.GetText("t")
			b.SetApplyCheck(func(_ any, v *ApplyView) error {
				v.EachInserted(func(item InsertedItem) bool {
					if value, isMap := item.Content.(map[string]any); isMap && !encodes {
						value["no peer can read it"] = func() {}
					}
					return true
				})
				return nil
			})
			b.OnUpdate(func([]byte, any) {}) // a commit is encoded for its observers only
			var observed []any
			b.OnAfterTransaction(func(txn *Transaction) { observed = append(observed, txn.Origin) })
			apply := func() { _ = ApplyUpdateV1(b, a.EncodeStateAsUpdate(), "remote") }

			if encodes {
				apply()
				assert.Equal(t, []any{"remote", nil}, observed, "nil is the cleanup")
				return
			}
			assert.Panics(t, apply)
			assert.Empty(t, observed)
		})
	}
}
