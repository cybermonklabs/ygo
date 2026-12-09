package crdt

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/internal/seam"
)

// A commit whose observer events cannot be built (here the seam makes
// building them panic) changes the document and runs no observer: the update
// log holds it marked Unobserved, also when its Transact callback panicked
// too, whose panic then reaches the caller. Every other commit is logged
// observed, a commit whose callback alone panicked included (its observers
// run), and a commit that changed nothing is not logged at all.
func TestUnit_UpdateLog_ACommitWhoseEventsCannotBeBuiltIsLoggedUnobserved(t *testing.T) {
	doc := newTestDoc(1)
	m := doc.GetMap("m")
	var observed []any
	doc.OnUpdate(func(_ []byte, origin any) { observed = append(observed, origin) })
	log := doc.OpenUpdateLog()
	defer log.Close()
	defer seam.Set("crdt.buildPhase2", func(origin any) {
		if origin == "unbuilt" || origin == "both" {
			panic("events not built")
		}
	})()

	require.PanicsWithValue(t, "events not built", func() {
		doc.Transact(func(txn *Transaction) { m.Set(txn, "a", 1) }, "unbuilt")
	})
	require.PanicsWithValue(t, "callback failed", func() {
		doc.Transact(func(txn *Transaction) {
			m.Set(txn, "b", 2)
			panic("callback failed")
		}, "callback")
	})
	require.PanicsWithValue(t, "callback failed", func() {
		doc.Transact(func(txn *Transaction) {
			m.Set(txn, "c", 3)
			panic("callback failed")
		}, "both")
	}, "the callback's panic survives the one building the events")
	require.PanicsWithValue(t, "events not built", func() {
		doc.Transact(func(*Transaction) {}, "unbuilt")
	})
	doc.Transact(func(txn *Transaction) { m.Set(txn, "d", 4) }, "plain")

	_, updates := log.Drain()
	got := make([]any, 0, len(updates))
	unobserved := make([]bool, 0, len(updates))
	for _, u := range updates {
		got = append(got, u.Origin)
		unobserved = append(unobserved, u.Unobserved)
	}
	assert.Equal(t, []any{"unbuilt", "callback", "both", "plain"}, got, "every commit that changed the document is logged")
	assert.Equal(t, []bool{true, false, true, false}, unobserved)
	assert.Equal(t, []any{"callback", "plain"}, observed, "OnUpdate ran for the observed commits alone")
	for _, k := range []string{"a", "b", "c", "d"} {
		_, ok := m.Get(k)
		assert.True(t, ok, "the commit setting %q stands", k)
	}
}
