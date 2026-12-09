package crdt

import (
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// allocatedOnce is the heap bytes fn allocates in its one run: a first commit
// after a log opens runs once, so allocatedBy's fewest of three would read a later
// commit.
func allocatedOnce(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// A log opened without a base logs each commit as OpenUpdateLog's does, but
// hands over no base, on its first commit or after a Reset, and its first
// commit encodes no whole state: it allocates far less than the document's
// encoded state, where the same commit under a log that wants a base
// allocates at least that state.
func TestUnit_UpdateLog_WithoutBaseEncodesNoState(t *testing.T) {
	newDoc := func() (*Doc, *YText) {
		doc := New(WithClientID(1))
		txt := doc.GetText("t")
		doc.Transact(func(txn *Transaction) { txt.Insert(txn, 0, strings.Repeat("state ", 1<<16), nil) })
		return doc, txt
	}
	doc, txt := newDoc()
	state := len(EncodeStateAsUpdateV1(doc, nil))

	log := doc.OpenUpdateLogWithoutBase()
	defer log.Close()
	withoutBase := allocatedOnce(func() {
		doc.Transact(func(txn *Transaction) { txt.Insert(txn, 0, "a", nil) }, "a")
	})
	base, updates := log.Drain()
	assert.Nil(t, base, "a log opened without a base hands over none")
	assert.Equal(t, []any{"a"}, loggedOrigins(updates))
	assert.Less(t, withoutBase, uint64(state)/4, "the first commit encodes no whole state (state %d B)", state)

	doc.Transact(func(txn *Transaction) { txt.Insert(txn, 1, "b", nil) }, "b")
	assert.Equal(t, []any{"b"}, loggedOrigins(log.Reset()))
	doc.Transact(func(txn *Transaction) { txt.Insert(txn, 2, "c", nil) }, "c")
	base, updates = log.Drain()
	assert.Nil(t, base, "Reset keeps a log opened without a base wanting none")
	assert.Equal(t, []any{"c"}, loggedOrigins(updates))

	based, basedTxt := newDoc()
	withBaseLog := based.OpenUpdateLog()
	defer withBaseLog.Close()
	withBase := allocatedOnce(func() {
		based.Transact(func(txn *Transaction) { basedTxt.Insert(txn, 0, "a", nil) }, "a")
	})
	base, _ = withBaseLog.Drain()
	require.NotNil(t, base)
	assert.GreaterOrEqual(t, withBase, uint64(state), "a log that wants a base encodes the whole state on its first commit")
}
