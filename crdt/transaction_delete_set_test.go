package crdt

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Inside a transaction, DeleteSet holds the deletes of earlier transactions and the
// transaction's own, and equals DeleteSetFromDoc once the transaction has committed.
func TestUnit_Transaction_DeleteSetHoldsItsOwnAndEarlierDeletes(t *testing.T) {
	t.Parallel()
	doc := New(WithClientID(1))
	text := doc.GetText("t")
	doc.Transact(func(txn *Transaction) { text.Insert(txn, 0, "abcdef", nil) })
	doc.Transact(func(txn *Transaction) { text.Delete(txn, 0, 1) })

	var inside *IDSet
	doc.Transact(func(txn *Transaction) {
		text.Delete(txn, 3, 2)
		inside = txn.DeleteSet()
	})
	require.True(t, inside.Has(1, 0), "an earlier transaction's delete")
	require.True(t, inside.Has(1, 4), "the transaction's own delete")
	assert.False(t, inside.Has(1, 2), "a live character")
	assert.Equal(t, EncodeIDSet(DeleteSetFromDoc(doc)), EncodeIDSet(inside))
}

// A view's DeleteSet is the delete set of the state it reads: inside View, a commit note and
// DeleteSetFromDoc after it all agree.
func TestUnit_ApplyView_DeleteSetIsTheDeleteSetOfItsState(t *testing.T) {
	t.Parallel()
	var noted *IDSet
	doc := New(WithClientID(1), WithCommitNote(func(_ *Transaction, view *ApplyView) any {
		noted = view.DeleteSet()
		return nil
	}))
	text := doc.GetText("t")
	doc.Transact(func(txn *Transaction) { text.Insert(txn, 0, "abcdef", nil) })
	doc.Transact(func(txn *Transaction) { text.Delete(txn, 1, 2) })
	require.True(t, noted.Has(1, 1), "the committing transaction's delete, in its commit note's view")

	var viewed *IDSet
	doc.View(func(view *ApplyView) { viewed = view.DeleteSet() })
	assert.True(t, viewed.Has(1, 2))
	assert.False(t, viewed.Has(1, 3), "a live character")
	assert.Equal(t, EncodeIDSet(DeleteSetFromDoc(doc)), EncodeIDSet(viewed))
	assert.Equal(t, EncodeIDSet(viewed), EncodeIDSet(noted))
}

// EncodeStateVector of a vector read inside a transaction is the encoding EncodeStateVectorV1
// gives the document once it commits, and DecodeStateVectorV1 reads it back.
func TestUnit_EncodeStateVectorEqualsTheDocumentsEncoding(t *testing.T) {
	t.Parallel()
	doc := New(WithClientID(7))
	text := doc.GetText("t")
	peer := New(WithClientID(3))
	peerText := peer.GetText("t")
	peer.Transact(func(txn *Transaction) { peerText.Insert(txn, 0, "xy", nil) })
	require.NoError(t, ApplyUpdateV1(doc, EncodeStateAsUpdateV1(peer, nil), nil))
	var inside []byte
	doc.Transact(func(txn *Transaction) {
		text.Insert(txn, 0, "abc", nil)
		inside = EncodeStateVector(txn.StateVector())
	})
	assert.Equal(t, EncodeStateVectorV1(doc), inside)
	sv, err := DecodeStateVectorV1(inside)
	require.NoError(t, err)
	assert.Equal(t, doc.StateVector(), sv)
}
