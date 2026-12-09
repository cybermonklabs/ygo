package crdt

// DeleteSet returns the document's delete set as DeleteSetFromDoc returns it: every deleted
// item, what the transaction has deleted so far included. It reads under the lock the
// transaction holds, so a caller inside a transaction (a speculation among them) reads the state
// that transaction has left without the deadlock DeleteSetFromDoc would meet there.
func (t *Transaction) DeleteSet() *IDSet {
	t.assertLive("DeleteSet")
	return idSetOfDeleteSet(buildDeleteSet(t.doc.store))
}

// DeleteSet returns the document's delete set as DeleteSetFromDoc returns it, read in the view:
// under the lock its apply check, commit note or View holds, so a reader at an exact commit
// position takes the delete set of that position, beside StateVector, without the deadlock
// DeleteSetFromDoc would meet there.
func (v *ApplyView) DeleteSet() *IDSet {
	return idSetOfDeleteSet(buildDeleteSet(v.liveDoc().store))
}

// EncodeStateVector is sv in the encoding EncodeStateVectorV1 writes for a document's state
// vector, which DecodeStateVectorV1 reads. It takes no lock, so a caller inside a transaction or a
// view encodes the vector it read there (Transaction.StateVector, ApplyView.StateVector).
func EncodeStateVector(sv StateVector) []byte {
	return encodeStateVector(sv)
}

// idSetOfDeleteSet is ds as an IDSet.
func idSetOfDeleteSet(ds DeleteSet) *IDSet {
	out := NewIDSet()
	for client, ranges := range ds.clients {
		for _, r := range ranges {
			out.Add(client, r.Clock, r.Len)
		}
	}
	return out
}
