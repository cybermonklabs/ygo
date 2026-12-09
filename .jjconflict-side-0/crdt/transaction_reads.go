package crdt

// Reads inside a transaction.
//
// YMap.Get, YMap.Entries, Doc.StateVector and Doc.PendingStats take the
// document's lock, which the transaction already holds: inside a Transact or
// Doc.Speculate callback they deadlock. These reads take no lock. They answer
// the document as the transaction has left it so far, as ApplyView's reads do
// for an apply check, and they are valid only inside the callback that
// received the transaction: once it has committed they panic. A read of
// another document's type panics too. A detached type, one not yet in any
// document, is read from its preliminary content, as its own reads do.

// MapGet is m's value for key and whether m holds one, as YMap.Get returns
// them.
func (t *Transaction) MapGet(m *YMap, key string) (any, bool) {
	t.reads("MapGet", &m.abstractType)
	return m.getLocked(key)
}

// MapEntries is m's live entries, as YMap.Entries returns them. Each call
// returns a new map.
func (t *Transaction) MapEntries(m *YMap) map[string]any {
	t.reads("MapEntries", &m.abstractType)
	return m.entriesLocked()
}

// StateVector returns a copy of the document's state vector, as
// Doc.StateVector returns it: the clocks of the structs the document holds,
// what the transaction has added so far included.
func (t *Transaction) StateVector() StateVector {
	t.assertLive("StateVector")
	return t.doc.store.StateVector()
}

// EachXMLAttribute calls fn with the key and value of each of element's live
// attributes, the pairs GetAttributeValues returns, in no particular order,
// until fn returns false. A detached element gives its preliminary
// attributes. It builds no map and allocates nothing.
func (t *Transaction) EachXMLAttribute(element *YXmlElement, fn func(key string, value any) bool) {
	at := &element.abstractType
	t.reads("EachXMLAttribute", at)
	if at.detached() {
		for _, kv := range element.prelimAttrs {
			if !fn(kv.key, kv.value) {
				return
			}
		}
		return
	}
	for key, item := range at.itemMap {
		if item.Deleted {
			continue
		}
		if value, ok := lastPlainVal(item.Content); ok && !fn(key, value) {
			return
		}
	}
}

// PendingDeleteRanges is the number of delete ranges the document holds
// parked, waiting for a struct it lacks, as PendingStats().DeleteRanges
// reports it.
func (t *Transaction) PendingDeleteRanges() int {
	t.assertLive("PendingDeleteRanges")
	return t.doc.store.pendingDsRanges
}

// EncodePendingAsUpdateV1 encodes, as one V1 update, what the document holds
// parked: the structs of its pending queue and its pending delete ranges, as
// EncodeStateAsUpdateV1 merges them into the full state, each parked struct
// cut at its client's clock in the document. A document whose parked content
// is out of its state (SetParkedOutOfState) encodes it too: this is the
// parked work, not the state. It returns nil when nothing is parked, or only
// structs that lie below their clients' clocks. Applied to a document that
// holds the same integrated state, the update parks the same structs and
// delete ranges there.
func (t *Transaction) EncodePendingAsUpdateV1() []byte {
	t.assertLive("EncodePendingAsUpdateV1")
	s := t.doc.store
	if s.pending.heldStructs() == 0 && len(s.pendingDs.clients) == 0 {
		return nil
	}
	parts := parkedParts(t.doc, nil, encodeStructStoreV1)
	if len(parts) == 0 {
		return nil
	}
	empty := encodeStructStoreV1(nil, newDeleteSet(), nil)
	return mergeParts(empty, parts, MergeUpdatesV1)
}

// reads panics, as assertLive does, once t has committed, and when at
// belongs to another document.
func (t *Transaction) reads(method string, at *abstractType) {
	t.assertLive(method)
	if at.doc != nil && at.doc != t.doc {
		panic("crdt: Transaction." + method + " reads only the transaction's own document")
	}
}
