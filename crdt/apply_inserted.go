package crdt

// InsertedItem describes one item a judged apply integrated. ID is its Yjs
// client and starting clock: of an item the document already held the start
// of, the first clock it lacked. Key is the attribute or map-entry key. It is
// empty for a sequence child, and also for an entry under the empty string.
// Content is what a reader of a keyed entry gets, its last plain value or its
// shared type, and the content wrapper for every other item (*ContentType,
// *ContentString, *ContentFormat, *ContentEmbed, *ContentDoc, and the other
// content kinds). Type is the public shared type held by a ContentType item,
// nil otherwise.
//
// Values is every value of a keyed ContentAny or ContentJSON entry, in order,
// and nil for any other item. A sender can give one entry several values. The
// document keeps them all, and Content is only the last.
//
// Content and Values are what arrived, also where the same apply has since
// split or deleted the item. They share the document's memory: treat all
// fields as read-only, and use them only within the view's callback, under its
// document lock.
type InsertedItem struct {
	ID      ID
	Key     string
	Content any
	Type    SharedType
	Values  []any
}

// Inserted returns the items this judged apply integrated directly under
// parent, in integration order. Empty newly inserted types are included; old
// items and items that only parked are not. It costs the number of items
// integrated under parent, not the size of that parent or document. It returns
// nil outside an apply check. The returned items and their content are read-only.
func (v *ApplyView) Inserted(parent SharedType) []InsertedItem {
	v.reads(parent.baseType())
	j := v.judging()
	if j == nil {
		return nil
	}
	return j.inserted[parent.baseType()]
}

// EachInserted calls visit for each item this judged apply integrated, under
// every parent and in integration order, until visit returns false. It shows
// what Inserted cannot be asked for: a root that no handle was opened for,
// which ChangedTypes leaves out, is visited as any other parent is.
//
// Items the document already held and items that only parked are not visited.
// Nor is a GC struct, which has no parent and no content.
//
// The check of a drain (Drained) is shown the update's items first, which the
// check of that update was shown before it, and then the drain's. A drain that
// a guarded landing runs is an apply of its own, so its check is shown the
// drain's items alone.
//
// It costs the number of items integrated, not the size of the document. It
// visits nothing outside an apply check, and panics once the view's callback
// has returned.
func (v *ApplyView) EachInserted(visit func(InsertedItem) bool) {
	v.liveDoc()
	j := v.judging()
	if j == nil {
		return
	}
	next := make(map[*abstractType]int)
	for _, parent := range j.insertedOrder {
		at := next[parent]
		next[parent] = at + 1
		if !visit(j.inserted[parent][at]) {
			return
		}
	}
}

// judging is the journal of the apply v's check judges, or nil for a view
// that is not an apply check's.
func (v *ApplyView) judging() *applyJournal {
	txn := v.state.txn.Load()
	if !v.state.checking || txn == nil {
		return nil
	}
	return txn.applyJournal()
}

// Deleted reports whether t's containing item is deleted as the apply left
// it. A root type has no containing item and is never deleted.
func (v *ApplyView) Deleted(t SharedType) bool {
	at := t.baseType()
	v.reads(at)
	return at.item != nil && at.item.Deleted
}

func (j *applyJournal) noteInserted(item *Item) {
	if item.Parent == nil {
		return
	}
	if j.inserted == nil {
		j.inserted = make(map[*abstractType][]InsertedItem)
	}
	inserted := InsertedItem{ID: item.ID, Key: parentSubKey(item.ParentSub), Content: item.Content}
	if ct, ok := item.Content.(*ContentType); ok && ct.Type != nil {
		inserted.Type = ct.Type.owner
	}
	if value, plain := lastPlainVal(item.Content); plain && item.ParentSub != nil {
		inserted.Content = value
		inserted.Values, _ = plainVals(item.Content)
	} else if item.ParentSub != nil && inserted.Type != nil {
		inserted.Content = inserted.Type
	} else if snapshot := copySplitContent(item.Content); snapshot != nil {
		// Splits mutate the content header, not its immutable values.
		inserted.Content = snapshot
	}
	j.inserted[item.Parent] = append(j.inserted[item.Parent], inserted)
	j.insertedOrder = append(j.insertedOrder, item.Parent)
}
