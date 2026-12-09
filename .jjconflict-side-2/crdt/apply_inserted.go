package crdt

// InsertedItem describes one item integrated under an ApplyView's parent.
// ID is its Yjs client and starting clock. Key is the attribute or map-entry
// key, empty for a sequence child. Content is the decoded value of a keyed
// entry, or the content wrapper for a sequence child or text (*ContentType,
// *ContentString, *ContentFormat, *ContentEmbed, and the other content kinds).
// Type is the public shared type held by a ContentType item, nil otherwise.
// Treat all fields as read-only and use shared types only within the view's
// callback, under its document lock.
type InsertedItem struct {
	ID      ID
	Key     string
	Content any
	Type    SharedType
}

// Inserted returns the items this judged apply integrated directly under
// parent, in integration order. Empty newly inserted types are included; old
// items and items that only parked are not. It costs the number of items
// integrated under parent, not the size of that parent or document. It returns
// nil outside an apply check. The returned items and their content are read-only.
func (v *ApplyView) Inserted(parent SharedType) []InsertedItem {
	v.reads(parent.baseType())
	txn := v.state.txn.Load()
	if !v.state.checking || txn == nil {
		return nil
	}
	j := txn.applyJournal()
	if j == nil {
		return nil
	}
	return j.inserted[parent.baseType()]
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
	if item.ParentSub != nil {
		if value, ok := lastPlainVal(item.Content); ok {
			inserted.Content = value
		} else if inserted.Type != nil {
			inserted.Content = inserted.Type
		}
	} else if snapshot := copySplitContent(item.Content); snapshot != nil {
		// Splits mutate the content header, not its immutable values.
		inserted.Content = snapshot
	}
	j.inserted[item.Parent] = append(j.inserted[item.Parent], inserted)
	j.insertedOrder = append(j.insertedOrder, item.Parent)
}
