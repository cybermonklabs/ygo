package crdt

// OpenMark is a format mark that ApplyView.MarksBefore visits.
type OpenMark struct {
	ID  ID
	Key string
	// Value is the mark's value. It shares the document's memory: treat it as
	// read-only, and use it only within the view's callback.
	Value any
	// Inserted is whether the judged apply also integrated the mark.
	Inserted bool
}

// MarksBefore calls visit for each mark of a text that stands open at the item id
// and has no content between it and that item, nearest first, until visit returns
// false. A mark with content between it and the item is not visited, although it is
// open there too.
//
// It reads the text as it is after the judged update. The walk goes left from the
// item and stops at the first live character, embed or nested type, or at the start
// of the text. Of two marks with one key, the nearer one decides: one that ends the
// key hides those behind it, and a deleted one counts for nothing. id can name an
// item that the apply inserted, and one that it deleted, such as a mark that stood
// over another. An item that is not in the document, and a keyed entry, have no marks.
//
// Each item that the walk passes counts against what the apply may scan
// (WithIntegrateScanBudget, WithMaxIntegrateScan), and is in
// Transaction.IntegrateScanned. A deleted run that is one item counts once.
// MarksBefore is false where the next item would pass that limit: then there can be
// marks that it did not visit. The apply goes on, and has nothing left to scan with.
//
// It visits nothing outside an apply check, and panics once the view's callback has
// returned.
func (v *ApplyView) MarksBefore(id ID, visit func(OpenMark) bool) (complete bool) {
	doc, j := v.liveDoc(), v.judging()
	if j == nil {
		return true
	}
	item := doc.store.Find(id)
	if item == nil || item.ParentSub != nil || id.Clock > item.ID.Clock && item.showsContent() {
		return true
	}
	txn := v.state.txn.Load()
	var decided map[string]struct{}
	for at := item.Left; at != nil && !at.showsContent(); at = at.Left {
		if !txn.countScan() {
			return false
		}
		mark, isMark := at.Content.(*ContentFormat)
		if !isMark || at.Deleted {
			continue
		}
		if _, known := decided[mark.Key]; known {
			continue
		}
		if decided == nil {
			decided = make(map[string]struct{})
		}
		decided[mark.Key] = struct{}{}
		if mark.Val == nil {
			continue
		}
		open := OpenMark{ID: at.ID, Key: mark.Key, Value: mark.Val, Inserted: at.ID.Clock >= j.start.sv.Clock(at.ID.Client)}
		if !visit(open) {
			return true
		}
	}
	return true
}

// showsContent is whether item is a live part of its list that has a length.
func (item *Item) showsContent() bool { return !item.Deleted && item.Content.IsCountable() }

// countScan counts one item that a walk is about to pass, and is false where txn's
// apply may pass no more.
func (t *Transaction) countScan() bool {
	if b := t.boundedApply; b != nil && b.scanLimit > 0 && t.scanned-b.scanFrom >= b.scanLimit {
		return false
	}
	t.scanned++
	return true
}
