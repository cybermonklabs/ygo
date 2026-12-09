package crdt

// EachChildItem calls fn for each item of f's list, in order, deleted items included: the ID of
// the item's first clock, the number of clocks it spans and whether it is deleted. Each child of
// the list holds one clock, so a child's item, deleted or not, spans one; a run of deleted
// children that collection or a peer's encoding merged into one item spans one clock per child
// it held, and is one call. Together with a state vector and a delete set taken
// earlier, the IDs tell which children were live then (an ID below the vector's clock and
// outside that delete set) and which are live now, without reading any child's content. Its work
// follows the items, not their clocks: an update can encode a run of any length as one item. It
// stops when fn returns false.
//
// Like EachChild, it does not take the document lock: the caller must prevent concurrent
// document writes. A detached fragment has no items, so fn is not called.
func (f *YXmlFragment) EachChildItem(fn func(id ID, length uint64, deleted bool) bool) {
	for item := f.start; item != nil; item = item.Right {
		if item.ParentSub != nil {
			continue
		}
		if !fn(item.ID, childItemLength(item), item.Deleted) {
			return
		}
	}
}

// childItemLength is the number of clocks item spans, one for each child of a list it holds.
func childItemLength(item *Item) uint64 {
	return max(item.Content.Len(), 1)
}

// ChildrenHolding answers, for every item ids covers, the clocks of f's children whose subtree
// holds it: that child itself, or an item nested in it at any depth, a keyed attribute of it
// included, deleted or not. A child is named by the clock EachChildItem gives it, so of a merged
// run of deleted children only the clocks ids covers are named, each its own child. untraced
// holds the IDs it could not follow to a child of f: IDs the document holds no item for, items
// collected with a deleted parent (a GC struct keeps no parent to follow), keyed attributes of f
// itself, which are no child of it, and items that do not stand under f.
//
// Its work follows the items ids covers and the types above them: a range of ids that one item
// spans is one step, a run of named clocks is one range of children, and each type above the
// queried items is walked up from once per call, however deep it stands and however many queried
// items it holds. Like EachChild, it does not take the document lock: the caller must prevent
// concurrent document writes.
func (f *YXmlFragment) ChildrenHolding(ids *IDSet) (children, untraced *IDSet) {
	return f.childrenHolding(ids, &childWalk{fragment: f})
}

func (f *YXmlFragment) childrenHolding(ids *IDSet, walk *childWalk) (children, untraced *IDSet) {
	children, untraced = NewIDSet(), NewIDSet()
	if ids == nil || ids.IsEmpty() {
		return children, untraced
	}
	var last *Item
	for _, client := range ids.Clients() {
		for _, r := range ids.Ranges(client) {
			end := r.Clock + r.Len
			for clock := r.Clock; clock < end; {
				var item *Item
				if f.doc != nil {
					item = f.doc.store.Find(ID{Client: client, Clock: clock})
				}
				if item == nil {
					untraced.Add(client, clock, end-clock)
					break
				}
				next := min(item.ID.Clock+item.Content.Len(), end)
				switch child := walk.holding(item); child {
				case nil:
					untraced.Add(client, clock, next-clock)
				case item:
					// item is in f's list: each clock it spans that ids covers is a child.
					children.Add(client, clock, next-clock)
				case last:
				default:
					children.Add(child.ID.Client, child.ID.Clock, 1)
					last = child
				}
				clock = next
			}
		}
	}
	return children, untraced
}

// childWalk follows items up to fragment, remembering for each type it passes through the item in
// fragment's list that holds it, so each type is walked up from once.
type childWalk struct {
	fragment *YXmlFragment
	// held is the answer of each type a walk passed through: the item in fragment's list holding
	// it, or nil where it stands under none.
	held map[*abstractType]*Item
	path []*abstractType
	// steps counts the parent links the walks read.
	steps int
}

// holding is the item in the fragment's list that item passes through last on its way up, or nil
// where item stands under no child of the fragment. A keyed attribute of the fragment itself is no
// child of it.
func (w *childWalk) holding(item *Item) *Item {
	var answer *Item
	w.path = w.path[:0]
	for item != nil {
		w.steps++
		parent := item.Parent
		if parent == nil {
			break
		}
		if parent == &w.fragment.abstractType {
			if item.ParentSub == nil {
				answer = item
			}
			break
		}
		if known, walked := w.held[parent]; walked {
			answer = known
			break
		}
		w.path = append(w.path, parent)
		item = parent.item
	}
	if len(w.path) > 0 && w.held == nil {
		w.held = make(map[*abstractType]*Item)
	}
	for _, walked := range w.path {
		w.held[walked] = answer
	}
	return answer
}
