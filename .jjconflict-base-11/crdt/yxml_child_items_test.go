package crdt

import (
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// childItemsDoc is a fragment of six paragraphs, "p0" to "p5", the last a blockquote holding
// one paragraph, each paragraph holding one text. It answers the fragment and the items of its
// children in order.
func childItemsDoc(t *testing.T) (*Doc, *YXmlFragment, []ID) {
	t.Helper()
	doc := New(WithClientID(1))
	root := doc.GetXmlFragment("prosemirror")
	doc.Transact(func(txn *Transaction) {
		for i := range 5 {
			p := NewYXmlElement("paragraph")
			root.InsertElement(txn, i, p)
			text := NewYXmlText()
			p.Insert(txn, 0, text)
			text.Insert(txn, 0, "p"+string(rune('0'+i)), nil)
		}
		quote := NewYXmlElement("blockquote")
		root.InsertElement(txn, 5, quote)
		inner := NewYXmlElement("paragraph")
		quote.Insert(txn, 0, inner)
		text := NewYXmlText()
		inner.Insert(txn, 0, text)
		text.Insert(txn, 0, "quoted", nil)
	})
	var items []ID
	root.EachChildItem(func(id ID, length uint64, deleted bool) bool {
		require.False(t, deleted)
		require.Equal(t, uint64(1), length)
		items = append(items, id)
		return true
	})
	require.Len(t, items, 6)
	return doc, root, items
}

// childIDs is every clock of set, in order: the children ChildrenHolding names.
func childIDs(set *IDSet) []ID {
	var ids []ID
	for _, client := range set.Clients() {
		for _, r := range set.Ranges(client) {
			for clock := r.Clock; clock < r.Clock+r.Len; clock++ {
				ids = append(ids, ID{Client: client, Clock: clock})
			}
		}
	}
	return ids
}

// eachChild is every child EachChildItem reports, one ID per clock of each item, with whether it
// is deleted.
func eachChild(f *YXmlFragment) (ids []ID, deleted []bool) {
	f.EachChildItem(func(id ID, length uint64, gone bool) bool {
		for clock := id.Clock; clock < id.Clock+length; clock++ {
			ids, deleted = append(ids, ID{Client: id.Client, Clock: clock}), append(deleted, gone)
		}
		return true
	})
	return ids, deleted
}

// changedSince is the IDs doc inserted and deleted since the state vector and delete set taken
// before: the update since the vector names the inserts, and the delete set outside the earlier
// one names the deletes.
func changedSince(t *testing.T, doc *Doc, sv StateVector, ds *IDSet) *IDSet {
	t.Helper()
	ids, err := ContentIDsFromUpdateV1(EncodeStateAsUpdateV1(doc, sv))
	require.NoError(t, err)
	return MergeIDSets(ids.Inserts, ExcludeIDSet(DeleteSetFromDoc(doc), ds))
}

// The IDs changed since a state vector and a delete set name the children they change: an
// insert into a kept block, a delete inside one, a whole block deleted, a nested block deleted
// inside a kept one, an attribute set, and a block inserted. A text the deleted nested block
// held is collected with it and cannot be followed; the nested block's own item names its
// child. Unchanged children are named by nothing.
func TestUnit_YXmlFragment_ChildrenHoldingNamesTheChangedChildren(t *testing.T) {
	t.Parallel()
	doc, root, items := childItemsDoc(t)
	sv, ds := doc.StateVector(), DeleteSetFromDoc(doc)
	var inserted *YXmlElement
	doc.Transact(func(txn *Transaction) {
		children := root.Children()
		children[1].(*YXmlElement).Children()[0].(*YXmlText).Insert(txn, 2, " more", nil)
		children[0].(*YXmlElement).SetAttribute(txn, "blockId", "b0")
		children[4].(*YXmlElement).Children()[0].(*YXmlText).Delete(txn, 0, 1)
		children[5].(*YXmlElement).Delete(txn, 0, 1)
		root.Delete(txn, 3, 1)
		inserted = NewYXmlElement("paragraph")
		root.InsertElement(txn, 5, inserted)
	})

	children, untraced := root.ChildrenHolding(changedSince(t, doc, sv, ds))
	all, gone := eachChild(root)
	require.Len(t, all, 7, "the six children and the inserted one, the deleted one included")
	insertedID := all[slices.IndexFunc(all, func(id ID) bool { return !slices.Contains(items, id) })]
	want := []ID{items[0], items[1], items[3], items[4], items[5], insertedID}
	assert.ElementsMatch(t, want, childIDs(children), "the changed children, each once")
	assert.False(t, children.HasID(items[2]), "the untouched paragraph is named by nothing")
	assert.False(t, untraced.IsEmpty(), "the text collected with the deleted nested paragraph cannot be followed")

	deleted := map[ID]bool{}
	for i, id := range all {
		deleted[id] = gone[i]
	}
	assert.True(t, deleted[items[3]], "the deleted block keeps its item in the list, marked deleted")
	assert.False(t, deleted[insertedID])
}

// A doc that holds no item at an ID, and an item of another root, are untraced; an empty set
// names nothing.
func TestUnit_YXmlFragment_ChildrenHoldingLeavesForeignIDsUntraced(t *testing.T) {
	t.Parallel()
	doc, root, _ := childItemsDoc(t)
	other := doc.GetXmlFragment("other")
	doc.Transact(func(txn *Transaction) { other.InsertElement(txn, 0, NewYXmlElement("paragraph")) })
	var otherID ID
	other.EachChildItem(func(id ID, _ uint64, _ bool) bool {
		otherID = id
		return false
	})

	ids := NewIDSet()
	ids.Add(otherID.Client, otherID.Clock, 1)
	ids.Add(7, 0, 3)
	children, untraced := root.ChildrenHolding(ids)
	assert.True(t, children.IsEmpty())
	assert.True(t, untraced.HasID(otherID))
	assert.True(t, untraced.Has(7, 2))

	children, untraced = root.ChildrenHolding(NewIDSet())
	assert.True(t, children.IsEmpty())
	assert.True(t, untraced.IsEmpty())
}

// Two deleted children that collection merged into one item, as a peer can then encode them, are
// one call that spans both clocks, so a walk counts every child the list held.
func TestUnit_YXmlFragment_EachChildItemSpansAMergedDeletedRun(t *testing.T) {
	t.Parallel()
	doc := New(WithClientID(1))
	root := doc.GetXmlFragment("prosemirror")
	doc.Transact(func(txn *Transaction) {
		for i := range 4 {
			root.InsertElement(txn, i, NewYXmlElement("paragraph"))
		}
	})
	doc.Transact(func(txn *Transaction) { root.Delete(txn, 1, 2) })
	RunGC(doc)
	decoded := New(WithClientID(2))
	require.NoError(t, ApplyUpdateV1(decoded, EncodeStateAsUpdateV1(doc, nil), nil))

	type call struct {
		clock, length uint64
		deleted       bool
	}
	var calls []call
	decoded.GetXmlFragment("prosemirror").EachChildItem(func(id ID, length uint64, deleted bool) bool {
		calls = append(calls, call{id.Clock, length, deleted})
		return true
	})
	assert.Equal(t, []call{{0, 1, false}, {1, 2, true}, {3, 1, false}}, calls)
}

// An element's own keyed attribute is no child of it, so ChildrenHolding called on the element
// leaves its ID untraced.
func TestUnit_YXmlFragment_ChildrenHoldingLeavesOwnAttributeUntraced(t *testing.T) {
	t.Parallel()
	doc := New(WithClientID(1))
	root := doc.GetXmlFragment("root")
	parent := NewYXmlElement("parent")
	doc.Transact(func(txn *Transaction) { root.InsertElement(txn, 0, parent) })
	sv := doc.StateVector()
	doc.Transact(func(txn *Transaction) { parent.SetAttribute(txn, "name", "value") })
	changes, err := ContentIDsFromUpdateV1(EncodeStateAsUpdateV1(doc, sv))
	require.NoError(t, err)
	require.False(t, changes.Inserts.IsEmpty())
	children, untraced := parent.ChildrenHolding(changes.Inserts)
	assert.True(t, children.IsEmpty(), "an element's attribute is not one of its children")
	assert.True(t, ExcludeIDSet(changes.Inserts, untraced).IsEmpty(), "the attribute's ID is untraced")
}

// Two adjacent deleted children that collection merged into one item keep their own IDs: in
// the live store and in a store loaded from its encoding, a change of the second names the
// second, and a change of both names both.
func TestUnit_YXmlFragment_ChildrenHoldingMergedDeletedChildren(t *testing.T) {
	t.Parallel()
	doc := New(WithClientID(1))
	root := doc.GetXmlFragment("root")
	doc.Transact(func(txn *Transaction) {
		for i := range 4 {
			root.InsertElement(txn, i, NewYXmlElement("paragraph"))
		}
	})
	before, _ := eachChild(root)
	require.Len(t, before, 4)

	doc.Transact(func(txn *Transaction) { root.Delete(txn, 1, 1) })
	sv, ds := doc.StateVector(), DeleteSetFromDoc(doc)
	doc.Transact(func(txn *Transaction) { root.Delete(txn, 1, 1) })
	RunGC(doc)
	tombstone := doc.store.Find(before[1])
	require.NotNil(t, tombstone)
	require.Same(t, tombstone, doc.store.Find(before[2]), "adjacent deletions merged into one item")
	require.IsType(t, &ContentDeleted{}, tombstone.Content)

	changed := changedSince(t, doc, sv, ds)
	loaded := New(WithClientID(2))
	require.NoError(t, ApplyUpdateV1(loaded, EncodeStateAsUpdateV1(doc, nil), nil))
	for _, f := range []*YXmlFragment{root, loaded.GetXmlFragment("root")} {
		ids, deleted := eachChild(f)
		assert.Equal(t, before, ids, "each original child retains its ID and position")
		assert.Equal(t, []bool{false, true, true, false}, deleted)
		children, untraced := f.ChildrenHolding(changed)
		assert.Equal(t, []ID{before[2]}, childIDs(children), "only the second ID of the merged tombstone changed")
		assert.True(t, untraced.IsEmpty())
		both := NewIDSet()
		both.Add(before[1].Client, before[1].Clock, 2)
		children, untraced = f.ChildrenHolding(both)
		assert.Equal(t, before[1:3], childIDs(children))
		assert.True(t, untraced.IsEmpty())
	}
}

// A deleted run a remote update encodes as one item of any span is one step: one call of
// EachChildItem, one range of children from ChildrenHolding, clipped to the clocks asked, and the
// allocations of a span of one clock. wideSpanUpdate's root key is t3 and its client is 5.
func TestUnit_YXmlFragment_WideRemoteTombstoneStaysOneRange(t *testing.T) {
	type counts struct{ visits, holding float64 }
	check := func(span uint64) counts {
		doc := New(WithClientID(99))
		root := doc.GetXmlFragment("t3")
		update := wideSpanUpdate(0, span, true)
		require.LessOrEqual(t, len(update), 16)
		ids, err := ContentIDsFromUpdateV1(update)
		require.NoError(t, err)
		require.NoError(t, ApplyUpdateV1(doc, update, nil))
		require.Equal(t, span, doc.StateVector()[5])
		require.Equal(t, 1, doc.StructCount())

		var calls int
		var start ID
		var length uint64
		var deleted bool
		visitAllocs := testing.AllocsPerRun(3, func() {
			calls = 0
			doc.View(func(_ *ApplyView) {
				root.EachChildItem(func(id ID, n uint64, gone bool) bool {
					calls++
					start, length, deleted = id, n, gone
					return true
				})
			})
		})
		require.Equal(t, 1, calls, "one callback per stored item, not per clock")
		require.Equal(t, ID{Client: 5}, start)
		require.Equal(t, span, length)
		require.True(t, deleted)

		var children, untraced *IDSet
		holdingAllocs := testing.AllocsPerRun(3, func() {
			doc.View(func(_ *ApplyView) { children, untraced = root.ChildrenHolding(ids.Inserts) })
		})
		require.Equal(t, []ClientID{5}, children.Clients())
		require.Equal(t, []IDRange{{Clock: 0, Len: span}}, children.Ranges(5), "one output range per stored item, not one entry per clock")
		require.True(t, untraced.IsEmpty())

		if span > 1 {
			second := NewIDSet()
			second.Add(5, 1, 1)
			doc.View(func(_ *ApplyView) { children, untraced = root.ChildrenHolding(second) })
			require.Equal(t, []IDRange{{Clock: 1, Len: 1}}, children.Ranges(5), "a query for the second clock names only that clock")
			require.True(t, untraced.IsEmpty())
		}

		last := NewIDSet()
		last.Add(5, span-1, 1)
		doc.View(func(_ *ApplyView) { children, untraced = root.ChildrenHolding(last) })
		require.Equal(t, []IDRange{{Clock: span - 1, Len: 1}}, children.Ranges(5), "querying later clocks must not name the first clock")
		require.True(t, untraced.IsEmpty())
		return counts{visitAllocs, holdingAllocs}
	}

	short := check(1)
	check(1_000)
	wide := check(1_000_000)
	// A walk of one step per clock would not end inside the test's time limit.
	check(1 << 40)
	require.LessOrEqual(t, wide.visits, short.visits+2, "visit allocations may not scale with clock count")
	require.LessOrEqual(t, wide.holding, short.holding+2, "ownership allocations may not scale with clock count")
}

// Queried items under one deep subtree walk each ancestor up once per call: n items at depth d
// read at most d+n parent links, not n(d+1), also where each item stands under a shallower
// ancestor than the one before, so a walk remembers every type on its path.
func TestUnit_YXmlFragment_ChildrenHoldingWalksEachAncestorOnce(t *testing.T) {
	t.Parallel()
	for _, shape := range []struct {
		depth, leaves int
		staggered     bool
	}{{1, 1, false}, {16, 16, false}, {16, 32, false}, {32, 16, false}, {32, 32, false}, {32, 16, true}} {
		depth, leaves := shape.depth, shape.leaves
		t.Run(fmt.Sprintf("depth=%d/items=%d/staggered=%t", depth, leaves, shape.staggered), func(t *testing.T) {
			t.Parallel()
			sender := New(WithClientID(7))
			root := sender.GetXmlFragment("root")
			sender.Transact(func(txn *Transaction) {
				parents := make([]*YXmlFragment, 0, depth)
				f := root
				for range depth {
					elem := NewYXmlElement("p")
					f.InsertElement(txn, 0, elem)
					f = &elem.YXmlFragment
					parents = append(parents, f)
				}
				for i := range leaves {
					if shape.staggered {
						f = parents[len(parents)-1-i]
					}
					f.InsertElement(txn, f.Len(), NewYXmlElement("p"))
				}
			})
			update := EncodeStateAsUpdateV1(sender, nil)
			require.Less(t, len(update), 1024)
			receiver := New(WithClientID(8))
			root = receiver.GetXmlFragment("root")
			require.NoError(t, ApplyUpdateV1(receiver, update, nil))
			require.Equal(t, depth+leaves, receiver.StructCount())

			ids := NewIDSet()
			ids.Add(7, uint64(depth), uint64(leaves))
			walk := &childWalk{fragment: root}
			var got, untraced *IDSet
			receiver.View(func(_ *ApplyView) { got, untraced = root.childrenHolding(ids, walk) })
			require.Equal(t, []IDRange{{Clock: 0, Len: 1}}, got.Ranges(7))
			require.True(t, untraced.IsEmpty())
			require.GreaterOrEqual(t, walk.steps, leaves, "each queried item reads its parent")
			require.LessOrEqual(t, walk.steps, depth+leaves, "each shared ancestor is walked up once")
		})
	}
}
