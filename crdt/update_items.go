package crdt

import "github.com/reearth/ygo/encoding"

// EachItemInUpdateV1 calls visit for each item that a V1 update carries, in the
// order the update holds them, until visit returns false. It applies nothing and
// needs no document, so it also shows the items that a document would park. It
// holds one item at a time.
//
// It visits what ApplyView.EachInserted visits once every item has landed: not a
// GC struct, which has no content, and not a skip. A client's group of structs that
// a later group for the same client replaces is left out, since an apply leaves it
// out too. An item that the document already holds is visited, and so is one that
// the document stores as a GC struct because its parent or a neighbour is one.
//
// An item that names an origin or a right origin does not say its key: an apply
// takes the key from the neighbour. Key is empty for such an item, and its Content
// is then the value as the item holds it, such as a ContentAny. A nested Type has
// no content: what is in it are items of their own. The fields belong to no
// document, and visit can keep them.
//
// An update that cannot be read, its deletions included, is an error that wraps
// ErrInvalidUpdate. Items can have been visited before it.
func EachItemInUpdateV1(update []byte, visit func(InsertedItem) bool) error {
	return wrapUpdateErr(eachItemV1(update, visit))
}

// eachItemV1 is EachItemInUpdateV1 with an error that is not wrapped.
func eachItemV1(update []byte, visit func(InsertedItem) bool) error {
	replaced, _, deletions, err := supersededGroups(update, nil, encoding.Decoder{})
	if err != nil {
		return err
	}
	if _, _, err := decodeDeleteSet(encoding.NewDecoder(deletions)); err != nil {
		return err
	}
	dec, scratch := encoding.NewDecoder(update), New()
	groups, err := dec.ReadVarUint()
	if err != nil {
		return err
	}
	for i := uint64(0); i < groups; i++ {
		structs, err := dec.ReadVarUint()
		if err != nil {
			return err
		}
		next, err := readID(dec)
		if err != nil {
			return err
		}
		for j := uint64(0); j < structs; j++ {
			item, err := decodeItem(dec, scratch, next.Client, next.Clock)
			if err != nil {
				return err
			}
			end, err := structEnd(next.Clock, item.Content.Len())
			if err != nil {
				return err
			}
			if _, skip := item.Content.(*contentSkip); end == next.Clock && !skip {
				return errZeroLengthStruct
			}
			next.Clock = end
			clear(scratch.share) // decodeItem puts the item's root there
			// A skip has no parent and no origin either.
			if replaced.has(i) || item.isGCOrphan() {
				continue
			}
			carried := InsertedItem{ID: item.ID, Key: parentSubKey(item.ParentSub)}
			carried.Content, carried.Type, carried.Values = readContent(item.Content, item.ParentSub != nil)
			if !visit(carried) {
				return nil
			}
		}
	}
	return nil
}
