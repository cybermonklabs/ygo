package crdt

// TextItem is one item of a YText's sequence as EachTextItem reports it: a
// run of text, an embed, an embedded shared type, a formatting marker, or a
// tombstone left where content was deleted. EachTextItem copies it from the
// item for each call of its visit function. Origin, OriginRight and Content
// point to the document's own values: read them, never write through them.
type TextItem struct {
	// ID is the ID of the item's first clock. The item holds the clocks
	// ID.Clock through ID.Clock+Len-1 of client ID.Client.
	ID ID
	// Origin is the last clock ID of the left neighbour at insertion time,
	// nil when there was no left origin.
	Origin *ID
	// OriginRight is the first clock ID of the right neighbour at insertion
	// time, nil when there was no right origin.
	OriginRight *ID
	// Index is the UTF-16 position in the text's sequence where the item
	// starts: the summed Len of the sequence items before it that are not
	// deleted and whose Content counts (Content.IsCountable). Map attributes
	// are not in the sequence and add nothing. A tombstone or a formatting
	// marker has the Index of the content after it. In a live text run, the
	// character at position Index+k, for k below Len, has the ID
	// {ID.Client, ID.Clock+k}.
	Index int
	// Len is the number of clocks the item holds, Content.Len(): the UTF-16
	// code units of a text run (not its bytes or runes), 1 for an embed, an
	// embedded shared type or a formatting marker, and the deleted span of a
	// ContentDeleted. Only an item that is not deleted and whose Content
	// counts adds Len to the Index of the items after it, so a formatting
	// marker holds a clock and adds nothing.
	Len uint64
	// Deleted reports a tombstone: an item whose content is no longer in the
	// text.
	Deleted bool
	// Content is the item's content. The Yjs text API writes a *ContentString
	// for a text run, a *ContentEmbed, a *ContentFormat marker (a nil Val
	// ends its span), a *ContentType for an embedded shared type, or a
	// *ContentDeleted for a collected tombstone. Peers can write other
	// content kinds under a text. Those are reported unchanged and advance
	// Index when live and countable.
	//
	// Content is borrowed from the document's mutable state. A later change
	// to the document can change it in place: an insert, delete or format
	// inside a text run splits the run and shortens its *ContentString, and a
	// merge of two runs lengthens one. Copy what you keep past the next
	// change to the document.
	//
	// A tombstone keeps its content in a document made WithGC(false). With
	// GC on, the commit of the transaction that deleted the item drops the
	// content unless an UndoManager is attached to the document then, and
	// RunGC drops it whether or not one is attached. Either way, a tombstone
	// from an update whose sender had already dropped its content is a
	// *ContentDeleted.
	Content Content
}

// EachTextItem calls visit with each item of txt's sequence in document
// order, tombstones, formatting markers and embedded shared types included,
// until visit returns false. It visits each item once. The text's map
// attributes, such as those a Yjs peer sets with setAttribute on a Y.Text
// or a Y.XmlText, are not part of the sequence: as in Yjs, the walk does not
// visit them and they add nothing to any Index. A YXmlText has the method
// through its embedded YText. A detached text (NewTextPrelim, or a
// NewYXmlText not yet inserted) has no items.
//
// One walk gives the ID at every UTF-16 position of the sequence
// (TextItem.Index says how), where CreateRelativePositionFromIndex walks the
// text once for each position it is given. Existing YText length and
// position operations can count live map attributes, so their offsets can
// disagree with Index.
//
// EachTextItem does not take the document lock, so it runs where the lock is
// already held: inside a Transact callback, where it sees the transaction's
// changes so far, and inside a WithApplyReport callback. Anywhere else it
// races any other goroutine writing the document; it is safe there only in a
// document no other goroutine writes, for example a copy one goroutine
// applies updates to. visit must not change the document or anything a
// TextItem points to, and must not call a method that takes the document
// lock, which deadlocks inside a Transact callback.
//
// The walk itself allocates nothing.
func (txt *YText) EachTextItem(visit func(TextItem) bool) {
	index := 0
	for item := txt.start; item != nil; item = item.Right {
		// A map attribute shares the text's item list but not its sequence.
		if item.ParentSub != nil {
			continue
		}
		if !visit(TextItem{
			ID:          item.ID,
			Origin:      item.Origin,
			OriginRight: item.OriginRight,
			Index:       index,
			Len:         item.Content.Len(),
			Deleted:     item.Deleted,
			Content:     item.Content,
		}) {
			return
		}
		if !item.Deleted && item.Content.IsCountable() {
			index += nativeContentLen(item.Content)
		}
	}
}
