package crdt

import "reflect"

// EachContentKind calls fn with the content kind of each of txt's live items,
// in document order, until fn returns false: its text runs, its formatting
// markers and whatever else the text holds, which ToDelta leaves out or
// renders as text. For an embed, embed is the kind of its value
// (reflect.String for a string, reflect.Map for a map); it is reflect.Invalid
// for a nil value and for every other kind of content. Content that no
// ContentKind names is reported as the zero ContentKind.
//
// It takes no lock and allocates nothing, so it may be called inside a
// Transact or Doc.Speculate callback, a Doc.View callback, an apply check or
// a commit note, as ApplyView's reads may, and only there while another
// goroutine can write the document. A detached text holds no items.
func (txt *YText) EachContentKind(fn func(kind ContentKind, embed reflect.Kind) bool) {
	for item := txt.start; item != nil; item = item.Right {
		if item.Deleted {
			continue
		}
		kind, _ := contentKindOf(item.Content)
		embed := reflect.Invalid
		if c, ok := item.Content.(*ContentEmbed); ok && c.Val != nil {
			embed = reflect.TypeOf(c.Val).Kind()
		}
		if !fn(kind, embed) {
			return
		}
	}
}
