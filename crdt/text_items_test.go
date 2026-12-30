package crdt

import (
	"fmt"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
)

// textItems is every item EachTextItem visits in txt, in the order it visits
// them. It takes any type with the method, so a YXmlText is walked through its
// embedded YText. Each text run is given as a new ContentString of the same
// text, so that two runs compare by their text and not by what splits left in
// their memory.
func textItems(txt interface{ EachTextItem(func(TextItem) bool) }) []TextItem {
	var items []TextItem
	txt.EachTextItem(func(it TextItem) bool {
		if s, ok := it.Content.(*ContentString); ok {
			it.Content = NewContentString(s.Str)
		}
		items = append(items, it)
		return true
	})
	return items
}

// Each item is visited once, in document order, with its own ID and the
// origins it was inserted between. Client 2's insert splits client 1's run,
// and both peers report the same three items.
func TestUnit_YText_EachTextItem_OrderedIDsAndOrigins(t *testing.T) {
	a, b := New(WithClientID(1)), New(WithClientID(2))
	defer a.Destroy()
	defer b.Destroy()
	ta, tb := a.GetText("t"), b.GetText("t")
	a.Transact(func(txn *Transaction) { ta.Insert(txn, 0, "abc", nil) })
	require.NoError(t, ApplyUpdateV1(b, EncodeStateAsUpdateV1(a, nil), nil))
	b.Transact(func(txn *Transaction) { tb.Insert(txn, 1, "XY", nil) })
	require.NoError(t, ApplyUpdateV1(a, EncodeStateAsUpdateV1(b, a.StateVector()), nil))

	want := []TextItem{
		{ID: ID{Client: 1, Clock: 0}, Index: 0, Len: 1, Content: NewContentString("a")},
		{ID: ID{Client: 2, Clock: 0}, Origin: &ID{Client: 1, Clock: 0}, OriginRight: &ID{Client: 1, Clock: 1},
			Index: 1, Len: 2, Content: NewContentString("XY")},
		{ID: ID{Client: 1, Clock: 1}, Origin: &ID{Client: 1, Clock: 0}, Index: 3, Len: 2, Content: NewContentString("bc")},
	}
	require.Equal(t, want, textItems(ta))
	require.Equal(t, want, textItems(tb))
}

// Index and Len count UTF-16 code units, as YText.Len and Insert do: the
// emoji counts two. An insert between its two units splits it into two
// U+FFFD, as Yjs does, and each half counts one.
func TestUnit_YText_EachTextItem_UTF16IndexAndLen(t *testing.T) {
	for _, tc := range []struct {
		name string
		at   int
		want []TextItem
	}{
		{"after the emoji", 3, []TextItem{
			{ID: ID{Client: 1, Clock: 0}, Index: 0, Len: 3, Content: NewContentString("a\U0001F600")},
			{ID: ID{Client: 1, Clock: 4}, Origin: &ID{Client: 1, Clock: 2}, OriginRight: &ID{Client: 1, Clock: 3},
				Index: 3, Len: 1, Content: NewContentString("Z")},
			{ID: ID{Client: 1, Clock: 3}, Origin: &ID{Client: 1, Clock: 2}, Index: 4, Len: 1, Content: NewContentString("b")},
		}},
		{"inside the emoji", 2, []TextItem{
			{ID: ID{Client: 1, Clock: 0}, Index: 0, Len: 2, Content: NewContentString("a\uFFFD")},
			{ID: ID{Client: 1, Clock: 4}, Origin: &ID{Client: 1, Clock: 1}, OriginRight: &ID{Client: 1, Clock: 2},
				Index: 2, Len: 1, Content: NewContentString("Z")},
			{ID: ID{Client: 1, Clock: 2}, Origin: &ID{Client: 1, Clock: 1}, Index: 3, Len: 2, Content: NewContentString("\uFFFDb")},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := New(WithClientID(1))
			defer doc.Destroy()
			txt := doc.GetText("t")
			doc.Transact(func(txn *Transaction) { txt.Insert(txn, 0, "a\U0001F600b", nil) })
			doc.Transact(func(txn *Transaction) { txt.Insert(txn, tc.at, "Z", nil) })
			items := textItems(txt)
			require.Equal(t, tc.want, items)
			var length uint64
			for _, it := range items {
				length += it.Len
			}
			require.Equal(t, uint64(txt.Len()), length)
		})
	}
}

// Tombstones and formatting markers are visited in place. A marker holds one
// clock (Len 1) and adds nothing to the Index of the items after it. A
// tombstone keeps its text until its transaction commits; the GC then leaves a
// ContentDeleted of the same Len, unless the document keeps deleted content.
func TestUnit_YText_EachTextItem_TombstonesAndFormatMarkers(t *testing.T) {
	items := func(c, d Content) []TextItem {
		return []TextItem{
			{ID: ID{Client: 1, Clock: 0}, Index: 0, Len: 1, Content: NewContentString("a")},
			{ID: ID{Client: 1, Clock: 6}, Origin: &ID{Client: 1, Clock: 0}, OriginRight: &ID{Client: 1, Clock: 1},
				Index: 1, Len: 1, Content: NewContentFormat("bold", true)},
			{ID: ID{Client: 1, Clock: 1}, Origin: &ID{Client: 1, Clock: 0}, Index: 1, Len: 1, Content: NewContentString("b")},
			{ID: ID{Client: 1, Clock: 2}, Origin: &ID{Client: 1, Clock: 1}, Index: 2, Len: 1, Deleted: true, Content: c},
			{ID: ID{Client: 1, Clock: 7}, Origin: &ID{Client: 1, Clock: 2}, OriginRight: &ID{Client: 1, Clock: 3},
				Index: 2, Len: 1, Content: NewContentFormat("bold", nil)},
			{ID: ID{Client: 1, Clock: 3}, Origin: &ID{Client: 1, Clock: 2}, Index: 2, Len: 1, Deleted: true, Content: d},
			{ID: ID{Client: 1, Clock: 4}, Origin: &ID{Client: 1, Clock: 3}, Index: 2, Len: 2, Content: NewContentString("ef")},
		}
	}
	kept := items(NewContentString("c"), NewContentString("d"))
	for _, tc := range []struct {
		gc        bool
		committed []TextItem
	}{
		{true, items(NewContentDeleted(1), NewContentDeleted(1))},
		{false, kept},
	} {
		t.Run(fmt.Sprintf("gc=%t", tc.gc), func(t *testing.T) {
			doc := New(WithClientID(1), WithGC(tc.gc))
			defer doc.Destroy()
			txt := doc.GetText("t")
			doc.Transact(func(txn *Transaction) { txt.Insert(txn, 0, "abcdef", nil) })
			doc.Transact(func(txn *Transaction) { txt.Format(txn, 1, 2, Attributes{"bold": true}) })
			var inside []TextItem
			doc.Transact(func(txn *Transaction) {
				txt.Delete(txn, 2, 2)
				inside = textItems(txt)
			})
			require.Equal(t, kept, inside, "inside the transaction that deleted c and d")
			require.Equal(t, tc.committed, textItems(txt), "after it committed")
			require.Equal(t, "abef", txt.ToString())
		})
	}
}

// When visit returns false the walk stops after that item, and a later walk
// starts again from the first item.
func TestUnit_YText_EachTextItem_StopsWhenVisitReturnsFalse(t *testing.T) {
	doc := New(WithClientID(1))
	defer doc.Destroy()
	txt := doc.GetText("t")
	doc.Transact(func(txn *Transaction) { txt.Insert(txn, 0, "abc", nil) })
	doc.Transact(func(txn *Transaction) { txt.Insert(txn, 1, "X", nil) })
	var visited []ID
	txt.EachTextItem(func(it TextItem) bool {
		visited = append(visited, it.ID)
		return len(visited) < 2
	})
	require.Equal(t, []ID{{Client: 1, Clock: 0}, {Client: 1, Clock: 3}}, visited)
	require.Len(t, textItems(txt), 3)
}

// A YXmlText reports its items through its embedded YText. Before it is
// inserted it has none.
func TestUnit_YText_EachTextItem_YXmlText(t *testing.T) {
	doc := New(WithClientID(1))
	defer doc.Destroy()
	frag := doc.GetXmlFragment("x")
	text := NewYXmlText()
	require.Empty(t, textItems(text))
	doc.Transact(func(txn *Transaction) {
		frag.InsertText(txn, 0, text)
		text.Insert(txn, 0, "hello", nil)
		text.Format(txn, 0, 2, Attributes{"bold": true})
	})
	// Clock 0 is the item that holds the text in the fragment.
	require.Equal(t, []TextItem{
		{ID: ID{Client: 1, Clock: 6}, OriginRight: &ID{Client: 1, Clock: 1}, Index: 0, Len: 1,
			Content: NewContentFormat("bold", true)},
		{ID: ID{Client: 1, Clock: 1}, Index: 0, Len: 2, Content: NewContentString("he")},
		{ID: ID{Client: 1, Clock: 7}, Origin: &ID{Client: 1, Clock: 2}, OriginRight: &ID{Client: 1, Clock: 3},
			Index: 2, Len: 1, Content: NewContentFormat("bold", nil)},
		{ID: ID{Client: 1, Clock: 3}, Origin: &ID{Client: 1, Clock: 2}, Index: 2, Len: 3, Content: NewContentString("llo")},
	}, textItems(text))
}

// Inside a Transact callback, which holds the document lock, the walk runs
// and sees the transaction's changes so far.
func TestUnit_YText_EachTextItem_InsideTransact(t *testing.T) {
	doc := New(WithClientID(1))
	defer doc.Destroy()
	txt := doc.GetText("t")
	var inside []TextItem
	doc.Transact(func(txn *Transaction) {
		txt.Insert(txn, 0, "hi", nil)
		inside = textItems(txt)
	})
	require.Equal(t, []TextItem{{ID: ID{Client: 1, Clock: 0}, Len: 2, Content: NewContentString("hi")}}, inside)
}

// The report callback a remote apply makes under the document lock can walk
// the text the apply changed.
func TestUnit_YText_EachTextItem_InsideTheApplyReport(t *testing.T) {
	var txt *YText
	var seen []TextItem
	doc := New(WithClientID(1), WithApplyReport(func(any, ApplyReport) { seen = textItems(txt) }))
	defer doc.Destroy()
	txt = doc.GetText("t")
	require.NoError(t, ApplyUpdateV1(doc, textState(7, "hello"), nil))
	require.Equal(t, []TextItem{{ID: ID{Client: 7, Clock: 0}, Len: 5, Content: NewContentString("hello")}}, seen)
}

// A document no other goroutine writes can be walked outside any transaction:
// here a private copy that applied a peer's state, read after the apply.
func TestUnit_YText_EachTextItem_OnAPrivateCopy(t *testing.T) {
	doc := New(WithClientID(1))
	defer doc.Destroy()
	require.NoError(t, ApplyUpdateV1(doc, textState(7, "hello"), nil))
	require.Equal(t, []TextItem{{ID: ID{Client: 7, Clock: 0}, Len: 5, Content: NewContentString("hello")}},
		textItems(doc.GetText("t")))
}

// A walk that reads every item, its content included, allocates nothing.
func TestUnit_YText_EachTextItem_ReadingAllocatesNothing(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector adds allocations")
	}
	doc := New(WithClientID(1))
	defer doc.Destroy()
	txt := doc.GetText("t")
	doc.Transact(func(txn *Transaction) { txt.Insert(txn, 0, "plain bold \U0001F600 text", nil) })
	doc.Transact(func(txn *Transaction) { txt.Format(txn, 6, 4, Attributes{"bold": true}) })
	doc.Transact(func(txn *Transaction) { txt.InsertEmbed(txn, 5, map[string]any{"image": "pic"}, nil) })
	doc.Transact(func(txn *Transaction) { txt.Delete(txn, 0, 2) })

	var visited, end, markers, runes int
	allocs := testing.AllocsPerRun(100, func() {
		visited, end, markers, runes = 0, 0, 0, 0
		txt.EachTextItem(func(it TextItem) bool {
			visited++
			switch c := it.Content.(type) {
			case *ContentString:
				if !it.Deleted {
					runes += utf8.RuneCountInString(c.Str)
				}
			case *ContentFormat:
				if c.Key == "bold" {
					markers++
				}
			}
			if !it.Deleted && it.Content.IsCountable() {
				end = it.Index + int(it.Len)
			}
			return true
		})
	})
	require.Zero(t, allocs)
	require.Len(t, textItems(txt), visited)
	require.Equal(t, txt.Len(), end)
	require.Equal(t, 2, markers)
	require.Equal(t, utf8.RuneCountInString("ain bold \U0001F600 text"), runes)
}
