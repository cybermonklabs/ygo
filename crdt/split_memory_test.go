package crdt

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/encoding"
)

// clocks lists the one-clock ranges at first, first+step and so on, n of them.
func clocks(first, step uint64, n int) []DeleteRange {
	ranges := make([]DeleteRange, n)
	for i := range ranges {
		ranges[i] = DeleteRange{Clock: first + step*uint64(i), Len: 1}
	}
	return ranges
}

// quarters lists ranges that take a quarter of what is left of n clocks, from
// the front, until 60 are left. One clock stays between two of them.
func quarters(n uint64) []DeleteRange {
	var ranges []DeleteRange
	for at := uint64(0); n-at > 60; {
		taken := (n - at) / 4
		ranges = append(ranges, DeleteRange{Clock: at, Len: taken})
		at += taken + 1
	}
	return ranges
}

// writtenBy is an update of client 9 that inserts content into the root t and
// deletes ranges, all in one frame.
func writtenBy(root func(*Doc) *abstractType, content Content, deleted []DeleteRange) []byte {
	it := &Item{ID: ID{Client: 9}, Parent: root(New(WithClientID(9))), Content: content}
	ds := newDeleteSet()
	ds.clients[9] = deleted
	return encodeStructStoreV1(map[ClientID][]*Item{9: {it}}, ds, nil)
}

// Content of which little is left takes about that little: a deletion that
// cuts a struct leaves nothing of what it took in memory, whether the frame
// that deletes also brought the content or came later.
func TestUnit_Content_Splice_ADocumentHoldsWhatADeletionLeft(t *testing.T) {
	const mib = 1 << 20
	text := func(d *Doc) *abstractType { return &d.GetText("t").abstractType }
	array := func(d *Doc) *abstractType { return &d.GetArray("t").abstractType }
	big := strings.Repeat("x", mib)
	nulls := func(n int) []any { return make([]any, n) }
	for _, c := range []struct {
		name    string
		root    func(*Doc) *abstractType
		content Content
		deleted []DeleteRange
		limit   int64
	}{
		{"a text but its first characters", text, NewContentString(big), []DeleteRange{{Clock: 60, Len: mib - 60}}, 64 << 10},
		{"a text but its last characters", text, NewContentString(big), []DeleteRange{{Len: mib - 60}}, 64 << 10},
		{"a text but its middle", text, NewContentString(big), []DeleteRange{{Len: mib / 2}, {Clock: mib/2 + 60, Len: mib/2 - 60}}, 64 << 10},
		{"a text but its last characters, a quarter at a time", text, NewContentString(big), quarters(mib), 64 << 10},
		{"halves of characters outside the BMP", text, NewContentString(strings.Repeat("a\U0001F600", 4096)), clocks(1, 3, 1024), 2 * mib},
		{"every other value of an array", array, NewContentAny(nulls(4096)...), clocks(0, 2, 256), mib},
		{"every other value of a JSON array", array, NewContentJSON(nulls(4096)...), clocks(0, 2, 256), mib},
		{"an array but its last values, a quarter at a time", array, NewContentAny(nulls(mib / 16)...), quarters(mib / 16), 64 << 10},
		{"the long last value of an array", array, NewContentAny(append(nulls(8), big)...), clocks(8, 1, 1), 64 << 10},
		{"the long first value of an array", array, NewContentAny(append([]any{big}, nulls(8)...)...), clocks(0, 1, 1), 64 << 10},
		{"a long value beside a short binary one", array, NewContentAny(big, []byte{1}), clocks(0, 1, 1), 64 << 10},
	} {
		insert := writtenBy(c.root, c.content, nil)
		deletion := deleteSetUpdate(map[ClientID][]DeleteRange{9: c.deleted})
		for _, frames := range [][][]byte{{writtenBy(c.root, c.content, c.deleted)}, {insert, deletion}} {
			t.Run(fmt.Sprintf("%s, in %d frames", c.name, len(frames)), func(t *testing.T) {
				before := rv10HeapAlloc()
				doc := New(WithClientID(1))
				for _, frame := range frames {
					// The document gets the only reference to the bytes it reads.
					require.NoError(t, ApplyUpdateV1(doc, bytes.Clone(frame), nil))
				}
				held := int64(rv10HeapAlloc()) - int64(before)
				runtime.KeepAlive(doc)
				t.Logf("%d bytes received, %d held", len(insert)+len(deletion), held)
				require.Less(t, held, c.limit)
			})
		}
	}
	runtime.KeepAlive(big)
}

// A copy of a part knows what it shares, so cuts of copies hold no more than
// cuts of the content itself.
func TestUnit_ContentString_Copy_ACopyKnowsWhatItsMemoryHolds(t *testing.T) {
	before := rv10HeapAlloc()
	var c Content = NewContentString(strings.Repeat("x", 1<<20))
	for c.Len() > 60 {
		c = c.Splice(c.Len() / 4).Copy()
	}
	held := int64(rv10HeapAlloc()) - int64(before)
	runtime.KeepAlive(c)
	require.Less(t, held, int64(16<<10))
}

// A parked array that the merge cuts at its front keeps no slot of the front,
// as a parked string keeps no byte of it.
func TestUnit_PendingMerge_AParkedArrayCutAtItsFrontHoldsOnlyItsTail(t *testing.T) {
	const size, tail = 4096, 3072
	for _, content := range []Content{NewContentAny(make([]any, size)...), NewContentJSON(make([]any, size)...)} {
		arr := &Item{ID: ID{Client: 9, Clock: 2}, Origin: &ID{Client: 9, Clock: 1}, Content: content}
		cover := &Item{ID: ID{Client: 9, Clock: 1}, Origin: &ID{Client: 9}, Content: NewContentDeleted(size - tail + 1)}
		doc := New(WithClientID(1))
		require.NoError(t, ApplyUpdateV1(doc, craftedUpdate(arr), nil))
		require.NoError(t, ApplyUpdateV1(doc, craftedUpdate(cover), nil))
		held := doc.store.pending.heldItems()
		require.Len(t, held, 2, "the cover and the array's tail are parked")
		var kept []any
		slack := -1
		for _, it := range held {
			switch c := it.Content.(type) {
			case *ContentAny:
				kept, slack = c.Vals, c.slack
			case *ContentJSON:
				kept, slack = c.Vals, c.slack
			}
		}
		require.Len(t, kept, tail)
		require.Zero(t, slack, "the front's slots are still in the array of the tail")
	}
}

// The list of a client's structs has no slots left for the many that a frame
// brought or cut, once they joined into one or the document took the frame back.
func TestUnit_StructStore_AListHoldsNoSlotsForStructsThatLeftIt(t *testing.T) {
	const n, fewSlots = 10_000, 16
	typed := func(first int) []byte {
		items := make([]*Item, n)
		for i := range items {
			clock := uint64(first + i)
			items[i] = &Item{ID: ID{Client: 9, Clock: clock}, Content: NewContentString("a")}
			if clock > 0 {
				items[i].Origin = &ID{Client: 9, Clock: clock - 1}
			} else {
				items[i].Parent = &New(WithClientID(9)).GetText("t").abstractType
			}
		}
		return craftedUpdate(items...)
	}
	doc := New(WithClientID(1))
	require.NoError(t, ApplyUpdateV1(doc, typed(0), nil))
	require.Equal(t, 1, doc.StructCount())
	require.LessOrEqual(t, cap(doc.store.clients[9]), fewSlots, "the structs joined into one")

	doc.SetApplyBudget(func(any) ApplyBudget { return ApplyBudget{Decoded: -1, Structs: n - 1, Bytes: -1, Split: -1} })
	require.Error(t, ApplyUpdateV1(doc, typed(n), nil))
	require.Equal(t, 1, doc.StructCount())
	require.LessOrEqual(t, cap(doc.store.clients[9]), fewSlots, "the frame was refused")

	deletion := deleteSetUpdate(map[ClientID][]DeleteRange{9: clocks(1, 2, n/2-1)})
	doc.SetApplyBudget(func(any) ApplyBudget { return ApplyBudget{Decoded: -1, Structs: -1, Bytes: -1, Split: n / 2} })
	require.Error(t, ApplyUpdateV1(doc, deletion, nil))
	require.Equal(t, 1, doc.StructCount())
	require.LessOrEqual(t, cap(doc.store.clients[9]), fewSlots, "the frame that only deletes was refused")

	pairs := budgetDoc(t, strings.Repeat("\U0001F600", n))
	pairs.SetApplyBudget(func(any) ApplyBudget { return ApplyBudget{Decoded: -1, Structs: -1, Bytes: -1, Split: 100_000} })
	fromPairToPair := clocks(1, 4, n/2)
	for i := range fromPairToPair {
		fromPairToPair[i].Len = 2 // a cut between two pairs would be joined like that of plain text
	}
	require.Error(t, ApplyUpdateV1(pairs, deleteSetUpdate(map[ClientID][]DeleteRange{1: fromPairToPair}), nil))
	require.Equal(t, 1, pairs.StructCount())
	require.LessOrEqual(t, cap(pairs.store.clients[1]), fewSlots, "the frame that cut surrogate pairs was refused")

	doc.SetApplyBudget(nil)
	cut := 0
	_, err := doc.Speculate(5, [][]byte{deletion}, func(txn *Transaction) error {
		cut = len(txn.doc.store.clients[9])
		return nil
	})
	require.NoError(t, err)
	require.Greater(t, cut, n/2, "the deletion cut the struct while the speculation ran")
	require.Equal(t, 1, doc.StructCount())
	require.LessOrEqual(t, cap(doc.store.clients[9]), fewSlots, "the speculation was undone")
}

// The room that a document made for an update goes with it when it is refused, also where
// the update waited and was refused as it landed.
func TestUnit_ApplyCheck_ARefusedUpdateGivesItsMemoryBack(t *testing.T) {
	const n = 10_000
	writer := New(WithClientID(9))
	writer.Transact(func(txn *Transaction) {
		txn.GetMap("m").Set(txn, "kept", true)
		for range n {
			txn.GetXmlFragment("x").InsertElement(txn, 0, NewYXmlElement("p"))
		}
	})
	base := EncodeStateAsUpdateV1(writer, nil)
	// first holds the clock that second waits for.
	written := func(client ClientID, change func(txn *Transaction)) (first, second []byte) {
		d := New(WithClientID(client))
		require.NoError(t, ApplyUpdateV1(d, base, nil))
		sv := d.StateVector()
		d.Transact(func(txn *Transaction) { txn.GetText("t").Insert(txn, 0, "a", nil) })
		first, sv = EncodeStateAsUpdateV1(d, sv), d.StateVector()
		d.Transact(change)
		return first, EncodeStateAsUpdateV1(d, sv)
	}
	keysFirst, keys := written(10, func(txn *Transaction) {
		for i := range n {
			txn.GetMap("m").Set(txn, fmt.Sprintf("key %d", i), true)
		}
	})
	attributesFirst, attributes := written(11, func(txn *Transaction) {
		for _, element := range txn.GetXmlFragment("x").Children() {
			element.(*YXmlElement).SetAttribute(txn, "k", "v")
		}
	})
	clients := make([]*Item, n)
	for i := range clients {
		clients[i] = follows(ID{Client: ClientID(1000 + i)}, ID{Client: 5}, "x")
	}
	for _, c := range []struct {
		name          string
		first, update []byte
	}{
		{"map keys", keysFirst, keys},
		{"attributes", attributesFirst, attributes},
		{"clients", landingSupply(), craftedUpdate(clients...)},
	} {
		for _, waits := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, waits %t", c.name, waits), func(t *testing.T) {
				d := newJudgedParkingDoc()
				d.SetMaxPendingItems(2 * n)
				judgedApply(t, d, base, "load")
				refusals := 0
				d.SetApplyCheck(func(_ any, v *ApplyView) error {
					refusals++
					refused := &RefusedItemsError{Cause: errors.New("refused")}
					v.EachInserted(func(item InsertedItem) bool {
						refused.Items = append(refused.Items, item.ID)
						return true
					})
					return refused
				})
				before := rv10HeapAlloc()
				if waits {
					judgedApply(t, d, c.update, "page")
					require.NotZero(t, d.PendingStats().Guarded)
					judgedApply(t, d, c.first, "load")
				} else {
					judgedApply(t, d, c.first, "load")
					require.Error(t, ApplyUpdateV1(d, c.update, "page"))
				}
				held := int64(rv10HeapAlloc()) - int64(before)
				t.Logf("%d bytes held after %d bytes were refused", held, len(c.update))
				require.Equal(t, 1, refusals)
				require.Zero(t, d.PendingStats().Guarded)
				require.Less(t, held, int64(100<<10))
				require.Equal(t, map[string]any{"kept": true}, d.GetMap("m").Entries())
				runtime.KeepAlive(d)
			})
		}
	}
}

// A map holds room for the entries it has, not for each time that the update
// named a key, wherever the map stands in a value.
func TestUnit_ContentAny_AMapHoldsRoomForItsEntries(t *testing.T) {
	const named = 100_000
	repeated := func(enc *encoding.Encoder) {
		enc.WriteUint8(118)
		enc.WriteVarUint(named)
		for i := range named {
			enc.WriteVarString("k")
			enc.WriteAny(int64(i % 60))
		}
	}
	entry := map[string]any{"k": int64((named - 1) % 60)}
	for _, c := range []struct {
		name  string
		value func(enc *encoding.Encoder)
		want  any
	}{
		{"a map", repeated, entry},
		{"a map in an array in a map", func(enc *encoding.Encoder) {
			enc.WriteUint8(118)
			enc.WriteVarUint(1)
			enc.WriteVarString("outer")
			enc.WriteUint8(117)
			enc.WriteVarUint(1)
			repeated(enc)
		}, map[string]any{"outer": []any{entry}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			frame := anyValueUpdate(c.value)
			before := rv10HeapAlloc()
			doc := New(WithClientID(1))
			require.NoError(t, ApplyUpdateV1(doc, frame, nil))
			held := int64(rv10HeapAlloc()) - int64(before)
			t.Logf("%d bytes received, %d held", len(frame), held)
			require.Less(t, held, int64(64<<10))
			require.Equal(t, []any{c.want, nil, nil}, doc.GetArray("dense").ToSlice())
			runtime.KeepAlive(frame)
		})
	}
}

// Content cut at each of its clocks allocates what its length does, not the
// square of it, from whichever end the cuts come. A text cut inside its
// surrogate pairs is left out: each such cut writes both halves anew.
func TestUnit_Content_Splice_ContentCutAtEachClockAllocatesWhatItsLengthDoes(t *testing.T) {
	const short, long = 500, 5000
	for _, kind := range []struct {
		name string
		make func(n int) Content
	}{
		{"text", func(n int) Content { return NewContentString(strings.Repeat("a", n)) }},
		{"array", func(n int) Content { return NewContentAny(make([]any, n)...) }},
		{"array of texts", func(n int) Content {
			vals := make([]any, n)
			for i := range vals {
				vals[i] = strings.Repeat("x", 100)
			}
			return NewContentAny(vals...)
		}},
		{"JSON array", func(n int) Content { return NewContentJSON(make([]any, n)...) }},
	} {
		for _, order := range []struct {
			name string
			cut  func(c Content)
		}{
			{"from the front", func(c Content) {
				for c.Len() > 1 {
					c = c.Splice(1)
				}
			}},
			{"from the back", func(c Content) {
				for c.Len() > 1 {
					c.Splice(c.Len() - 1)
				}
			}},
			{"in halves", func(c Content) {
				parts := []Content{c}
				for len(parts) > 0 {
					last := parts[len(parts)-1]
					parts = parts[:len(parts)-1]
					if last.Len() > 1 {
						right := last.Splice(last.Len() / 2)
						parts = append(parts, last, right)
					}
				}
			}},
		} {
			t.Run(kind.name+" "+order.name, func(t *testing.T) {
				perClock := func(n int) float64 {
					fewest := math.Inf(1)
					for range 3 {
						c := kind.make(n)
						var before, after runtime.MemStats
						runtime.ReadMemStats(&before)
						order.cut(c)
						runtime.ReadMemStats(&after)
						fewest = min(fewest, float64(after.TotalAlloc-before.TotalAlloc)/float64(n))
					}
					return fewest
				}
				few, many := perClock(short), perClock(long)
				t.Logf("%.0f bytes for each of %d clocks, %.0f for each of %d", few, short, many, long)
				require.Less(t, many, 2*few)
			})
		}
	}
}

// Parts of one content that stay in one memory do not reach each other: they
// are cut and joined in random order, and each keeps its own clocks throughout.
// No part holds more beside itself than it is long.
func TestUnit_Content_Splice_PartsOfOneMemoryStayApart(t *testing.T) {
	t.Parallel()
	type part struct {
		content Content
		want    []any
	}
	letters := func(want []any) string {
		var b strings.Builder
		for _, v := range want {
			b.WriteString(v.(string))
		}
		return b.String()
	}
	check := func(t *testing.T, p part) {
		t.Helper()
		switch c := p.content.(type) {
		case *ContentString:
			require.Equal(t, letters(p.want), c.Str)
			require.Equal(t, len(p.want), int(c.Len()))
			require.LessOrEqual(t, c.slack, len(c.Str))
		case *ContentAny:
			require.Equal(t, p.want, append([]any{}, c.Vals...))
			require.LessOrEqual(t, c.slack, anyScalarBytes*len(c.Vals))
		case *ContentJSON:
			require.Equal(t, p.want, append([]any{}, c.Vals...))
			require.LessOrEqual(t, c.slack, anyScalarBytes*len(c.Vals))
		}
	}
	for _, kind := range []struct {
		name string
		make func(want []any) Content
	}{
		{"text", func(want []any) Content { return NewContentString(letters(want)) }},
		{"array", func(want []any) Content { return NewContentAny(want...) }},
		{"JSON array", func(want []any) Content { return NewContentJSON(append([]any{}, want...)...) }},
	} {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()
			for seed := range uint64(raceSeeds(40)) {
				rng := rand.New(rand.NewPCG(seed, 7))
				want := make([]any, 200)
				for i := range want {
					want[i] = []string{"a", "\u00e9", "\u6f22"}[rng.IntN(3)]
				}
				parts := []part{{kind.make(want), want}}
				for range 400 {
					i := rng.IntN(len(parts))
					if p := parts[i]; rng.IntN(5) > 0 && len(p.want) > 1 {
						at := 1 + rng.IntN(len(p.want)-1)
						right := part{p.content.Splice(uint64(at)), p.want[at:]}
						parts = append(parts[:i+1], append([]part{right}, parts[i+1:]...)...)
						parts[i].want = p.want[:at]
					} else if i+1 < len(parts) {
						switch left := p.content.(type) {
						case *ContentString:
							var runs mergeRuns
							runs.appendString(left, parts[i+1].content.(*ContentString))
							runs.flushText()
						case *ContentAny:
							left.Vals = append(left.Vals, parts[i+1].content.(*ContentAny).Vals...)
						case *ContentJSON:
							left.Vals = append(left.Vals, parts[i+1].content.(*ContentJSON).Vals...)
						}
						parts[i].want = append(append([]any{}, p.want...), parts[i+1].want...)
						parts = append(parts[:i+1], parts[i+2:]...)
					}
					for _, p := range parts {
						check(t, p)
					}
				}
			}
		})
	}
}

// BenchmarkYText_InsertInsideOneMiB inserts one character in the middle of a
// text of 1 MiB that is one struct, which cuts it in two halves.
func BenchmarkYText_InsertInsideOneMiB(b *testing.B) {
	content := strings.Repeat("a", 1<<20)
	b.ReportAllocs()
	for range b.N {
		b.StopTimer()
		doc := New(WithClientID(1))
		text := doc.GetText("t")
		doc.Transact(func(txn *Transaction) { text.Insert(txn, 0, content, nil) })
		b.StartTimer()
		doc.Transact(func(txn *Transaction) { text.Insert(txn, len(content)/2, "b", nil) })
	}
}
