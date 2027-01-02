package crdt

import (
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Each document is read from an update that is then let go, as a server reads
// one it stored: the heap it leaves is what the document takes, and HeldBytes
// must not say less, nor so much more that a server turns documents away with
// half its memory free.
func TestHeldBytesIsTheHeapOfADocument(t *testing.T) {
	// noise is what the measure itself leaves of the heap.
	const noise = 32 << 10
	fewer := 1
	if raceEnabled {
		fewer = 8 // an eighth leaves the maps as full as the whole does
	}
	pieces := 40_000 / fewer
	require.Positive(t, New().HeldBytes())
	nested := func(depth int) any {
		var v any = "end"
		for range depth {
			v = map[string]any{"k": v}
		}
		return v
	}
	each := func(client ClientID, content func(i int) Content) []*Item {
		items := make([]*Item, 0, pieces)
		clock := uint64(0)
		for i := range pieces {
			item := &Item{ID: ID{Client: client, Clock: clock}, Content: content(i)}
			if i == 0 {
				item = rootItem(item.ID, "t", nil, item.Content)
			} else {
				item.Origin = &ID{Client: client, Clock: clock - 1}
			}
			items = append(items, item)
			clock += item.Content.Len()
		}
		return items
	}
	waiting := func() []*Item {
		items := each(1, func(i int) Content {
			if i%2 == 1 {
				return NewContentFormat("bold", true)
			}
			return NewContentString("a")
		})
		items[0].Parent, items[0].Origin = nil, &ID{Client: 99}
		return items
	}
	waitingClients := func() []*Item {
		items := make([]*Item, pieces)
		for i := range items {
			items[i] = follows(ID{Client: ClientID(i + 100)}, ID{Client: 99, Clock: uint64(i)}, "a")
		}
		return items
	}
	letters := func(client ClientID) []*Item { return each(client, func(int) Content { return NewContentString("a") }) }
	for _, form := range []struct {
		name  string
		open  func() *Doc
		items func() []*Item
		// frames is how many updates bring the items, one where it is 0.
		frames int
		then   func(d *Doc) (most int64)
	}{
		{name: "one long text", items: func() []*Item {
			return []*Item{rootItem(ID{Client: 1}, "t", nil, NewContentString(strings.Repeat("a", 4<<20)))}
		}},
		{name: "one letter each", items: func() []*Item {
			items := letters(1)
			for i, item := range items {
				if i%2 == 1 {
					item.Content = NewContentFormat("bold", true)
				}
			}
			return items
		}},
		{name: "one client each", items: func() []*Item {
			items := make([]*Item, pieces)
			for i := range items {
				items[i] = rootItem(ID{Client: ClientID(i + 1)}, "t", nil, NewContentString("a"))
			}
			return items
		}},
		{name: "short texts", items: func() []*Item {
			return each(1, func(i int) Content {
				if i%2 == 1 {
					return NewContentFormat("link", "https://example.com/"+fmt.Sprint(i))
				}
				return NewContentString(strings.Repeat("a", 20))
			})
		}},
		{name: "flat values", items: func() []*Item {
			return each(1, func(i int) Content {
				return NewContentEmbed(map[string]any{"id": fmt.Sprint(i), "n": float64(i) + 0.5, "on": true})
			})
		}},
		{name: "deep values", items: func() []*Item { return each(1, func(int) Content { return NewContentEmbed(nested(20)) }) }},
		{name: "maps of one empty key", items: func() []*Item {
			return each(1, func(int) Content {
				return NewContentAny([]any{map[string]any{"": nil}, map[string]any{"": nil}, map[string]any{"": nil}})
			})
		}},
		{name: "empty lists", items: func() []*Item {
			return each(1, func(int) Content { return NewContentAny(make([]any, 40), []any{[]any{}, []any{}}) })
		}},
		{name: "keys of one map", items: func() []*Item {
			items := each(1, func(int) Content { return NewContentAny("v") })
			for i, item := range items {
				key := fmt.Sprint("key", i)
				items[i] = rootItem(item.ID, "m", &key, item.Content)
			}
			return items
		}},
		{name: "small texts", items: func() []*Item {
			return each(1, func(int) Content { return NewContentType(&NewYXmlText().abstractType) })
		}},
		{name: "elements", items: func() []*Item {
			return each(1, func(int) Content { return NewContentType(&NewYXmlElement("p").abstractType) })
		}},
		{name: "the first queue", items: waiting},
		{name: "the first queue, one client each", items: waitingClients},
		{name: "the second queue", open: newJudgedParkingDoc, items: waiting},
		{name: "the second queue, one client each", open: newJudgedParkingDoc, items: waitingClients},
		{name: "the first queue, from many updates", items: waiting, frames: 400},
		{name: "the first queue, one client each, from many updates", items: waitingClients, frames: 400},
		{name: "the second queue, from many updates", open: newJudgedParkingDoc, items: waiting, frames: 400},
		{name: "the second queue, one client each, from many updates", open: newJudgedParkingDoc, items: waitingClients, frames: 400},
		{name: "a text cut by deletions", items: func() []*Item {
			return []*Item{rootItem(ID{Client: 1}, "t", nil, NewContentString(strings.Repeat("a", 4*pieces)))}
		}, then: func(d *Doc) int64 {
			deletes := newDeleteSet()
			deletes.clients[1] = clocks(1, 4, pieces)
			cut := encodeStructStoreV1(nil, deletes, nil)
			require.NoError(t, ApplyUpdateV1(d, cut, nil))
			return UpdateHeldBytes(cut)
		}},
		{name: "one root each", items: func() []*Item {
			items := make([]*Item, pieces)
			for i := range items {
				items[i] = rootItem(ID{Client: 1, Clock: uint64(i)}, fmt.Sprint("root", i), nil, NewContentString("a"))
			}
			return items
		}},
		{name: "one root of a long name", items: func() []*Item {
			return []*Item{rootItem(ID{Client: 1}, strings.Repeat("n", 1<<20), nil, NewContentString("a"))}
		}},
		{name: "one cut in a long text", items: func() []*Item {
			return []*Item{rootItem(ID{Client: 1}, "t", nil, NewContentString(strings.Repeat("a", 4<<20)))}
		}, then: func(d *Doc) int64 {
			deletes := newDeleteSet()
			deletes.clients[1] = []DeleteRange{{Clock: 3 << 19, Len: 1}}
			cut := encodeStructStoreV1(nil, deletes, nil)
			require.NoError(t, ApplyUpdateV1(d, cut, nil))
			const text = 4 << 20 // the most that cuts copy of the document's text
			return UpdateHeldBytes(cut) + text
		}},
		{name: "maps in maps, each of one empty key", items: func() []*Item {
			vals := make([]any, 2000)
			for i := range vals {
				for range 90 {
					vals[i] = map[string]any{"": vals[i]}
				}
			}
			return []*Item{rootItem(ID{Client: 1}, "t", nil, NewContentAny(vals...))}
		}},
		{name: "keys of a thousand letters", items: func() []*Item {
			items := each(1, func(int) Content { return NewContentAny("v") })
			for i, item := range items {
				key := strings.Repeat("k", 1000) + fmt.Sprint(i)
				items[i] = rootItem(item.ID, "m", &key, item.Content)
			}
			return items
		}},
	} {
		t.Run(form.name, func(t *testing.T) {
			before := rv10HeapAlloc()
			open, frames := form.open, max(form.frames/fewer, 1)
			if open == nil {
				open = func() *Doc { return New(WithGC(false)) }
			}
			d, items := open(), form.items()
			empty, stored, most := d.HeldBytes(), 0, int64(0)
			for frame := range slices.Chunk(items, (len(items)+frames-1)/frames) {
				update := craftedUpdate(frame...)
				stored += len(update)
				most += UpdateHeldBytes(update)
				require.NoError(t, ApplyUpdateV1(d, update, "page"))
			}
			if form.then != nil {
				most += form.then(d)
			}
			heap := int64(rv10HeapAlloc()) - int64(before)
			began := time.Now()
			held := d.HeldBytes()
			counted := time.Since(began)
			t.Logf("HELD|%s|stored %d|structs %d|heap %d|held %d|heap/held %.3f|at most %d, held/most %.3f|counted in %s|waiting %+v", form.name, stored, d.StructCount(), heap, held, float64(heap)/float64(held), most, float64(held-empty)/float64(most), counted, d.PendingStats())
			require.LessOrEqual(t, heap, held+noise)
			require.Less(t, held, heap*4/3)
			require.LessOrEqual(t, held-empty, most)
			runtime.KeepAlive(d)
		})
	}
}

// What was counted before the last update covers the document after it, whatever that
// update cuts or lets land.
func TestHeldAndCutBytesCoverTheCutsThatFollow(t *testing.T) {
	const noise, letters, values, places = 32 << 10, 4 << 20, 1 << 18, 60
	pieces := 40_000
	if raceEnabled {
		pieces /= 8
	}
	text := func(n int) []byte {
		return craftedUpdate(rootItem(ID{Client: 1}, "t", nil, NewContentString(strings.Repeat("a", n))))
	}
	deletions := func(first, step uint64, n int) []byte {
		deletes := newDeleteSet()
		deletes.clients[1] = clocks(first, step, n)
		return encodeStructStoreV1(nil, deletes, nil)
	}
	inserts := func() []byte {
		items := make([]*Item, pieces)
		for i := range items {
			at := uint64(2 * i)
			items[i] = &Item{ID: ID{Client: 2, Clock: uint64(i)}, Origin: &ID{Client: 1, Clock: at}, OriginRight: &ID{Client: 1, Clock: at + 1}, Content: NewContentString("b")}
		}
		return craftedUpdate(items...)
	}
	guardedInsert := func() []byte {
		return craftedUpdate(&Item{ID: ID{Client: 2}, Origin: &ID{Client: 1}, OriginRight: &ID{Client: 1, Clock: 1}, Content: NewContentString("x")})
	}
	// Each move waits for one value inside a list that has not come yet, so its
	// landing cuts the list before the value and after it.
	moves := func() []byte {
		items := make([]*Item, pieces/8)
		for i := range items {
			move := NewContentMove(&ID{Client: 3, Clock: uint64(2*i + 1)}, 1)
			if i == 0 {
				items[i] = rootItem(ID{Client: 4}, "a", nil, move)
				continue
			}
			items[i] = &Item{ID: ID{Client: 4, Clock: uint64(i)}, Origin: &ID{Client: 4, Clock: uint64(i - 1)}, Content: move}
		}
		return craftedUpdate(items...)
	}
	list := func() *Item {
		return rootItem(ID{Client: 3}, "a", nil, NewContentAny(make([]any, pieces/4+1)...))
	}
	for _, form := range []struct {
		name string
		open func() *Doc
		// stored comes from a store, which no check judges.
		stored, first, last func() []byte
	}{
		{name: "the list of moves that wait", stored: moves, last: func() []byte { return craftedUpdate(list()) }},
		{name: "the list of moves that wait beside judged inserts", open: newJudgedParkingDoc, stored: moves, first: guardedInsert, last: func() []byte {
			return craftedUpdate(rootItem(ID{Client: 1}, "t", nil, NewContentString("ab")), list())
		}},
		{name: "cuts of a long text", first: func() []byte { return text(letters) }, last: func() []byte {
			return deletions(letters/places, letters/places, places-1)
		}},
		{name: "cuts of a long list of empty values", first: func() []byte {
			return craftedUpdate(rootItem(ID{Client: 1}, "t", nil, NewContentAny(make([]any, values)...)))
		}, last: func() []byte { return deletions(values/places, values/places, places-1) }},
		{name: "the text of deletions that wait", first: func() []byte { return deletions(1, 2, pieces) }, last: func() []byte { return text(2 * pieces) }},
		{name: "the text of inserts that wait", first: inserts, last: func() []byte { return text(2 * pieces) }},
		{name: "the text of inserts that wait in the second queue", open: newJudgedParkingDoc, first: inserts, last: func() []byte { return text(2 * pieces) }},
	} {
		t.Run(form.name, func(t *testing.T) {
			before := rv10HeapAlloc()
			open := form.open
			if open == nil {
				open = func() *Doc { return New(WithGC(false)) }
			}
			d := open()
			if form.stored != nil {
				require.NoError(t, ApplyUpdateV1(d, form.stored(), "load"))
				require.Equal(t, pieces/8, d.store.pendingMoveCount)
			}
			if form.first != nil {
				require.NoError(t, ApplyUpdateV1(d, form.first(), "page"))
			}
			held, cuts := d.HeldBytes(), d.CutBytes()
			last := form.last()
			most := held + cuts + UpdateHeldBytes(last) + int64(len(last))
			origin := "page"
			if form.stored != nil {
				origin = "load"
			}
			require.NoError(t, ApplyUpdateV1(d, last, origin))
			heap := int64(rv10HeapAlloc()) - int64(before)
			t.Logf("CUTS|%s|held before %d|cuts %d|at most %d|heap after %d|held after %d|structs %d|waiting %+v", form.name, held, cuts, most, heap, d.HeldBytes(), d.StructCount(), d.PendingStats())
			require.LessOrEqual(t, heap, most+noise)
			require.Zero(t, d.PendingStats().Items+d.PendingStats().Guarded+d.PendingStats().DeleteRanges+d.store.pendingMoveCount)
			runtime.KeepAlive(d)
		})
	}
}

// A message's ID and Ranges stay its owner's, who may change them while the
// document counts: an ID that holds itself would never end.
func TestHeldBytesReadsNoMessageOfAnOwner(t *testing.T) {
	d, id := newJudgedParkingDoc(), []any{nil}
	id[0] = id
	require.NoError(t, ApplyUpdateV1(d, abc(), "page"))
	require.True(t, d.guarded.claim([]GuardedMessage{messageOf(id, 10, ClockRange{0, 1})}, d.guarded))
	require.Positive(t, d.HeldBytes())
}
