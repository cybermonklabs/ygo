package crdt

import (
	"iter"
	"math"
	"slices"
	"sort"
)

// insertLog is the items one apply integrated, in order. A large update makes
// one entry for each of its structs, so what neighbouring entries share is held
// once, and an InsertedItem is made where one is asked for.
type insertLog struct {
	entries []insertEntry
	places  []insertPlace
	runs    []insertRun
	// sequence is the newest place without a key.
	sequence int
	index    *insertIndex
}

type insertEntry struct {
	// content has a header of its own, which no split or merge changes.
	content Content
	// clock counts from the start of the entry's run, and place is one of places.
	clock uint32
	place int32
}

type insertPlace struct {
	parent *abstractType
	sub    *string
}

// insertRun is the entries from at on, up to the next run's. All are of one
// client and none is before id.
type insertRun struct {
	at int
	id ID
}

// insertIndex leads from each parent to its entries. It is made once a check
// asks for those of one parent.
type insertIndex struct {
	under map[*abstractType]insertSpan
	// next is the place after the parent's next entry, 0 for none.
	next []int32
}

// insertSpan is the places after a parent's first and last entry.
type insertSpan struct{ first, last int32 }

// expectInserts makes room for n inserts at once: a list that grows for each of a
// large update's allocates several times what it holds in the end.
func (j *applyJournal) expectInserts(n int) {
	if j != nil && j.check != nil {
		j.inserted.entries = slices.Grow(j.inserted.entries, n)
	}
}

func (l *insertLog) add(item *Item, content Content) {
	l.entries = append(l.entries, insertEntry{content, l.clockIn(item.ID), l.placeOf(item)})
}

func (l *insertLog) clockIn(id ID) uint32 {
	if n := len(l.runs); n > 0 {
		run := l.runs[n-1].id
		if id.Client == run.Client && id.Clock >= run.Clock && id.Clock-run.Clock <= math.MaxUint32 {
			return uint32(id.Clock - run.Clock)
		}
	}
	l.runs = append(l.runs, insertRun{len(l.entries), id})
	return 0
}

func (l *insertLog) placeOf(item *Item) int32 {
	at := len(l.places) - 1
	if item.ParentSub == nil {
		at = l.sequence
	}
	if at < 0 || at >= len(l.places) || l.places[at].parent != item.Parent || !parentSubEqual(l.places[at].sub, item.ParentSub) {
		at = len(l.places)
		l.places = append(l.places, insertPlace{item.Parent, item.ParentSub})
	}
	if item.ParentSub == nil {
		l.sequence = at
	}
	return int32(at)
}

func (l *insertLog) item(at int) InsertedItem {
	entry := &l.entries[at]
	id := l.runs[sort.Search(len(l.runs), func(i int) bool { return l.runs[i].at > at })-1].id
	id.Clock += uint64(entry.clock)
	sub := l.places[entry.place].sub
	inserted := InsertedItem{ID: id, Key: parentSubKey(sub)}
	inserted.Content, inserted.Type, inserted.Values = readContent(entry.content, sub != nil)
	return inserted
}

func (l *insertLog) parent(at int) *abstractType { return l.places[l.entries[at].place].parent }

func (l *insertLog) under(parent *abstractType) iter.Seq[InsertedItem] {
	return func(yield func(InsertedItem) bool) {
		index := l.indexed()
		for at := index.under[parent].first; at > 0; at = index.next[at-1] {
			if !yield(l.item(int(at) - 1)) {
				return
			}
		}
	}
}

func (l *insertLog) indexed() *insertIndex {
	if l.index == nil {
		l.index = &insertIndex{under: make(map[*abstractType]insertSpan), next: make([]int32, 0, len(l.entries))}
	}
	x := l.index
	for at := len(x.next); at < len(l.entries); {
		parent := l.parent(at)
		span := x.under[parent]
		for ; at < len(l.entries) && l.parent(at) == parent; at++ {
			x.next = append(x.next, 0)
			if span.last > 0 {
				x.next[span.last-1] = int32(at + 1)
			} else {
				span.first = int32(at + 1)
			}
			span.last = int32(at + 1)
		}
		x.under[parent] = span
	}
	return x
}

// insertPoint is what truncate takes a list back to.
type insertPoint struct{ entries, places, runs, sequence int }

func (l *insertLog) point() insertPoint {
	return insertPoint{len(l.entries), len(l.places), len(l.runs), l.sequence}
}

func (l *insertLog) truncate(to insertPoint) {
	clear(l.entries[to.entries:])
	clear(l.places[to.places:])
	l.entries, l.places, l.runs = l.entries[:to.entries], l.places[:to.places], l.runs[:to.runs]
	l.sequence, l.index = to.sequence, nil
}
