package crdt

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func splitAtEachEnd(s *StructStore, txn *Transaction, client ClientID, ranges []DeleteRange) {
	for _, r := range ranges {
		if r.Len > 0 {
			s.getItemCleanStart(txn, ID{Client: client, Clock: r.Clock})
			s.getItemCleanStart(txn, ID{Client: client, Clock: r.Clock + r.Len})
		}
	}
}

func TestUnit_StructStore_SplitAtEnds_LeavesWhatSplitsOneByOneLeave(t *testing.T) {
	random := rand.New(rand.NewPCG(5, 6))
	contents := []func(n int) Content{
		func(n int) Content { return NewContentString(strings.Repeat("a", n)) },
		func(n int) Content { return NewContentString(strings.Repeat("\U0001F600中", n)) },
		func(n int) Content { return NewContentAny(make([]any, n)...) },
		func(n int) Content { return NewContentDeleted(uint64(n)) },
	}
	for round := range 2000 {
		items := make([]*Item, 1+random.IntN(8))
		clock := uint64(0)
		for i := range items {
			item := rootItem(ID{Client: 10, Clock: clock}, "t", nil, contents[random.IntN(len(contents))](1+random.IntN(9)))
			if random.IntN(6) == 0 {
				item.markGCOrphan()
			}
			items[i] = item
			clock += item.Content.Len()
		}
		ranges := make([]DeleteRange, random.IntN(12))
		for i := range ranges {
			ranges[i] = DeleteRange{Clock: random.Uint64N(clock + 3), Len: random.Uint64N(6)}
		}
		update := craftedUpdate(items...)
		var lists, kept [2]string
		for i, split := range []func(*StructStore, *Transaction, ClientID, []DeleteRange){splitAtEachEnd, (*StructStore).splitAtEnds} {
			d := New(WithGC(false))
			require.NoError(t, ApplyUpdateV1(d, update, nil))
			d.Transact(func(txn *Transaction) {
				split(d.store, txn, 10, ranges)
				var b strings.Builder
				for _, it := range d.store.clients[10] {
					fmt.Fprintf(&b, "%d+%d %v", it.ID.Clock, it.Content.Len(), it.Deleted)
					for _, beside := range []*Item{it.Left, it.Right} {
						if beside != nil {
							fmt.Fprintf(&b, " %d", beside.ID.Clock)
						}
					}
					b.WriteByte('\n')
				}
				lists[i] = b.String() + string(encodeV1Locked(d, nil, buildDeleteSet(d.store)))
			})
			requireDrainLinksSound(t, d)
			kept[i] = storeBytes(d)
		}
		require.Equal(t, lists[0], lists[1], "round %d, %v", round, ranges)
		require.Equal(t, kept[0], kept[1], "round %d, %v, after the commit", round, ranges)
	}
}

// Each range begins between two characters and ends inside a surrogate pair.
func TestUnit_ApplyBudget_ADeletionRefusedAtAnyOfItsSplitsChangesNothing(t *testing.T) {
	const ranges, splits = 6, 2 * 2 * 6
	deletion := deleteSetUpdate(map[ClientID][]DeleteRange{10: clocks(1, 3, ranges), 11: clocks(1, 3, ranges)})
	room := func() *Doc {
		d := newJudgedParkingDoc()
		text := strings.Repeat("a\U0001F600", ranges+1)
		judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString(text)), follows(ID{Client: 11}, ID{Client: 10}, text)), "load")
		return d
	}
	for allowed := range splits + 1 {
		d := room()
		text, before := d.GetText("t").ToString(), storeBytes(d)
		_, err := d.Speculate(12, [][]byte{deletion}, func(*Transaction) error { return nil })
		require.NoError(t, err)
		require.Equal(t, before, storeBytes(d), "a speculation takes each split back")

		d.SetApplyBudget(splitsUpTo(allowed))
		err = ApplyUpdateV1(d, deletion, "page")
		if allowed == splits {
			require.NoError(t, err)
			assert.NotEqual(t, text, d.GetText("t").ToString())
			continue
		}
		require.ErrorIs(t, err, ErrApplyBudget, "%d splits allowed", allowed)
		assert.Equal(t, text, d.GetText("t").ToString())
		assert.Equal(t, before, storeBytes(d))
		requireDrainLinksSound(t, d)
	}
}

func TestUnit_Drain_KeepsOneCopyOfEachParkedStruct(t *testing.T) {
	d := New(WithGC(false))
	text, kept := d.GetText("t"), -1
	d.SetApplyCheck(func(_ any, view *ApplyView) error {
		if view.state.drain {
			kept = len(view.state.txn.Load().applyJournal().parkedAs)
		}
		return nil
	})
	const deleted = 8
	judgedApply(t, d, craftedUpdate(follows(ID{Client: 10}, ID{Client: 5}, strings.Repeat("a", 2*deleted))), "page")
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: clocks(1, 2, deleted)}), "page")
	judgedApply(t, d, landingSupply(), "page")
	assert.Equal(t, "P"+strings.Repeat("a", deleted), text.ToString())
	assert.Equal(t, 1, kept)
}
