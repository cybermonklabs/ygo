package crdt

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// textPairs surrogate pairs are 4,096 bytes, so a cut inside one counts as 33 splits.
const (
	textPairs = 1 << 10
	pairCut   = 1 + textPairs*4/bytesOfASplit
)

var emoji = strings.Repeat("\U0001F600", textPairs)

func splitsUpTo(n int) func(any) ApplyBudget {
	return func(any) ApplyBudget { return ApplyBudget{Decoded: -1, Structs: -1, Bytes: -1, Split: n} }
}

func TestUnit_ApplyBudget_SplitCountsWhatASplitWrites(t *testing.T) {
	for _, c := range []struct {
		name    string
		deleted DeleteRange
		splits  int
	}{
		{"both ends beside a pair", DeleteRange{Clock: 2, Len: 2}, 2},
		{"one end inside a pair", DeleteRange{Clock: 3, Len: 1}, pairCut + 1},
	} {
		for _, f := range applyFormats {
			t.Run(c.name+", "+f.name, func(t *testing.T) {
				doc := budgetDoc(t, emoji)
				before, beforeBytes := stateOf(doc), docBytes(doc)
				update := clockDeleteUpdate(1, c.deleted.Clock, c.deleted.Len)

				doc.SetApplyBudget(splitsUpTo(c.splits - 1))
				refused := requireRefused(t, doc, before, applyIn(t, doc, f.v2, update), ErrApplyBudget)
				assert.Equal(t, c.splits, refused.Split)
				assert.Equal(t, beforeBytes, docBytes(doc))

				doc.SetApplyBudget(splitsUpTo(c.splits))
				require.NoError(t, applyIn(t, doc, f.v2, update))
			})
		}
	}
}

// Deletions whose text arrives keep to the budget of the update that brings it.
func TestUnit_ApplyBudget_ParkedDeletionsPastItAreGivenUp(t *testing.T) {
	inside := clocks(1, 2, textPairs)
	parent := ID{Client: 5}
	for _, c := range []struct {
		name    string
		waits   []byte
		arrives []byte
	}{
		{
			"a landing releases them",
			updateDeleting(map[ClientID][]DeleteRange{10: inside, 11: {{Len: 1}}},
				follows(ID{Client: 10}, parent, emoji), follows(ID{Client: 11}, parent, "x")),
			landingSupply(),
		},
		{
			"an update releases them",
			deleteSetUpdate(map[ClientID][]DeleteRange{10: inside, 11: {{Len: 1}}}),
			landingSupply(follows(ID{Client: 10}, parent, emoji), follows(ID{Client: 11}, parent, "x")),
		},
	} {
		for _, by := range []string{"page", "load"} {
			t.Run(c.name+", by "+by, func(t *testing.T) {
				var givenUp []string
				room := func(first string, splits int) *Doc {
					givenUp = nil
					d := newJudgedParkingDoc()
					d.SetApplyBudget(namingGivenUp(splits, &givenUp))
					judgedApply(t, d, c.waits, first)
					require.Equal(t, textPairs+1, d.PendingStats().DeleteRanges)
					_, err := d.Speculate(12, [][]byte{c.arrives}, func(*Transaction) error { return nil })
					require.NoError(t, err)
					require.Empty(t, givenUp, "a speculation gives nothing up")
					require.Equal(t, textPairs+1, d.PendingStats().DeleteRanges)

					judgedApply(t, d, c.arrives, by)
					assert.Equal(t, PendingStats{}, withoutEmptyLists(d.PendingStats()), "nothing waits to be tried again")
					return d
				}
				all := (2*textPairs - 1) * pairCut // the last range ends with the text

				d := room("page", all-1)
				assert.Equal(t, "P"+emoji, d.GetText("t").ToString(), "the deletion that cuts nothing landed alone")
				assert.Equal(t, []string{rangesAs(map[ClientID][]ClockRange{10: clockRangesOf(inside)})}, givenUp)
				requireDrainLinksSound(t, d)
				requireSameRoom(t, d, room("load", all-1), "a document that loads the same updates")

				assert.Equal(t, "P"+strings.Repeat(replacementChar, textPairs), room("page", all).GetText("t").ToString())
				assert.Empty(t, givenUp)
			})
		}
	}
}

func namingGivenUp(splits int, givenUp *[]string) func(any) ApplyBudget {
	return func(any) ApplyBudget {
		budget := splitsUpTo(splits)(nil)
		budget.GivenUp = func(ranges map[ClientID][]ClockRange) { *givenUp = append(*givenUp, rangesAs(ranges)) }
		return budget
	}
}

// Two owners' deletions that touch are one parked range, and are cut apart as they land.
func TestUnit_ApplyBudget_ParkedDeletionsCountTheSplitsBetweenOwners(t *testing.T) {
	// B's cuts move what A's cuts have made, once for all of them.
	const atMost = (2*textPairs-1)*pairCut + 2*textPairs/structsOfASplit
	even, odd := clocks(0, 2, textPairs), clocks(1, 2, textPairs)
	owners := []DeleteOwner{owned("A", 10, clockRangesOf(even)...), owned("B", 10, clockRangesOf(odd)...)}
	waits := follows(ID{Client: 10}, ID{Client: 5}, emoji)
	for _, by := range []string{"page", "load"} {
		for _, c := range []struct {
			name    string
			owners  []DeleteOwner
			splits  int
			text    string
			steps   int
			givenUp []string
		}{
			{"nobody", nil, 0, "P", 0, nil},
			{"two in turn, past it", owners, atMost - 1, "P" + emoji, 0, []string{" 10:0+2048"}},
			{"two in turn, within it", owners, atMost, "P", 2, nil},
		} {
			t.Run("owned by "+c.name+", released by "+by, func(t *testing.T) {
				var givenUp []string
				d := newJudgedParkingDoc()
				d.SetApplyBudget(namingGivenUp(c.splits, &givenUp))
				log := recordDeleteSteps(d, nil, nil, c.owners...)
				for _, ranges := range [][]DeleteRange{even, odd} {
					judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: ranges}), "page")
				}
				require.Equal(t, 1, d.PendingStats().DeleteRanges)

				judgedApply(t, d, landingSupply(waits), by)

				assert.Equal(t, c.text, d.GetText("t").ToString())
				assert.Len(t, log.last(), c.steps)
				assert.Equal(t, c.givenUp, givenUp)
				assert.Zero(t, d.PendingStats().DeleteRanges)
				requireDrainLinksSound(t, d)
			})
		}
	}
}

func TestUnit_ApplyBudget_APanicInItLosesNoParkedDeletion(t *testing.T) {
	const behind = 2 * textPairs // the clock after the text of client 10
	parent := ID{Client: 5}
	arrives := landingSupply(follows(ID{Client: 10}, parent, emoji), follows(ID{Client: 11}, parent, "x"))
	boom := errors.New("boom")
	panics := func(any) ApplyBudget { panic(boom) }
	panicsAfterwards := func(any) ApplyBudget {
		budget := splitsUpTo(0)(nil)
		budget.GivenUp = func(map[ClientID][]ClockRange) { panic(boom) }
		return budget
	}
	for _, c := range []struct {
		callback, by string
		budget       func(any) ApplyBudget
		commits      bool // the panic is raised once the update stands
		waits        int
		text         string
	}{
		{"WithApplyBudget", "load", panics, false, 3, "Px" + emoji},
		{"ApplyBudget.GivenUp", "load", panicsAfterwards, true, 1, "P" + emoji},
		{"ApplyBudget.GivenUp", "page", panicsAfterwards, true, 1, "P" + emoji},
	} {
		t.Run(c.callback+", by "+c.by, func(t *testing.T) {
			d := newJudgedParkingDoc()
			judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 1}, {Clock: behind, Len: 1}}, 11: {{Len: 1}}}), "page")
			d.SetApplyBudget(c.budget)

			if c.commits {
				assert.PanicsWithValue(t, boom, func() { _ = ApplyUpdateV1(d, arrives, c.by) })
			} else {
				require.ErrorContains(t, ApplyUpdateV1(d, arrives, c.by), "panic in the "+c.callback+" callback: boom")
			}
			assert.Equal(t, c.waits, d.PendingStats().DeleteRanges)
			assert.ElementsMatch(t, []rune(c.text), []rune(d.GetText("t").ToString()))

			d.SetApplyBudget(nil)
			judgedApply(t, d, craftedUpdate(follows(ID{Client: 10, Clock: behind}, parent, "y")), "load")
			assert.Zero(t, d.PendingStats().DeleteRanges)
			assert.NotContains(t, d.GetText("t").ToString(), "x")
			assert.NotContains(t, d.GetText("t").ToString(), "y")
			requireDrainLinksSound(t, d)
		})
	}
}

func TestUnit_ApplyBudget_APanicInHeldMessagesLeavesEachMessageWaiting(t *testing.T) {
	first, second := ID{Client: 5}, ID{Client: 6}
	d := newJudgedParkingDoc()
	judgedApply(t, d, craftedUpdate(follows(ID{Client: 10}, first, "a"), follows(ID{Client: 20}, second, "b")), "page")
	d.SetApplyBudget(func(any) ApplyBudget {
		budget := noApplyBudget
		budget.Structs = 0
		budget.HeldMessages = func() []GuardedMessage { panic("boom") }
		return budget
	})
	assert.Panics(t, func() { _ = ApplyUpdateV1(d, landingSupply(), "load") })
	require.Equal(t, 2, d.PendingStats().Guarded)

	d.SetApplyBudget(nil)
	judgedApply(t, d, craftedUpdate(rootItem(second, "t", nil, NewContentString("S"))), "load")

	assert.Zero(t, d.PendingStats().Guarded)
	assert.ElementsMatch(t, []rune("PaSb"), []rune(d.GetText("t").ToString()))
}

// Deletions that nobody owns are a step only behind an owner's (SetDeleteOwners).
func TestUnit_ApplyBudget_WhereAllOfTheOwnersIsGivenUpTheRestIsNoStep(t *testing.T) {
	parent := ID{Client: 5}
	var givenUp []string
	d := newJudgedParkingDoc()
	d.SetApplyBudget(namingGivenUp(0, &givenUp))
	log := recordDeleteSteps(d, nil, nil, owned("A", 10, ClockRange{1, 1}))
	judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: {{Clock: 1, Len: 1}}, 11: {{Len: 1}}}), "page")

	judgedApply(t, d, landingSupply(follows(ID{Client: 10}, parent, emoji), follows(ID{Client: 11}, parent, "x")), "load")

	assert.Equal(t, "P"+emoji, d.GetText("t").ToString())
	assert.Equal(t, []string{" 10:1+1"}, givenUp)
	assert.Empty(t, log.calls)
	assert.Empty(t, log.last())
}

// A check can try a message on a document of its own that has a budget.
func TestUnit_ApplyBudget_ACheckThatRefusesForAnotherBudgetRefusesItsOwnItems(t *testing.T) {
	for _, budget := range []func(any) ApplyBudget{nil, splitsUpTo(100)} {
		d := newJudgedParkingDoc()
		judgedApply(t, d, abc(), "page")
		refused := []error{&RefusedItemsError{Items: []ID{{Client: 10}}, Cause: ErrApplyBudget}, nil}
		trace := traceLandings(d, func(any) (err error) {
			err, refused = refused[0], refused[1:]
			return err
		})
		d.SetApplyBudget(budget)

		judgedApply(t, d, landingSupply(), "load")

		assert.Equal(t, []string{
			"check rest 10:0 a,20:0 b,30:0 c", "check rest 20:0 b,30:0 c",
			"commit rest Pbc", "refused 10:0: " + ErrApplyBudget.Error(),
		}, *trace)
	}
}

func withoutEmptyLists(stats PendingStats) PendingStats {
	if len(stats.MissingFor) == 0 {
		stats.MissingFor = nil
	}
	return stats
}

// One drain can release deletions more than once.
func TestUnit_ApplyBudget_TheParkedDeletionsOfADrainShareIt(t *testing.T) {
	const cuts = 10
	first, second := ID{Client: 5}, ID{Client: 10}
	for _, c := range []struct {
		splits    int
		secondCut bool
	}{{4*cuts*pairCut - 1, false}, {4 * cuts * pairCut, true}} {
		d := newJudgedParkingDoc()
		d.SetApplyBudget(splitsUpTo(c.splits))
		judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{5: clocks(1, 2, cuts), 10: clocks(1, 2, cuts)}), "page")
		judgedApply(t, d, craftedUpdate(follows(second, ID{Client: 5, Clock: 2*textPairs - 1}, emoji)), "load")
		require.Equal(t, 1, d.PendingStats().Items)

		judgedApply(t, d, craftedUpdate(rootItem(first, "t", nil, NewContentString(emoji))), "load")

		text := d.GetText("t").ToString()
		assert.True(t, strings.HasPrefix(text, replacementChar), "the first text's deletions landed")
		assert.Equal(t, !c.secondCut, strings.HasSuffix(text, emoji))
		assert.Zero(t, d.PendingStats().DeleteRanges)
	}
}

func TestUnit_ApplyBudget_ALandingPastItIsRefusedForGood(t *testing.T) {
	const held = ClientID(9)
	parent := ID{Client: 5}
	waits := []*Item{follows(ID{Client: 20}, parent, "b")}
	for _, client := range []ClientID{10, 30} {
		waits = append(waits, follows(ID{Client: client}, parent, "a"))
		for clock := uint64(1); clock <= 3; clock++ {
			waits = append(waits, follows(ID{Client: client, Clock: clock}, ID{Client: held, Clock: 4 * clock}, "x"))
		}
	}
	refused := func(ids string) string { return "refused " + ids + ": " + ErrApplyBudget.Error() }
	for _, c := range []struct {
		name     string
		names    func() []GuardedMessage
		trace    []string
		text     string
		attempts int
	}{
		{"with all that is ready", nil, []string{refused("10:0,10:1,10:2,10:3,20:0,30:0,30:1,30:2,30:3")}, "P", 1},
		{
			// A refusal is told once its transaction has let go of the document.
			"alone, in a transaction of its own, where the caller names the messages",
			func() []GuardedMessage {
				return []GuardedMessage{messageOf("A", 10, ClockRange{0, 4}), messageOf("C", 30, ClockRange{0, 4}), messageB}
			},
			[]string{refused("10:0,10:1,10:2,10:3"), refused("30:0,30:1,30:2,30:3"), "check B 20:0 b", "commit B Pb" + emoji},
			"Pb", 4,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := newJudgedParkingDoc()
			judgedApply(t, d, craftedUpdate(rootItem(ID{Client: held}, "t", nil, NewContentString(emoji))), "load")
			judgedApply(t, d, craftedUpdate(waits...), "page")
			require.Equal(t, len(waits), d.PendingStats().Guarded)
			trace := traceLandings(d, func(any) error { return nil })
			attempts := 0
			d.SetApplyBudget(func(origin any) ApplyBudget {
				if _, landing := origin.(*GuardedLanding); landing {
					attempts++
				}
				budget := splitsUpTo(pairCut + 1)(nil)
				budget.HeldMessages = c.names
				return budget
			})

			judgedApply(t, d, landingSupply(), "load")

			text := d.GetText("t").ToString()
			assert.Contains(t, text, emoji)
			assert.Equal(t, c.text, strings.Replace(text, emoji, "", 1))
			assert.Equal(t, c.trace, *trace)
			assert.Equal(t, c.attempts, attempts, "each attempt has one budget")
			assert.Zero(t, d.PendingStats().Guarded)
			requireDrainLinksSound(t, d)
		})
	}
}
