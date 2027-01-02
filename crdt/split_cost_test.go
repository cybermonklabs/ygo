package crdt

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// splitFromTheFront is splitUTF16 that counts from the front alone.
func splitFromTheFront(s string, offset int) (left, right string) {
	units := 0
	for i, r := range s {
		if units == offset {
			return s[:i], s[i:]
		}
		if r > 0xFFFF {
			units++
			if units == offset {
				return s[:i] + replacementChar, replacementChar + s[i+utf8.UTFMax:]
			}
		}
		units++
	}
	return s, ""
}

// The text can hold bytes that are no UTF-8, each of which is one code unit.
func TestUnit_SplitUTF16_CutsTheSameFromEitherEnd(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	pieces := []string{"a", "b", "é", "中", "\U0001F600", replacementChar, "\xe4", "\xb8", "\xad", "\xf0\x9f", "\x98"}
	for range 3000 {
		var b strings.Builder
		for range random.IntN(12) {
			b.WriteString(pieces[random.IntN(len(pieces))])
		}
		text := b.String()
		length := utf16Len(text)
		for offset := range length + 2 {
			left, right := NewContentString(text).splitUTF16(offset)
			wantLeft, wantRight := splitFromTheFront(text, offset)
			if left != wantLeft || right != wantRight {
				t.Fatalf("%q at %d of %d: %q and %q, want %q and %q", text, offset, length, left, right, wantLeft, wantRight)
			}
		}
	}
}

// Each cut is of a half that an earlier cut left, so it also reads the length
// that the earlier cut noted.
func TestUnit_ContentString_CutAgainAndAgain(t *testing.T) {
	random := rand.New(rand.NewPCG(3, 4))
	for _, char := range []string{"a", "é", "中", "\U0001F600", "a中\U0001F600é"} {
		const cuts = 200
		whole := strings.Repeat(char, 300)
		parts, want := append(make([]Content, 0, 1+cuts), NewContentString(whole)), append(make([]string, 0, 1+cuts), whole)
		for range cuts {
			i := random.IntN(len(parts))
			offset := random.IntN(utf16Len(want[i]) + 1)
			right := parts[i].Splice(uint64(offset))
			wantLeft, wantRight := splitFromTheFront(want[i], offset)
			parts, want[i] = append(parts, right), wantLeft
			want = append(want, wantRight)
		}
		for i, part := range parts {
			require.Equal(t, want[i], part.(*ContentString).Str, "part %d of %q", i, char)
			require.EqualValues(t, utf16Len(want[i]), part.Len(), "part %d of %q", i, char)
		}
	}
}

// followers are n structs of client 10 after its first clock structs.
func followers(clock, n int) []*Item {
	items := make([]*Item, n)
	for i := range items {
		at := uint64(clock + i)
		items[i] = &Item{ID: ID{Client: 10, Clock: at}, Origin: &ID{Client: 10, Clock: at - 1}, Content: NewContentBinary([]byte{1})}
	}
	return items
}

func TestUnit_ApplyBudget_SplitCountsTheStructsASplitMoves(t *testing.T) {
	deletion := func(n int) []byte { return deleteSetUpdate(map[ClientID][]DeleteRange{10: clocks(1, 2, n)}) }
	for _, c := range []struct {
		name           string
		update         []byte
		behind, splits int
		refusedAt      int
	}{
		{"few behind the text", deletion(1), structsOfASplit - 1, 2, 1},
		{"many behind the text", deletion(1), 3 * structsOfASplit, 2 + 3, 1},
		{"many behind the text, for many splits", deletion(20), 3 * structsOfASplit, 40 + 3, 39},
		{"many behind the text, for each insert", insertsBetween([]int{2, 4}), 3 * structsOfASplit, 2 * (1 + 3), 1 + 3},
	} {
		t.Run(c.name, func(t *testing.T) {
			room := func(splits int) *Doc {
				d := newJudgedParkingDoc()
				text := rootItem(ID{Client: 10}, "t", nil, NewContentString(strings.Repeat("abcdef", 10)))
				judgedApply(t, d, craftedUpdate(append([]*Item{text}, followers(60, c.behind)...)...), "load")
				d.SetApplyBudget(splitsUpTo(splits))
				return d
			}
			var counted int
			d := room(c.splits)
			d.SetApplyReport(func(_ any, report ApplyReport) { counted = report.Split })
			require.NoError(t, ApplyUpdateV1(d, c.update, "page"))
			assert.Equal(t, c.splits, counted)

			d = room(c.refusedAt)
			before := docBytes(d)
			require.ErrorIs(t, ApplyUpdateV1(d, c.update, "page"), ErrApplyBudget)
			assert.Equal(t, before, docBytes(d))
		})
	}
}

func TestUnit_ApplyBudget_ParkedDeletionsCountTheStructsTheyMove(t *testing.T) {
	const behind, splits = 2 * structsOfASplit, 2 + 2
	arrives := func() []byte {
		text := follows(ID{Client: 10}, ID{Client: 5}, "abcdef")
		return landingSupply(append([]*Item{text}, followers(6, behind)...)...)
	}
	for _, c := range []struct {
		name    string
		allowed int
		text    string
		givenUp int
	}{
		{"as many as they can count", splits, "Pabdef", 0},
		{"one fewer", splits - 1, "Pabcdef", 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			var givenUp []string
			d := newJudgedParkingDoc()
			d.SetApplyBudget(namingGivenUp(c.allowed, &givenUp))
			judgedApply(t, d, clockDeleteUpdate(10, 2, 1), "page")
			judgedApply(t, d, arrives(), "page")
			assert.Equal(t, c.text, d.GetText("t").ToString())
			assert.Len(t, givenUp, c.givenUp)
			assert.Equal(t, PendingStats{}, withoutEmptyLists(d.PendingStats()))
		})
	}
}

// The deletions of the first owner cut the text behind those of the second.
func TestUnit_ApplyBudget_ParkedDeletionsCountTheStructsThatEarlierSplitsMake(t *testing.T) {
	const ranges = structsOfASplit/2 + 2
	late, early := clocks(100, 2, ranges), clocks(2, 2, 1)
	const splits = 2*ranges + 2 + 1 // the splits for early move one more 512 structs
	for _, c := range []struct {
		name    string
		allowed int
		deleted int
	}{
		{"past it", splits - 1, 0},
		{"within it", splits, ranges + 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			var givenUp []string
			d := newJudgedParkingDoc()
			d.SetApplyBudget(namingGivenUp(c.allowed, &givenUp))
			recordDeleteSteps(d, nil, nil, owned("A", 10, clockRangesOf(late)...), owned("B", 10, clockRangesOf(early)...))
			for _, part := range [][]DeleteRange{late, early} {
				judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: part}), "page")
			}
			judgedApply(t, d, landingSupply(follows(ID{Client: 10}, ID{Client: 5}, strings.Repeat("a", 1000))), "page")
			assert.Len(t, d.GetText("t").ToString(), 1001-c.deleted)
			assert.Equal(t, c.deleted == 0, len(givenUp) > 0, "%v", givenUp)
			assert.Zero(t, d.PendingStats().DeleteRanges, "nothing waits to be tried again")
		})
	}
}

// The last owner's deletions begin where the others' end, so each of the others makes one split.
func TestUnit_ApplyBudget_ParkedDeletionsCountTheStructsThatEachOwnerMoves(t *testing.T) {
	const pairs, behind = 4, 2 * structsOfASplit
	const counted = pairs * (1 + behind/structsOfASplit) // what the drain counts
	const atMost = counted + behind/structsOfASplit      // the estimate has a pass of the last owner too
	for _, c := range []struct {
		name    string
		allowed int
		deleted int
		givenUp int
	}{
		{"past it", counted - 1, 0, 1},
		{"within it", atMost, 2 * pairs, 0},
	} {
		for _, by := range []string{"page", "load"} {
			t.Run(c.name+", released by "+by, func(t *testing.T) {
				var givenUp []string
				d := newJudgedParkingDoc()
				d.SetApplyBudget(namingGivenUp(c.allowed, &givenUp))
				owners := make([]DeleteOwner, 0, pairs+1)
				texts := make([]*Item, 0, pairs)
				for i := range uint64(pairs) {
					owners = append(owners, owned(i, 10, ClockRange{2 * i, 1}))
					texts = append(texts, follows(ID{Client: 10, Clock: 2 * i}, ID{Client: 5}, "ab"))
				}
				second := clocks(1, 2, pairs)
				recordDeleteSteps(d, nil, nil, append(owners, owned("last", 10, clockRangesOf(second)...))...)
				for _, part := range [][]DeleteRange{clocks(0, 2, pairs), second} {
					judgedApply(t, d, deleteSetUpdate(map[ClientID][]DeleteRange{10: part}), "page")
				}
				judgedApply(t, d, landingSupply(append(texts, followers(2*pairs, behind)...)...), by)
				assert.Len(t, d.GetText("t").ToString(), 1+2*pairs-c.deleted)
				assert.Len(t, givenUp, c.givenUp)
				assert.Zero(t, d.PendingStats().DeleteRanges, "nothing waits to be tried again")
			})
		}
	}
}

func TestUnit_IntegrateScanBudget_ALandingPastItIsRefusedForGood(t *testing.T) {
	const searched = 100
	parent := ID{Client: 5}
	waits := []*Item{follows(ID{Client: 20}, parent, "b"), follows(ID{Client: 30}, parent, "a")}
	for clock := uint64(1); clock <= 3; clock++ {
		waits = append(waits, follows(ID{Client: 30, Clock: clock}, ID{Client: 10}, "x"))
	}
	d := newJudgedParkingDoc()
	text := rootItem(ID{Client: 10}, "t", nil, NewContentString("t"))
	judgedApply(t, d, craftedUpdate(append([]*Item{text}, followers(1, searched)...)...), "load")
	judgedApply(t, d, craftedUpdate(waits...), "page")
	require.Equal(t, len(waits), d.PendingStats().Guarded)
	trace := traceLandings(d, func(any) error { return nil })
	d.SetIntegrateScanBudget(func(any) int { return 3*searched - 1 })
	d.SetApplyBudget(func(any) ApplyBudget {
		budget := splitsUpTo(-1)(nil)
		budget.HeldMessages = func() []GuardedMessage {
			return []GuardedMessage{messageOf("A", 30, ClockRange{0, 4}), messageB}
		}
		return budget
	})

	judgedApply(t, d, landingSupply(), "load")

	refused := "refused 30:0,30:1,30:2,30:3: " + ErrIntegrateScanBudget.Error()
	assert.Len(t, slices.DeleteFunc(slices.Clone(*trace), func(entry string) bool { return entry != refused }), 1, "%v", *trace)
	assert.Equal(t, "Pbt", d.GetText("t").ToString())
	assert.Zero(t, d.PendingStats().Guarded)
}

// insertsBetween is an update of client 20 with one character at each of the places,
// each between two neighbours of client 10's text.
func insertsBetween(places []int) []byte {
	items := make([]*Item, len(places))
	for i, at := range places {
		items[i] = &Item{
			ID: ID{Client: 20, Clock: uint64(i)}, Content: NewContentString("x"),
			Origin: &ID{Client: 10, Clock: uint64(at - 1)}, OriginRight: &ID{Client: 10, Clock: uint64(at)},
		}
	}
	return craftedUpdate(items...)
}

// Reading the text from its front at each cut takes five seconds for the fewest cuts here.
func TestPerf_CutsOfOneTextStayUnderASecond(t *testing.T) {
	if testing.Short() || raceEnabled || testing.CoverMode() != "" {
		t.Skip("timing test")
	}
	clock := threadCPUClock(t)
	const size = 1 << 20
	for _, kind := range []struct{ name, char string }{{"ASCII", "a"}, {"Chinese", "中"}, {"emoji", "\U0001F600"}} {
		text := strings.Repeat(kind.char, size/len(kind.char))
		units := utf16Len(text) / (size / len(kind.char))
		last := size/len(kind.char) - 1
		for _, cuts := range []int{4096, 16384, 65536} {
			fromTheEnd := make([]int, cuts)
			for i := range fromTheEnd {
				fromTheEnd[i] = (last - i) * units
			}
			anyOrder := make([]int, cuts)
			for i, at := range rand.New(rand.NewPCG(3, 4)).Perm(last)[:cuts] {
				anyOrder[i] = (at + 1) * units
			}
			for _, order := range []struct {
				name   string
				places []int
			}{{"from the end", fromTheEnd}, {"in any order", anyOrder}} {
				d := newJudgedParkingDoc()
				judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 10}, "t", nil, NewContentString(text))), "load")
				update := insertsBetween(order.places)
				var err error
				took := clock(func() { err = ApplyUpdateV1(d, update, "page") })
				require.NoError(t, err)
				t.Logf("%s, %d cuts %s: %v", kind.name, cuts, order.name, took)
				assert.Less(t, took, time.Second)
			}
		}
	}
}
