package crdt

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// marksBefore is what MarksBefore visits at id, and its answer.
func marksBefore(v *ApplyView, id ID) (visited []string, complete bool) {
	visited = []string{}
	complete = v.MarksBefore(id, func(mark OpenMark) bool {
		as := fmt.Sprintf("%s=%v", mark.Key, mark.Value)
		if mark.Inserted {
			as += " new"
		}
		visited = append(visited, as)
		return true
	})
	return visited, complete
}

// listOf is client's contents as one list of the root "t", each after the one
// before it, the first after left and the last before right.
func listOf(client ClientID, left, right *ID, contents ...Content) []*Item {
	items := make([]*Item, 0, len(contents))
	next := ID{Client: client}
	for _, content := range contents {
		item := &Item{ID: next, Origin: left, OriginRight: right, Content: content}
		if left == nil && right == nil {
			item.Parent = &abstractType{name: "t"}
		}
		items = append(items, item)
		next.Clock += content.Len()
		left = &ID{Client: client, Clock: next.Clock - 1}
	}
	return items
}

// markedText is a document with contents in its text, without those at gone, and
// the ID of each. It does not clean up its marks, or it would delete the covered ones.
func markedText(t *testing.T, gone []int, contents ...Content) (d *Doc, ids []ID) {
	t.Helper()
	d = New(WithClientID(7), WithFormatCleanup(false))
	t.Cleanup(d.Destroy)
	d.GetText("t")
	items, deleted := listOf(10, nil, nil, contents...), newDeleteSet()
	for _, item := range items {
		ids = append(ids, item.ID)
	}
	for _, at := range gone {
		deleted.add(ids[at], contents[at].Len())
	}
	require.NoError(t, ApplyUpdateV1(d, groupsUpdate(d, [][]*Item{items}, nil, deleted, 1), nil))
	return d, ids
}

func TestUnit_ApplyView_MarksBefore(t *testing.T) {
	format := func(key string, value any) Content { return NewContentFormat(key, value) }
	text := func(s string) Content { return NewContentString(s) }
	type row struct {
		name     string
		contents []Content
		gone     []int
		// The edit inserts typed after contents[after], or deletes contents[deletes].
		typed          []Content
		after, deletes int
		// The edit that types also deletes contents[drops].
		drops []int
		// at is the typed content that is asked of.
		at   int
		want []string
	}
	for _, tc := range []row{
		{name: "an open mark with no text", contents: []Content{format("a", 1)}, typed: []Content{text("x")}, want: []string{"a=1"}},
		{name: "an open mark before its end", contents: []Content{format("a", 1), format("a", nil)}, typed: []Content{text("x")}, want: []string{"a=1"}},
		{name: "a mark that has ended", contents: []Content{format("a", 1), format("a", nil)}, typed: []Content{text("x")}, after: 1, want: []string{}},
		{name: "the nearer of two values", contents: []Content{format("a", 1), format("a", 2)}, typed: []Content{text("x")}, after: 1, want: []string{"a=2"}},
		{name: "two keys, the nearer first", contents: []Content{format("a", 1), format("b", 2)}, typed: []Content{text("x")}, after: 1, want: []string{"b=2", "a=1"}},
		{name: "a mark with text", contents: []Content{format("a", 1), text("t")}, typed: []Content{text("x")}, after: 1, want: []string{}},
		{name: "a mark with an embed", contents: []Content{format("a", 1), NewContentEmbed("e")}, typed: []Content{text("x")}, after: 1, want: []string{}},
		{name: "a mark behind a mark with text", contents: []Content{format("a", 1), text("t"), format("b", 2)}, typed: []Content{text("x")}, after: 2, want: []string{"b=2"}},
		{name: "a mark whose text is deleted", contents: []Content{format("a", 1), text("tt")}, gone: []int{1}, typed: []Content{text("x")}, after: 1, want: []string{"a=1"}},
		{name: "a deleted mark over another", contents: []Content{format("a", 1), format("a", 2)}, gone: []int{1}, typed: []Content{text("x")}, after: 1, want: []string{"a=1"}},
		{name: "a mark that the same edit deletes over another", contents: []Content{format("a", 1), format("a", 2)}, typed: []Content{text("x")}, after: 1, drops: []int{1}, want: []string{"a=1"}},
		{name: "the end of a mark that the same edit deletes", contents: []Content{format("a", 1), format("a", nil)}, typed: []Content{text("x")}, after: 1, drops: []int{1}, want: []string{"a=1"}},
		{name: "a mark whose text the same edit replaces", contents: []Content{format("a", 1), text("tt")}, typed: []Content{text("x")}, after: 1, drops: []int{1}, want: []string{"a=1"}},
		{name: "a mark of the same edit", contents: []Content{text("t")}, typed: []Content{format("a", 1), text("x")}, at: 1, want: []string{"a=1 new"}},
		{name: "a character inside the run that is typed", contents: []Content{format("a", 1)}, typed: []Content{text("xy")}, at: -1, want: []string{}},
		{name: "the upper mark is deleted", contents: []Content{format("a", 1), format("a", 2), text("t")}, deletes: 1, want: []string{"a=1"}},
		{name: "the end of a mark is deleted", contents: []Content{format("a", 1), format("a", nil), text("t")}, deletes: 1, want: []string{"a=1"}},
		{name: "the upper mark is deleted behind text", contents: []Content{format("a", 1), text("s"), format("a", 2), text("t")}, deletes: 2, want: []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, ids := markedText(t, tc.gone, tc.contents...)
			ask, deleted := ids[tc.deletes], newDeleteSet()
			var groups [][]*Item
			for _, at := range tc.drops {
				deleted.add(ids[at], tc.contents[at].Len())
			}
			if tc.typed == nil {
				deleted.add(ask, 1)
			} else {
				left := ID{Client: 10, Clock: ids[tc.after].Clock + tc.contents[tc.after].Len() - 1}
				var right *ID
				if tc.after+1 < len(ids) {
					right = &ids[tc.after+1]
				}
				items := listOf(11, &left, right, tc.typed...)
				groups = [][]*Item{items}
				ask = ID{Client: 11, Clock: 1}
				if tc.at >= 0 {
					ask = items[tc.at].ID
				}
			}
			var runs [][]string
			d.SetApplyCheck(func(_ any, v *ApplyView) error {
				visited, complete := marksBefore(v, ask)
				assert.True(t, complete)
				runs = append(runs, visited)
				return nil
			})
			require.NoError(t, ApplyUpdateV1(d, groupsUpdate(d, groups, nil, deleted, 1), nil))
			assert.Equal(t, [][]string{tc.want}, runs)
		})
	}
}

// A walk counts the items that it passes and not the one that it stops at, and a
// deleted run counts once. It takes what the apply may scan, and says where that ends.
func TestUnit_ApplyView_MarksBeforeCountsAgainstTheScanBudget(t *testing.T) {
	for _, tc := range []struct {
		budget, scanned int
		want            []string
		complete        bool
	}{
		{0, 3, []string{"b=2", "a=1"}, true},
		{3, 3, []string{"b=2", "a=1"}, true},
		{2, 2, []string{"b=2"}, false},
	} {
		t.Run(fmt.Sprintf("budget %d", tc.budget), func(t *testing.T) {
			d, ids := markedText(t, []int{2}, NewContentString("s"), NewContentFormat("a", 1), NewContentString("gone"), NewContentFormat("b", 2))
			d.SetIntegrateScanBudget(func(any) int { return tc.budget })
			scanned := 0
			d.OnAfterTransaction(func(txn *Transaction) { scanned = txn.IntegrateScanned() })
			d.SetApplyCheck(func(_ any, v *ApplyView) error {
				visited, complete := marksBefore(v, ID{Client: 11})
				assert.Equal(t, tc.want, visited)
				assert.Equal(t, tc.complete, complete)
				if !tc.complete {
					visited, complete = marksBefore(v, ID{Client: 11})
					assert.Empty(t, visited)
					assert.False(t, complete)
				}
				return nil
			})
			require.NoError(t, ApplyUpdateV1(d, craftedUpdate(listOf(11, &ids[3], nil, NewContentString("x"))...), nil))
			assert.Equal(t, tc.scanned, scanned)
		})
	}
}

func TestUnit_ApplyView_MarksBeforeStopsAndStaysInItsCheck(t *testing.T) {
	d, ids := markedText(t, nil, NewContentFormat("a", 1), NewContentFormat("b", 2))
	key := "k"
	d.SetApplyCheck(func(_ any, v *ApplyView) error {
		calls := 0
		assert.True(t, v.MarksBefore(ID{Client: 11}, func(OpenMark) bool { calls++; return false }))
		assert.Equal(t, 1, calls)
		for _, none := range []ID{{Client: 99}, {Client: 11, Clock: 50}, {Client: 12}} {
			visited, complete := marksBefore(v, none)
			assert.Empty(t, visited)
			assert.True(t, complete)
		}
		return nil
	})
	require.NoError(t, ApplyUpdateV1(d, craftedUpdate(append(listOf(11, &ids[1], nil, NewContentString("x")),
		rootItem(ID{Client: 12}, "t", &key, NewContentAny("v")))...), nil))
	d.View(func(v *ApplyView) {
		visited, complete := marksBefore(v, ID{Client: 11})
		assert.Empty(t, visited)
		assert.True(t, complete)
	})
}
