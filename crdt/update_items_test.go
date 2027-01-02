package crdt

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/encoding"
)

// eachItem is every item EachItemInUpdateV1 visits in update, in its order.
func eachItem(update []byte) ([]string, error) {
	visited := []string{}
	err := EachItemInUpdateV1(update, func(item InsertedItem) bool {
		visited = append(visited, insertedAs(item))
		return true
	})
	return visited, err
}

// A reader that stops short or long in one struct misreads the next one, so a
// mark stands behind each kind.
func TestUnit_EachItemInUpdateV1_ReadsAMarkBehindEveryKindOfStruct(t *testing.T) {
	key, other, parent := "k", ID{Client: 3, Clock: 8}, ID{Client: 999}
	subdoc := New(WithGUID("sub"))
	defer subdoc.Destroy()
	type carried struct {
		item *Item
		want string // without its ID; empty for a struct that is not visited
	}
	source := New()
	defer source.Destroy()
	for _, tc := range []carried{
		{&Item{Content: NewContentDeleted(3), Deleted: true}, ""},
		{rootItem(ID{}, "r", nil, NewContentDeleted(3)), " deleted 3"},
		{rootItem(ID{}, "r", nil, NewContentString("А🐷z")), ` string "А🐷z"`},
		{rootItem(ID{}, "r", nil, NewContentJSON("a", nil)), " json [a <nil>]"},
		{rootItem(ID{}, "r", nil, NewContentBinary([]byte{1, 2})), " &{[1 2]}"},
		{rootItem(ID{}, "r", nil, NewContentEmbed("e")), " &{e}"},
		{rootItem(ID{}, "r", nil, NewContentType(&NewYXmlElement("div").abstractType)), " type"},
		{rootItem(ID{}, "r", nil, NewContentAny("a", true)), " any [a true]"},
		{rootItem(ID{}, "r", nil, NewContentDoc(subdoc)), " doc sub"},
		{rootItem(ID{}, "r", &key, NewContentAny("a", true)), "[k] true of [a true]"},
		{rootItem(ID{}, "r", &key, NewContentType(&NewMapPrelim().abstractType)), "[k] keyed type"},
		{&Item{parentID: &parent, Content: NewContentString("in")}, ` string "in"`},
		{&Item{parentID: &parent, ParentSub: &key, Content: NewContentAny("a")}, "[k] a of [a]"},
		{&Item{Origin: &other, ParentSub: &key, Content: NewContentAny("a")}, " any [a]"},
		{&Item{OriginRight: &other, Content: NewContentString("left")}, ` string "left"`},
		{&Item{Origin: &other, OriginRight: &other, Content: NewContentString("between")}, ` string "between"`},
	} {
		t.Run(fmt.Sprintf("%T%s", tc.item.Content, tc.want), func(t *testing.T) {
			tc.item.ID = ID{Client: 10, Clock: 5}
			mark := rootItem(ID{Client: 10, Clock: 5 + tc.item.Content.Len()}, "r", nil, NewContentFormat("m", 1))
			visited, err := eachItem(pendingGuardUpdate(source, [][]*Item{{tc.item, mark}}, nil, 1))
			require.NoError(t, err)
			want := []string{fmt.Sprintf("10:%d &{m 1}", mark.ID.Clock)}
			if tc.want != "" {
				want = append([]string{"10:5" + tc.want}, want...)
			}
			assert.Equal(t, want, visited)
		})
	}
}

// The clocks that a skip leaves out are counted, and the skip is not visited.
func TestUnit_EachItemInUpdateV1_CountsTheClocksOfASkip(t *testing.T) {
	visited, err := eachItem(craftedUpdate(
		rootItem(ID{Client: 10, Clock: 1}, "r", nil, NewContentString("ab")),
		rootItem(ID{Client: 10, Clock: 9}, "r", nil, NewContentFormat("m", 1)),
	))
	require.NoError(t, err)
	assert.Equal(t, []string{`10:1 string "ab"`, "10:9 &{m 1}"}, visited)
}

// The visits are those of a document that applies the update, and a document that
// has to park all of it changes nothing about them.
func TestUnit_EachItemInUpdateV1_VisitsWhatAnApplyInserts(t *testing.T) {
	src := New(WithClientID(10))
	defer src.Destroy()
	src.Transact(func(txn *Transaction) {
		text := txn.GetText("t")
		text.Insert(txn, 0, "one two", nil)
		text.Format(txn, 4, 3, Attributes{"bold": true})
		txn.GetMap("m").Set(txn, "a", 1)
		txn.GetMap("m").Set(txn, "b", NewMapPrelim())
		text.Delete(txn, 1, 1)
	})
	update := EncodeStateAsUpdateV1(src, nil)
	d := New(WithClientID(7))
	defer d.Destroy()
	runs := recordInserted(d, passInserted)
	judgedApply(t, d, update, nil)

	visited, err := eachItem(update)
	require.NoError(t, err)
	assert.Equal(t, [][]string{visited}, *runs)
	assert.Greater(t, len(visited), 5)
}

// Only a client's last group counts, as in an apply.
func TestUnit_EachItemInUpdateV1_LeavesOutAGroupThatALaterOneReplaces(t *testing.T) {
	visited, err := eachItem(repeatedGroupsUpdate(t, 1, false))
	require.NoError(t, err)
	assert.Equal(t, []string{`9:0 string "a"`}, visited)
}

func TestUnit_EachItemInUpdateV1_StopsWhenVisitReturnsFalse(t *testing.T) {
	var visited []string
	require.NoError(t, EachItemInUpdateV1(craftedUpdate(
		rootItem(ID{Client: 10}, "r", nil, NewContentString("a")),
		rootItem(ID{Client: 10, Clock: 1}, "r", nil, NewContentFormat("m", 1)),
		rootItem(ID{Client: 10, Clock: 2}, "r", nil, NewContentString("b")),
	), func(item InsertedItem) bool {
		visited = append(visited, insertedAs(item))
		return len(visited) < 2
	}))
	assert.Equal(t, []string{`10:0 string "a"`, "10:1 &{m 1}"}, visited)
}

// What a document refuses to read is an error here, and nothing else is: an update
// with one byte changed, one that ends early, and one with a struct of no length.
func TestUnit_EachItemInUpdateV1_RefusesWhatADocumentRefuses(t *testing.T) {
	source := New()
	defer source.Destroy()
	deletions, key := newDeleteSet(), "k"
	deletions.add(ID{Client: 4}, 2)
	update := groupsUpdate(source, [][]*Item{{
		rootItem(ID{Client: 10}, "r", nil, NewContentString("ab")),
		rootItem(ID{Client: 10, Clock: 2}, "r", nil, NewContentFormat("m", 1)),
		rootItem(ID{Client: 10, Clock: 3}, "r", nil, NewContentJSON("j")),
	}, {
		rootItem(ID{Client: 11}, "r", nil, NewContentType(&NewYXmlElement("p").abstractType)),
		rootItem(ID{Client: 11, Clock: 1}, "m", &key, NewContentAny(1, "a")),
	}}, nil, deletions, 1)

	requireSame := func(changed []byte, as string) {
		t.Helper()
		applied := ApplyUpdateV1(New(), changed, nil)
		_, err := eachItem(changed)
		if applied == nil {
			require.NoError(t, err, as)
			return
		}
		require.ErrorIs(t, applied, ErrInvalidUpdate, as)
		require.ErrorIs(t, err, ErrInvalidUpdate, as)
	}
	requireSame(update, "whole")
	for _, empty := range []*Item{
		rootItem(ID{Client: 10}, "r", nil, NewContentString("")),
		{ID: ID{Client: 10}, Content: NewContentDeleted(0), Deleted: true},
	} {
		requireSame(pendingGuardUpdate(source, [][]*Item{{empty}}, nil, 1), fmt.Sprintf("an empty %T", empty.Content))
	}
	for n := range update {
		requireSame(update[:n], fmt.Sprintf("the first %d bytes", n))
		for b := 0; b < 256; b++ {
			changed := append([]byte(nil), update...)
			changed[n] = byte(b)
			requireSame(changed, fmt.Sprintf("byte %d as %d", n, b))
		}
	}
}

// Deletions that cannot be read are refused before any visit.
func TestUnit_EachItemInUpdateV1_ReadsTheDeletionsFirst(t *testing.T) {
	enc := encoding.NewEncoder()
	enc.WriteVarUint(1)
	enc.WriteVarUint(1)
	enc.WriteVarUint(10)
	enc.WriteVarUint(0)
	encodeItem(enc, rootItem(ID{Client: 10}, "r", nil, NewContentString("a")), 0)
	enc.WriteVarUint(1) // one client, and then nothing
	visited, err := eachItem(enc.Bytes())
	require.ErrorIs(t, err, ErrInvalidUpdate)
	assert.Empty(t, visited)
}
