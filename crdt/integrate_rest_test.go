package crdt

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The rest of a struct whose start the document holds elsewhere stands beside
// that start, as in every document that reads the encoded state.
func TestUnit_Item_TheRestOfAHeldStructTakesItsLeftNeighboursParent(t *testing.T) {
	const client = ClientID(10)
	key := "key"
	id := func(clock uint64) ID { return ID{Client: client, Clock: clock} }
	after := func(clock uint64) *ID { at := id(clock); return &at }
	inRoot := func(clock uint64, values ...any) *Item {
		return rootItem(id(clock), "root", nil, NewContentAny(values...))
	}
	places := func(doc *Doc) (places []string) {
		for clock := range uint64(5) {
			item := doc.store.Find(id(clock))
			place := fmt.Sprintf("%d in the root", clock)
			if parent := item.Parent.item; parent != nil {
				place = fmt.Sprintf("%d in %d", clock, parent.ID.Clock)
			}
			if item.ParentSub != nil {
				place += " at " + *item.ParentSub
			}
			places = append(places, place)
		}
		container, _ := doc.store.Find(id(1)).Content.(*ContentType)
		return append(places, fmt.Sprintf("%d in the root, %d in 1", doc.GetArray("root").Len(), container.Type.length))
	}

	for _, container := range []struct {
		name string
		of   *abstractType
		key  *string
		want []string
	}{
		{"a list", &NewArrayPrelim().abstractType, nil,
			[]string{"0 in the root", "1 in the root", "2 in 1", "3 in 1", "4 in 1", "2 in the root, 3 in 1"}},
		{"a map", &NewMapPrelim().abstractType, &key,
			[]string{"0 in the root", "1 in the root", "2 in 1 at key", "3 in 1 at key", "4 in 1 at key", "2 in the root, 0 in 1"}},
	} {
		held := craftedUpdate(
			inRoot(0, "kept"),
			&Item{ID: id(1), Origin: after(0), Content: NewContentType(container.of)},
			&Item{ID: id(2), parentID: after(1), ParentSub: container.key, Content: NewContentAny("held")},
		)
		longer := craftedUpdate(inRoot(2, "held", "rest"))
		next := craftedUpdate(&Item{ID: id(4), Origin: after(3), Content: NewContentType(&NewArrayPrelim().abstractType)})
		for name, updates := range map[string][][]byte{
			"the start is held first": {held, longer, next},
			"the longer one waits":    {longer, held, next},
		} {
			t.Run(container.name+", "+name, func(t *testing.T) {
				doc := newTestDoc(1)
				root := doc.GetArray("root")
				for _, update := range updates {
					require.NoError(t, ApplyUpdateV1(doc, update, nil))
				}
				assert.Equal(t, container.want, places(doc))

				reader := newTestDoc(2)
				require.NoError(t, ApplyUpdateV1(reader, doc.EncodeStateAsUpdate(), nil))
				assert.Equal(t, places(doc), places(reader))

				require.NoError(t, ApplyUpdateV1(doc, deleteSetUpdate(map[ClientID][]DeleteRange{client: {{Clock: 1, Len: 1}}}), nil))
				assert.Equal(t, []any{"kept"}, root.ToSlice())
				for clock := range uint64(4) {
					assert.True(t, doc.store.Find(id(clock+1)).Deleted, "clock %d", clock+1)
				}
			})
		}
	}
}

// Another sender's struct can take the first clocks of one that waits, and what
// is left of that one then stands under the root which the other named.
func TestUnit_AllowedRoots_TheRestOfAParkedStructKeepsItsSendersList(t *testing.T) {
	inRoot := func(root string, clock uint64, values ...any) *Item {
		return rootItem(ID{Client: 10, Clock: clock}, root, nil, NewContentAny(values...))
	}
	for name, allowed := range map[string][]string{
		"a sender of one root":   {"public"},
		"a sender of both roots": {"public", "private"},
	} {
		t.Run(name, func(t *testing.T) {
			parked := newTestDoc(1)
			parked.GetArray("public")
			parked.GetArray("private")
			parked.SetAllowedRoots(func(any) []string { return allowed })
			require.NoError(t, ApplyUpdateV1(parked, craftedUpdate(inRoot("public", 2, "c", "rest")), nil))
			require.Equal(t, 1, parked.PendingStats().Items)

			for _, doc := range []*Doc{parked.Clone(), parked} {
				doc.SetAllowedRoots(func(any) []string { return []string{"public", "private"} })
				require.NoError(t, ApplyUpdateV1(doc, craftedUpdate(inRoot("private", 0, "a", "b", "c")), nil))
				want := []any{"a", "b", "c"}
				if len(allowed) == 2 {
					want = append(want, "rest")
				}
				assert.Equal(t, want, doc.GetArray("private").ToSlice())
				assert.Equal(t, len(want), doc.GetArray("private").Len())
				assert.Zero(t, doc.GetArray("public").Len())
				assert.Zero(t, doc.PendingStats().Items)
			}
		})
	}
}
