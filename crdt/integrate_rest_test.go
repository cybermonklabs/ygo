package crdt

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The rest of a struct whose start the document holds elsewhere stands beside
// that start, as in every document that reads the encoded state.
func TestUnit_Item_TheRestOfAHeldStructTakesItsLeftNeighboursParent(t *testing.T) {
	const client = ClientID(10)
	id := func(clock uint64) ID { return ID{Client: client, Clock: clock} }
	after := func(clock uint64) *ID { at := id(clock); return &at }
	inRoot := func(clock uint64, values ...any) *Item {
		return &Item{ID: id(clock), Parent: &abstractType{name: "root"}, Content: NewContentAny(values...)}
	}
	held := craftedUpdate(
		inRoot(0, "kept"),
		&Item{ID: id(1), Origin: after(0), Content: NewContentType(&NewArrayPrelim().abstractType)},
		&Item{ID: id(2), parentID: after(1), Content: NewContentAny("held")},
	)
	longer := craftedUpdate(inRoot(2, "held", "rest"))
	next := craftedUpdate(&Item{ID: id(4), Origin: after(3), Content: NewContentType(&NewArrayPrelim().abstractType)})

	for name, updates := range map[string][][]byte{
		"the start is held first": {held, longer, next},
		"the longer one waits":    {longer, held, next},
	} {
		t.Run(name, func(t *testing.T) {
			doc := newTestDoc(1)
			root := doc.GetArray("root")
			for _, update := range updates {
				require.NoError(t, ApplyUpdateV1(doc, update, nil))
			}
			require.Equal(t, 2, root.Len())
			inner, _ := root.Get(1).(*YArray)
			require.NotNil(t, inner)
			assert.Equal(t, 3, inner.Len())

			reader := newTestDoc(2)
			require.NoError(t, ApplyUpdateV1(reader, doc.EncodeStateAsUpdate(), nil))
			assert.Equal(t, doc.EncodeStateAsUpdate(), reader.EncodeStateAsUpdate())

			require.NoError(t, ApplyUpdateV1(doc, deleteSetUpdate(map[ClientID][]DeleteRange{client: {{Clock: 1, Len: 1}}}), nil))
			assert.Equal(t, []any{"kept"}, root.ToSlice())
			for clock := range uint64(4) {
				assert.True(t, doc.store.Find(id(clock+1)).Deleted, "clock %d", clock+1)
			}
		})
	}
}
