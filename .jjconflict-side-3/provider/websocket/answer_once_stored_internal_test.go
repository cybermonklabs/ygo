package websocket

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
)

// changesNothing tells an update that carries no struct and no deletion, in
// any encoding of that, from one that carries either, and counts bytes it
// cannot read as a change. The update the document logs for a commit that
// only parked carries nothing; the next commit's, which inserts, carries a
// change.
func TestUnit_ChangesNothing_ToldByWhatTheUpdateCarries(t *testing.T) {
	parkedOnly, edit := loggedParkThenEdit(t)
	for name, tc := range map[string]struct {
		update []byte
		want   bool
	}{
		"no bytes":                          {update: nil, want: true},
		"the empty update":                  {update: crdt.EncodeStateAsUpdateV1(crdt.New(), nil), want: true},
		"a client group with no struct":     {update: []byte{1, 0, 7, 0, 0}, want: true},
		"a delete-set client with no range": {update: []byte{0, 1, 7, 0}, want: true},
		"the log of a commit that parked":   {update: parkedOnly, want: true},
		"the log of a commit that inserted": {update: edit, want: false},
		"a deletion alone":                  {update: []byte{0, 1, 98, 1, 0, 1}, want: false},
		"bytes past the delete set":         {update: []byte{0, 0, 5}, want: false},
		"bytes that do not decode":          {update: []byte{0xff}, want: false},
		"a group cut short":                 {update: []byte{1, 0, 7}, want: false},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, changesNothing(tc.update), "update %v", tc.update)
		})
	}
}

// loggedParkThenEdit returns the updates a room's update log holds for two
// commits: an apply that only parks (client 2 sets a key on a map client 1
// created, which the room lacks), then a local insert.
func loggedParkThenEdit(t *testing.T) (parkedOnly, edit []byte) {
	t.Helper()
	author := crdt.New(crdt.WithClientID(1))
	root := author.GetMap("m")
	author.Transact(func(txn *crdt.Transaction) { root.Set(txn, "nested", crdt.NewMapPrelim()) })
	editor := crdt.New(crdt.WithClientID(2))
	require.NoError(t, crdt.ApplyUpdateV1(editor, crdt.EncodeStateAsUpdateV1(author, nil), nil))
	v, _ := editor.GetMap("m").Get("nested")
	nested, ok := v.(*crdt.YMap)
	require.True(t, ok, "nested is %T", v)
	editor.Transact(func(txn *crdt.Transaction) { nested.Set(txn, "k", 1) })

	room := crdt.New(crdt.WithClientID(9))
	txt := room.GetText("t")
	log := room.OpenUpdateLog()
	defer log.Close()
	require.NoError(t, crdt.ApplyUpdateV1(room, crdt.EncodeStateAsUpdateV1(editor, author.StateVector()), nil))
	room.Transact(func(txn *crdt.Transaction) { txt.Insert(txn, 0, "x", nil) })
	_, updates := log.Drain()
	require.Len(t, updates, 2, "both commits are logged")
	require.NotNil(t, updates[0].Parked, "the first commit parked")
	return updates[0].Update, updates[1].Update
}
