package websocket

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/reearth/ygo/crdt"
)

// The log a room's persistence numbers its commits from records no base: its
// first commit is logged and numbered, and leaves no encoded whole state in
// the log for armLoggedLocked to drop.
func TestUnit_RoomStores_LogRecordsNoBase(t *testing.T) {
	doc := crdt.New(crdt.WithClientID(1))
	txt := doc.GetText("t")
	doc.Transact(func(txn *crdt.Transaction) { txt.Insert(txn, 0, "loaded state", nil) })

	var rs roomStores
	rs.openLog(doc)
	defer rs.log.Close()
	doc.Transact(func(txn *crdt.Transaction) { txt.Insert(txn, 0, "a", nil) })

	base, updates := rs.log.Drain()
	assert.Nil(t, base, "the room's log holds no base")
	assert.Len(t, updates, 1, "the commit is logged")
}
