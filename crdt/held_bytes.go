package crdt

import (
	"bytes"
	"math/bits"
	"reflect"
	"sync"
	"unsafe"

	"github.com/reearth/ygo/encoding"
)

// HeldBytes is the heap the document takes: its structs with their content and
// keys, its types and its queues. It is counted from what the document holds
// now, so each edit shows in it at once.
//
// It is the most these can take where the document does not know what they do: a
// text that the halves of a split share counts for each, and a map counts as it
// is right after it grew. It leaves out the spare room of a text that a join made,
// which is about a quarter of a long text, what the owner of the document adds
// (observers, update logs) and the subdocuments, which answer for themselves.
//
// It reads every struct once, under the document's read lock, and so must not be
// called inside a Transact callback (see Transact and GetText).
func (d *Doc) HeldBytes() int64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	h := heldObject(int(unsafe.Sizeof(Doc{}))) + d.store.heldBytes()
	h += heldMap(len(d.share), unsafe.Sizeof("")+unsafe.Sizeof(sharedType(nil)))
	for name, root := range d.share {
		h += heldText(len(name)) + heldType(root.baseType())
	}
	h += d.guarded.heldBytes() + heldMap(len(d.parkedBy), 24)
	for _, parked := range d.parkedDsBy {
		h += parked.ds.heldBytes()
	}
	return h
}

// CutBytes is the most that cuts can add to the heap of the document as it is now,
// beside what UpdateHeldBytes says of the updates that make them. A cut gives the
// smaller part of a text or of a list of values memory of its own: all such parts
// together take at most what the whole took. And what waits cuts once it lands.
//
// So HeldBytes and CutBytes, with UpdateHeldBytes and the length of each update since,
// cover the document until its owner counts it again. It reads every struct once, as
// HeldBytes does.
func (d *Doc) CutBytes() int64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	h, waiting := int64(0), d.store.pendingDsRanges+d.parkedDsByRanges+d.store.pendingMoveCount
	for _, items := range d.store.clients {
		h += heldByCuts(items)
	}
	queues := []*guardedQueue{d.guarded}
	if p := d.store.pending; p != nil {
		h += heldByCuts(p.items)
		waiting += len(p.items)
		queues = append(queues, p.unread)
	}
	for _, q := range queues {
		if q != nil {
			for _, items := range q.clients {
				h += heldByCuts(items)
				waiting += len(items)
			}
		}
	}
	return h + int64(waiting)*2*heldCut()
}

func heldByCuts(items []*Item) int64 {
	h := int64(0)
	for _, item := range items {
		if item == nil || item.Content.Len() < 2 {
			continue
		}
		switch c := item.Content.(type) {
		case *ContentString:
			h += heldText(len(c.Str))
		case *ContentAny:
			h += heldObject(16 * len(c.Vals))
		case *ContentJSON:
			h += heldObject(16 * len(c.Vals))
		}
	}
	return h
}

func (s *StructStore) heldBytes() int64 {
	h := heldObject(int(unsafe.Sizeof(*s))) + heldMap(len(s.clients), 32) + s.pendingDs.heldBytes()
	for _, items := range s.clients {
		h += heldItems(items)
	}
	if p := s.pending; p != nil {
		h += heldItems(p.items) + p.unread.heldBytes() + p.cover.heldBytes() + heldMap(len(p.missing), 16) + heldMap(len(p.stateCover), 16)
		for _, clocks := range p.stateCover {
			h += heldObject(int(unsafe.Sizeof(*clocks))) + heldSeq(clocks.spans)
		}
	}
	h += int64(s.pendingMoveCount) * 64
	return h + heldMap(len(s.pendingMoves), 32) + heldMap(len(s.pendingDsMoved), 8)
}

func (c *pendingCover) heldBytes() int64 {
	if c == nil {
		return 0
	}
	h := heldObject(int(unsafe.Sizeof(*c))) + heldSeq(c.clients) + heldMap(len(c.spans), 40) + heldMap(len(c.structs), 40)
	for _, spans := range c.spans {
		h += heldSeq(spans)
	}
	for _, structs := range c.structs {
		h += heldSeq(structs)
	}
	return h
}

func heldSeq[T any](s seq[T]) int64 {
	if s.tree != nil {
		return heldObject(int(unsafe.Sizeof(*s.tree))) + heldObject(cap(s.tree.nodes)*int(unsafe.Sizeof(treapNode[T]{})))
	}
	return heldObject(cap(s.flat) * int(unsafe.Sizeof(*new(T))))
}

// heldTurn is what the order of the messages that can land takes for one struct
// that waits: its owner's range, and its place in the queues of who waits for whom.
const heldTurn = 192

func (q *guardedQueue) heldBytes() int64 {
	if q == nil {
		return 0
	}
	h := heldObject(int(unsafe.Sizeof(*q))) + heldMap(len(q.clients), 32) + heldMap(len(q.wait), 16)
	if q.order != nil {
		h += int64(q.count) * heldTurn
	}
	for _, items := range q.clients {
		h += heldItems(items)
	}
	for _, m := range q.messages {
		// The ID and the Ranges are their owner's, who may change them at any time:
		// clocks counts for Ranges too, and heldID for the ID.
		h += 2*heldObject(int(unsafe.Sizeof(*m))) + heldID() + 2*heldRanges(m.clocks)
	}
	return h
}

func heldRanges(clients map[ClientID][]ClockRange) int64 {
	h := heldMap(len(clients), 32)
	for _, ranges := range clients {
		h += heldObject(cap(ranges) * int(unsafe.Sizeof(ClockRange{})))
	}
	return h
}

func (ds *DeleteSet) heldBytes() int64 {
	h := heldMap(len(ds.clients), 32) + heldObject(8*cap(ds.order))
	for _, ranges := range ds.clients {
		h += heldObject(cap(ranges) * int(unsafe.Sizeof(DeleteRange{})))
	}
	return h
}

func heldItems(items []*Item) int64 {
	h := heldObject(8 * cap(items))
	for _, item := range items {
		if item != nil {
			h += heldItem(item)
		}
	}
	return h
}

var (
	heldItemAlone = sync.OnceValue(func() int64 { return heldObject(int(unsafe.Sizeof(Item{}))) })
	heldID        = sync.OnceValue(func() int64 { return heldObject(int(unsafe.Sizeof(ID{}))) })
)

func heldItem(item *Item) int64 {
	h := heldItemAlone()
	for _, id := range [...]*ID{item.Origin, item.OriginRight, item.parentID, item.redone} {
		if id != nil {
			h += heldID()
		}
	}
	if item.ParentSub != nil {
		h += 16 + heldText(len(*item.ParentSub))
	}
	for _, root := range item.parkedRoots {
		h += 16 + heldText(len(root))
	}
	return h + heldContent(item.Content)
}

func heldContent(c Content) int64 {
	switch c := c.(type) {
	case *ContentString:
		return heldObject(int(unsafe.Sizeof(*c))) + heldText(len(c.Str)+c.slack)
	case *ContentBinary:
		return heldObject(int(unsafe.Sizeof(*c))) + heldText(cap(c.Data))
	case *ContentAny:
		return heldObject(int(unsafe.Sizeof(*c))) + heldValues(c.Vals) + heldText(c.slack)
	case *ContentJSON:
		return heldObject(int(unsafe.Sizeof(*c))) + heldValues(c.Vals) + heldText(c.slack)
	case *ContentEmbed:
		return heldObject(int(unsafe.Sizeof(*c))) + heldValue(c.Val)
	case *ContentFormat:
		return heldObject(int(unsafe.Sizeof(*c))) + heldText(len(c.Key)) + heldValue(c.Val)
	case *ContentType:
		return heldObject(int(unsafe.Sizeof(*c))) + heldType(c.Type)
	case *ContentDeleted:
		return heldObject(int(unsafe.Sizeof(*c)))
	case *ContentMove:
		return heldObject(int(unsafe.Sizeof(*c))) + heldID()
	}
	return 64
}

// heldType is a type's own memory. Its children are structs of the store.
func heldType(t *abstractType) int64 {
	if t == nil {
		return 0
	}
	h := int64(typeNameBytes(t))
	if h > 0 {
		h = heldText(int(h))
	}
	if t.owner != nil {
		h += heldObject(int(reflect.TypeOf(t.owner).Elem().Size()))
	} else {
		h += heldObject(int(unsafe.Sizeof(*t)))
	}
	h += heldObject(cap(t.markers)*int(unsafe.Sizeof(searchMarker{}))) + heldMap(len(t.itemMap), 24)
	for key, item := range t.itemMap {
		// The key is the text of the struct that it names, which counts it.
		if item == nil || item.ParentSub == nil || unsafe.StringData(key) != unsafe.StringData(*item.ParentSub) {
			h += heldText(len(key))
		}
	}
	if attrs := &t.attrCache.attrs; len(attrs.keys) > 0 {
		h += heldObject(16*cap(attrs.keys)) + heldMap(len(attrs.vals), 32)
	}
	return h
}

func heldValues(vals []any) int64 {
	h := heldObject(16 * cap(vals))
	for _, v := range vals {
		h += heldValue(v)
	}
	return h
}

// heldValue is the heap a decoded value takes beside the two words that name it.
func heldValue(v any) int64 {
	switch v := v.(type) {
	case nil, bool:
		return 0
	case string:
		return 16 + heldText(len(v))
	case []byte:
		return 24 + heldText(cap(v))
	case []any:
		return 24 + heldValues(v)
	case map[string]any:
		h := heldMap(len(v), 32)
		for k, e := range v {
			h += heldText(len(k)) + heldValue(e)
		}
		return h
	}
	return 16
}

// heldText is the heap a text or a run of bytes of n takes.
func heldText(n int) int64 {
	if n == 0 {
		return 0
	}
	return heldSpan(max(n, 16))
}

// heldMap is the heap a map of n entries takes at most, each of slot bytes: its
// groups of eight slots double when seven eighths of them are taken, and past
// 1,024 slots each table of the map doubles at its own time.
func heldMap(n int, slot uintptr) int64 {
	const header, table, group, control = 48, 32, 8, 16
	if n == 0 {
		return header
	}
	if n <= group {
		return header + heldObject(control+group*int(slot))
	}
	slots := n*8/7 + 1
	if slots <= 1024 {
		slots = 1 << bits.Len(uint(slots-1))
	} else {
		slots = n * 16 / 7
	}
	return header + table + heldObject(slots*int(slot)+slots)
}

// heldObject is the heap one object of n bytes that names others takes. Past 512
// bytes the allocator puts a word before it that says where its pointers are.
func heldObject(n int) int64 {
	if n > 512 {
		n += 8
	}
	return heldSpan(n)
}

// heldSpan is the heap n bytes that name nothing take: the allocator's size
// class for them, or whole pages past the last class.
func heldSpan(n int) int64 {
	const last, page = 32 << 10, 8 << 10
	if n <= 0 {
		return 0
	}
	if n > last {
		return int64((n + page - 1) / page * page)
	}
	return int64(sizeClasses()[(n+7)/8])
}

// sizeClasses answers the size class of an object by its size in words of eight
// bytes. It asks the allocator, whose classes are Go's own to change.
var sizeClasses = sync.OnceValue(func() []uint16 {
	const last = 32 << 10
	classes := make([]uint16, last/8+1)
	for n := 1; n < len(classes); {
		class := cap(append([]byte(nil), make([]byte, 8*n)...))
		for ; n < len(classes) && 8*n <= class; n++ {
			classes[n] = uint16(min(class, last))
		}
	}
	return classes
})

// UpdateHeldBytes is what a V1 update can add to the heap of a document: its
// structs as if each of them waited, its roots as if the document had none of
// them, and each cut that they and its deletions can make in the structs already
// there. It reads the update without building its structs, so that an owner can
// set the memory aside before the apply. What it cannot read counts at the most a
// byte of an update can hold.
//
// Its sum over all updates of a document is the most that they add together, but for
// what HeldBytes leaves out and for the parts of texts and lists that cuts copy, which
// CutBytes has. One update alone can add more than its own figure: lists and maps of the document
// grow in steps, and it can let earlier updates land that waited. HeldBytes has all
// of it once the update is applied.
func UpdateHeldBytes(update []byte) int64 {
	s := &pendingScanner{rest: encoding.NewDecoder(update), lenient: true}
	h := int64(0)
	roots := map[string]struct{}{}
	for clients := s.uint(); clients > 0 && s.err == nil; clients-- {
		structs, client, clock := s.uint(), s.client(), s.uint()
		h += heldNewClient
		var right ID
		for ; structs > 0 && s.err == nil; structs-- {
			rest := s.rest.RemainingBytes()
			if len(rest) == 0 {
				break
			}
			info := rest[0]
			length, _, deps, _ := s.item()
			if s.err != nil {
				break
			}
			h += heldStruct(info, rest[:len(rest)-s.rest.Remaining()], s.contentBytes, roots)
			if info&flagHasOrigin != 0 && (clock == 0 || deps[0] != ID{Client: client, Clock: clock - 1}) {
				h += heldCut()
			}
			if info&flagHasRightOrigin != 0 {
				at := deps[0]
				if info&flagHasOrigin != 0 {
					at = deps[1]
				}
				if at != right {
					h += heldCut()
				}
				right = at
			}
			clock += length
		}
	}
	for clients := s.uint(); clients > 0 && s.err == nil; clients-- {
		s.uint()
		h += heldNewClient
		for ranges := s.uint(); ranges > 0 && s.err == nil; ranges-- {
			s.uint()
			s.uint()
			h += 2*heldCut() + 2*int64(unsafe.Sizeof(DeleteRange{}))
		}
	}
	if s.err != nil {
		return max(h, int64(len(update))*heldPerValueByte)
	}
	return h
}

const (
	// heldPerValueByte is the most one byte of an update holds once it is read: a
	// map of one empty key takes three bytes beside its value, and 336 of the heap.
	heldPerValueByte = 112
	// heldNewClient is a client's place in the maps of the store and of a queue,
	// with the first array of its structs.
	heldNewClient = 512
	// heldNewRoot is a root's place in the map of the document, with the first slots
	// of that map.
	heldNewRoot = 320
)

// heldStruct is the most a struct that an update writes as raw adds to a document:
// itself, its place in its client's list, its key's in a map, its root where roots
// does not have it yet, and its place in a queue while it waits. Its content is the
// last content bytes of raw.
func heldStruct(info byte, raw []byte, content int, roots map[string]struct{}) int64 {
	h := heldItemAlone() + 3*heldID() + heldTurn + 2*8
	tag := info & 0x1f
	if tag == 0 || tag == 10 { // a collected struct, a gap
		return h + 8
	}
	if info&flagHasParentSub != 0 {
		h += 128 + heldText(len(raw))
	}
	place := raw[1 : len(raw)-content]
	if info&(flagHasOrigin|flagHasRightOrigin) == 0 && place[0] == 1 {
		name, _ := encoding.NewDecoder(place[1:]).ReadVarBytes()
		if _, known := roots[string(name)]; !known {
			roots[string(name)] = struct{}{}
			h += heldNewRoot + heldText(len(name)) + heldMap(0, 0) + heldObject(int(unsafe.Sizeof(YXmlElement{})))
		}
	}
	raw = raw[len(raw)-content:]
	switch tag {
	case wireDeleted:
		return h + 8
	case wireString:
		return h + heldObject(int(unsafe.Sizeof(ContentString{}))) + heldText(len(raw))
	case wireType:
		return h + 8 + heldObject(int(unsafe.Sizeof(YXmlElement{}))) + 48 + heldText(len(raw))
	case wireEmbed, wireFormat:
		return h + 64 + heldText(len(raw)) + 400*int64(bytes.Count(raw, []byte{'{'})) + 96*int64(bytes.Count(raw, []byte{'['})) + 128*int64(bytes.Count(raw, []byte{','}))
	}
	return h + 64 + int64(len(raw))*heldPerValueByte
}

// heldCut is what a cut of a struct in two adds, but for the text that it copies.
func heldCut() int64 { return heldItemAlone() + 3*heldID() + 32 + 2*8 }
