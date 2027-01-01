package crdt

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/reearth/ygo/encoding"
)

// Speculate applies prior V1 updates in order, then calls fn as a local
// transaction authored by client. It returns only fn's incremental V1 update,
// or nil if fn changed nothing. The document's client ID does not change.
// If a bounded apply accepts a prior update but rolls back its drain of
// parked data, fn sees the accepted update without the drain's changes.
//
// Speculate holds the write lock for the entire operation. Use txn to edit the
// document, as in Transact. Speculate always restores the original state,
// including on an error from an apply or fn. A panic in fn continues after
// restoration. No step fires observers, writes an update log or commit note,
// or runs garbage collection. Apply bounds judge each prior without garbage
// collection between priors. They can refuse a prior that ApplyUpdate would
// accept after collecting. Speculate returns the bound's error and restores
// the original state.
//
// Each ApplyOption among opts applies to every prior, as ApplyUpdateV1With
// applies it: WithoutFormatCleanup runs no format cleanup after a prior, and
// WithoutPendingRetry keeps what the document held parked before a prior
// parked through it. WithEncodeStructCount reports how many structs the
// document's full encode would write once fn's transaction has finished.
func (d *Doc) Speculate(client ClientID, prior [][]byte, fn func(*Transaction) error, opts ...SpeculateOption) ([]byte, error) {
	if client > maxClient {
		panic(fmt.Sprintf("crdt: Speculate(%d): a client ID must be at most 2^55-1", client))
	}
	var o speculateOptions
	for _, opt := range opts {
		opt.speculate(&o)
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	clientBefore, parkedBefore := d.clientID, d.store.parked
	var last *Transaction
	defer func() {
		d.clientID, d.store.parked = clientBefore, parkedBefore
		d.applying = nil
		for last != nil {
			j := last.applyJournal()
			j.rollBack(last)
			j.speculation.restore(last.doc)
			last.done = true
			last.boundedApply = nil
			last = j.speculation.prev
		}
	}()
	var subdocs map[*Doc]struct{}
	begin := func(local bool) *Transaction {
		d.store.parked = nil
		txn := &Transaction{
			doc:         d,
			Local:       local,
			deleteSet:   newOrderedDeleteSet(),
			beforeState: d.store.StateVector(),
			changed:     make(map[*abstractType]changedType, 4),
			ctx:         context.Background(),
		}
		j := newApplyJournal(txn, txn.beforeState)
		j.speculation = &speculativeJournal{prev: last, subdocs: &subdocs}
		txn.beginBoundedApply().journal = j
		last = txn
		return txn
	}

	for _, update := range prior {
		txn := begin(false)
		txn.apply = o.apply
		err := applyV1Txn(txn, update)
		if p := checkPanicOf(txn); p != nil {
			panic(p)
		}
		if err != nil && err != txn.boundedApply.drainRefused {
			return nil, err
		}
		finishTransactionLocked(txn)
		if d.prepareRemoteCleanup(txn) {
			cleanup := begin(true)
			cleanupYTextAfterTransaction(txn, cleanup)
			finishTransactionLocked(cleanup)
		}
	}

	// Write paths use the locked client ID. ClientID uses its unchanged
	// atomic copy, so other goroutines never see the speculative author.
	d.clientID = client
	txn := begin(true)
	if err := fn(txn); err != nil {
		return nil, err
	}
	finishTransactionLocked(txn)
	if o.reportStructs != nil {
		o.reportStructs(encodeStructCountLocked(d))
	}
	if !txn.changesDoc() {
		return nil, nil
	}
	ds := cloneDeleteSet(txn.deleteSet)
	if d.gc && d.undoManagerCount == 0 && len(ds.clients) > 0 {
		return encodeV1LockedWithDeletes(d, txn.beforeState, ds, &speculativeDeletes{ds: ds}), nil
	}
	return encodeV1Locked(d, txn.beforeState, ds), nil
}

// The apply journal already restores integrated items, deletions, map keys,
// formatting and the pending queue. Speculation also needs the exact boundaries
// of old structs, any upgraded root placeholders and the preliminary state of
// types the local transaction attached.
type speculativeJournal struct {
	prev     *Transaction
	splits   []splitUndo
	roots    map[string]*rawType
	attached map[*abstractType]func()
	subdocs  *map[*Doc]struct{} // shared by all journals in one Speculate call
}

func (txn *Transaction) isSpeculative() bool {
	j := txn.applyJournal()
	return j != nil && j.speculation != nil
}

// Keep the first value of each key or format flag across the update and a
// drain that was not rolled back separately.
func (j *applyJournal) keepDrainChanges(point *applyPoint) {
	j.start.mapPrev = keepFirst(j.start.mapPrev, point.mapPrev)
	j.start.fmtPrev = keepFirst(j.start.fmtPrev, point.fmtPrev)
	j.drain = nil
}

func keepFirst[K comparable, V any](before, after map[K]V) map[K]V {
	if before == nil {
		return after
	}
	for key, value := range after {
		if _, seen := before[key]; !seen {
			before[key] = value
		}
	}
	return before
}

type splitUndo struct {
	left, right *Item
	content     Content
}

// Splice mutates the content header. Save that header, not a copy of all its
// values. For Any and JSON at most one half stays in the array the header
// names, and a merge writes back into a slot the value it already held.
func copySplitContent(c Content) Content {
	switch c := c.(type) {
	case *ContentString:
		cp := *c
		return &cp
	case *ContentAny:
		cp := *c
		return &cp
	case *ContentJSON:
		cp := *c
		return &cp
	case *ContentDeleted:
		cp := *c
		return &cp
	default:
		return nil
	}
}

func (s *speculativeJournal) restoreSplits(store *StructStore, touched map[*abstractType]struct{}) {
	held := make(map[ClientID][]int) // where the halves stand that leave
	for i := len(s.splits) - 1; i >= 0; i-- {
		split := s.splits[i]
		right := split.right
		// The normal merge pass may have absorbed this half already.
		if at, found := indexOfItem(store.clients[right.ID.Client], right); found {
			held[right.ID.Client] = append(held[right.ID.Client], at)
			if right.Left != nil {
				right.Left.Right = right.Right
			}
			if right.Right != nil {
				right.Right.Left = right.Left
			}
		}
		split.left.Content = split.content
		if parent := split.left.Parent; parent != nil {
			touched[parent] = struct{}{}
		}
	}
	for client, places := range held {
		slices.Sort(places)
		items, kept := store.clients[client], places[0]
		for i, at := range places {
			end := len(items)
			if i+1 < len(places) {
				end = places[i+1]
			}
			kept += copy(items[kept:], items[at+1:end])
		}
		clear(items[kept:])
		store.clients[client] = shrunkStructs(items[:kept])
	}
}

func (txn *Transaction) keepSpeculativeRoot(name string) {
	j := txn.applyJournal()
	if j == nil || j.speculation == nil {
		return
	}
	if raw, ok := txn.doc.share[name].(*rawType); ok {
		if j.speculation.roots == nil {
			j.speculation.roots = make(map[string]*rawType)
		}
		j.speculation.roots[name] = raw
	}
}

func (txn *Transaction) keepSpeculativeType(t *abstractType) {
	if j := txn.applyJournal(); j != nil && j.speculation != nil {
		j.speculation.keepType(t)
	}
}

// A type owns these prelim buffers until attach consumes them. Save their
// headers so a caller can use a type again after its attach is rolled back.
func (s *speculativeJournal) keepType(t *abstractType) {
	if _, seen := s.attached[t]; seen {
		return
	}
	var restore func()
	switch owner := t.owner.(type) {
	case *YArray:
		before := *owner
		restore = func() { *owner = before }
	case *YMap:
		before := *owner
		restore = func() { *owner = before }
	case *YText:
		before := *owner
		restore = func() { *owner = before }
	case *YXmlText:
		before := *owner
		restore = func() { *owner = before }
	case *YXmlFragment:
		before := *owner
		restore = func() { *owner = before }
	case *YXmlElement:
		before := *owner
		restore = func() { *owner = before }
	default:
		before := *t
		restore = func() { *t = before }
	}
	if s.attached == nil {
		s.attached = make(map[*abstractType]func())
	}
	s.attached[t] = restore
}

// The link is visible through the subdocument's own lock, so do not install it
// even temporarily. Enforce the same single-attach rule without publishing it.
func (s *speculativeJournal) checkSubdocAttach(d *Doc) {
	d.linkMu.Lock()
	linked := d.item != nil || d.detached
	d.linkMu.Unlock()
	if _, used := (*s.subdocs)[d]; linked || used {
		panic(ErrSubdocAlreadyIntegrated)
	}
	if *s.subdocs == nil {
		*s.subdocs = make(map[*Doc]struct{})
	}
	(*s.subdocs)[d] = struct{}{}
}

func (s *speculativeJournal) restore(d *Doc) {
	for name, raw := range s.roots {
		if upgraded := d.share[name]; upgraded != raw {
			d.reparentRoot(upgraded.baseType(), raw.baseType())
			d.share[name] = raw
		}
		raw.clearMarkers()
		raw.invalidateFirstLiveCache()
		raw.attrCache = attrsAfterCache{}
	}
	for _, restore := range s.attached {
		restore()
	}
}

// The usual commit encodes deletions after GC. Emit that same representation
// without collecting anything: a deleted item is a tombstone, and a child of
// a collected container is an unparented GC struct.
type speculativeDeletes struct {
	ds        DeleteSet
	collected map[*abstractType]bool
}

func (p *speculativeDeletes) encode(enc *encoding.Encoder, item *Item, offset uint64) bool {
	if !item.Deleted {
		return false
	}
	length := item.Content.Len()
	if p.parentCollected(item.Parent) {
		enc.WriteUint8(0)
		enc.WriteVarUint(length - offset)
		return true
	}
	if p.contains(item.ID) {
		projected := *item
		projected.Content = &ContentDeleted{length: length}
		encodeItem(enc, &projected, offset)
		return true
	}
	return false
}

func (p *speculativeDeletes) contains(id ID) bool {
	ranges := p.ds.clients[id.Client]
	i := sort.Search(len(ranges), func(i int) bool { return ranges[i].Clock+ranges[i].Len > id.Clock })
	return i < len(ranges) && ranges[i].Clock <= id.Clock
}

func (p *speculativeDeletes) parentCollected(parent *abstractType) bool {
	var path []*abstractType
	collected := false
	for t := parent; t != nil && t.item != nil; t = t.item.Parent {
		if value, seen := p.collected[t]; seen {
			collected = value
			break
		}
		holder := t.item
		ct, ok := holder.Content.(*ContentType)
		if !ok || ct.Type != t {
			break
		}
		path = append(path, t)
		if holder.Deleted && p.contains(holder.ID) {
			collected = true
			break
		}
	}
	if len(path) > 0 && p.collected == nil {
		p.collected = make(map[*abstractType]bool)
	}
	for _, t := range path {
		p.collected[t] = collected
	}
	return collected
}
