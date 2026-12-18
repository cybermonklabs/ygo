package websocket

import (
	"runtime/debug"
	"sync"
	"sync/atomic"

	"github.com/reearth/ygo/crdt"
)

// roomFanout sends the room's document frames to its peers in the order the
// room committed them, however far a peer's writer lags and however the
// goroutines that commit interleave.
//
// The frames come from a document log (crdt.UpdateLog), which the document
// appends to under its own lock, so the log's order is the commit order.
// Whoever drains the log queues each commit's updates at once, chosen by the
// commit's origin (drainFanoutLocked), behind every frame queued before;
// frames are built and sent from the head of the queue, each to every target.
// A frame is made from the commit alone, so nothing waits for the apply that
// made it: a commit is sent once any goroutine drains the log after it, its
// own update observer or another apply's.
//
// One goroutine sends a room's frames at a time, so they reach each peer's
// write queue in order. The goroutine that finds no sender running sends the
// batch it took and nothing more; frames queued meanwhile go to a sender
// goroutine that runs until the queue is empty (sendBatch). Sending never
// waits on a socket: a frame goes into a peer's write queue, and a full queue
// is handled as the frame's path handles it (relayTo for a peer's update,
// peer.write otherwise). An OnPeerSend call that does not return at once
// holds up every frame of the room behind it.
//
// The queue is bounded as one peer's write queue is, by its frame count and,
// when Server.PeerWriteQueueBytes is set, by its bytes: past that, a peer's
// read loop waits after its apply until the sender takes the queue
// (awaitFanout), as it waited for its own relay before. Server.Apply,
// Server.Inject, Server.BroadcastUpdate and document observers do not wait,
// so they can grow the queue past its bound.
type roomFanout struct {
	server *Server
	room   string
	mu     sync.Mutex
	// cond wakes the read loops waiting in awaitFanout; its L is &mu.
	cond sync.Cond
	// log is the room's document's commits, in commit order, not yet drained.
	log *crdt.UpdateLog
	// queue is the frames not yet taken by a sender, and queuedBytes their
	// length; spare is the backing array of the last batch sent, kept so a
	// steady stream does not allocate.
	queue       []fanoutFrame
	queuedBytes int64
	spare       []fanoutFrame
	sending     bool
}

// fanoutFrame is one frame for the room's peers.
type fanoutFrame struct {
	// updates is the V1 updates the frame carries as one Update message,
	// merged by the sender when there are several; nil when framed is set.
	updates [][]byte
	framed  []byte // a frame ready to send
	exclude *peer  // the peer the frame is not sent to, nil for none
	relay   bool   // sent as a relay (relayTo), else as a direct send (peer.write)
}

// size is the frame's length before it is framed.
func (fr *fanoutFrame) size() int64 {
	n := int64(len(fr.framed))
	for _, u := range fr.updates {
		n += int64(len(u))
	}
	return n
}

// openFanout starts the room's fan-out before the room is handed out: from
// here on every commit is logged. Its update observer drains the log after
// each commit that changes the document, except one of Server.Apply, whose
// commits Apply drains once its callback returns, so that they go out as one
// frame unless another drain takes some of them first (drainFanoutLocked).
func (r *room) openFanout(s *Server, name string) {
	r.fanout.server, r.fanout.room = s, name
	r.fanout.cond.L = &r.fanout.mu
	r.fanout.log = r.doc.OpenUpdateLog()
	r.doc.OnUpdate(func(_ []byte, origin any) {
		if _, apply := origin.(*applyOriginSentinel); apply {
			return
		}
		r.kickFanout()
	})
}

// kickFanout sends what the room committed since the log was last drained.
// An apply calls it when it returns, so its commit goes out even when no
// update observer ran for it: the commit only parked, or an observer or the
// apply panicked.
func (r *room) kickFanout() {
	r.fanoutWith(nil)
}

// post sends frame to every peer as a direct send, after the frames of every
// commit logged so far.
func (r *room) post(frame []byte) {
	r.fanoutWith(frame)
}

// awaitFanout waits, for a peer's read loop after its apply, while a sender
// is running and the queue is past its bound (roomFanout).
func (r *room) awaitFanout() {
	f := &r.fanout
	if f.cond.L == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for f.sending && f.overBoundLocked() {
		f.cond.Wait()
	}
}

func (f *roomFanout) overBoundLocked() bool {
	if len(f.queue) > f.server.peerWriteQueueSize() {
		return true
	}
	return f.server.PeerWriteQueueBytes > 0 && f.queuedBytes > f.server.PeerWriteQueueBytes
}

// fanoutWith drains the log, queues posted when it is not nil, and sends the
// queue unless a sender is running, which then sends it.
func (r *room) fanoutWith(posted []byte) {
	batch := r.takeFanout(posted)
	if batch == nil {
		return
	}
	if next := r.sendBatch(batch); next != nil {
		go r.sendBatches(next)
	}
}

// takeFanout drains the log and queues posted, and returns the queue for the
// caller to send, setting sending, unless a sender is running or the queue is
// empty.
func (r *room) takeFanout(posted []byte) []fanoutFrame {
	f := &r.fanout
	f.mu.Lock()
	defer f.mu.Unlock()
	r.drainFanoutLocked()
	if posted != nil {
		f.queueLocked(fanoutFrame{framed: posted})
	}
	if f.sending || len(f.queue) == 0 {
		return nil
	}
	f.sending = true
	return f.takeBatchLocked()
}

func (f *roomFanout) queueLocked(fr fanoutFrame) {
	f.queuedBytes += fr.size()
	f.queue = append(f.queue, fr)
}

func (f *roomFanout) takeBatchLocked() []fanoutFrame {
	batch := f.queue
	f.queue, f.spare = f.spare[:0], nil
	f.queuedBytes = 0
	f.cond.Broadcast()
	return batch
}

// sendBatches sends batches until the queue is empty.
func (r *room) sendBatches(batch []fanoutFrame) {
	for batch != nil {
		batch = r.sendBatch(batch)
	}
}

// sendBatch sends batch, which its caller took with sending set, and returns
// the frames queued meanwhile, keeping sending set, or nil once there are
// none, clearing it.
func (r *room) sendBatch(batch []fanoutFrame) (next []fanoutFrame) {
	f := &r.fanout
	defer func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		clear(batch)
		f.spare = batch[:0]
		if len(f.queue) == 0 {
			f.sending = false
			f.cond.Broadcast()
			next = nil
			return
		}
		next = f.takeBatchLocked()
	}()
	r.mu.Lock()
	targets := make([]*peer, 0, len(r.peers))
	for p := range r.peers {
		targets = append(targets, p)
	}
	r.mu.Unlock()
	for i := range batch {
		r.sendFrame(targets, &batch[i])
	}
	return nil
}

// sendFrame builds fr and queues it for targets. A panic while it does is
// logged, and loses only this frame, or what of it targets had not been
// given.
func (r *room) sendFrame(targets []*peer, fr *fanoutFrame) {
	defer func() {
		if v := recover(); v != nil {
			r.fanout.server.log().Error("room fan-out frame panicked; dropped",
				"room", r.fanout.room,
				"panic", v,
				"stack", string(debug.Stack()))
		}
	}()
	switch {
	case fr.framed != nil:
		deliver(targets, fr.framed, fr)
	case len(fr.updates) == 1:
		deliver(targets, syncUpdateFrame(fr.updates[0]), fr)
	default:
		merged, err := crdt.MergeUpdatesV1(fr.updates...)
		if err != nil {
			for _, u := range fr.updates {
				deliver(targets, syncUpdateFrame(u), fr)
			}
			return
		}
		deliver(targets, syncUpdateFrame(merged), fr)
	}
}

func deliver(targets []*peer, data []byte, fr *fanoutFrame) {
	if fr.relay {
		relayTo(targets, data, fr.exclude)
		return
	}
	for _, p := range targets {
		if p != fr.exclude {
			p.write(data)
		}
	}
}

// drainFanoutLocked queues the updates of each commit logged since the last
// drain, in commit order, by its origin:
//
//   - a peer's update goes to every other peer as a relay, and to the sender
//     as well under Server.RelayIntegratedOnly when the apply's drain landed
//     something (crdt.LoggedUpdate.Drained): the sender lacks what waited in
//     the pending queue, which was relayed to nobody;
//   - an update Server.Inject applied goes to every peer;
//   - Server.Apply's commits go to every peer, one frame for each run of
//     commits of one Apply call that one drain takes;
//   - a guarded landing's commit goes to every peer: the sender of its
//     predecessor and the original sender both need it, and the commit also
//     carries the ordinary parked work the landing unblocked;
//   - every other commit, an embedder's own, goes nowhere.
//
// A peer's or an injected update carries what the commit integrated under
// RelayIntegratedOnly, and otherwise everything the commit kept, what parked
// and what was guarded included (relayParts). An injected update or a run of
// Apply's commits whose updates are together longer than MaxUpdateBytes is
// not sent, and its call's origin records that, so the call returns
// ErrUpdateTooLarge. The log's base is not wanted. f.mu must be held.
func (r *room) drainFanoutLocked() {
	f := &r.fanout
	if f.log == nil {
		return
	}
	_, logged := f.log.Drain()
	for i := 0; i < len(logged); i++ {
		u := logged[i]
		switch origin := u.Origin.(type) {
		case *peer:
			exclude := origin
			if f.server.RelayIntegratedOnly && u.Drained {
				exclude = nil
			}
			if parts := f.relayParts(u); parts != nil {
				f.queueLocked(fanoutFrame{updates: parts, exclude: exclude, relay: true})
			}
		case *relayOriginSentinel:
			if parts := f.relayParts(u); parts != nil {
				f.queueCappedLocked(parts, &origin.tooLarge)
			}
		case *applyOriginSentinel:
			j := i + 1
			for j < len(logged) && logged[j].Origin == u.Origin {
				j++
			}
			var parts [][]byte
			for _, a := range logged[i:j] {
				if !changesNothing(a.Update) {
					parts = append(parts, a.Update)
				}
			}
			if parts != nil {
				f.queueCappedLocked(parts, &origin.tooLarge)
			}
			i = j - 1
		case *crdt.GuardedLanding:
			if origin != nil && !changesNothing(u.Update) {
				f.queueLocked(fanoutFrame{updates: [][]byte{u.Update}})
			}
		}
	}
}

// relayParts is what the relay of u carries: what it integrated under
// Server.RelayIntegratedOnly, and otherwise what it integrated, parked and
// guarded, which the sender merges into one update; nil when that is nothing.
func (f *roomFanout) relayParts(u crdt.LoggedUpdate) [][]byte {
	if f.server.RelayIntegratedOnly {
		if changesNothing(u.Update) {
			return nil
		}
		return [][]byte{u.Update}
	}
	var parts [][]byte
	if !changesNothing(u.Update) {
		parts = append(parts, u.Update)
	}
	if u.Parked != nil {
		parts = append(parts, u.Parked)
	}
	if u.Guarded != nil {
		parts = append(parts, u.Guarded)
	}
	return parts
}

// queueCappedLocked queues parts as one frame for every peer as a direct
// send, unless they are together longer than MaxUpdateBytes: then it queues
// nothing and sets tooLarge.
func (f *roomFanout) queueCappedLocked(parts [][]byte, tooLarge *atomic.Bool) {
	fr := fanoutFrame{updates: parts}
	if fr.size() > int64(f.server.effectiveMaxUpdateBytes()) {
		tooLarge.Store(true)
		return
	}
	f.queueLocked(fr)
}
