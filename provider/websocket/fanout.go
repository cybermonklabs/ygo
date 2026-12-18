package websocket

import (
	"sync"

	"github.com/reearth/ygo/crdt"
)

// roomFanout sends the room's document frames to its peers in the order the
// room committed them, however far a peer's writer lags and however the
// goroutines that commit interleave.
//
// The frames come from a document log (crdt.UpdateLog), which the document
// appends to under its own lock, so the log's order is the commit order.
// Whoever drains the log turns each commit into its frame at once, chosen by
// the commit's origin (drainFanoutLocked), and queues it behind every frame
// queued before; frames are sent from the head of the queue, each to every
// target. A frame is made from the commit alone, so nothing waits for the
// apply that made it: a commit is sent once any goroutine drains the log
// after it, its own update observer or another apply's.
//
// One goroutine sends a room's frames at a time, so they reach each peer's
// write queue in order. The goroutine that finds no sender running sends the
// batch it took and nothing more; frames queued meanwhile go to a sender
// goroutine that runs until the queue is empty (sendBatch). Sending never
// waits on a socket: a frame goes into a peer's write queue, and a full queue
// is handled as the frame's path handles it (relayTo for a peer's update,
// peer.write otherwise).
type roomFanout struct {
	server *Server
	mu     sync.Mutex
	// log is the room's document's commits, in commit order, not yet drained.
	log *crdt.UpdateLog
	// queue is the frames not yet taken by a sender; spare is the backing
	// array of the last batch sent, kept so a steady stream does not
	// allocate.
	queue   []fanoutFrame
	spare   []fanoutFrame
	sending bool
}

// fanoutFrame is one frame for the room's peers.
type fanoutFrame struct {
	data    []byte
	exclude *peer // the peer the frame is not sent to, nil for none
	relay   bool  // sent as a relay (relayTo), else as a direct send (peer.write)
}

// openFanout starts the room's fan-out before the room is handed out: from
// here on every commit is logged. Its update observer drains the log after
// each commit that changes the document, except one of Server.Apply, whose
// commits Apply drains once its callback returns so that they go out as one
// frame when nothing commits between them (drainFanoutLocked).
func (r *room) openFanout(s *Server) {
	r.fanout.server = s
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
		f.queue = append(f.queue, fanoutFrame{data: posted})
	}
	if f.sending || len(f.queue) == 0 {
		return nil
	}
	f.sending = true
	return r.takeBatchLocked()
}

func (r *room) takeBatchLocked() []fanoutFrame {
	f := &r.fanout
	batch := f.queue
	f.queue, f.spare = f.spare[:0], nil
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
// none, clearing it. A panic while sending clears it too, so the next drain
// sends what is queued.
func (r *room) sendBatch(batch []fanoutFrame) (next []fanoutFrame) {
	f := &r.fanout
	sent := false
	defer func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		clear(batch)
		f.spare = batch[:0]
		if !sent || len(f.queue) == 0 {
			f.sending = false
			next = nil
			return
		}
		next = r.takeBatchLocked()
	}()
	r.mu.Lock()
	targets := make([]*peer, 0, len(r.peers))
	for p := range r.peers {
		targets = append(targets, p)
	}
	r.mu.Unlock()
	for _, frame := range batch {
		if frame.relay {
			relayTo(targets, frame.data, frame.exclude)
			continue
		}
		for _, p := range targets {
			if p != frame.exclude {
				p.write(frame.data)
			}
		}
	}
	sent = true
	return nil
}

// drainFanoutLocked queues the frame of each commit logged since the last
// drain, in commit order, by its origin:
//
//   - a peer's update goes to every other peer as a relay, and to the sender
//     as well under Server.RelayIntegratedOnly when the apply's drain landed
//     something (crdt.LoggedUpdate.Drained): the sender lacks what waited in
//     the pending queue, which was relayed to nobody;
//   - an update Server.Inject applied goes to every peer;
//   - Server.Apply's commits go to every peer, one frame for each run of
//     commits of one Apply call with nothing committed between them, unless
//     that frame is longer than MaxUpdateBytes (Apply's ErrUpdateTooLarge);
//   - a guarded landing's commit goes to every peer: the sender of its
//     predecessor and the original sender both need it, and the commit also
//     carries the ordinary parked work the landing unblocked;
//   - every other commit, an embedder's own, goes nowhere.
//
// A peer's or an injected update carries what the commit integrated under
// RelayIntegratedOnly, and otherwise everything the commit kept, what parked
// and what was guarded included (relayData). The log's base is not wanted.
// f.mu must be held.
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
			f.queueRelay(u, exclude)
		case *relayOriginSentinel:
			for _, data := range f.relayData(u) {
				f.queueDirect(data)
			}
		case *applyOriginSentinel:
			j := i + 1
			for j < len(logged) && logged[j].Origin == u.Origin {
				j++
			}
			f.queueApply(logged[i:j])
			i = j - 1
		case *crdt.GuardedLanding:
			if origin != nil && !changesNothing(u.Update) {
				f.queue = append(f.queue, fanoutFrame{data: syncUpdateFrame(u.Update)})
			}
		}
	}
}

// queueRelay queues the relay of u, a peer's update, to every peer but
// exclude, if it carries anything (relayData).
func (f *roomFanout) queueRelay(u crdt.LoggedUpdate, exclude *peer) {
	for _, data := range f.relayData(u) {
		f.queue = append(f.queue, fanoutFrame{data: syncUpdateFrame(data), exclude: exclude, relay: true})
	}
}

// relayData is what the relay of u carries: what it integrated under
// Server.RelayIntegratedOnly, and otherwise what it integrated, parked and
// guarded, as one update. Should those not merge, each goes as it is.
func (f *roomFanout) relayData(u crdt.LoggedUpdate) [][]byte {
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
	if len(parts) > 1 {
		if merged, err := crdt.MergeUpdatesV1(parts...); err == nil {
			return [][]byte{merged}
		}
	}
	return parts
}

// queueApply queues one frame for run, the commits of one Server.Apply call
// with nothing committed between them.
func (f *roomFanout) queueApply(run []crdt.LoggedUpdate) {
	var updates [][]byte
	for _, u := range run {
		if !changesNothing(u.Update) {
			updates = append(updates, u.Update)
		}
	}
	var data []byte
	switch len(updates) {
	case 0:
		return
	case 1:
		data = updates[0]
	default:
		merged, err := crdt.MergeUpdatesV1(updates...)
		if err != nil {
			for _, u := range updates {
				f.queueDirect(u)
			}
			return
		}
		data = merged
	}
	f.queueDirect(data)
}

// queueDirect queues update for every peer as a direct send, unless it is
// longer than MaxUpdateBytes.
func (f *roomFanout) queueDirect(update []byte) {
	if len(update) > f.server.effectiveMaxUpdateBytes() {
		return
	}
	f.queue = append(f.queue, fanoutFrame{data: syncUpdateFrame(update)})
}
