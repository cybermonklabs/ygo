package websocket

import (
	"context"

	"github.com/reearth/ygo/crdt"
	ygsync "github.com/reearth/ygo/sync"
)

// PeerSendKind is what a message Server.OnPeerSend is asked about carries.
type PeerSendKind int

const (
	// PeerSendOther is a message of no kind below: a Stateless message other
	// than a refusal's or one sent with an Auth answer, a close request.
	PeerSendOther PeerSendKind = iota
	// PeerSendSyncStep1 is a SyncStep1: the room's state vector, which asks
	// for state and carries no document content.
	PeerSendSyncStep1
	// PeerSendSyncStep2 is a SyncStep2: document content. The answer to a
	// peer's SyncStep1, cut into Updates and a closing SyncStep2 and headed
	// by Server.StateAnswerStateless when it is set, is one message of this
	// kind.
	PeerSendSyncStep2
	// PeerSendUpdate is an Update: document content.
	PeerSendUpdate
	// PeerSendSyncStatus is a Hocuspocus SyncStatus, the answer to a
	// peer's SyncStep2 or Update.
	PeerSendSyncStatus
	// PeerSendAwareness is an awareness update.
	PeerSendAwareness
	// PeerSendPong is the answer to a peer's Ping.
	PeerSendPong
	// PeerSendAuth is an answer to a peer's Auth message: with
	// ConnectionConfig.AuthenticatedStateless set, the Authenticated message
	// and the Stateless message after it are one message of this kind.
	PeerSendAuth
	// PeerSendRefusal is PeerClose.Stateless: a refusal's Stateless message
	// to the peer the server is about to close. It answers no frame. When
	// let go and there is room for it and the close, it goes ahead of held
	// messages; the close drops messages still held when it is decided.
	// The message is dropped if the hook holds it, the peer has reached its
	// byte budget, or the queue lacks room for both it and the close.
	// Its bytes are a plain Stateless message's: only the refusal path
	// offers this kind.
	PeerSendRefusal
)

// PeerSendInfo is passed to Server.OnPeerSend for each message about to be
// queued for one peer. Fields may be added in future versions; callers must
// not rely on the struct being fixed-size.
type PeerSendInfo struct {
	// Room is the room name the peer is connected to.
	Room string
	// Doc is the room's document.
	Doc *crdt.Doc
	// Origin is the peer, as PeerUpdateInfo.Origin names it: the origin the
	// peer's own updates apply with.
	Origin any
	// Context is the context of the request ServeHTTP served the peer's
	// connection on, as PeerUpdateInfo.Context.
	Context context.Context
	// Kind is what the message carries.
	Kind PeerSendKind
	// Bytes is the length of the message as queued, before any framing the
	// connection adds; for a message cut into several frames, their total.
	Bytes int
	// Held is how many messages the peer holds now, not counting this one.
	Held int
}

// PeerSendHook is the signature of Server.OnPeerSend. It is called for each
// message the server is about to queue for one peer: the relay of another
// peer's update or awareness, the answer to the peer's SyncStep1 (one message
// however many frames it is cut into), an Auth answer (one message with
// ConnectionConfig.AuthenticatedStateless's Stateless message when that is
// set), Server.BroadcastUpdate, the fan-out of Server.Apply and of an injected
// update, a SyncStatus, a Pong and every other message, but not the frames
// the server sends a peer on connect, which a peer cannot ask for again.
// Messages to the peer go out in the order they were queued, and the answers
// to a peer's frames in the order of its frames, which is how a client pairs
// each SyncStatus with the frame it answers.
//
// A non-nil wait holds the message: it goes at the end of the peer's own
// ordered list of held messages, before the peer's write queue, and moves
// into that queue, whole and in order, once its wait and the wait of every
// message held before it are closed. A nil wait queues the message now when
// the peer holds nothing, and when it is awareness, a Pong, an Auth answer or
// a refusal's Stateless message, which may go ahead of held messages. For a
// refusal, the server drops messages still held when it decides the close;
// the refusal's own SyncStatus keeps its place and is dropped with them. If
// the queue cannot hold the refusal's message and the close, the close takes
// precedence. Any other message for a peer that holds messages keeps its place
// behind them, as if held on a wait already closed, so a SyncStatus never
// overtakes a held SyncStatus or document message. Held tells the hook how
// many messages the peer holds. The server's one writer for the peer still
// writes every frame.
//
// Held messages count against Server.PeerWriteQueueBytes from the moment they
// are held, so a peer whose queued and held bytes reach that budget is closed
// on the next message offered, as without a hook. A held message moves into
// the write queue only once the queue has room for all its frames, and one
// with more frames than the queue holds closes the peer as a full queue
// does. A peer that closes, or is closed (its request context cancelled, a
// close it was sent, a full queue, its disconnect), drops its held messages,
// and every message the hook holds from then on, unsent.
//
// The hook runs with the peer's write lock held, on whichever goroutine
// queues the message: a peer's read loop, the persistence worker, the caller
// of Server.Apply, Server.BroadcastUpdate or Server.Inject. It must return
// at once and must not call into the server: a send to the same peer
// deadlocks. Locks it takes must never be held across a call into the
// server. A hook that panics is recovered and logged, and the peer is closed
// with 4205 "Reset Connection", as for a refused peer update: the message and
// every held one are dropped, so a faulty hook never lets a message past it.
type PeerSendHook func(info PeerSendInfo) (wait <-chan struct{})

// heldMessage is one message Server.OnPeerSend held for a peer: its frames,
// queued together once wait is closed, and the bytes it is charged.
type heldMessage struct {
	frames [][]byte
	wait   <-chan struct{}
	bytes  int64
}

// peerSendKind is what a frame the server queues carries, read from its outer
// tag and, for a sync message, its sub-type: each is one byte, the server's
// tags and sub-types being all below 0x80.
func peerSendKind(frame []byte) PeerSendKind {
	if len(frame) == 0 {
		return PeerSendOther
	}
	switch uint64(frame[0]) {
	case msgSync, msgSyncReply:
		if len(frame) < 2 {
			return PeerSendOther
		}
		switch int(frame[1]) {
		case ygsync.MsgSyncStep1:
			return PeerSendSyncStep1
		case ygsync.MsgSyncStep2:
			return PeerSendSyncStep2
		case ygsync.MsgUpdate:
			return PeerSendUpdate
		}
	case msgAwareness:
		return PeerSendAwareness
	case msgSyncStatus:
		return PeerSendSyncStatus
	case msgPong:
		return PeerSendPong
	case msgAuth:
		return PeerSendAuth
	}
	return PeerSendOther
}

// peerSendKindOfFrame asks offerLocked to read a message's kind from its
// frames (peerSendKind), as for every message but a refusal's Stateless
// message. No message is of this kind.
const peerSendKindOfFrame PeerSendKind = -1

// passesHeld is whether a message of kind k that the hook lets go goes ahead
// of the messages its peer holds: awareness, a Pong and an Auth answer carry
// no answer to a frame and no document content, and a refusal's Stateless
// message answers no frame and is followed by the close that drops every
// held message unsent.
func passesHeld(k PeerSendKind) bool {
	return k == PeerSendAwareness || k == PeerSendPong || k == PeerSendAuth || k == PeerSendRefusal
}

// alreadyClosed is the wait of a message that keeps its place behind held
// ones: it moves into the write queue as soon as they all have.
var alreadyClosed = func() <-chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// offerLocked asks Server.OnPeerSend, with p's write lock held, about one
// message of kind about to be queued for p: frame, or series when it is cut
// into several frames. For peerSendKindOfFrame the kind is read from frame,
// or from series' last frame. It reports whether to queue the message now:
// false when the hook held it, or it keeps its place behind held messages,
// at the end of p.held and charged to p's byte budget, or when it was
// dropped (p is closing, or the hook panicked and p is closing now). Messages
// held before whose wait has closed are queued first, so Held counts only the
// ones still waiting and nothing offered later overtakes them.
func (p *peer) offerLocked(frame []byte, series [][]byte, kind PeerSendKind) (now bool) {
	p.releaseReadyLocked()
	return p.offerWithoutReleaseLocked(frame, series, kind)
}

// offerWithoutReleaseLocked offers a message without moving released held
// messages. A refusal uses it while it is closing the peer, after offering
// its Stateless message and before dropping the held messages.
func (p *peer) offerWithoutReleaseLocked(frame []byte, series [][]byte, kind PeerSendKind) (now bool) {
	if p.closed || p.queueClosed {
		return false
	}
	if kind == peerSendKindOfFrame {
		last := frame
		if series != nil {
			last = series[len(series)-1]
		}
		kind = peerSendKind(last)
	}
	info := PeerSendInfo{Room: p.roomName, Doc: p.room.doc, Origin: p, Context: p.ctx, Kind: kind, Bytes: len(frame), Held: len(p.held)}
	for _, f := range series {
		info.Bytes += len(f)
	}
	hook := p.server.OnPeerSend
	var wait <-chan struct{}
	returned := false
	p.server.safeHook("OnPeerSend", func() {
		wait = hook(info)
		returned = true
	})
	switch {
	case !returned:
		p.closeForSendHookPanicLocked()
		return false
	case wait == nil && (len(p.held) == 0 || passesHeld(info.Kind)):
		return true
	case wait == nil:
		wait = alreadyClosed
	}
	if p.heldClosed {
		return false
	}
	if series == nil {
		series = [][]byte{frame}
	}
	p.held = append(p.held, heldMessage{frames: series, wait: wait, bytes: int64(info.Bytes)})
	if p.writeBudget > 0 {
		p.queuedBytes += int64(info.Bytes)
	}
	if len(p.held) == 1 {
		select {
		case p.heldKick <- struct{}{}:
		default:
		}
	}
	return false
}

// releaseReadyLocked queues, with p's write lock held, the messages at the
// head of p.held whose wait has closed, in order and each whole, while
// writeCh has room for all of a message's frames; runWriter looks again once
// it has taken a frame off writeCh. A message with more frames than writeCh
// holds can never be queued whole, and closes p as a full queue does. Their
// bytes were charged when they were held.
func (p *peer) releaseReadyLocked() {
	for len(p.held) > 0 {
		m := p.held[0]
		select {
		case <-m.wait:
		default:
			return
		}
		if len(m.frames) > cap(p.writeCh) {
			p.server.log().Warn("held message has more frames than the peer write queue holds; closing peer",
				"room", p.roomName,
				"frames", len(m.frames),
				"queueSize", cap(p.writeCh))
			p.closeQueueLocked()
			return
		}
		if cap(p.writeCh)-len(p.writeCh) < len(m.frames) {
			return
		}
		p.held[0] = heldMessage{}
		p.held = p.held[1:]
		for _, f := range m.frames {
			// writeCh has room: with the write lock held only runWriter,
			// which takes frames off it, touches it.
			p.writeCh <- f
			if p.writeBudget > 0 {
				p.enqueued++
			}
		}
	}
	p.held = nil
}

// closeHeldLocked drops p's held messages, uncharging their bytes, and makes
// offerLocked drop every message the hook holds from now on: p is closing,
// and a held message must not reach it once its close is decided. It runs
// with p's write lock held on every path that closes p.
func (p *peer) closeHeldLocked() {
	if p.writeBudget > 0 {
		for _, m := range p.held {
			p.queuedBytes -= m.bytes
		}
	}
	p.held = nil
	p.heldClosed = true
}

// closeForSendHookPanicLocked closes p, with its write lock held, after
// Server.OnPeerSend panicked on a message for it: that message and every held
// one are dropped, nothing queued later is sent, and the close frame, 4205
// "Reset Connection" as for a refused peer update, follows the frames writeCh
// already holds. A close already decided goes out as it is.
func (p *peer) closeForSendHookPanicLocked() {
	p.inputClosed.Store(true)
	p.closeHeldLocked()
	p.queueClosed = true
	if p.closeCode != 0 {
		return
	}
	p.closeCode, p.closeReason = wsCodeResetConnection, wsReasonResetConnection
	select {
	case p.writeCh <- nil:
	default:
		p.closeConn()
	}
}

// nextFrame takes the next frame off writeCh for runWriter. With
// Server.OnPeerSend set it first queues the held messages whose wait has
// closed, and waits for a frame on writeCh, for the wait of the message at
// the head of p.held, or for p.held to gain a first message.
func (p *peer) nextFrame() ([]byte, bool) {
	if p.heldKick == nil {
		data, ok := <-p.writeCh
		return data, ok
	}
	for {
		p.wmu.Lock()
		p.releaseReadyLocked()
		var wait <-chan struct{}
		if len(p.held) > 0 {
			select {
			case <-p.held[0].wait:
				// Ready, waiting for room: writeCh holds frames, so the
				// receive below returns.
			default:
				wait = p.held[0].wait
			}
		}
		p.wmu.Unlock()
		select {
		case data, ok := <-p.writeCh:
			return data, ok
		case <-wait:
		case <-p.heldKick:
		}
	}
}
