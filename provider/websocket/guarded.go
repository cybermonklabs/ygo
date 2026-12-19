package websocket

import "github.com/reearth/ygo/encoding"

// sendRefusalStateless sends the refusal's message when OnPeerSend is not
// set. An answer queue calls it only when earlier answers have gone out.
func (p *peer) sendRefusalStateless(closeWith *PeerClose) {
	if closeWith.Stateless == "" {
		return
	}
	p.write(encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(msgStateless)
		enc.WriteVarString(closeWith.Stateless)
	}))
}

// sendRefusalAndClose offers the refusal's message and answer, then decides
// the close, under one write lock. A wait that closes while the refusal is
// offered cannot release a held message between the refusal and the close.
// It keeps one queue slot for the close sentinel. If there is no such slot,
// it sends the close frame directly, as a full-queue close does.
func (p *peer) sendRefusalAndClose(closeWith *PeerClose, status, applied bool, frame []byte) {
	p.inputClosed.Store(true)
	p.wmu.Lock()
	if p.closed || p.queueClosed || p.closingLocked() {
		p.wmu.Unlock()
		return
	}
	p.releaseReadyLocked()
	if closeWith.Stateless != "" {
		p.offerBeforeCloseLocked(encoding.EncodeBytes(func(enc *encoding.Encoder) {
			enc.WriteVarUint(msgStateless)
			enc.WriteVarString(closeWith.Stateless)
		}), PeerSendRefusal)
	}
	if status && p.hocuspocusFraming {
		p.offerBeforeCloseLocked(syncStatusFrame(applied), peerSendKindOfFrame)
	}
	if frame != nil {
		p.offerBeforeCloseLocked(frame, peerSendKindOfFrame)
	}
	if p.queueClosed {
		// A panicking send hook already decided the close.
		p.wmu.Unlock()
		return
	}
	p.closeCode, p.closeReason = closeWith.Code, closeWith.Reason
	p.closeHeldLocked()
	queued := false
	select {
	case p.writeCh <- nil:
		queued = true
	default:
	}
	p.wmu.Unlock()
	if !queued {
		p.sendCloseFrame()
	}
}

// offerBeforeCloseLocked offers a frame to the hook with the write lock held,
// without releasing more held messages. A message that can go now is queued
// only when its frame and the close sentinel both fit; otherwise the close
// takes precedence. A hook-held message is dropped with the rest.
func (p *peer) offerBeforeCloseLocked(frame []byte, kind PeerSendKind) {
	if p.queueClosed || p.overBudgetLocked() {
		return
	}
	if p.offerWithoutReleaseLocked(frame, nil, kind) && cap(p.writeCh)-len(p.writeCh) >= 2 {
		p.queueLocked(frame, false)
	}
}

// observeGuardedLandings forwards each guarded landing's commit, not the raw
// parked frame, to every peer: the sender of its predecessor and the original
// sender both need it. The commit also carries the ordinary parked work the
// landing unblocked, which it drains in its own transaction. It uses
// OnGuardedCommit, so other transactions pay no observer snapshot or encode
// for it. It does not use the public BroadcastUpdate method: during
// OnRoomReady the room's ready barrier is intentionally still open.
func (s *Server) observeGuardedLandings(r *room) {
	r.doc.OnGuardedCommit(func(update []byte, _ any) {
		if len(update) == 0 {
			return
		}
		r.mu.Lock()
		peers := make([]*peer, 0, len(r.peers))
		for p := range r.peers {
			peers = append(peers, p)
		}
		r.mu.Unlock()
		if len(peers) == 0 {
			return
		}
		frame := encodeBroadcastWire(update)
		for _, p := range peers {
			p.write(frame)
		}
	})
}
