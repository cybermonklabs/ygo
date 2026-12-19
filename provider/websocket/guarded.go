package websocket

import "github.com/reearth/ygo/encoding"

// sendRefusalStateless sends closeWith.Stateless to p as PeerSendRefusal, so
// with Server.OnPeerSend set it goes ahead of the messages p holds: both
// callers close p right after it, and that close drops the held messages
// unsent. It is deliberately separate from sending the status: an answer
// queue can call it only when all earlier answers have gone out.
func (p *peer) sendRefusalStateless(closeWith *PeerClose) {
	if closeWith.Stateless == "" {
		return
	}
	p.writeKind(encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(msgStateless)
		enc.WriteVarString(closeWith.Stateless)
	}), PeerSendRefusal)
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
