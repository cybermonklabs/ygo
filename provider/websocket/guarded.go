package websocket

import "github.com/reearth/ygo/encoding"

// sendRefusalStateless is deliberately separate from sending the status: an
// answer queue can call it only when all earlier answers have gone out.
func (p *peer) sendRefusalStateless(closeWith *PeerClose) {
	if closeWith.Stateless == "" {
		return
	}
	p.write(encoding.EncodeBytes(func(enc *encoding.Encoder) {
		enc.WriteVarUint(msgStateless)
		enc.WriteVarString(closeWith.Stateless)
	}))
}

// observeGuardedLandings forwards each guarded landing and post-landing
// ordinary pending retry commit, not the raw parked frame. The sender of its
// predecessor and the original sender both need it. Uses OnGuardedCommit so
// ordinary/default transactions pay no observer snapshot or encode cost.
// This observer does not use the public BroadcastUpdate method: during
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
