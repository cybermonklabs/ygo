package websocket

import (
	"github.com/reearth/ygo/crdt"
	"github.com/reearth/ygo/encoding"
)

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

// observeGuardedLandings forwards the landing commit, not the raw parked
// frame. The sender of its predecessor and the original sender both need it.
// This observer does not use the public BroadcastUpdate method: during
// OnRoomReady the room's ready barrier is intentionally still open.
func (s *Server) observeGuardedLandings(r *room) {
	r.doc.OnAfterTransaction(func(txn *crdt.Transaction) {
		landing, ok := txn.Origin.(*crdt.GuardedLanding)
		if !ok || landing == nil || landing.Update == nil {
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
		frame := encodeBroadcastWire(landing.Update)
		for _, p := range peers {
			p.write(frame)
		}
	})
}
