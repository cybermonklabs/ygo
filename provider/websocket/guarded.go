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
