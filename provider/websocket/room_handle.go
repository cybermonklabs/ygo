package websocket

import (
	"context"

	"github.com/reearth/ygo/crdt"
)

// RoomHandle identifies one room on its server, including while it loads.
// The zero handle identifies no room. A handle never refers to a replacement.
type RoomHandle struct {
	server *Server
	name   string
	room   *room
}

// LookupRoom captures the current room without waiting for it to load. It
// returns the zero handle if the server has no room with that name.
func (s *Server) LookupRoom(name string) RoomHandle {
	s.rmu.RLock()
	r := s.rooms[name]
	s.rmu.RUnlock()
	if r == nil {
		return RoomHandle{}
	}
	return RoomHandle{server: s, name: name, room: r}
}

// Doc returns the captured room's document if its load succeeded. It returns
// nil while the load is in progress or if it failed. A returned document may
// no longer be resident.
func (h RoomHandle) Doc() *crdt.Doc {
	if h.room == nil {
		return nil
	}
	select {
	case <-h.room.ready:
		if h.room.loadErr == nil {
			return h.room.doc
		}
	default:
	}
	return nil
}

// Close removes only the captured room. Its waits honor ctx regardless of
// Server.CancelRoomCloseWaits. If cancellation occurs after removal, the old
// room still finishes teardown. Close never discounts an in-flight caller.
func (h RoomHandle) Close(ctx context.Context, force bool) error {
	if h.room == nil {
		return ErrRoomNotFound
	}
	return h.server.closeRoom(ctx, h.name, force, roomCloseTarget{expected: h.room})
}

// BroadcastUpdate sends an update already applied by the caller to the
// captured room. It does not apply the update or run OnInject. The context
// bounds any wait for the room to load, not delivery to a ready room.
func (h RoomHandle) BroadcastUpdate(ctx context.Context, update []byte) error {
	if h.room == nil {
		return ErrRoomNotFound
	}
	return h.server.broadcastUpdate(ctx, h.name, update, false, h.room)
}

// RoomHold lets the callback passed to WithHold close its room without
// counting its own hold as another caller. A hold cannot outlive the callback
// or its context.
type RoomHold struct {
	state *roomHoldState
}

type roomHoldState struct {
	handle RoomHandle
	ctx    context.Context
	active bool // guarded by handle.room.mu, together with its inflight count
	lease  RoomHold
}

// WithHold waits for the captured room to load, then keeps it resident while
// fn runs. Cancelling ctx releases the hold even if fn has not returned; it
// does not interrupt fn.
// If a peer leaves the room while it is held, automatic eviction waits for
// the hold, the last peer hook, and the persistence flush.
func (h RoomHandle) WithHold(ctx context.Context, fn func(*RoomHold) error) error {
	if h.room == nil {
		return ErrRoomNotFound
	}
	if err := waitRoomClose(ctx, h.room.ready); err != nil {
		return err
	}
	s, r := h.server, h.room
	s.rmu.RLock()
	if s.rooms[h.name] != r || r.loadErr != nil {
		s.rmu.RUnlock()
		return ErrRoomNotFound
	}
	r.mu.Lock()
	err := ctx.Err()
	if err == nil && s.shuttingDown() {
		err = ErrServerShutdown
	}
	if err == nil {
		r.inflight++
		r.holds++
		r.roomUses++
		if r.departure.name != "" {
			r.departure.held = true
		}
	}
	r.mu.Unlock()
	s.rmu.RUnlock()
	if err != nil {
		return err
	}

	state := &roomHoldState{handle: h, ctx: ctx, active: true}
	state.lease.state = state
	defer state.release()
	if ctx.Done() != nil {
		stop := context.AfterFunc(ctx, state.release)
		defer stop()
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return fn(&state.lease)
}

func (h *roomHoldState) release() {
	h.handle.server.releaseRoomUse(h.handle.room, h)
}

// Close removes the held room using the context from WithHold. It discounts
// only this hold, not other holds or in-flight callers.
// Do not close from inside a document transaction: a peer may need the
// document lock to finish its read loop.
func (h *RoomHold) Close(force bool) error {
	if h == nil || h.state == nil {
		return ErrRoomNotFound
	}
	state := h.state
	target := roomCloseTarget{expected: state.handle.room, hold: state}
	return state.handle.server.closeRoom(state.ctx, state.handle.name, force, target)
}
