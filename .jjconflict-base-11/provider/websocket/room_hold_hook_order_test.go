package websocket

import (
	"context"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
)

func TestUnit_RoomHold_EagerUnloadWaitsForLastPeerHook(t *testing.T) {
	const room = "room"
	s := NewServerWithPersistence(&idleRecordAdapter{})
	cleanupRoomResidencyServer(t, s)
	entered, leave, unloaded := make(chan struct{}), make(chan struct{}), make(chan struct{})
	letLeave := sync.OnceFunc(func() { close(leave) })
	s.OnLastPeer = func(context.Context, string) {
		close(entered)
		<-leave
	}
	s.OnUnloadDocument = func(context.Context, string) { close(unloaded) }
	server := httptest.NewServer(s)
	t.Cleanup(server.Close)
	t.Cleanup(letLeave)
	peer := dialWS(t, server, room)
	drainWS(t, peer, crdt.New())
	hold := pauseRoomResidencyHold(t, captureRoomResidencyHandle(s, room), context.Background(), nil)
	require.NoError(t, peer.Close())
	awaitRoomResidencySignal(t, entered, "the last peer hook to start")
	require.NotNil(t, s.GetDoc(room), "the original room is still held")

	hold.resume()
	require.NoError(t, hold.result(t))
	ctx, cancel := context.WithTimeout(context.Background(), roomResidencyTimeout)
	defer cancel()
	s.eagerEvictions.wait(ctx)
	require.NoError(t, ctx.Err(), "no eviction worker may wait on the last peer hook")
	select {
	case <-unloaded:
		t.Fatal("eager unload ran before the last peer hook returned")
	default:
	}
	letLeave()
	awaitRoomResidencySignal(t, unloaded, "eager unload after the last peer hook")
	require.Nil(t, s.GetDoc(room))
}
