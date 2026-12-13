package websocket

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"regexp"
	"testing"
	"time"

	"github.com/reearth/ygo/encoding"
	ygsync "github.com/reearth/ygo/sync"
)

// The relay frame of an update is the frame ygsync.EncodeUpdate and an
// encoder built, at every length of varint, and it is built in one
// allocation of its exact length (none for a frame small enough for the
// compiler to keep on the stack).
func TestUnit_SyncUpdateFrame_IsTheEncodersFrameBuiltOnce(t *testing.T) {
	// AllocsPerRun counts process-wide allocations, including background work from other tests.
	if os.Getenv("YGO_SYNC_UPDATE_FRAME_ALLOC_HELPER") != t.Name() {
		ctx := context.Background()
		args := []string{"-test.run=^" + regexp.QuoteMeta(t.Name()) + "$"}
		if deadline, ok := t.Deadline(); ok {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, deadline)
			defer cancel()
			args = append(args, "-test.timeout="+time.Until(deadline).String())
		}
		cmd := exec.CommandContext(ctx, os.Args[0], args...)
		cmd.Env = append(os.Environ(), "YGO_SYNC_UPDATE_FRAME_ALLOC_HELPER="+t.Name())
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("isolated frame allocation contract failed: %v\n%s", err, output)
		}
		return
	}

	for _, n := range []int{0, 1, 127, 128, 16383, 16384, 1 << 21} {
		update := bytes.Repeat([]byte{7}, n)
		want := encoding.EncodeBytes(func(enc *encoding.Encoder) {
			enc.WriteVarUint(msgSync)
			enc.WriteRaw(ygsync.EncodeUpdate(update))
		})
		got := syncUpdateFrame(update)
		if !bytes.Equal(got, want) {
			t.Fatalf("a %d-byte update's frame is %d bytes unlike the encoders' %d", n, len(got), len(want))
		}
		if len(got) != cap(got) {
			t.Fatalf("a %d-byte update's frame has capacity %d for %d bytes", n, cap(got), len(got))
		}
		if allocs := testing.AllocsPerRun(10, func() { syncUpdateFrame(update) }); allocs > 1 {
			t.Fatalf("a %d-byte update's frame took %v allocations, want 1", n, allocs)
		}
	}
}
