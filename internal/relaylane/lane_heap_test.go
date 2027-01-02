//go:build go1.24

package relaylane_test

import (
	"runtime"
	"testing"
	"weak"

	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/cluster"
	"github.com/reearth/ygo/internal/relaylane"
)

// The test in this file needs the weak package, which Go 1.24 added; the
// module still builds with Go 1.23, which leaves it out.

// An update that left the lane is freed while the lane lives on: a room's lane
// lives as long as the room, so a large update would stay with a quiet one.
func TestLane_AnUpdateThatLeftIsFreed(t *testing.T) {
	const size = 64 << 10
	garbage := func() []byte {
		blob := make([]byte, size)
		for i := range blob {
			blob[i] = 0xFF
		}
		return blob
	}
	update := func() []byte {
		updates, _ := syncUpdates(t, 1)
		return append(make([]byte, 0, size), updates[0]...)
	}
	take := func(l *relaylane.Lane) {
		_, ok := l.TakeSync()
		require.True(t, ok)
	}
	for _, test := range []struct {
		name    string
		cap     int
		pushed  int
		payload func() []byte
		leave   func(l *relaylane.Lane)
		left    int
	}{
		{"taken alone", 4, 1, update, take, 1},
		{"merged with others", 4, 3, update, take, 3},
		{"taken after a failed merge", 4, 3, garbage, take, 1},
		{"dropped past twice the capacity", 1, 3, garbage, func(*relaylane.Lane) {}, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			l := relaylane.New(test.cap)
			pushed := make([]weak.Pointer[byte], 0, test.pushed)
			for range test.pushed {
				blob := test.payload()
				pushed = append(pushed, weak.Make(&blob[0]))
				l.Push(cluster.KindSync, blob)
			}
			test.leave(l)
			runtime.GC()
			for i, blob := range pushed {
				if freed := blob.Value() == nil; freed != (i < test.left) {
					t.Errorf("update %d of %d is freed: %t, want the first %d freed and the rest kept", i+1, test.pushed, freed, test.left)
				}
			}
			runtime.KeepAlive(l)
		})
	}
}
