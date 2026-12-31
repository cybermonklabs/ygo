package crdt

import (
	"errors"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// What leaves the guarded queue leaves the memory too, while the rest of its
// client's list still waits.
func TestUnit_GuardedParking_WhatWaitsHoldsNothingOfWhatHasLeft(t *testing.T) {
	const structs, size = 256, 8 << 10
	// Client 10 writes a long text in many structs that wait for the supply. The last
	// one follows a struct of client 7, which nobody has.
	text := func() []*Item {
		items := make([]*Item, 0, structs+1)
		origin := ID{Client: 5}
		for i := range structs {
			at := ID{Client: 10, Clock: uint64(i) * size}
			items = append(items, follows(at, origin, strings.Repeat("x", size)))
			origin = ID{Client: 10, Clock: at.Clock + size - 1}
		}
		return items
	}
	waiting := craftedUpdate(append(text(), follows(ID{Client: 10, Clock: structs * size}, ID{Client: 7}, "end"))...)
	firstHalf := messageOf("first", 10, ClockRange{0, structs / 2 * size})
	secondHalf := messageOf("second", 10, ClockRange{structs / 2 * size, structs / 2 * size})
	ordinary := craftedUpdate(follows(ID{Client: 30}, ID{Client: 10, Clock: structs*size - 1}, "z"))
	refused := errors.New("refused")
	for _, c := range []struct {
		name   string
		supply []byte
		// judge answers the checks of the landings.
		judge func(landing any) error
		// document is what the document itself then holds of them.
		document int64
		// ordinary waits in the document's other queue for the same client.
		ordinary []byte
	}{
		{"landed at once", landingSupply(), func(any) error { return nil }, structs * size, nil},
		{"landed by message", landingSupply(), askFor(nil, firstHalf, secondHalf), structs * size, nil},
		{"landed by message beside an ordinary wait", landingSupply(), askFor(nil, firstHalf, secondHalf), structs * size, ordinary},
		{"brought by another update", landingSupply(text()...), func(any) error { return nil }, structs * size, nil},
		{"refused", landingSupply(), func(any) error {
			ids := make([]ID, structs)
			for i := range ids {
				ids[i] = ID{Client: 10, Clock: uint64(i) * size}
			}
			return &RefusedItemsError{Items: ids, Cause: refused}
		}, 0, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			d := newJudgedParkingDoc()
			d.SetApplyCheck(func(origin any, _ *ApplyView) error {
				if _, landing := origin.(*GuardedLanding); !landing {
					return nil
				}
				return c.judge(landingOf(origin))
			})
			before := rv10HeapAlloc()
			judgedApply(t, d, waiting, "page")
			parked := int64(rv10HeapAlloc()) - int64(before)
			require.Greater(t, parked, int64(structs*size))
			if c.ordinary != nil {
				judgedApply(t, d, c.ordinary, "load")
			}

			judgedApply(t, d, c.supply, "load")
			require.Equal(t, 1, d.PendingStats().Guarded)
			held := int64(rv10HeapAlloc()) - int64(before)
			runtime.KeepAlive(d)
			runtime.KeepAlive(waiting)
			runtime.KeepAlive(c.supply)
			t.Logf("%d bytes held while all waits, then %d, of which the document has %d", parked, held, c.document)
			require.Less(t, held, c.document+structs*size/2)
		})
	}
}
