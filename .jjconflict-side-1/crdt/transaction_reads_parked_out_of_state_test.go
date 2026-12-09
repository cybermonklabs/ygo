package crdt

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// The full encode cuts each parked struct at its client's clock in the
// document and merges no parked content into the state of a document whose
// parked content is out of its state (SetParkedOutOfState).
// WithEncodeStructCount counts what that encode writes, and
// Transaction.EncodePendingAsUpdateV1 encodes the parked work whatever the
// setting, since it is not the state.
func TestTransactionReadsOfParkedWorkOutOfState(t *testing.T) {
	t.Run("a document whose parked content is out of its state", func(t *testing.T) {
		doc, without := newSpeculativeFixture(), newSpeculativeFixture()
		require.NoError(t, doc.ApplyUpdate(speculativePriors(doc)[1]))
		require.Positive(t, doc.PendingStats().Items)
		var inState []byte
		doc.Transact(func(txn *Transaction) { inState = txn.EncodePendingAsUpdateV1() })
		require.NotEmpty(t, inState)
		doc.SetParkedOutOfState(true)
		stats, before := doc.PendingStats(), byteStateOf(doc)

		for _, n := range []int{0, 2} {
			count, encoded := speculateCountingStructs(t, doc, insertsAtStart(n))
			require.Equal(t, v1StructCount(t, encoded), count)
			require.Equal(t, doc.StructCount()+n, count, "the store's structs only")
		}
		var pending []byte
		_, err := speculateWithin(t, doc, speculativeClient, nil, func(txn *Transaction) error {
			pending = txn.EncodePendingAsUpdateV1()
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, inState, pending, "the parked work, as with the parked content in the state")
		requireByteForByte(t, doc, before)
		require.NoError(t, ApplyUpdateV1(without, pending, nil))
		require.Equal(t, stats, without.PendingStats())
	})

	for _, tc := range []struct {
		name          string
		start, length uint64
		stored        int
		structs       int
	}{
		{"a parked struct below its client's clock", 3, 2, 6, 0},
		{"a parked struct that its client's clock cuts", 3, 4, 5, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := New(WithClientID(1))
			require.NoError(t, doc.ApplyUpdate(gcStructUpdate(13, tc.start, tc.length)))
			require.NoError(t, ApplyUpdateV1With(doc, gcRunUpdate(13, tc.stored), nil, WithoutPendingRetry()))
			require.Equal(t, 1, doc.PendingStats().Items)
			count, encoded := speculateCountingStructs(t, doc, insertsAtStart(1))
			require.Equal(t, v1StructCount(t, encoded), count)
			require.Equal(t, tc.stored+tc.structs+1, count)

			var pending []byte
			doc.Transact(func(txn *Transaction) { pending = txn.EncodePendingAsUpdateV1() })
			if tc.structs == 0 {
				require.Nil(t, pending, "nothing of the parked struct is past its client's clock")
				return
			}
			require.Equal(t, tc.structs, v1StructCount(t, pending))
			from, to, err := ParseUpdateMeta(pending)
			require.NoError(t, err)
			require.Equal(t, StateVector{13: uint64(tc.stored)}, from, "cut at the client's clock")
			require.Equal(t, StateVector{13: tc.start + tc.length}, to)
		})
	}
}
