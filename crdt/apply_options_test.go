package crdt

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/encoding"
)

// v1StructCount is the number of structs the groups of a V1 update declare,
// skip structs included, which an apply compares with maxV2Items. It reads
// past that cap, where every decode of the package stops.
func v1StructCount(t *testing.T, update []byte) int {
	t.Helper()
	s := newPendingScanner(update, false)
	total := 0
	for range s.uint() {
		n := s.uint()
		total += int(n)
		s.client()
		s.uint()
		for range n {
			s.item()
		}
	}
	require.NoError(t, s.err)
	return total
}

// gcRunUpdate is an update of n GC structs of client, one clock each, from
// clock 0: a document that applies it holds n structs, since GC structs that
// arrive apart stay apart.
func gcRunUpdate(client ClientID, n int) []byte { return gcRunFrom(ID{Client: client}, 1, n) }

// gcRunFrom is gcRunUpdate from start on, whose first struct is first clocks long.
func gcRunFrom(start ID, first uint64, n int) []byte {
	enc := encoding.NewEncoder()
	enc.WriteVarUint(1)
	enc.WriteVarUint(uint64(n))
	enc.WriteVarUint(uint64(start.Client))
	enc.WriteVarUint(start.Clock)
	for i := range n {
		enc.WriteUint8(0) // a GC struct
		if i == 0 {
			enc.WriteVarUint(first)
		} else {
			enc.WriteVarUint(1)
		}
	}
	enc.WriteVarUint(0) // no delete set
	return bytes.Clone(enc.Bytes())
}

// insertsAtStart writes n characters of text "t", each at index 0, so that
// each is a struct of its own.
func insertsAtStart(n int) func(*Transaction) error {
	return func(txn *Transaction) error {
		text := txn.GetText("t")
		for range n {
			text.Insert(txn, 0, "s", nil)
		}
		return nil
	}
}

// speculateCountingStructs runs fn under Speculate with WithEncodeStructCount
// and returns the count it reports with the full encode the document makes
// at that point, taken in the same callback.
func speculateCountingStructs(t *testing.T, doc *Doc, fn func(*Transaction) error) (count int, encoded []byte) {
	t.Helper()
	count = -1
	_, err := doc.Speculate(speculativeClient, nil, fn, WithEncodeStructCount(func(structs int) {
		count = structs
		encoded = encodeStateAsUpdateV1Locked(doc, nil)
	}))
	require.NoError(t, err)
	require.NotNil(t, encoded, "the report ran")
	return count, encoded
}

func TestSpeculateReportsTheStructCountItsEncodeWouldWrite(t *testing.T) {
	t.Parallel()
	// Each document's count equals the structs its encode writes, whatever
	// it holds parked: a struct of its own client past a gap, one that the
	// store holds whole or in part, two that overlap each other, structs of
	// clients the store does not hold, and delete ranges only.
	small := map[string]func(t *testing.T) *Doc{
		"nothing parked": func(*testing.T) *Doc { return newSpeculativeFixture() },
		"a parked update": func(t *testing.T) *Doc {
			doc := newSpeculativeFixture()
			require.NoError(t, doc.ApplyUpdate(speculativePriors(doc)[1]))
			return doc
		},
		"a parked struct past a gap in its client": func(t *testing.T) *Doc {
			doc := New(WithClientID(1))
			require.NoError(t, doc.ApplyUpdate(gcStructUpdate(13, 0, 3)))
			require.NoError(t, doc.ApplyUpdate(gcStructUpdate(13, 5, 1)))
			require.NoError(t, doc.ApplyUpdate(gcStructUpdate(13, 9, 2)))
			return doc
		},
		"parked structs of clients the store lacks": func(t *testing.T) *Doc {
			doc := New(WithClientID(1))
			require.NoError(t, doc.ApplyUpdate(gcStructUpdate(12, 10, 2)))
			require.NoError(t, doc.ApplyUpdate(gcStructUpdate(13, 5, 1)))
			require.NoError(t, doc.ApplyUpdate(gcStructUpdate(13, 7, 3)))
			return doc
		},
		"a parked struct the store holds whole": func(t *testing.T) *Doc {
			doc := New(WithClientID(1))
			require.NoError(t, doc.ApplyUpdate(gcStructUpdate(13, 3, 2)))
			require.NoError(t, ApplyUpdateV1With(doc, gcRunUpdate(13, 6), nil, WithoutPendingRetry()))
			require.Equal(t, 1, doc.PendingStats().Items)
			return doc
		},
		"a parked struct the store holds in part": func(t *testing.T) *Doc {
			doc := New(WithClientID(1))
			require.NoError(t, doc.ApplyUpdate(gcStructUpdate(13, 3, 4)))
			require.NoError(t, ApplyUpdateV1With(doc, gcRunUpdate(13, 5), nil, WithoutPendingRetry()))
			require.Equal(t, 1, doc.PendingStats().Items)
			return doc
		},
		"a parked struct that starts where a stored one does": func(t *testing.T) *Doc {
			doc := New(WithClientID(1))
			require.NoError(t, doc.ApplyUpdate(gcStructUpdate(13, 2, 4)))
			require.NoError(t, ApplyUpdateV1With(doc, gcRunUpdate(13, 4), nil, WithoutPendingRetry()))
			require.Equal(t, 1, doc.PendingStats().Items)
			return doc
		},
		"a parked delete-only update": func(t *testing.T) *Doc {
			doc, _, _ := parkedDeleteFixture(t)
			return doc
		},
	}
	for name, build := range small {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, n := range []int{0, 1, 3} {
				doc := build(t)
				before := byteStateOf(doc)
				count, encoded := speculateCountingStructs(t, doc, insertsAtStart(n))
				require.Equal(t, v1StructCount(t, encoded), count, "%d structs written by fn", n)
				requireByteForByte(t, doc, before)
			}
		})
	}

	// At the cap an apply of the encode into a new document takes it, and one
	// struct past the cap it is refused, with and without a parked struct,
	// whose gap is one more struct, a skip.
	const stored = int(maxV2Items) - 4
	full := map[bool]*Doc{false: New(WithClientID(1)), true: New(WithClientID(1))}
	for _, doc := range full {
		require.NoError(t, doc.ApplyUpdate(gcRunUpdate(13, stored)))
	}
	require.NoError(t, full[true].ApplyUpdate(gcStructUpdate(13, uint64(stored)+10, 1)))
	for _, tc := range []struct {
		name   string
		parked bool
		writes int
		want   int
	}{
		{"at the cap", false, 4, int(maxV2Items)},
		{"one past the cap", false, 5, int(maxV2Items) + 1},
		{"at the cap with a parked struct", true, 2, int(maxV2Items)},
		{"one past the cap with a parked struct", true, 3, int(maxV2Items) + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if raceEnabled && !tc.parked {
				t.Skip("the race detector makes a million structs slow; the parked ones reach the same cap")
			}
			doc := full[tc.parked]
			count, encoded := speculateCountingStructs(t, doc, insertsAtStart(tc.writes))
			require.Equal(t, tc.want, count)
			require.Equal(t, v1StructCount(t, encoded), count)
			err := ApplyUpdateV1(New(WithClientID(2)), encoded, nil)
			if tc.want > int(maxV2Items) {
				require.ErrorIs(t, err, ErrInvalidUpdate, "the decode refuses past the cap")
			} else {
				require.NoError(t, err, "the decode takes the cap")
			}
			require.Equal(t, stored, doc.StructCount())
		})
	}

	t.Run("not reported when fn fails", func(t *testing.T) {
		t.Parallel()
		doc := newSpeculativeFixture()
		reported := false
		_, err := doc.Speculate(speculativeClient, nil, func(*Transaction) error { return ErrInvalidUpdate },
			WithEncodeStructCount(func(int) { reported = true }))
		require.ErrorIs(t, err, ErrInvalidUpdate)
		require.False(t, reported)
	})
}

// formatCleanupPrior is a document whose text holds a marker that prior, a
// remote deletion, leaves redundant, as in
// TestUnit_YText_WithoutFormatCleanup_RemoteApplyMakesNoCommit: with the
// cleanup on, an apply of prior is followed by a transaction that deletes it.
func formatCleanupPrior(t *testing.T) (doc *Doc, prior []byte) {
	t.Helper()
	a, b := newTestDoc(1), newTestDoc(2)
	a.Transact(func(txn *Transaction) { txn.GetText("t").Insert(txn, 0, "abc", nil) })
	syncText(t, a, b, nil)
	a.Transact(func(txn *Transaction) { txn.GetText("t").Delete(txn, 0, 3) })
	b.Transact(func(txn *Transaction) { txn.GetText("t").Format(txn, 2, 1, Attributes{"bold": true}) })
	return b, EncodeStateAsUpdateV1(a, b.StateVector())
}

func TestSpeculateAppliesPriorsWithoutFormatCleanup(t *testing.T) {
	doc, prior := formatCleanupPrior(t)
	before := byteStateOf(doc)
	// Speculate collects nothing, so the copies it is held to collect nothing
	// either.
	cleaned := doc.Clone(WithClientID(2), WithGC(false))
	kept := doc.Clone(WithClientID(2), WithGC(false), WithFormatCleanup(false))
	require.NoError(t, ApplyUpdateV1(cleaned, prior, nil))
	require.NoError(t, ApplyUpdateV1(kept, prior, nil))
	require.Equal(t, 2, countLiveContentFormat(kept), "the redundant marker stays with the cleanup off")
	require.Less(t, countLiveContentFormat(cleaned), 2, "the cleanup deletes it")

	for _, tc := range []struct {
		name string
		opts []SpeculateOption
		want *Doc
	}{
		{"without the option", nil, cleaned},
		{"with the option", []SpeculateOption{WithoutFormatCleanup()}, kept},
		{"with both options", []SpeculateOption{WithoutFormatCleanup(), WithoutPendingRetry()}, kept},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var seen []byte
			markers := -1
			_, err := doc.Speculate(speculativeClient, [][]byte{prior}, func(txn *Transaction) error {
				seen = encodeStateAsUpdateV1Locked(txn.doc, nil)
				markers = countLiveContentFormat(txn.doc)
				return nil
			}, tc.opts...)
			require.NoError(t, err)
			require.Equal(t, EncodeStateAsUpdateV1(tc.want, nil), seen, "fn sees the prior as the copy applied it")
			require.Equal(t, countLiveContentFormat(tc.want), markers)
			requireByteForByte(t, doc, before)
		})
	}

	t.Run("ApplyUpdateV1With", func(t *testing.T) {
		replica := doc.Clone(WithClientID(2), WithGC(false))
		var origins []any
		replica.OnAfterTransaction(func(txn *Transaction) { origins = append(origins, txn.Origin) })
		require.NoError(t, ApplyUpdateV1With(replica, prior, "remote", WithoutFormatCleanup()))
		require.Equal(t, []any{"remote"}, origins, "no cleanup transaction")
		require.Equal(t, EncodeStateAsUpdateV1(kept, nil), EncodeStateAsUpdateV1(replica, nil))
	})
}

// parkedQueueRow is a document that holds parked work and the prior whose
// apply retries it: on apply it lands, unless the apply is made
// WithoutPendingRetry. landed reads, inside a transaction, whether it did.
type parkedQueueRow struct {
	name   string
	build  func(t *testing.T) (doc *Doc, prior []byte)
	landed func(txn *Transaction) bool
}

func parkedQueueRows() []parkedQueueRow {
	return []parkedQueueRow{
		{
			// The row "existing queue drains" of
			// TestSpeculateLeavesTheDocumentByteIdentical.
			name: "a parked struct",
			build: func(t *testing.T) (*Doc, []byte) {
				doc := newSpeculativeFixture()
				prior := speculativePriors(doc)
				require.NoError(t, doc.ApplyUpdate(prior[1]))
				require.Positive(t, doc.PendingStats().Items)
				return doc, prior[0]
			},
			landed: func(txn *Transaction) bool {
				_, ok := txn.MapGet(txn.GetMap("map"), "from prior")
				return ok
			},
		},
		{
			// A parked delete-only update whose target the prior carries, as
			// in TestInteg_PendingDeleteSet_AppliesAfterItemArrives.
			name: "a parked delete range",
			build: func(t *testing.T) (*Doc, []byte) {
				doc, _, create := parkedDeleteFixture(t)
				return doc, create
			},
			landed: func(txn *Transaction) bool { return txn.GetArray("arr").Len() == 0 },
		},
	}
}

func TestSpeculateLeavesAnExistingQueueParkedUnderTheOption(t *testing.T) {
	const author ClientID = 92 // no client of the priors, so fn's clocks are its own
	for _, row := range parkedQueueRows() {
		for _, tc := range []struct {
			name string
			opts []SpeculateOption
			kept bool
		}{
			{"no option", nil, false},
			{"WithoutFormatCleanup", []SpeculateOption{WithoutFormatCleanup()}, false},
			{"WithoutPendingRetry", []SpeculateOption{WithoutPendingRetry()}, true},
			{"both options", []SpeculateOption{WithoutFormatCleanup(), WithoutPendingRetry()}, true},
		} {
			t.Run(row.name+"/"+tc.name, func(t *testing.T) {
				doc, prior := row.build(t)
				stats, before := doc.PendingStats(), byteStateOf(doc)
				var structs, ranges int
				landed := false
				update, err := doc.Speculate(author, [][]byte{prior}, func(txn *Transaction) error {
					structs, ranges = txn.doc.store.pending.heldStructs(), txn.PendingDeleteRanges()
					landed = row.landed(txn)
					txn.GetText("speculative").Insert(txn, 0, "edit", nil)
					return nil
				}, tc.opts...)
				require.NoError(t, err)
				require.NotEmpty(t, update)
				if tc.kept {
					require.Equal(t, stats.Items, structs, "the parked structs stay parked")
					require.Equal(t, stats.DeleteRanges, ranges, "the parked delete ranges stay parked")
					require.False(t, landed, "fn does not see what stays parked")
				} else {
					require.Zero(t, structs, "the prior's apply drains the queue")
					require.Zero(t, ranges, "the prior's apply takes the parked delete ranges")
					require.True(t, landed, "fn sees what the drain landed")
				}
				requireByteForByte(t, doc, before)
				require.Equal(t, stats, doc.PendingStats())
			})
		}
	}
}

func TestApplyUpdateLeavesTheExistingQueueParkedUnderTheOption(t *testing.T) {
	for _, row := range parkedQueueRows() {
		t.Run(row.name, func(t *testing.T) {
			doc, prior := row.build(t)
			control, _ := row.build(t)
			stats := doc.PendingStats()
			landed := func(d *Doc) (got bool) {
				d.Transact(func(txn *Transaction) { got = row.landed(txn) })
				return got
			}

			require.NoError(t, ApplyUpdateV1With(doc, prior, nil, WithoutPendingRetry()))
			after := doc.PendingStats()
			require.Equal(t, stats.Items, after.Items, "the parked structs stay parked")
			require.Equal(t, stats.DeleteRanges, after.DeleteRanges, "the parked delete ranges stay parked")
			require.False(t, landed(doc), "what stays parked has not landed")

			require.NoError(t, ApplyUpdateV1(control, prior, nil))
			require.Zero(t, control.PendingStats().Items, "without the option the apply drains the queue")
			require.Zero(t, control.PendingStats().DeleteRanges, "and takes the parked delete ranges")
			require.True(t, landed(control))

			// The queue is intact: the next apply that retries it lands it, as
			// the apply without the option did.
			require.NoError(t, ApplyUpdateV1(doc, prior, nil))
			require.Zero(t, doc.PendingStats().Items)
			require.Zero(t, doc.PendingStats().DeleteRanges)
			require.True(t, landed(doc))
			require.Equal(t, EncodeStateAsUpdateV1(control, nil), EncodeStateAsUpdateV1(doc, nil))
		})
	}
}
