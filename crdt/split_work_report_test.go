package crdt

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/encoding"
	"github.com/reearth/ygo/internal/anycodec"
)

func splitWorkReportDoc(t *testing.T, clients int) *Doc {
	t.Helper()
	doc := New(WithClientID(1))
	require.NoError(t, ApplyUpdateV1(doc, chainedClientsUpdate(t, clients), nil))
	return doc
}

func TestUnit_SetSplitWorkReport_NilDefaultPreservesOutput(t *testing.T) {
	plain := splitWorkReportDoc(t, 8)
	reported := splitWorkReportDoc(t, 8)
	require.Nil(t, plain.splitWorkReport)
	require.Nil(t, reported.splitWorkReport)

	calls := 0
	reported.SetSplitWorkReport(func(int) { calls++ })
	for _, sv := range receiverStates(plain) {
		for _, maxBytes := range []int{32, 1 << 10} {
			want, err := SplitStateAsUpdateV1(plain, sv, maxBytes)
			require.NoError(t, err)
			before := calls
			got, err := SplitStateAsUpdateV1(reported, sv, maxBytes)
			require.NoError(t, err)
			require.Equal(t, before+1, calls)
			requireSameSeries(t, want, got, "a report must not change any output byte")
		}
	}
}

func TestUnit_SetSplitWorkReport_CountsReadinessAttemptsNotOutputStructs(t *testing.T) {
	const maxBytes = 1 << 10
	doc := splitWorkReportDoc(t, 1)
	var reports []int
	doc.SetSplitWorkReport(func(checks int) { reports = append(reports, checks) })

	updates, err := SplitStateAsUpdateV1(doc, nil, maxBytes)
	require.NoError(t, err)
	// The higher client waits once for the seed, then both structs are placed.
	require.Equal(t, []int{3}, reports)
	structs := 0
	for _, update := range updates {
		groups, _, err := decodeStructsV1(New(), update)
		require.NoError(t, err)
		for _, items := range groups {
			structs += len(items)
		}
	}
	require.Equal(t, 2, structs)
	got := applySeries(t, updates, maxBytes)
	assert.Equal(t, "seedx", got.GetText("t").ToString())
}

func TestUnit_SetSplitWorkReport_ReportsOncePerCallAndResetsChecks(t *testing.T) {
	doc := splitWorkReportDoc(t, 1)
	var reports []int
	doc.SetSplitWorkReport(func(checks int) { reports = append(reports, checks) })

	for i, tc := range []struct {
		sv     StateVector
		checks int
	}{
		{nil, 3},
		{StateVector{100_000: 4}, 1},
		{doc.StateVector(), 0},
		{nil, 3},
	} {
		_, err := SplitStateAsUpdateV1(doc, tc.sv, 1<<10)
		require.NoError(t, err)
		require.Len(t, reports, i+1, "one report per call, not per output update")
		assert.Equal(t, tc.checks, reports[i], "call %d", i+1)
	}
}

func TestUnit_SetSplitWorkReport_ReplacesClearsAndIsolatesCallbacks(t *testing.T) {
	a, b := splitWorkReportDoc(t, 1), splitWorkReportDoc(t, 1)
	first, replacement, other := 0, 0, 0
	a.SetSplitWorkReport(func(int) { first++ })
	require.Nil(t, b.splitWorkReport, "setting A must not set B")
	_, err := SplitStateAsUpdateV1(b, nil, 1<<10)
	require.NoError(t, err)
	require.Zero(t, first)
	_, err = SplitStateAsUpdateV1(a, nil, 1<<10)
	require.NoError(t, err)
	require.Equal(t, 1, first)

	a.SetSplitWorkReport(func(int) { replacement++ })
	b.SetSplitWorkReport(func(int) { other++ })
	_, err = SplitStateAsUpdateV1(a, nil, 1<<10)
	require.NoError(t, err)
	require.Equal(t, 1, first, "the old callback is no longer called")
	require.Equal(t, 1, replacement)
	require.Zero(t, other)

	a.SetSplitWorkReport(nil)
	require.Nil(t, a.splitWorkReport)
	_, err = SplitStateAsUpdateV1(a, nil, 1<<10)
	require.NoError(t, err)
	_, err = SplitStateAsUpdateV1(b, nil, 1<<10)
	require.NoError(t, err)
	assert.Equal(t, 1, first)
	assert.Equal(t, 1, replacement, "nil removes the replacement callback")
	assert.Equal(t, 1, other, "clearing A must not clear B")
}

func TestUnit_SetSplitWorkReport_ReportsZeroWork(t *testing.T) {
	for _, name := range []string{"empty document", "fully known state"} {
		t.Run(name, func(t *testing.T) {
			doc := New()
			var sv StateVector
			if name == "fully known state" {
				doc = splitWorkReportDoc(t, 1)
				sv = doc.StateVector()
			}
			var reports []int
			doc.SetSplitWorkReport(func(checks int) { reports = append(reports, checks) })
			updates, err := SplitStateAsUpdateV1(doc, sv, 1<<10)
			require.NoError(t, err)
			assert.Equal(t, []int{0}, reports, "zero work still produces exactly one report")
			assert.Equal(t, [][]byte{{0, 0}}, updates)
		})
	}
}

func TestUnit_SetSplitWorkReport_RunsSynchronouslyUnderWriteLock(t *testing.T) {
	doc := splitWorkReportDoc(t, 1)
	calls := 0
	doc.SetSplitWorkReport(func(int) {
		calls++
		// Inspect the lock directly, without re-entering a method on doc.
		if doc.mu.TryRLock() {
			doc.mu.RUnlock()
			t.Error("the report must run while the document's write lock is held")
		}
	})

	_, err := SplitStateAsUpdateV1(doc, nil, 1<<10)
	require.NoError(t, err)
	assert.Equal(t, 1, calls, "the report must finish before the split returns")
}

func TestUnit_SetSplitWorkReport_IsNotCopied(t *testing.T) {
	source := splitWorkReportDoc(t, 1)
	calls := 0
	source.SetSplitWorkReport(func(int) { calls++ })

	clone := source.Clone()
	copied := NewContentDoc(source).Copy().(*ContentDoc).Doc
	require.NotSame(t, source, clone)
	require.NotSame(t, source, copied)
	require.Nil(t, clone.splitWorkReport)
	require.Nil(t, copied.splitWorkReport)
	_, err := SplitStateAsUpdateV1(clone, nil, 1<<10)
	require.NoError(t, err)
	_, err = SplitStateAsUpdateV1(copied, nil, 1<<10)
	require.NoError(t, err)
	require.Zero(t, calls, "neither copy inherits the source callback")

	_, err = SplitStateAsUpdateV1(source, nil, 1<<10)
	require.NoError(t, err)
	assert.Equal(t, 1, calls, "copying must leave the source callback installed")
}

func TestUnit_SetSplitWorkReport_DoesNotBoundAppliesOrReportSplitUpdate(t *testing.T) {
	doc := splitWorkReportDoc(t, 1)
	update := EncodeStateAsUpdateV1(doc, nil)
	calls := 0
	doc.SetSplitWorkReport(func(int) { calls++ })
	require.False(t, doc.scanBounded(), "split reporting must not enable bounded applies")

	want, err := SplitUpdateV1(update, nil, 1<<10)
	require.NoError(t, err)
	require.Zero(t, calls, "SplitUpdateV1 has no document to report through")
	got, err := SplitStateAsUpdateV1(doc, nil, 1<<10)
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	requireSameSeries(t, want, got, "SplitUpdateV1 must send the same bytes without a report")

	writer := New(WithClientID(2))
	m := writer.GetMap("subdocs")
	writer.Transact(func(txn *Transaction) { m.Set(txn, "sub", New()) })
	require.NoError(t, ApplyUpdateV1(doc, EncodeStateAsUpdateV1(writer, nil), nil),
		"unlike an apply report, a split report must not refuse subdocuments")
	assert.Equal(t, 1, calls, "remote applies do not emit split reports")
}

func TestUnit_SetSplitWorkReport_PreservesParkedOutput(t *testing.T) {
	doc, ready := parkedRoom(t)
	before := EncodeStateAsUpdateV1(doc, nil)
	parkedBefore := parkedClockRanges(doc)
	calls := 0
	for _, sv := range []StateVector{nil, ready} {
		doc.SetSplitWorkReport(nil)
		want, err := SplitStateAsUpdateV1(doc, sv, 128)
		require.NoError(t, err)
		encoded, err := SplitUpdateV1(EncodeStateAsUpdateV1(doc, sv), sv, 128)
		require.NoError(t, err)
		requireSameSeries(t, encoded, want, "the parked room's encoded state")

		var reports []int
		doc.SetSplitWorkReport(func(checks int) {
			calls++
			reports = append(reports, checks)
		})
		got, err := SplitStateAsUpdateV1(doc, sv, 128)
		require.NoError(t, err)
		require.Len(t, reports, 1, "one report even when several updates are returned")
		assert.Positive(t, reports[0])
		requireSameSeries(t, want, got, "reporting must preserve parked structs and deletions")
	}
	assert.Equal(t, 2, calls)
	assert.Equal(t, before, EncodeStateAsUpdateV1(doc, nil))
	assert.Equal(t, parkedBefore, parkedClockRanges(doc))
}

func TestUnit_SetSplitWorkReport_SkipsMalformedParkedContentBeforeRunning(t *testing.T) {
	doc := New()
	// A corrupt origin is encodable but rejected when readParked decodes it.
	// readParked drops it, so addTo cannot return that decode error: the
	// splitter still runs and reports zero work once.
	doc.store.pending = &pendingUpdate{items: []*Item{{
		ID:      ID{Client: 2},
		Origin:  &ID{Client: maxClient + 1},
		Content: NewContentString("x"),
	}}}
	var reports []int
	doc.SetSplitWorkReport(func(checks int) { reports = append(reports, checks) })
	updates, err := SplitStateAsUpdateV1(doc, nil, 1<<10)
	require.NoError(t, err)
	assert.Equal(t, []int{0}, reports)
	assert.Equal(t, [][]byte{{0, 0}}, updates)
}

// This calls addTo directly, so it shows only that addTo returns a merge
// error without calling the split work report itself. It does not test the
// exported contract, because no input makes SplitStateAsUpdateV1 return this
// error: merge rereads only a struct mergeOverlapping cut; every struct it
// can cut is one readParked read back with decodeStructsV1 from encodeItem's
// bytes, dropping any that failed; and a cut keeps the struct's client and
// right origin, names an origin on that client just below its new start, and
// keeps the rest of content that already decoded once. The exported pre-cut
// return is tested through sync.EncodeSyncStep2Split, whose step-1 decode
// fails before it calls SplitStateAsUpdateV1
// (TestUnit_EncodeSyncStep2Split_UnreadableStep1ReportsNoSplitWork).
func TestUnit_SetSplitWorkReport_AddToItselfReportsNothing(t *testing.T) {
	doc := New()
	calls := 0
	doc.SetSplitWorkReport(func(int) { calls++ })
	parent := doc.GetText("t").baseType()
	// Construct addTo's input directly: readParked drops a struct with this
	// invalid right origin. Overlap makes merge cut the second struct and
	// reread it, which fails on that origin.
	p := &parkedMerge{
		reader: doc,
		parked: map[ClientID][]*Item{2: {
			{ID: ID{Client: 2, Clock: 1}, Parent: parent, Content: NewContentString("ab")},
			{ID: ID{Client: 2, Clock: 2}, OriginRight: &ID{Client: maxClient + 1}, Content: NewContentString("cdef")},
		}},
	}
	queues, err := p.addTo(nil, nil)
	require.ErrorIs(t, err, ErrInvalidUpdate)
	assert.Nil(t, queues)
	assert.Zero(t, calls, "addTo itself emits no report")
}

func TestUnit_SetSplitWorkReport_ReportsAfterRunError(t *testing.T) {
	doc := New(WithClientID(1))
	// WriteAny can encode this value, but ReadAny refuses its nesting depth.
	// The large integer also makes encodeOwn materialize the struct, so the
	// decode failure is returned through s.err after run, not as a panic.
	var value any = int64(1) << 40
	for range anycodec.MaxDepth + 1 {
		value = []any{value}
	}
	m := doc.GetMap("v")
	doc.Transact(func(txn *Transaction) { m.Set(txn, "deep", value) })
	var reports []int
	doc.SetSplitWorkReport(func(checks int) { reports = append(reports, checks) })

	updates, err := SplitStateAsUpdateV1(doc, nil, 1<<10)
	require.ErrorIs(t, err, ErrInvalidUpdate)
	require.ErrorContains(t, err, encoding.ErrDepthExceeded.Error())
	assert.Nil(t, updates)
	assert.Equal(t, []int{1}, reports, "a failed run still reports its readiness work once")
}

func TestUnit_SetSplitWorkReport_AddsNoAllocations(t *testing.T) {
	doc := splitWorkReportDoc(t, 1)
	sv := StateVector{100_000: 2}
	const maxBytes = 32
	split := func() {
		if _, err := SplitStateAsUpdateV1(doc, sv, maxBytes); err != nil {
			t.Fatal(err)
		}
	}
	without := testing.AllocsPerRun(100, split)
	doc.SetSplitWorkReport(func(int) {})
	with := testing.AllocsPerRun(100, split)
	t.Logf("allocations per split: nil=%g, no-op=%g", without, with)
	assert.InDelta(t, without, with, 0, "reporting an int must add no allocations")
}

func TestUnit_SetSplitWorkReport_ExposesLinearChainWork(t *testing.T) {
	const (
		clients  = 4_000
		maxBytes = 64 << 10
	)
	doc := splitWorkReportDoc(t, clients)
	var reports []int
	doc.SetSplitWorkReport(func(checks int) { reports = append(reports, checks) })

	updates, err := SplitStateAsUpdateV1(doc, nil, maxBytes)
	require.NoError(t, err)
	require.Len(t, reports, 1)
	structs := clients + 1
	assert.Equal(t, 2*clients+1, reports[0], "one placement per struct and one blocked visit per link")
	assert.LessOrEqual(t, reports[0], 8*structs, "readiness work must be linear in the room's structs")
	want, err := SplitUpdateV1(EncodeStateAsUpdateV1(doc, nil), nil, maxBytes)
	require.NoError(t, err)
	requireSameSeries(t, want, updates, "the exported report must preserve the chain's output")
	got := applySeries(t, updates, maxBytes)
	assert.Equal(t, "seed"+strings.Repeat("x", clients), got.GetText("t").ToString())
}
