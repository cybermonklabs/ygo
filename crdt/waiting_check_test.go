package crdt

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Only an apply that changes nothing and leaves a struct of its own waiting has the
// waiting check. What it refuses is not in the document in any form.
func TestUnit_Doc_SetWaitingCheck(t *testing.T) {
	d := newJudgedParkingDoc()
	defer d.Destroy()
	d.SetStagedReplay(func(any) []OwedPart { return nil })
	full, refuse := errors.New("no room"), true
	var calls []string
	d.SetApplyCheck(func(any, *ApplyView) error { calls = append(calls, "apply"); return nil })
	d.SetWaitingCheck(func(origin any, v *ApplyView) error {
		calls = append(calls, "waiting")
		assert.Equal(t, "page", origin)
		assert.Empty(t, eachInserted(v))
		part, staged := v.FramePart()
		assert.True(t, staged)
		assert.Equal(t, map[ClientID][]ClockRange{20: {{Clock: 1, Len: 1}}}, part.Guarded)
		if refuse {
			return full
		}
		return nil
	})
	called := func() []string { was := calls; calls = nil; return was }

	p, u := guardedPair(t, 20, "U")
	before, empty := EncodeStateAsUpdateV1(d, nil), d.PendingStats()
	err := ApplyUpdateV1(d, u, "page")
	require.ErrorIs(t, err, ErrApplyCheck)
	require.ErrorIs(t, err, full)
	assert.Equal(t, []string{"waiting"}, called())
	assert.Equal(t, before, EncodeStateAsUpdateV1(d, nil))
	assert.Equal(t, empty, d.PendingStats())

	refuse = false
	require.NoError(t, ApplyUpdateV1(d, u, "page"))
	assert.Equal(t, []string{"waiting"}, called())
	assert.Equal(t, 1, d.PendingStats().Guarded)

	require.NoError(t, ApplyUpdateV1(d, u, "page"), "a repeat of what waits")
	assert.Empty(t, called())
	ready, _ := guardedPair(t, 21, "")
	_, waits := guardedPair(t, 22, "W")
	both, err := MergeUpdatesV1(ready, waits)
	require.NoError(t, err)
	require.NoError(t, ApplyUpdateV1(d, both, "page"), "an update of which a part waits")
	assert.Equal(t, []string{"apply"}, called())
	assert.Equal(t, 2, d.PendingStats().Guarded)

	require.NoError(t, ApplyUpdateV1(d, p, "page"))
	assert.Equal(t, []string{"apply", "apply"}, called(), "the update and the landing")
	assert.Equal(t, 1, d.PendingStats().Guarded)

	d.SetWaitingCheck(nil)
	_, other := guardedPair(t, 23, "O")
	require.NoError(t, ApplyUpdateV1(d, other, "page"))
	assert.Empty(t, called())
}
