package crdt

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// What a call committed before a callback of the document panicked reaches a
// caller that recovers the panic. A peer that is sent the landings and then
// Integrated has what the document has.
func TestUnit_ApplyUpdateV1OutcomeInto_KeepsWhatCommittedBeforeAPanic(t *testing.T) {
	errPanic := errors.New("a callback panics")
	n1 := craftedUpdate(rootItem(stagedN1, "t", nil, NewContentString("n")))
	landingPanics := func(_ *testing.T, r *stagedRoom) {
		r.land = func(any) error { panic(errPanic) }
	}
	for _, c := range []struct {
		name  string
		limit int
		set   func(*testing.T, *stagedRoom)
		// held is what the document and the peer have of a frame of which nothing
		// commits.
		held    []byte
		frame   []byte
		text    string
		drained bool
	}{
		{name: "all of the frame is in", limit: 1, set: landingPanics, frame: n1, text: "n"},
		{name: "the rest of the frame waits", limit: 2, set: landingPanics, frame: fullResend(), text: "n"},
		{name: "the commit drains", limit: 1, set: func(t *testing.T, r *stagedRoom) {
			require.NoError(t, ApplyUpdateV1(r.Doc, updateDeleting(map[ClientID][]DeleteRange{10: {{Clock: 0, Len: 1}}}), "load"))
			landingPanics(t, r)
		}, frame: n1, text: "", drained: true},
		{name: "the last of two commits panics", limit: 1, set: func(_ *testing.T, r *stagedRoom) {
			commits := 0
			r.OnUpdate(func(_ []byte, origin any) {
				if origin != "page" {
					return
				}
				if commits++; commits == 2 {
					panic(errPanic)
				}
			})
		}, frame: fullResend(), text: "nmxy"},
		{name: "nothing commits", limit: 1, set: func(t *testing.T, r *stagedRoom) {
			r.land = func(any) error { return errCheckRefused }
			require.NoError(t, r.page(n1))
			landingPanics(t, r)
			r.SetGuardedRetry(func(any, uint64) bool { return true })
		}, held: n1, frame: fullResend(), text: "n"},
		{name: "a retry lands one message before another's landing panics", limit: 2, set: func(t *testing.T, r *stagedRoom) {
			require.NoError(t, r.page(craftedUpdate(follows(ID{Client: 30}, stagedN1, "k"))))
			r.land = func(any) error { return errCheckRefused }
			require.NoError(t, r.page(n1))
			r.land = func(message any) error {
				switch message {
				case "rest":
					return &HeldMessagesError{Messages: []GuardedMessage{messageOf("M", 20, ClockRange{0, 1}), messageOf("K", 30, ClockRange{0, 1})}}
				case "K":
					panic(errPanic)
				}
				return nil
			}
			r.SetGuardedRetry(func(any, uint64) bool { return true })
		}, held: n1, frame: fullResend(), text: "nm"},
		{name: "the document applies frames whole", limit: 1, set: func(t *testing.T, r *stagedRoom) {
			r.SetStagedReplay(nil)
			landingPanics(t, r)
		}, frame: n1, text: "n"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, peer := newStagedRoom(c.limit), New()
			require.NoError(t, r.page(waitingM()))
			c.set(t, r)
			if c.held != nil {
				require.NoError(t, ApplyUpdateV1(peer, c.held, nil))
			}
			r.OnGuardedCommit(func(update []byte, _ any) { require.NoError(t, ApplyUpdateV1(peer, update, nil)) })

			out := ApplyOutcome{Integrated: c.frame, Drained: true}
			assert.PanicsWithValue(t, errPanic, func() {
				_ = ApplyUpdateV1OutcomeInto(r.Doc, c.frame, "page", &out)
			})

			assert.Equal(t, c.drained, out.Drained)
			assert.Equal(t, c.held == nil, out.Integrated != nil)
			if out.Integrated != nil {
				require.NoError(t, ApplyUpdateV1(peer, out.Integrated, nil))
			}
			assert.Equal(t, c.text, r.text())
			assert.Equal(t, c.text, peer.GetText("t").ToString())
			assert.Equal(t, r.StateVector(), peer.StateVector())
		})
	}
}
