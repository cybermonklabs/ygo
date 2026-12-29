package crdt

import (
	"errors"
	"fmt"
	"testing"
)

// checkCompositionClock decodes the wire structs, not just the integrated
// state vector: an accidentally encoded guarded suffix would only park in a
// fresh replica and would be invisible to a state-vector-only assertion.
func checkCompositionClock(t *testing.T, label string, update []byte, id ID, want bool) {
	t.Helper()
	if len(update) == 0 {
		if want {
			t.Fatalf("%s: missing %v in empty update", label, id)
		}
		return
	}
	structs, _, err := decodeStructsV1(New(), update)
	if err != nil {
		t.Fatalf("%s: %v", label, err)
	}
	found := false
	for _, item := range structs[id.Client] {
		found = found || item.ID.Clock <= id.Clock && id.Clock < item.ID.Clock+item.Content.Len()
	}
	if found != want {
		t.Fatalf("%s: contains %v = %t, want %t", label, id, found, want)
	}
}

func checkGuardedCompositionEncodes(t *testing.T, d *Doc, guarded, ordinary bool) {
	t.Helper()
	encodes := map[string][]byte{
		"V1":    EncodeStateAsUpdateV1(d, nil),
		"Clone": EncodeStateAsUpdateV1(d.Clone(), nil),
	}
	v2, err := UpdateV2ToV1(EncodeStateAsUpdateV2(d, nil))
	if err != nil {
		t.Fatal(err)
	}
	encodes["V2"] = v2
	log := d.OpenUpdateLog()
	d.Transact(func(*Transaction) {})
	base, _ := log.Drain()
	log.Close()
	encodes["log base"] = base
	pieces, err := SplitStateAsUpdateV1(d, nil, 20)
	if err != nil {
		t.Fatal(err)
	}
	seenGuarded, seenOrdinary := false, false
	for i, piece := range pieces {
		structs, _, err := decodeStructsV1(New(), piece)
		if err != nil {
			t.Fatalf("split piece %d: %v", i, err)
		}
		for client, items := range structs {
			for _, item := range items {
				contains := item.ID.Clock <= 1 && 1 < item.ID.Clock+item.Content.Len()
				if client == 10 && contains {
					seenGuarded = true
					if !guarded {
						t.Fatalf("split piece %d contains guarded clock", i)
					}
				}
				if client == 20 && contains {
					seenOrdinary = true
				}
			}
		}
	}
	if seenGuarded != guarded || seenOrdinary != ordinary {
		t.Fatalf("split clocks guarded=%t ordinary=%t, want %t/%t", seenGuarded, seenOrdinary, guarded, ordinary)
	}
	for label, update := range encodes {
		checkCompositionClock(t, label, update, ID{Client: 10, Clock: 1}, guarded)
		checkCompositionClock(t, label, update, ID{Client: 20, Clock: 1}, ordinary)
	}
}

func TestUnit_GuardedParking_ARefusedOrdinaryDrainLeavesGuardedBytesOutOfTheOutcome(t *testing.T) {
	for _, parkedOut := range []bool{false, true} {
		for _, discard := range []bool{false, true} {
			t.Run(fmt.Sprintf("parked-out=%t/discard=%t", parkedOut, discard), func(t *testing.T) {
				p, ordinary := guardedPair(t, 30, "ordinary")
				_, guarded := guardedPair(t, 10, "guarded")
				d := newJudgedParkingDoc()
				d.SetParkedOutOfState(parkedOut)
				d.SetDiscardRefusedDrain(discard)
				judgedApply(t, d, ordinary, "load")
				d.SetApplyCheck(func(_ any, v *ApplyView) error {
					if v.Drained() {
						return errCheckRefused
					}
					return nil
				})
				mixed, err := MergeUpdatesV1(p, guarded)
				if err != nil {
					t.Fatal(err)
				}
				out, err := ApplyUpdateV1Outcome(d, mixed, "page")
				if !errors.Is(err, ErrApplyCheckDrain) || !out.Parked || out.Held || out.Drained || len(out.Integrated) == 0 || len(out.Landed) == 0 {
					t.Fatalf("out=%+v err=%v", out, err)
				}
				checkCompositionClock(t, "partial Landed", out.Landed, ID{Client: 10, Clock: 1}, false)
				checkCompositionClock(t, "partial Integrated", out.Integrated, ID{Client: 10, Clock: 1}, false)
				if stats := d.PendingStats(); stats.Guarded != 1 || stats.Items != map[bool]int{false: 1, true: 0}[discard] {
					t.Fatalf("pending after ordinary refused drain: %+v", stats)
				}
			})
		}
	}
}

func TestUnit_GuardedParking_ApplyReportCountsGuardedStructsButNotTheirStateBytes(t *testing.T) {
	for _, parkedOut := range []bool{false, true} {
		t.Run(fmt.Sprintf("parked-out=%t", parkedOut), func(t *testing.T) {
			p, u := guardedPair(t, 10, "U")
			d := newJudgedParkingDoc()
			d.SetParkedOutOfState(parkedOut)
			type row struct {
				origin any
				report ApplyReport
			}
			var reports []row
			d.SetApplyReport(func(origin any, report ApplyReport) { reports = append(reports, row{origin, report}) })
			before := len(EncodeStateAsUpdateV1(d, nil))
			judgedApply(t, d, u, "page")
			if len(reports) != 1 || reports[0].report.Structs != 1 || reports[0].report.StateBytes != 0 || len(EncodeStateAsUpdateV1(d, nil)) != before {
				t.Fatalf("guarded park reports=%+v", reports)
			}
			reports = nil
			d.SetJudgedOrigins(func(any) bool { return true })
			judgedApply(t, d, p, "supply")
			if len(reports) != 2 || reports[0].origin != "supply" || reports[0].report.Structs != 2 {
				t.Fatalf("supplying reports=%+v", reports)
			}
			if _, landing := reports[1].origin.(*GuardedLanding); !landing || reports[1].report.StateBytes <= 0 || reports[1].report.Structs != d.StructCount() {
				t.Fatalf("landing report=%+v count=%d", reports[1], d.StructCount())
			}
		})
	}
}

// A refused ordinary drain in a judged landing leaves that landing standing.
// It follows the ordinary discard setting and reports its discarded senders
// on the landing's apply state, without refusing or retrying guarded items.
func TestUnit_GuardedLanding_ARefusedDrainFollowsTheDiscardSetting(t *testing.T) {
	for _, parkedOut := range []bool{false, true} {
		for _, discard := range []bool{false, true} {
			for _, named := range []bool{false, true} {
				t.Run(fmt.Sprintf("parked-out=%t/discard=%t/named=%t", parkedOut, discard, named), func(t *testing.T) {
					p, u, del := parkedDeleteUpdates(t)
					q := encodeStructStoreV1(map[ClientID][]*Item{10: {{ID: ID{Client: 10, Clock: 2}, Origin: &ID{Client: 10, Clock: 1}, Content: NewContentString("Q")}}}, newDeleteSet(), nil)
					d := newJudgedParkingDoc()
					d.SetParkedOutOfState(parkedOut)
					d.SetDiscardRefusedDrain(discard)
					judgedApply(t, d, u, "page")
					judgedApply(t, d, q, "struct-sender")
					judgedApply(t, d, del, "delete-sender")
					// With no selector the landing and its ordinary drain
					// are judged, each by its own journal.
					d.SetJudgedOrigins(nil)
					landingChecks, drainChecks, dropped := 0, 0, 0
					d.OnGuardedRefused(func([]ID, error) { dropped++ })
					d.SetApplyCheck(func(o any, v *ApplyView) error {
						if _, landing := o.(*GuardedLanding); !landing {
							return nil
						}
						if v.Drained() {
							drainChecks++
							if named {
								return &RefusedItemsError{Items: []ID{{Client: 10, Clock: 2}}, Cause: errCheckRefused}
							}
							return errCheckRefused
						}
						landingChecks++
						inserted := v.Inserted(d.share["t"])
						if len(inserted) != 1 || inserted[0].ID.Clock != 1 {
							t.Errorf("landing check saw ordinary content: %+v", inserted)
						}
						return nil
					})
					budgets, firstCallback, secondCallback := 0, 0, 0
					d.SetApplyBudget(func(o any) ApplyBudget {
						b := noApplyBudget
						if _, landing := o.(*GuardedLanding); landing {
							budgets++
							n := budgets
							b.Integrated = func() {
								if n == 1 {
									firstCallback++
								} else {
									secondCallback++
								}
							}
						}
						return b
					})
					var state *boundedApplyState
					d.OnAfterTransaction(func(txn *Transaction) {
						if _, landing := txn.Origin.(*GuardedLanding); landing {
							state = txn.boundedApply
						}
					})
					log := d.OpenUpdateLog()
					defer log.Close()
					judgedApply(t, d, p, "load")
					wantPending := 1
					if discard {
						wantPending = 0
					}
					if s := d.PendingStats(); s.Guarded != 0 || s.Items != wantPending || s.DeleteRanges != wantPending {
						t.Fatalf("after refused drain: %+v", s)
					}
					if d.GetText("t").ToString() != "PU" || landingChecks != 1 || drainChecks != 1 || dropped != 0 {
						t.Fatalf("landing=%d drain=%d dropped=%d text=%q", landingChecks, drainChecks, dropped, d.GetText("t").ToString())
					}
					if budgets != 2 || firstCallback != 1 || secondCallback != 0 {
						t.Fatalf("budgets=%d landing callback=%d drain callback=%d", budgets, firstCallback, secondCallback)
					}
					if state == nil || !errors.Is(state.drainRefused, ErrApplyCheckDrain) || state.drainTakenBack != discard {
						t.Fatalf("landing lost the drain result: %+v", state)
					}
					if discard {
						if state.discardedStructs != 1 || state.discardedRanges != 1 || len(state.discardedSenders) != 2 {
							t.Fatalf("discard accounting: %+v", state)
						}
						seen := map[any]bool{}
						for _, sender := range state.discardedSenders {
							seen[sender] = true
						}
						if !seen["struct-sender"] || !seen["delete-sender"] {
							t.Fatalf("discarded senders=%v", state.discardedSenders)
						}
					}
					requireDrainLinksSound(t, d)
					_, rows := log.Drain()
					if len(rows) != 2 || rows[0].Origin != "load" {
						t.Fatalf("logged rows=%+v", rows)
					}
					landing, ok := rows[1].Origin.(*GuardedLanding)
					if !ok || len(landing.Update) == 0 || &landing.Update[0] != &rows[1].Update[0] {
						t.Fatal("the one landing commit must publish its own logged update")
					}
					checkCompositionClock(t, "landing", landing.Update, ID{Client: 10, Clock: 2}, false)
				})
			}
		}
	}
}

func TestUnit_GuardedLanding_StateBytesIncludesTheOrdinaryDrain(t *testing.T) {
	for _, judged := range []bool{false, true} {
		for _, deletes := range []bool{false, true} {
			t.Run(fmt.Sprintf("judged=%t/deletes=%t", judged, deletes), func(t *testing.T) {
				p, u, del := parkedDeleteUpdates(t)
				q := encodeStructStoreV1(map[ClientID][]*Item{10: {{ID: ID{Client: 10, Clock: 2}, Origin: &ID{Client: 10, Clock: 1}, Content: NewContentString("ordinary")}}}, newDeleteSet(), nil)
				// P is stored; U and its ordinary dependents wait. Restoring
				// the ready U captures one landing's report without a supply.
				d := newJudgedParkingDoc()
				d.SetParkedOutOfState(true)
				judgedApply(t, d, p, "load")
				judgedApply(t, d, q, "load")
				if deletes {
					judgedApply(t, d, del, "load")
				}
				if judged {
					d.SetJudgedOrigins(nil)
				}
				before := len(EncodeStateAsUpdateV1(d, nil))
				var reports []ApplyReport
				d.SetApplyReport(func(_ any, r ApplyReport) { reports = append(reports, r) })
				if err := d.ApplyGuardedUpdateV1(u); err != nil {
					t.Fatal(err)
				}
				growth := len(EncodeStateAsUpdateV1(d, nil)) - before
				if len(reports) != 1 || reports[0].StateBytes != growth || reports[0].Structs != d.StructCount() {
					t.Fatalf("reports=%+v growth=%d structs=%d", reports, growth, d.StructCount())
				}
				if d.PendingStats().Guarded != 0 || d.PendingStats().Items != 0 || d.PendingStats().DeleteRanges != 0 {
					t.Fatalf("pending=%+v", d.PendingStats())
				}
			})
		}
	}
}

// A refused attempt of a landing splits text the document holds, and scans it.
// Neither is the next attempt's, whose report still counts its own splits and
// what its unjudged drain lands.
func TestUnit_GuardedLanding_StateBytesLeavesOutARefusedAttempt(t *testing.T) {
	inside := &Item{ID: ID{Client: 20}, Origin: &ID{Client: 5}, OriginRight: &ID{Client: 5, Clock: 1}, Content: NewContentString("y")}
	after := &Item{ID: ID{Client: 20}, Origin: &ID{Client: 5, Clock: 1}, Content: NewContentString("y")}
	for _, tc := range []struct {
		name    string
		lands   *Item
		drained bool
		text    string
	}{
		{"lands in the same split", inside, false, "ayb"},
		{"lands elsewhere", after, false, "aby"},
		{"lands elsewhere and drains", after, true, "abyz"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newJudgedParkingDoc()
			d.SetParkedOutOfState(true)
			judgedApply(t, d, craftedUpdate(rootItem(ID{Client: 5}, "t", nil, NewContentString("ab"))), "load")
			if tc.drained {
				judgedApply(t, d, craftedUpdate(&Item{ID: ID{Client: 30}, Origin: &ID{Client: 20}, Content: NewContentString("z")}), "load")
			}
			checks := 0
			d.SetApplyCheck(func(_ any, v *ApplyView) error {
				checks++
				if checks == 1 {
					return &RefusedItemsError{Items: []ID{{Client: 10}}, Cause: errCheckRefused}
				}
				return nil
			})
			var reports []ApplyReport
			d.SetApplyReport(func(_ any, r ApplyReport) { reports = append(reports, r) })
			before := stateLen(d)
			refused := &Item{ID: ID{Client: 10}, Origin: &ID{Client: 5}, Content: NewContentString("x")}
			if err := d.ApplyGuardedUpdateV1(craftedUpdate(refused, tc.lands)); err != nil {
				t.Fatal(err)
			}
			if got := d.GetText("t").ToString(); checks != 2 || got != tc.text {
				t.Fatalf("checks=%d text=%q, want %q", checks, got, tc.text)
			}
			if growth := stateLen(d) - before; len(reports) != 1 || reports[0].StateBytes != growth {
				t.Fatalf("reports=%+v growth=%d", reports, growth)
			}
			if stats := d.PendingStats(); stats.Guarded != 0 || stats.Items != 0 {
				t.Fatalf("pending=%+v", stats)
			}
		})
	}
}
