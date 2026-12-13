package crdt

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

const speculativeClient ClientID = 91

func newSpeculativeFixture() *Doc {
	doc := New(WithClientID(1))
	doc.Transact(func(txn *Transaction) {
		text := txn.GetText("text")
		text.Insert(txn, 0, "abcdefghijk", Attributes{"bold": true})
		text.Format(txn, 2, 3, Attributes{"bold": nil})
		text.Delete(txn, 0, 1)
		m := txn.GetMap("map")
		m.Set(txn, "keep", "initial")
		m.Set(txn, "keep", "seed")
		m.Set(txn, "remove", true)
		m.Set(txn, "gone", "old")
		m.Delete(txn, "gone")
		xml := txn.GetXmlFragment("xml")
		outer := NewYXmlElement("section")
		inner := NewYXmlElement("p")
		child := NewYXmlText()
		child.Insert(txn, 0, "seed inner", nil)
		inner.InsertText(txn, 0, child)
		child = NewYXmlText()
		child.Insert(txn, 0, "seed child", nil)
		outer.InsertText(txn, 0, child)
		outer.InsertElement(txn, 1, inner)
		outer.SetAttribute(txn, "kind", "seed")
		xml.InsertElement(txn, 0, outer)
	})
	return doc
}

func speculativePriors(d *Doc) [][]byte {
	peer := d.Clone(WithClientID(speculativeClient))
	return [][]byte{
		captureLocalUpdate(peer, func(txn *Transaction) {
			txt := txn.GetText("text")
			txt.Insert(txn, 3, "prior", Attributes{"italic": true})
			txn.GetMap("map").Set(txn, "keep", "from prior")
		}),
		captureLocalUpdate(peer, func(txn *Transaction) {
			txt := txn.GetText("text")
			txt.Insert(txn, 6, "next", nil)
			txn.GetMap("map").Set(txn, "from prior", true)
		}),
	}
}

func speculativeEdits() []struct {
	name string
	edit func(*Transaction)
} {
	return []struct {
		name string
		edit func(*Transaction)
	}{
		{"format", func(txn *Transaction) {
			txt := txn.GetText("text")
			txt.Format(txn, 1, 6, Attributes{"italic": true})
			txt.Insert(txn, 2, "X", Attributes{"bold": true})
		}},
		{"negated format", func(txn *Transaction) {
			txt := txn.GetText("text")
			txt.Format(txn, 5, 3, Attributes{"bold": nil})
			txt.Insert(txn, 2, "Y", Attributes{"italic": nil, "bold": nil})
		}},
		{"nested XML", func(txn *Transaction) {
			xml := txn.GetXmlFragment("xml")
			outer := xml.Children()[0].(*YXmlElement)
			outer.SetAttribute(txn, "kind", "changed")
			elem := NewYXmlElement("ul")
			item := NewYXmlElement("li")
			text := NewYXmlText()
			text.Insert(txn, 0, "list item", Attributes{"bold": true})
			item.InsertText(txn, 0, text)
			elem.InsertElement(txn, 0, item)
			outer.InsertElement(txn, 1, elem)
		}},
		{"map set overwrite delete", func(txn *Transaction) {
			m := txn.GetMap("map")
			m.Set(txn, "keep", "then overwritten")
			m.Set(txn, "keep", "speculative")
			m.Delete(txn, "remove")
			m.Set(txn, "fresh", "must not survive rollback")
		}},
		{"new roots", func(txn *Transaction) {
			txn.GetMap("speculative map").Set(txn, "k", "v")
			txn.GetText("speculative text").Insert(txn, 0, "new", nil)
			txn.GetArray("speculative empty root")
		}},
		{"split and delete within a text run", func(txn *Transaction) {
			txt := txn.GetText("text")
			txt.Insert(txn, txt.Len()-2, "X", nil)
			txt.Delete(txn, txt.Len()-2, 1)
		}},
		{"delete", func(txn *Transaction) {
			txt := txn.GetText("text")
			txt.Delete(txn, 1, 6)
			xml := txn.GetXmlFragment("xml")
			xml.Delete(txn, 0, 1)
			xml.InsertElement(txn, 0, NewYXmlElement("temp"))
			temp := xml.Children()[0].(*YXmlElement)
			temp.SetAttribute(txn, "deleted", "true")
			child := NewYXmlText()
			temp.InsertText(txn, 0, child)
			child.Insert(txn, 0, "new then deleted", nil)
			xml.Delete(txn, 0, 1)
		}},
	}
}

func TestSpeculateLeavesTheDocumentByteIdentical(t *testing.T) {
	for _, tc := range speculativeEdits() {
		for _, mode := range []string{"no prior", "prior"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				doc := newSpeculativeFixture()
				var prior [][]byte
				if mode == "prior" {
					prior = speculativePriors(doc)
				}
				requireSpeculationRestored(t, doc, func() {
					u, err := doc.Speculate(speculativeClient, prior, func(txn *Transaction) error {
						tc.edit(txn)
						return nil
					})
					require.NoError(t, err)
					require.NotEmpty(t, u)
				})
			})
		}
	}

	for _, mode := range []string{"error", "panic", "invalid prior", "park", "park then drain", "existing queue drains"} {
		t.Run(mode, func(t *testing.T) {
			doc := newSpeculativeFixture()
			prior := speculativePriors(doc)
			if mode == "existing queue drains" {
				require.NoError(t, doc.ApplyUpdate(prior[1]))
				require.Positive(t, doc.PendingStats().Items)
				prior = prior[:1]
			}
			requireSpeculationRestored(t, doc, func() {
				boom := errors.New("speculative failure")
				edit := func(txn *Transaction) error {
					for _, tc := range speculativeEdits() {
						tc.edit(txn)
					}
					if mode == "error" {
						return boom
					}
					if mode == "panic" {
						panic(boom)
					}
					return nil
				}
				switch mode {
				case "panic":
					require.PanicsWithValue(t, boom, func() { _, _ = doc.Speculate(speculativeClient, prior, edit) })
				case "error":
					u, err := doc.Speculate(speculativeClient, prior, edit)
					require.ErrorIs(t, err, boom)
					require.Nil(t, u)
				case "invalid prior":
					u, err := doc.Speculate(speculativeClient, append(prior, []byte{0xff}), func(*Transaction) error {
						panic("callback ran after a failed prior apply")
					})
					require.Error(t, err)
					require.Nil(t, u)
				case "park":
					u, err := doc.Speculate(speculativeClient, prior[1:], edit)
					require.NoError(t, err)
					require.NotEmpty(t, u)
				case "park then drain":
					u, err := doc.Speculate(speculativeClient, [][]byte{prior[1], prior[0]}, edit)
					require.NoError(t, err)
					require.NotEmpty(t, u)
				default:
					u, err := doc.Speculate(speculativeClient, prior, edit)
					require.NoError(t, err)
					require.NotEmpty(t, u)
				}
			})
		})
	}

	t.Run("later transactions use restored positions", func(t *testing.T) {
		doc := newSpeculativeFixture()
		text := doc.GetText("text")
		doc.Transact(func(*Transaction) {
			text.leftNeighbourAt(text.Len() - 2)
		})
		control := newSpeculativeFixture()
		prior := speculativePriors(doc)
		requireSpeculationRestored(t, doc, func() {
			_, err := doc.Speculate(speculativeClient, prior, func(txn *Transaction) error {
				txt := txn.GetText("text")
				txt.Insert(txn, txt.Len()-3, "speculative", Attributes{"italic": true})
				txt.Delete(txn, 2, 3)
				txt.Format(txn, 5, 2, Attributes{"bold": nil})
				return nil
			})
			require.NoError(t, err)
		})
		next := func(txn *Transaction) {
			txt := txn.GetText("text")
			txt.Insert(txn, txt.Len()-2, "next", Attributes{"bold": nil})
			txt.Delete(txn, 1, 3)
			txn.GetMap("map").Set(txn, "fresh", "real value")
		}
		want, got := captureLocalUpdate(control, next), captureLocalUpdate(doc, next)
		require.Equal(t, want, got)
		require.Equal(t, control.EncodeStateAsUpdate(), doc.EncodeStateAsUpdate())
	})

	t.Run("root placeholder remains unopened", func(t *testing.T) {
		doc := newSpeculativeFixture()
		peer := New(WithClientID(33))
		u := captureLocalUpdate(peer, func(txn *Transaction) {
			txn.GetMap("unopened").Set(txn, "k", "old")
		})
		require.NoError(t, doc.ApplyUpdate(u))
		raw := doc.share["unopened"].(*rawType)
		requireSpeculationRestored(t, doc, func() {
			_, err := doc.Speculate(speculativeClient, nil, func(txn *Transaction) error {
				txn.GetMap("unopened").Set(txn, "k", "temporary")
				return nil
			})
			require.NoError(t, err)
		})
		require.Same(t, raw, doc.share["unopened"])
		value, ok := doc.GetMap("unopened").Get("k")
		require.True(t, ok)
		require.Equal(t, "old", value)
	})
}

func requireSpeculationRestored(t *testing.T, doc *Doc, speculate func()) {
	t.Helper()
	before, ds := byteStateOf(doc), DeleteSetFromDoc(doc)
	client, structs := doc.ClientID(), doc.StructCount()
	text, m, xml := doc.GetText("text"), doc.GetMap("map"), doc.GetXmlFragment("xml")
	delta, entries, tree := text.ToDelta(), m.Entries(), xml.ToXML()
	var updateCalls, afterCalls, deepCalls, typeCalls, noteCalls int
	doc.OnUpdate(func([]byte, any) { updateCalls++ })
	doc.OnAfterTransaction(func(*Transaction) { afterCalls++ })
	text.ObserveDeep(func(*Transaction) { deepCalls++ })
	m.ObserveDeep(func(*Transaction) { deepCalls++ })
	xml.observeDeep(func(*Transaction) { deepCalls++ })
	text.Observe(func(YTextEvent) { typeCalls++ })
	doc.SetCommitNote(func(*Transaction, *ApplyView) any { noteCalls++; return nil })
	log := doc.OpenUpdateLog()
	defer log.Close()

	speculate()

	requireByteForByte(t, doc, before)
	require.Equal(t, ds, DeleteSetFromDoc(doc))
	require.Equal(t, client, doc.ClientID())
	require.Equal(t, structs, doc.StructCount())
	require.Equal(t, delta, text.ToDelta())
	require.Equal(t, entries, m.Entries())
	require.False(t, m.Has("fresh"))
	require.NotContains(t, m.itemMap, "fresh")
	for _, root := range []string{"speculative map", "speculative text", "speculative empty root"} {
		require.NotContains(t, doc.share, root)
	}
	require.Equal(t, tree, xml.ToXML())
	require.Equal(t, [5]int{}, [5]int{updateCalls, afterCalls, deepCalls, typeCalls, noteCalls})
	base, edits := log.Drain()
	require.Nil(t, base)
	require.Empty(t, edits)
}

func TestSpeculateWritesWhatACloneWrites(t *testing.T) {
	for _, tc := range speculativeEdits() {
		for _, mode := range []string{"no prior", "prior", "park then drain"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				doc := newSpeculativeFixture()
				clone := doc.Clone(WithClientID(speculativeClient))
				var prior [][]byte
				if mode != "no prior" {
					prior = speculativePriors(doc)
					if mode == "park then drain" {
						prior[0], prior[1] = prior[1], prior[0]
					}
					for _, u := range prior {
						require.NoError(t, clone.ApplyUpdate(u))
					}
					// Ordinary remote applies rotate a local ID whose clock they
					// advance. Speculate explicitly authors fn with the given ID.
					clone.setClientID(speculativeClient)
				}
				want := captureLocalUpdate(clone, tc.edit)
				got, err := doc.Speculate(speculativeClient, prior, func(txn *Transaction) error {
					tc.edit(txn)
					return nil
				})
				require.NoError(t, err)
				require.NotEmpty(t, want)
				require.Equal(t, want, got)
			})
		}
	}
}

func TestSpeculateKeepsAPriorWhenItsDrainExceedsTheScanBound(t *testing.T) {
	base := New(WithClientID(4))
	base.Transact(func(txn *Transaction) { txn.GetText("t").Insert(txn, 0, "L", nil) })
	state := base.EncodeStateAsUpdate()
	peer := New(WithClientID(3))
	require.NoError(t, peer.ApplyUpdate(state))
	fill := captureLocalUpdate(peer, func(txn *Transaction) { txn.GetMap("m").Set(txn, "k", "fill") })
	parked := captureLocalUpdate(peer, func(txn *Transaction) { txn.GetText("t").Insert(txn, 1, "P", nil) })

	const scanLimit = 10
	doc := New(WithClientID(1), WithMaxIntegrateScan(scanLimit))
	require.NoError(t, doc.ApplyUpdate(state))
	// Alternate authors so that Clone does not squash the run the drain scans.
	for i := range 30 {
		doc.setClientID(ClientID(1 + i%2))
		doc.Transact(func(txn *Transaction) {
			text := txn.GetText("t")
			text.Insert(txn, text.Len(), "k", nil)
		})
	}
	require.NoError(t, doc.ApplyUpdate(parked))
	clone := doc.Clone(WithClientID(speculativeClient), WithMaxIntegrateScan(scanLimit))
	requireSpeculateAfterRefusedDrain(t, doc, clone, fill, 1, nil, func(txn *Transaction) {
		m := txn.GetMap("m")
		value, ok := m.getLocked("k")
		require.True(t, ok)
		require.Equal(t, "fill", value)
		m.Set(txn, "k", "local")
	})
}

func TestSpeculateKeepsAPriorWhenItsDrainExceedsTheSplitBudget(t *testing.T) {
	doc := budgetDoc(t, "hello world")
	require.NoError(t, doc.ApplyUpdate(parkedRunAndSplitter()))
	noSplits := func(any) ApplyBudget {
		return ApplyBudget{Decoded: -1, Structs: -1, Bytes: -1, Split: 0}
	}
	doc.SetApplyBudget(noSplits)
	clone := doc.Clone(WithClientID(speculativeClient), WithApplyBudget(noSplits))
	fill := gapStringUpdate(0, "A", nil)
	requireSpeculateAfterRefusedDrain(t, doc, clone, fill, 2, nil, appendSpeculativeText)
}

func TestSpeculateKeepsAPriorWhenTheApplyCheckRefusesItsDrain(t *testing.T) {
	doc := budgetDoc(t, "hello world")
	// The drain deletes the gap filler and splits an existing run. Both
	// changes must be undone before the speculative callback runs.
	require.NoError(t, doc.ApplyUpdate(gapStringUpdate(1, "P", &ID{Client: 1, Clock: 5})))
	require.NoError(t, doc.ApplyUpdate(clockDeleteUpdate(2, 0, 1)))
	check := func(_ any, view *ApplyView) error {
		if view.Drained() {
			return errors.New("refuse the drain")
		}
		return nil
	}
	doc.SetApplyCheck(check)
	clone := doc.Clone(WithClientID(speculativeClient), WithApplyCheck(check))
	fill := gapStringUpdate(0, "A", nil)
	requireSpeculateAfterRefusedDrain(t, doc, clone, fill, 1, ErrApplyCheckDrain, appendSpeculativeText)
	require.Equal(t, 1, doc.PendingStats().DeleteRanges)
}

func TestSpeculateRestoresContentFromADiscardedDrain(t *testing.T) {
	s, doc := discardScenario(t, true)
	before, stats := byteStateOf(doc), doc.PendingStats()
	require.Equal(t, 1, stats.Items)
	require.Equal(t, 1, stats.DeleteRanges)

	var reports, integrated int
	doc.SetApplyReport(func(any, ApplyReport) { reports++ })
	doc.SetApplyBudget(func(any) ApplyBudget {
		budget := noApplyBudget
		budget.Integrated = func() { integrated++ }
		return budget
	})
	got, err := doc.Speculate(speculativeClient, [][]byte{s.y}, func(txn *Transaction) error {
		require.Equal(t, "hello worldy", txn.GetText("t").toStringLocked())
		require.Zero(t, txn.doc.store.pending.heldStructs())
		require.Zero(t, txn.doc.store.pendingDsRanges)
		appendSpeculativeText(txn)
		return nil
	})
	require.NoError(t, err)
	require.NotEmpty(t, got)
	require.Zero(t, reports)
	require.Zero(t, integrated)
	requireByteForByte(t, doc, before)
	require.Equal(t, stats, doc.PendingStats())
	requireDrainLinksSound(t, doc)

	// The real apply can still discard the same content and name its origin.
	discarded := requireDiscarded(t, ApplyUpdateV1(doc, s.y, "honest"), errCheckRefused)
	require.Equal(t, 1, discarded.Structs)
	require.Equal(t, 1, discarded.Ranges)
	require.Equal(t, []any{"attacker"}, discarded.Senders)
	require.Equal(t, 1, reports)
	require.Equal(t, 1, integrated)
	doc.setClientID(speculativeClient)
	require.Equal(t, captureLocalUpdate(doc, appendSpeculativeText), got)
	requireDrainLinksSound(t, doc)
}

func appendSpeculativeText(txn *Transaction) {
	text := txn.GetText("t")
	text.Insert(txn, text.Len(), "Z", nil)
}

func requireSpeculateAfterRefusedDrain(t *testing.T, doc, clone *Doc, fill []byte, parked int, drainErr error, edit func(*Transaction)) {
	t.Helper()
	before, ds := byteStateOf(doc), DeleteSetFromDoc(doc)
	require.Equal(t, parked, doc.PendingStats().Items)
	require.ErrorIs(t, clone.ApplyUpdate(fill), drainErr)
	require.Equal(t, parked, clone.PendingStats().Items)
	requireDrainLinksSound(t, clone)
	want := captureLocalUpdate(clone, edit)
	got, err := doc.Speculate(speculativeClient, [][]byte{fill}, func(txn *Transaction) error {
		require.Equal(t, parked, txn.doc.store.pending.heldStructs())
		edit(txn)
		return nil
	})
	require.NoError(t, err)
	require.NotEmpty(t, want)
	require.Equal(t, want, got)
	requireByteForByte(t, doc, before)
	require.Equal(t, ds, DeleteSetFromDoc(doc))
	requireDrainLinksSound(t, doc)
}

func TestSpeculateRefusesReattachingASubdocFromAPrior(t *testing.T) {
	peer := New(WithClientID(12))
	prior := captureLocalUpdate(peer, func(txn *Transaction) {
		txn.GetMap("m").Set(txn, "sub", New(WithGUID("g1")))
	})
	edit := func(txn *Transaction) {
		m := txn.GetMap("m")
		sub, ok := m.getLocked("sub")
		require.True(t, ok)
		m.Set(txn, "again", sub)
	}

	doc := New(WithClientID(1))
	clone := doc.Clone(WithClientID(speculativeClient))
	require.NoError(t, clone.ApplyUpdate(prior))
	require.PanicsWithValue(t, ErrSubdocAlreadyIntegrated, func() { clone.Transact(edit) })

	before, ds := byteStateOf(doc), DeleteSetFromDoc(doc)
	require.PanicsWithValue(t, ErrSubdocAlreadyIntegrated, func() {
		_, _ = doc.Speculate(speculativeClient, [][]byte{prior}, func(txn *Transaction) error {
			edit(txn)
			return nil
		})
	})
	requireByteForByte(t, doc, before)
	require.Equal(t, ds, DeleteSetFromDoc(doc))
}

func TestSpeculateRestoresParkedQueueAfterRefusedDrainAndMerge(t *testing.T) {
	check := func(_ any, view *ApplyView) error {
		if view.Drained() {
			return errors.New("refuse the drain")
		}
		return nil
	}
	priors := [][]byte{gcStructUpdate(13, 0, 5), gcStructUpdate(12, 8, 5)}
	for _, tc := range []struct {
		name   string
		parked int
		dead   int
	}{
		{name: "merge compacts the queue", parked: 2, dead: 0},
		{name: "merge leaves an empty slot", parked: 3, dead: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := New(WithClientID(1), WithApplyCheck(check))
			require.NoError(t, doc.ApplyUpdate(gcStructUpdate(12, 10, 2)))
			require.NoError(t, doc.ApplyUpdate(gcStructUpdate(13, 5, 1)))
			if tc.parked == 3 {
				require.NoError(t, doc.ApplyUpdate(gcStructUpdate(14, 5, 1)))
			}
			require.Equal(t, tc.parked, doc.PendingStats().Items)
			before, ds := byteStateOf(doc), DeleteSetFromDoc(doc)

			// The first prior fills client 13's gap but its drain is refused.
			// The second parks a range that replaces client 12's old slot.
			got, err := doc.Speculate(speculativeClient, priors, func(txn *Transaction) error {
				queue := txn.doc.store.pending
				require.Equal(t, tc.parked, queue.heldStructs())
				require.Equal(t, tc.dead, queue.dead)
				require.Equal(t, ID{Client: 12, Clock: 8}, queue.items[len(queue.items)-1].ID)
				txn.GetText("t").Insert(txn, 0, "x", nil)
				return nil
			})
			require.NoError(t, err)
			require.NotEmpty(t, got)
			// This also checks that the restored queue can be encoded in V1
			// and V2, including when the temporary queue had an empty slot.
			requireByteForByte(t, doc, before)
			require.Equal(t, ds, DeleteSetFromDoc(doc))
			requireDrainLinksSound(t, doc)
		})
	}
}

func TestSpeculateChecksSplitBudgetWithoutGarbageCollectionBetweenPriors(t *testing.T) {
	const writer ClientID = 5
	oneSplit := WithApplyBudget(func(any) ApplyBudget {
		return ApplyBudget{Decoded: -1, Structs: -1, Bytes: -1, Split: 1}
	})
	doc := New(WithClientID(writer), WithGC(true), oneSplit)
	doc.Transact(func(txn *Transaction) {
		text := NewTextPrelim()
		txn.GetMap("m").Set(txn, "nested", text)
		text.Insert(txn, 0, "abcd", nil)
	})
	// Clock 0 holds the nested type. Both ends of the second delete fall
	// inside its child text run at clocks 1 through 4.
	first := clockDeleteUpdate(writer, 0, 1)
	second := clockDeleteUpdate(writer, 2, 1)
	live := doc.Clone(WithClientID(6), WithGC(true), oneSplit)
	require.NoError(t, live.ApplyUpdate(first))
	require.True(t, live.store.Find(ID{Client: writer, Clock: 1}).isGCOrphan())
	require.NoError(t, live.ApplyUpdate(second))

	before, ds := byteStateOf(doc), DeleteSetFromDoc(doc)
	called := false
	got, err := doc.Speculate(speculativeClient, [][]byte{first, second}, func(*Transaction) error {
		called = true
		return nil
	})
	require.Nil(t, got)
	require.False(t, called)
	require.ErrorIs(t, err, ErrApplyBudget)
	var refused *RefusedUpdateError
	require.ErrorAs(t, err, &refused)
	require.Equal(t, 2, refused.Split)
	requireByteForByte(t, doc, before)
	require.Equal(t, ds, DeleteSetFromDoc(doc))
}
