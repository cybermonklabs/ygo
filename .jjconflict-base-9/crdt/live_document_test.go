package crdt

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestViewReadsBesideTransactions(t *testing.T) {
	doc := New()
	text, m := doc.GetText("counter"), doc.GetMap("counter map")
	set := func(txn *Transaction, n int) {
		text.Delete(txn, 0, text.Len())
		text.Insert(txn, 0, strconv.Itoa(n), nil)
		m.Set(txn, "n", n)
	}
	doc.Transact(func(txn *Transaction) { set(txn, 0) })

	var wg sync.WaitGroup
	const iterations = 120
	start := make(chan struct{})
	for w := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := range iterations {
				doc.Transact(func(txn *Transaction) { set(txn, w*iterations+i+1) })
			}
		}()
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range iterations {
				doc.View(func(v *ApplyView) {
					a := v.TextString(text)
					runtime.Gosched()
					b, ok := v.MapGet(m, "n")
					if !ok || a != fmt.Sprint(b) {
						t.Errorf("one view read text %q and map (%v, %t)", a, b, ok)
					}
				})
			}
		}()
	}
	close(start)
	wg.Wait()
}

func TestViewRefusesAReadAfterItReturns(t *testing.T) {
	doc := New()
	text := doc.GetText("text")
	var retained *ApplyView
	var copied ApplyView
	doc.View(func(v *ApplyView) {
		retained, copied = v, *v
		require.Empty(t, v.TextString(text))
	})
	for _, read := range []func(){
		func() { retained.TextString(text) },
		func() { retained.Clone() },
		func() { retained.EncodeStateAsUpdateV1() },
		func() { retained.StateVector() },
		func() { copied.TextString(text) },
	} {
		requirePanics(t, "read after", read)
	}
	foreign := New().GetText("text")
	doc.View(func(v *ApplyView) {
		requirePanics(t, "reads only the document", func() { v.TextString(foreign) })
	})
}

func TestViewRefusesAGoroutineReadAfterItReturns(t *testing.T) {
	doc := New()
	text := doc.GetText("text")
	views := make(chan ApplyView)
	returned := make(chan struct{})
	panicked := make(chan any)
	go func() {
		view := <-views
		// Probe liveness without reading document data. This check is not
		// ordered against expiry and may panic if the callback has returned.
		func() {
			defer func() { _ = recover() }()
			view.Drained()
		}()
		<-returned
		defer func() { panicked <- recover() }()
		view.TextString(text)
	}()
	doc.View(func(view *ApplyView) { views <- *view })
	close(returned)
	require.Contains(t, fmt.Sprint(<-panicked), "read after")
}

func TestViewCopiesWhileAWriterWaits(t *testing.T) {
	doc := newSpeculativeFixture()
	text, m, xml := doc.GetText("text"), doc.GetMap("map"), doc.GetXmlFragment("xml")
	clone := doc.Clone()
	wantClone, wantEncoded := clone.EncodeStateAsUpdate(), doc.EncodeStateAsUpdate()
	wantVector, wantDeletes := doc.StateVector(), DeleteSetFromDoc(doc)
	type snapshot struct {
		clone   *Doc
		encoded []byte
		vector  StateVector
		text    []Delta
		entries map[string]any
		attrs   map[string]any
		child   string
	}
	got := make(chan snapshot, 1)
	writerDone := make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	go doc.View(func(v *ApplyView) {
		go func() {
			doc.Transact(func(txn *Transaction) { m.Set(txn, "writer", true) })
			close(writerDone)
		}()
		// With this view's RLock held, TryRLock can fail only once the
		// writer has arrived. Merely starting the goroutine isn't enough.
		for doc.mu.TryRLock() {
			doc.mu.RUnlock()
			if ctx.Err() != nil {
				return
			}
			runtime.Gosched()
		}
		element := v.XMLChildren(xml)[0].(*YXmlElement)
		got <- snapshot{
			clone:   v.Clone(),
			encoded: v.EncodeStateAsUpdateV1(),
			vector:  v.StateVector(),
			text:    v.TextDelta(text),
			entries: v.MapEntries(m),
			attrs:   v.XMLAttributes(element),
			child:   v.TextString(&v.XMLChildren(element)[0].(*YXmlText).YText),
		}
	})
	select {
	case s := <-got:
		require.Equal(t, wantClone, s.clone.EncodeStateAsUpdate())
		require.Equal(t, wantEncoded, s.encoded)
		require.Equal(t, wantVector, s.vector)
		require.Equal(t, wantVector, s.clone.StateVector())
		require.Equal(t, wantDeletes, DeleteSetFromDoc(s.clone))
		require.Equal(t, clone.GetText("text").ToDelta(), s.text)
		require.Equal(t, clone.GetMap("map").Entries(), s.entries)
		require.Equal(t, map[string]any{"kind": "seed"}, s.attrs)
		require.Equal(t, "seed child", s.child)
	case <-ctx.Done():
		t.Fatal("view could not copy the document while a writer waited")
	}
	select {
	case <-writerDone:
		require.True(t, m.Has("writer"))
	case <-ctx.Done():
		t.Fatal("writer did not commit after the view ended")
	}
}

func TestCommitNoteSeesEveryCommit(t *testing.T) {
	peer := New(WithClientID(11))
	first := captureLocalUpdate(peer, func(txn *Transaction) { txn.GetText("text").Insert(txn, 0, "a", nil) })
	second := captureLocalUpdate(peer, func(txn *Transaction) { txn.GetText("text").Insert(txn, 1, "b", nil) })
	v2, err := UpdateV1ToV2(first)
	require.NoError(t, err)
	refusal := errors.New("refused by check")
	var secondFormat []byte
	type note struct {
		text  string
		local bool
	}
	for _, tc := range []struct {
		name  string
		setup func(*testing.T, *Doc)
		run   func(*testing.T, *Doc)
		want  []note
	}{
		{"local", nil, func(t *testing.T, d *Doc) {
			require.NoError(t, d.TransactContextE(context.Background(), func(txn *Transaction) error {
				txn.GetText("text").Insert(txn, 0, "a", nil)
				return nil
			}))
		}, []note{{"a", true}}},
		{"remote V1", nil, func(t *testing.T, d *Doc) {
			require.NoError(t, d.ApplyUpdate(first))
		}, []note{{"a", false}}},
		{"remote V2", nil, func(t *testing.T, d *Doc) {
			require.NoError(t, ApplyUpdateV2(d, v2, "remote"))
		}, []note{{"a", false}}},
		{"drain", func(t *testing.T, d *Doc) {
			require.NoError(t, d.ApplyUpdate(second))
			require.Equal(t, 1, d.PendingStats().Items)
		}, func(t *testing.T, d *Doc) {
			require.NoError(t, d.ApplyUpdate(first))
			require.Zero(t, d.PendingStats().Items)
		}, []note{{"ab", false}}},
		{"park only", nil, func(t *testing.T, d *Doc) {
			require.NoError(t, d.ApplyUpdate(second))
			require.Equal(t, 1, d.PendingStats().Items)
		}, []note{{"", false}}},
		{"format cleanup", func(t *testing.T, d *Doc) {
			d.Transact(func(txn *Transaction) { txn.GetText("text").Insert(txn, 0, "ab", nil) })
			a := d.Clone(WithClientID(12))
			b := d.Clone(WithClientID(13))
			format := func(txn *Transaction) { txn.GetText("text").Format(txn, 0, 2, Attributes{"bold": true}) }
			require.NoError(t, d.ApplyUpdate(captureLocalUpdate(a, format)))
			secondFormat = captureLocalUpdate(b, format)
		}, func(t *testing.T, d *Doc) {
			require.NoError(t, d.ApplyUpdate(secondFormat))
		}, []note{{"ab", false}, {"ab", true}}},
		{"refused apply", func(_ *testing.T, d *Doc) {
			d.SetApplyCheck(func(any, *ApplyView) error { return refusal })
		}, func(t *testing.T, d *Doc) {
			require.ErrorIs(t, d.ApplyUpdate(first), refusal)
		}, nil},
		{"no-op", nil, func(_ *testing.T, d *Doc) { d.Transact(func(*Transaction) {}) }, nil},
		{"speculate", nil, func(t *testing.T, d *Doc) {
			u, err := d.Speculate(12, [][]byte{first}, func(txn *Transaction) error {
				txn.GetText("text").Insert(txn, 1, "c", nil)
				return nil
			})
			require.NoError(t, err)
			require.NotEmpty(t, u)
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := New(WithClientID(21))
			text := d.GetText("text")
			if tc.setup != nil {
				tc.setup(t, d)
			}
			logs := []*UpdateLog{d.OpenUpdateLog(), d.OpenUpdateLog()}
			var notes []note
			d.SetCommitNote(func(txn *Transaction, v *ApplyView) any {
				n := note{v.TextString(text), txn.Local}
				notes = append(notes, n)
				return n
			})
			tc.run(t, d)
			require.Equal(t, tc.want, notes)
			for _, log := range logs {
				_, entries := log.Drain()
				require.Len(t, entries, len(tc.want))
				for i, entry := range entries {
					require.Equal(t, tc.want[i], entry.Note)
					if tc.name == "park only" {
						require.NotEmpty(t, entry.Parked)
					}
				}
			}
		})
	}

	t.Run("parked delete without new clocks", func(t *testing.T) {
		var notes int
		d := New(WithCommitNote(func(*Transaction, *ApplyView) any { notes++; return notes }))
		log := d.OpenUpdateLog()
		defer log.Close()
		u := parkedDeletes(12, 2)
		require.NoError(t, d.ApplyUpdate(u))
		require.NoError(t, d.ApplyUpdate(u))
		require.Equal(t, 1, notes)
		_, entries := log.Drain()
		require.Len(t, entries, 2) // The existing log also records the replay.
		require.Equal(t, 1, entries[0].Note)
		require.Nil(t, entries[1].Note)
	})

	t.Run("parked GC span grows without an append", func(t *testing.T) {
		var notes int
		d := New(WithCommitNote(func(*Transaction, *ApplyView) any { notes++; return notes }))
		log := d.OpenUpdateLog()
		defer log.Close()
		gc := func(clock uint64) []byte {
			return craftedUpdate(&Item{ID: ID{Client: 12, Clock: clock}, Content: NewContentDeleted(2), Deleted: true})
		}
		require.NoError(t, d.ApplyUpdate(gc(10)))
		require.NoError(t, d.ApplyUpdate(gc(11)))
		require.Equal(t, 1, d.PendingStats().Items)
		require.Equal(t, 2, notes)
		_, entries := log.Drain()
		require.Len(t, entries, 2)
		require.Equal(t, 2, entries[1].Note)
		require.NotEmpty(t, entries[1].Parked)
	})

	t.Run("option without an update log", func(t *testing.T) {
		calls := 0
		d := New(WithCommitNote(func(*Transaction, *ApplyView) any { calls++; return nil }))
		require.NoError(t, d.ApplyUpdate(second))
		require.Equal(t, 1, calls)
		d.SetCommitNote(nil)
		require.NoError(t, d.ApplyUpdate(first))
		require.Equal(t, 1, calls)
	})
}

func captureLocalUpdate(d *Doc, fn func(*Transaction)) []byte {
	var update []byte
	unsubscribe := d.OnUpdate(func(bytes []byte, _ any) { update = bytes })
	defer unsubscribe()
	d.Transact(fn)
	return update
}
