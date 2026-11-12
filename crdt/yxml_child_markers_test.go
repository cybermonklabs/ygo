package crdt

import (
	"bytes"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"testing"
)

func TestXmlChildMarkersMatchTheColdWalk(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"fragment", "element"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			build := func(cold bool) (*Doc, *YXmlFragment) {
				doc := New(WithClientID(1))
				root := doc.GetXmlFragment("root")
				if name == "element" {
					el := NewYXmlElement("p")
					doc.Transact(func(txn *Transaction) {
						root.InsertElement(txn, 0, el)
						el.SetAttribute(txn, "", "empty-key")
						el.SetAttribute(txn, "class", "test")
					})
					root = &el.YXmlFragment
				}
				root.disableMarkers = cold
				return doc, root
			}
			warmDoc, warm := build(false)
			coldDoc, cold := build(true)

			step := 0
			apply := func(edit func(*Transaction, *YXmlFragment)) {
				warmDoc.Transact(func(txn *Transaction) { edit(txn, warm) })
				coldDoc.Transact(func(txn *Transaction) { edit(txn, cold) })
				assertSameXMLChildItems(t, step, warm.Children(), cold.Children())
				step++
			}
			insert := func(index, count, parity int) {
				apply(func(txn *Transaction, f *YXmlFragment) {
					f.Insert(txn, index, xmlChildTestNodes(count, parity)...)
				})
			}
			remove := func(index, count int) {
				apply(func(txn *Transaction, f *YXmlFragment) { f.Delete(txn, index, count) })
			}

			insert(0, 32, 0)
			insert(40, 2, 1) // Append beyond the live end.
			insert(-1, 1, 0) // Preserve the attached negative-index behavior.
			insert(18, 1, 1)
			// The lookup at 18 above caches an item that survives this delete
			// but moves two positions to the left. The next insert resolves at
			// 18 again so it uses that marker even if its index is stale.
			remove(14, 2)
			insert(18, 1, 0)

			rng := rand.New(rand.NewPCG(78, 123))
			for range 300 {
				n := warm.Len()
				if n > 0 && rng.IntN(2) == 0 {
					index := rng.IntN(n)
					length := 1
					if rng.IntN(2) == 0 {
						length += rng.IntN(5)
					}
					remove(index, length)
					insert(min(index+rng.IntN(3), warm.Len()), 1, rng.IntN(2))
				} else {
					insert(rng.IntN(n+1), 1+rng.IntN(3), rng.IntN(2))
				}
			}

			assertSameXMLChildEncoding(t, warmDoc, coldDoc)
		})
	}
}

func assertSameXMLChildItems(t *testing.T, step int, got, want []XMLNode) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("step %d: got %d children, want %d", step, len(got), len(want))
	}
	for i, child := range got {
		gotID := child.baseXMLType().item.ID
		wantID := want[i].baseXMLType().item.ID
		if gotID != wantID || reflect.TypeOf(child) != reflect.TypeOf(want[i]) {
			t.Fatalf("step %d, child %d: got %T %v, want %T %v", step, i, child, gotID, want[i], wantID)
		}
	}
}

func assertSameXMLChildEncoding(t *testing.T, warm, cold *Doc) {
	t.Helper()
	got, want := EncodeStateAsUpdateV1(warm, nil), EncodeStateAsUpdateV1(cold, nil)
	if !bytes.Equal(got, want) {
		t.Fatalf("V1 update differs with markers enabled: got %d bytes, want %d identical bytes", len(got), len(want))
	}
}

func xmlChildTestNodes(count, parity int) []XMLNode {
	nodes := make([]XMLNode, count)
	for i := range nodes {
		if (i+parity)%2 == 0 {
			nodes[i] = NewYXmlElement("span")
		} else {
			nodes[i] = NewYXmlText()
		}
	}
	return nodes
}

func TestXmlChildIterationAllocatesNoSlice(t *testing.T) {
	// Not parallel: the test sets a package-wide search hook and calls AllocsPerRun.
	doc := New(WithClientID(1), WithGC(false))
	root := doc.GetXmlFragment("root")
	el := NewYXmlElement("p")
	elChildren := xmlChildTestNodes(2, 1)
	el.Insert(nil, 0, elChildren...)
	assertXMLChildIteration(t, el.EachChild, el.Children(), elChildren)

	rootChildren := xmlChildTestNodes(1000, 0)
	doc.Transact(func(txn *Transaction) {
		root.Insert(txn, 0, rootChildren...)
		root.Delete(txn, 10, 1)
		root.InsertElement(txn, 10, el)
		el.SetAttribute(txn, "class", "test")
		assertXMLChildIteration(t, el.EachChild, el.Children(), elChildren)
	})
	rootChildren[10] = el
	assertXMLChildIteration(t, root.EachChild, root.Children(), rootChildren)

	xmlChildSearchStep = func() { t.Fatal("EachChild used a positional lookup") }
	t.Cleanup(func() { xmlChildSearchStep = nil })
	if allocs := testing.AllocsPerRun(20, func() {
		root.EachChild(func(_ int, _ XMLNode) bool { return true })
	}); allocs != 0 {
		t.Fatalf("EachChild allocated %g times per run, want 0", allocs)
	}
}

func assertXMLChildIteration(t *testing.T, each func(func(int, XMLNode) bool), children, want []XMLNode) {
	t.Helper()
	if !slices.Equal(children, want) {
		t.Fatal("Children() did not return the inserted children in order")
	}
	visited := 0
	each(func(index int, child XMLNode) bool {
		if index != visited || index >= len(want) || child != want[index] {
			t.Fatalf("visit %d: unexpected index %d or child %T", visited, index, child)
		}
		visited++
		return true
	})
	if visited != len(want) {
		t.Fatalf("visited %d children, want %d", visited, len(want))
	}
	visited = 0
	each(func(_ int, _ XMLNode) bool {
		visited++
		return false
	})
	if visited != 1 {
		t.Fatalf("callback returned false but visited %d children, want 1", visited)
	}
}

// TestScatteredXmlReplacementsAreLinear counts linked-list item examinations
// in the child index walks and the delete scan, including skipped items. It
// excludes initial construction, marker slots, and integration or encoding.
func TestScatteredXmlReplacementsAreLinear(t *testing.T) {
	// Not parallel: the measurement sets a package-wide search hook.
	measure := func(runs int, cold bool) int {
		doc := New(WithClientID(1))
		root := doc.GetXmlFragment("root")
		root.disableMarkers = cold
		doc.Transact(func(txn *Transaction) {
			root.Insert(txn, 0, xmlChildTestNodes(2*runs, 0)...)
		})
		steps := 0
		xmlChildSearchStep = func() { steps++ }
		defer func() { xmlChildSearchStep = nil }()
		doc.Transact(func(txn *Transaction) {
			for i := 0; i < 2*runs; i += 2 {
				root.Delete(txn, i, 1)
				root.InsertElement(txn, i, NewYXmlElement("span"))
			}
		})
		return steps
	}

	checkXMLReplacementWork(t, func(runs int) (int, int) {
		return measure(runs, false), measure(runs, true)
	})
}

func TestXmlAttributeUpdatesKeepChildMarkers(t *testing.T) {
	// Not parallel: the measurement sets a package-wide search hook.
	for _, name := range []string{"local", "remote"} {
		t.Run(name, func(t *testing.T) {
			checkXMLReplacementWork(t, func(runs int) (int, int) {
				return measureXMLAttributeReplacements(t, runs, name == "remote")
			})
		})
	}
}

func measureXMLAttributeReplacements(t *testing.T, runs int, remote bool) (warm, cold int) {
	t.Helper()
	build := func(disableMarkers bool) (*Doc, *YXmlElement) {
		doc := New(WithClientID(1))
		root := doc.GetXmlFragment("root")
		el := NewYXmlElement("p")
		el.disableMarkers = disableMarkers
		doc.Transact(func(txn *Transaction) {
			root.InsertElement(txn, 0, el)
			el.Insert(txn, 0, xmlChildTestNodes(2*runs, 0)...)
			el.SetAttribute(txn, "rev", "initial")
		})
		return doc, el
	}
	warmDoc, warmEl := build(false)
	coldDoc, coldEl := build(true)

	var author *Doc
	var authorEl *YXmlElement
	var update []byte
	if remote {
		author = New(WithClientID(2))
		root := author.GetXmlFragment("root")
		if err := author.ApplyUpdate(warmDoc.EncodeStateAsUpdate()); err != nil {
			t.Fatal(err)
		}
		authorEl = root.Children()[0].(*YXmlElement)
		author.OnUpdate(func(u []byte, _ any) { update = u })
	}

	steps := 0
	xmlChildSearchStep = func() { steps++ }
	defer func() { xmlChildSearchStep = nil }()
	replace := func(doc *Doc, el *YXmlElement, index int, rev string) int {
		before := steps
		doc.Transact(func(txn *Transaction) {
			el.Delete(txn, index, 1)
			el.InsertElement(txn, index, NewYXmlElement("span"))
			if !remote {
				el.SetAttribute(txn, "rev", rev)
			}
		})
		if remote {
			if err := doc.ApplyUpdate(update); err != nil {
				t.Fatal(err)
			}
		}
		if got, ok := el.GetAttribute("rev"); !ok || got != rev {
			t.Fatalf("index %d: rev = %q (present: %t), want %q", index, got, ok, rev)
		}
		return steps - before
	}
	for run := range runs {
		rev := strconv.Itoa(run)
		if remote {
			author.Transact(func(txn *Transaction) { authorEl.SetAttribute(txn, "rev", rev) })
		}
		warm += replace(warmDoc, warmEl, 2*run, rev)
		cold += replace(coldDoc, coldEl, 2*run, rev)
		assertSameXMLChildItems(t, run, warmEl.Children(), coldEl.Children())
	}
	assertSameXMLChildEncoding(t, warmDoc, coldDoc)
	return warm, cold
}

func checkXMLReplacementWork(t *testing.T, measure func(runs int) (warm, cold int)) {
	t.Helper()
	const small, large = 64, 512
	warmSmall, coldSmall := measure(small)
	warmLarge, coldLarge := measure(large)
	warmRatio := (float64(warmLarge) / large) / (float64(warmSmall) / small)
	coldRatio := (float64(coldLarge) / large) / (float64(coldSmall) / small)
	t.Logf("markers on: %d items at %d runs, %d items at %d runs (%.2fx work/run)", warmSmall, small, warmLarge, large, warmRatio)
	t.Logf("markers off: %d items at %d runs, %d items at %d runs (%.2fx work/run)", coldSmall, small, coldLarge, large, coldRatio)
	if warmSmall == 0 || warmLarge == 0 || warmRatio > 1.5 {
		t.Fatalf("marker work/run must be positive and grow by at most 1.5x, got %.2fx", warmRatio)
	}
	if coldSmall == 0 || coldRatio <= 1.5 {
		t.Fatalf("cold work/run should grow faster than 1.5x, got %.2fx", coldRatio)
	}
}
