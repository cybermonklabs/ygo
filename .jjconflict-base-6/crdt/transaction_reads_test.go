package crdt

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// speculateWithin runs doc.Speculate on a goroutine of its own and fails the
// test when it has not returned within a minute, as a read inside fn that
// took the document's lock would leave it. fn must make no require call,
// since it runs off the test's goroutine: it records what it reads, and the
// test checks that once Speculate has returned.
func speculateWithin(t *testing.T, doc *Doc, client ClientID, prior [][]byte, fn func(*Transaction) error, opts ...SpeculateOption) ([]byte, error) {
	t.Helper()
	type result struct {
		update   []byte
		err      error
		panicked any
	}
	done := make(chan result, 1)
	go func() {
		var r result
		defer func() {
			r.panicked = recover()
			done <- r
		}()
		r.update, r.err = doc.Speculate(client, prior, fn, opts...)
	}()
	select {
	case r := <-done:
		require.Nil(t, r.panicked, "Speculate panicked")
		return r.update, r.err
	case <-time.After(time.Minute):
		t.Fatal("Speculate did not return within a minute: a read inside fn took the document's lock")
		return nil, nil
	}
}

// withPriors is a copy of doc, authored by speculativeClient, with prior
// applied: the state Speculate's fn stands on.
func withPriors(t *testing.T, doc *Doc, prior [][]byte) *Doc {
	t.Helper()
	clone := doc.Clone(WithClientID(speculativeClient))
	for _, u := range prior {
		require.NoError(t, clone.ApplyUpdate(u))
	}
	return clone
}

func TestSpeculateReadsTheMapInsideItsFunction(t *testing.T) {
	doc := newSpeculativeFixture()
	prior := speculativePriors(doc)
	want := withPriors(t, doc, prior).GetMap("map").Entries()
	require.Equal(t, "from prior", want["keep"])
	require.Equal(t, true, want["from prior"])
	before := byteStateOf(doc)

	type read struct {
		value any
		ok    bool
	}
	var entries, afterWrites map[string]any
	var keep, missing, written, removed, nested, prelim read
	_, err := speculateWithin(t, doc, speculativeClient, prior, func(txn *Transaction) error {
		m := txn.GetMap("map")
		entries = txn.MapEntries(m)
		keep.value, keep.ok = txn.MapGet(m, "keep")
		missing.value, missing.ok = txn.MapGet(m, "gone")
		m.Set(txn, "keep", "speculative")
		m.Delete(txn, "remove")
		child := NewMapPrelim()
		m.Set(txn, "nested", child)
		child.Set(txn, "inner", "value")
		written.value, written.ok = txn.MapGet(m, "keep")
		removed.value, removed.ok = txn.MapGet(m, "remove")
		nested.value, nested.ok = txn.MapGet(m, "nested")
		afterWrites = txn.MapEntries(m)
		detached := NewMapPrelim()
		detached.Set(txn, "k", 7)
		prelim.value, prelim.ok = txn.MapGet(detached, "k")
		return nil
	})
	require.NoError(t, err)

	require.Equal(t, want, entries, "fn reads the map the priors left")
	require.Equal(t, read{"from prior", true}, keep)
	require.Equal(t, read{nil, false}, missing)
	require.Equal(t, read{"speculative", true}, written, "fn reads its own write")
	require.Equal(t, read{nil, false}, removed, "fn reads its own delete")
	require.True(t, nested.ok)
	require.IsType(t, &YMap{}, nested.value)
	require.Equal(t, map[string]any{"inner": "value"}, afterWrites["nested"])
	require.Equal(t, "speculative", afterWrites["keep"])
	require.NotContains(t, afterWrites, "remove")
	require.Equal(t, read{7, true}, prelim, "a detached map reads its preliminary entries")
	requireByteForByte(t, doc, before)

	t.Run("another document's map", func(t *testing.T) {
		other := New(WithClientID(5)).GetMap("map")
		require.PanicsWithValue(t, "crdt: Transaction.MapGet reads only the transaction's own document", func() {
			doc.Transact(func(txn *Transaction) { txn.MapGet(other, "keep") })
		})
	})
	t.Run("after the commit", func(t *testing.T) {
		var kept *Transaction
		doc.Transact(func(txn *Transaction) { kept = txn })
		require.Panics(t, func() { kept.MapEntries(doc.GetMap("map")) })
	})
}

func TestSpeculateReadsTheStateVectorInsideItsFunction(t *testing.T) {
	for _, mode := range []string{"no prior", "prior", "park then drain", "park"} {
		t.Run(mode, func(t *testing.T) {
			doc := newSpeculativeFixture()
			var prior [][]byte
			switch all := speculativePriors(doc); mode {
			case "prior":
				prior = all
			case "park then drain":
				prior = [][]byte{all[1], all[0]}
			case "park":
				prior = all[1:]
			}
			want := withPriors(t, doc, prior).StateVector()
			before := doc.StateVector()

			var first, second StateVector
			_, err := speculateWithin(t, doc, speculativeClient, prior, func(txn *Transaction) error {
				first = txn.StateVector()
				first[ClientID(12345)] = 1 // a copy: the store does not see it
				txn.GetText("text").Insert(txn, 0, "speculative", nil)
				second = txn.StateVector()
				return nil
			})
			require.NoError(t, err)

			delete(first, ClientID(12345))
			require.Equal(t, want, first, "fn reads the state vector the priors left")
			require.Equal(t, want.Clock(speculativeClient)+uint64(len("speculative")), second.Clock(speculativeClient),
				"fn reads its own write")
			require.Equal(t, before, doc.StateVector())
		})
	}
}

func TestElementAttributeWalkAnswersAsGetAttributeValues(t *testing.T) {
	doc := New(WithClientID(1))
	doc.Transact(func(txn *Transaction) {
		xml := txn.GetXmlFragment("xml")
		for _, name := range []string{"set", "overwritten", "deleted"} {
			xml.InsertElement(txn, xml.Len(), NewYXmlElement(name))
		}
		children := xml.Children()
		set, overwritten, deleted := children[0].(*YXmlElement), children[1].(*YXmlElement), children[2].(*YXmlElement)
		set.SetAttribute(txn, "kind", "set")
		set.SetAttributeValue(txn, "level", 2)
		set.SetAttributeValue(txn, "flag", true)
		overwritten.SetAttribute(txn, "kind", "first")
		overwritten.SetAttribute(txn, "kind", "second")
		overwritten.SetAttributeValue(txn, "level", 1)
		overwritten.SetAttributeValue(txn, "level", 3.5)
		deleted.SetAttribute(txn, "kind", "gone")
		deleted.SetAttribute(txn, "keep", "kept")
		deleted.DeleteAttribute(txn, "kind")
	})
	peer := doc.Clone(WithClientID(speculativeClient))
	prior := [][]byte{captureLocalUpdate(peer, func(txn *Transaction) {
		xml := txn.GetXmlFragment("xml")
		xml.Children()[0].(*YXmlElement).SetAttribute(txn, "from prior", "yes")
		xml.Children()[2].(*YXmlElement).DeleteAttribute(txn, "keep")
	})}
	before := byteStateOf(doc)

	pairs := func(txn *Transaction, e *YXmlElement) map[string]any {
		got := map[string]any{}
		txn.EachXMLAttribute(e, func(key string, value any) bool {
			got[key] = value
			return true
		})
		return got
	}
	type row struct {
		name      string
		walk, get map[string]any
		allocs    float64
		stops     int
	}
	var rows []row
	_, err := speculateWithin(t, doc, speculativeClient, prior, func(txn *Transaction) error {
		xml := txn.GetXmlFragment("xml")
		children := xml.Children()
		detached := NewYXmlElement("detached")
		detached.SetAttribute(txn, "kind", "prelim")
		detached.SetAttributeValue(txn, "level", 4)
		detached.SetAttribute(txn, "kind", "prelim again")
		detached.SetAttribute(txn, "dropped", "x")
		detached.DeleteAttribute(txn, "dropped")
		elements := map[string]*YXmlElement{
			"set":         children[0].(*YXmlElement),
			"overwritten": children[1].(*YXmlElement),
			"deleted":     children[2].(*YXmlElement),
			"detached":    detached,
		}
		read := func(stage string) {
			for _, name := range []string{"set", "overwritten", "deleted", "detached"} {
				e := elements[name]
				n := 0
				count := func(string, any) bool { n++; return true }
				stops := 0
				first := func(string, any) bool { stops++; return false }
				allocs := testing.AllocsPerRun(100, func() { txn.EachXMLAttribute(e, count) })
				txn.EachXMLAttribute(e, first)
				rows = append(rows, row{stage + "/" + name, pairs(txn, e), e.GetAttributeValues(), allocs, stops})
			}
		}
		read("before fn writes")
		elements["set"].SetAttribute(txn, "kind", "rewritten in fn")
		elements["overwritten"].DeleteAttribute(txn, "level")
		elements["deleted"].SetAttributeValue(txn, "new", int64(9))
		read("after fn writes")
		return nil
	})
	require.NoError(t, err)
	require.Len(t, rows, 8)
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			require.Equal(t, r.get, r.walk)
			require.Zero(t, r.allocs, "the walk allocates nothing")
			if len(r.get) > 0 {
				require.Equal(t, 1, r.stops, "the walk stops when fn returns false")
			}
		})
	}
	require.Equal(t, map[string]any{"kind": "set", "level": int64(2), "flag": true, "from prior": "yes"}, rows[0].walk)
	require.Equal(t, map[string]any{"kind": "second", "level": 3.5}, rows[1].walk)
	require.Empty(t, rows[2].walk, "fn sees the prior's delete")
	require.Equal(t, map[string]any{"kind": "prelim again", "level": int64(4)}, rows[3].walk)
	require.Equal(t, map[string]any{"kind": "rewritten in fn", "level": int64(2), "flag": true, "from prior": "yes"}, rows[4].walk)
	require.Equal(t, map[string]any{"kind": "second"}, rows[5].walk)
	require.Equal(t, map[string]any{"new": int64(9)}, rows[6].walk)
	requireByteForByte(t, doc, before)
}

// textContentRow puts one item of content alone in a text, which the walk
// reports as kind, with embed its value's kind, where the item is live.
type textContentRow struct {
	name    string
	content func() Content
	kind    ContentKind
	embed   reflect.Kind
	live    bool
}

// textContentRows are the rows of TestTextItemWalkReportsEachContentKind, by
// the name of the Content type each puts alone in a text; a type that has two
// rows lists both.
func textContentRows() map[string][]textContentRow {
	return map[string][]textContentRow{
		"ContentString": {{"string", func() Content { return NewContentString("text") }, ContentKindString, reflect.Invalid, true}},
		"ContentFormat": {{"format", func() Content { return NewContentFormat("bold", true) }, ContentKindFormat, reflect.Invalid, true}},
		"ContentEmbed": {
			{"embed of a string", func() Content { return NewContentEmbed("formula") }, ContentKindEmbed, reflect.String, true},
			{"embed of a map", func() Content { return NewContentEmbed(map[string]any{"image": "src"}) }, ContentKindEmbed, reflect.Map, true},
		},
		"ContentBinary": {{"binary", func() Content { return NewContentBinary([]byte{1, 2}) }, ContentKindBinary, reflect.Invalid, true}},
		"ContentAny":    {{"any", func() Content { return NewContentAny(int64(1)) }, ContentKindAny, reflect.Invalid, true}},
		"ContentJSON":   {{"JSON", func() Content { return NewContentJSON("legacy") }, ContentKindJSON, reflect.Invalid, true}},
		"ContentType":   {{"type", func() Content { return contentForValue(NewMapPrelim()) }, ContentKindType, reflect.Invalid, true}},
		"ContentDoc":    {{"doc", func() Content { return NewContentDoc(New(WithGUID("subdocument"))) }, ContentKindDoc, reflect.Invalid, true}},
		"ContentMove":   {{"move", func() Content { return NewContentMove(&ID{Client: 77, Clock: 0}, 1) }, ContentKindMove, reflect.Invalid, true}},
		// An item that arrives with deleted content is deleted as it
		// integrates (Item.integrate), so the walk, which visits live items
		// only, never reports it.
		"ContentDeleted": {{"deleted", func() Content { return NewContentDeleted(1) }, ContentKindDeleted, reflect.Invalid, false}},
	}
}

// textNeverHolds is each Content type a text cannot hold, with the reason.
var textNeverHolds = map[string]string{
	"contentSkip": "a decode-only placeholder for a skip struct, which the decode drops and no store holds",
}

// contentTypesOfPackage is every type of this package's source that
// implements Content, found by its Splice method, so a new one fails
// TestTextItemWalkReportsEachContentKind until it has a row.
func contentTypesOfPackage(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	var types []string
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv == nil || fn.Name.Name != "Splice" || len(fn.Recv.List) != 1 {
				continue
			}
			if star, ok := fn.Recv.List[0].Type.(*ast.StarExpr); ok {
				if ident, ok := star.X.(*ast.Ident); ok {
					types = append(types, ident.Name)
				}
			}
		}
	}
	require.NotEmpty(t, types)
	return types
}

func TestTextItemWalkReportsEachContentKind(t *testing.T) {
	rows := textContentRows()
	for _, name := range contentTypesOfPackage(t) {
		_, hasRow := rows[name]
		_, excluded := textNeverHolds[name]
		require.True(t, hasRow || excluded, "the Content type %s has no row", name)
	}
	type report struct {
		kind  ContentKind
		embed reflect.Kind
	}
	for typeName, typeRows := range rows {
		for _, tc := range typeRows {
			t.Run(tc.name, func(t *testing.T) {
				doc := New(WithClientID(1), WithGC(false))
				text := doc.GetText("t")
				doc.Transact(func(txn *Transaction) {
					item := &Item{
						ID:      ID{Client: doc.clientID, Clock: doc.store.NextClock(doc.clientID)},
						Parent:  &text.abstractType,
						Content: tc.content(),
					}
					item.integrate(txn, 0)
				})
				require.Equal(t, typeName, reflect.TypeOf(text.start.Content).Elem().Name())
				var want []report
				if tc.live {
					want = []report{{tc.kind, tc.embed}}
				}
				walk := func() []report {
					var got []report
					text.EachContentKind(func(kind ContentKind, embed reflect.Kind) bool {
						got = append(got, report{kind, embed})
						return true
					})
					return got
				}

				var inView []report
				doc.View(func(*ApplyView) { inView = walk() })
				require.Equal(t, want, inView, "inside a view")

				var inTransaction []report
				var allocs float64
				doc.Transact(func(*Transaction) {
					inTransaction = walk()
					n := 0
					count := func(ContentKind, reflect.Kind) bool { n++; return true }
					allocs = testing.AllocsPerRun(100, func() { text.EachContentKind(count) })
				})
				require.Equal(t, want, inTransaction, "inside a transaction")
				require.Zero(t, allocs, "the walk allocates nothing")

				var inSpeculation []report
				_, err := speculateWithin(t, doc, speculativeClient, nil, func(*Transaction) error {
					inSpeculation = walk()
					return nil
				})
				require.NoError(t, err)
				require.Equal(t, want, inSpeculation, "inside Speculate's function")
			})
		}
	}

	t.Run("each item in document order, until fn returns false", func(t *testing.T) {
		doc := New(WithClientID(1))
		text := doc.GetText("t")
		doc.Transact(func(txn *Transaction) {
			text.Insert(txn, 0, "ab", nil)
			text.InsertEmbed(txn, 1, map[string]any{"image": "src"}, nil)
			text.Insert(txn, 3, "c", Attributes{"bold": true})
			text.Delete(txn, 0, 1)
		})
		var got []ContentKind
		text.EachContentKind(func(kind ContentKind, _ reflect.Kind) bool {
			got = append(got, kind)
			return true
		})
		require.Equal(t, []ContentKind{ContentKindEmbed, ContentKindString, ContentKindFormat, ContentKindString, ContentKindFormat}, got)
		got = got[:0]
		text.EachContentKind(func(kind ContentKind, _ reflect.Kind) bool {
			got = append(got, kind)
			return len(got) < 2
		})
		require.Equal(t, []ContentKind{ContentKindEmbed, ContentKindString}, got)
	})
}

// parkedDeleteFixture is a document that holds parked a delete-only update,
// whose target is the one struct of create, and a copy of it without that
// update, as in TestInteg_PendingDeleteSet_AppliesAfterItemArrives.
func parkedDeleteFixture(t *testing.T) (doc, without *Doc, create []byte) {
	t.Helper()
	a := newTestDoc(1)
	a.Transact(func(txn *Transaction) { txn.GetArray("arr").Insert(txn, 0, []any{"x"}) })
	create = EncodeStateAsUpdateV1(a, nil)
	b := newTestDoc(2)
	require.NoError(t, ApplyUpdateV1(b, create, nil))
	b.Transact(func(txn *Transaction) { txn.GetArray("arr").Delete(txn, 0, 1) })
	deleteOnly, err := DiffUpdateV1(EncodeStateAsUpdateV1(b, nil), a.StateVector())
	require.NoError(t, err)
	doc, without = newTestDoc(99), newTestDoc(98)
	require.NoError(t, ApplyUpdateV1(doc, deleteOnly, nil))
	require.Equal(t, 1, doc.PendingStats().DeleteRanges)
	return doc, without, create
}

func TestSpeculateReadsThePendingWorkInsideItsFunction(t *testing.T) {
	type fixture struct {
		doc, without *Doc
	}
	fixtures := map[string]func(t *testing.T) fixture{
		"a parked struct": func(t *testing.T) fixture {
			doc, without := newSpeculativeFixture(), newSpeculativeFixture()
			require.NoError(t, doc.ApplyUpdate(speculativePriors(doc)[1]))
			require.Positive(t, doc.PendingStats().Items)
			return fixture{doc, without}
		},
		"a parked delete-only update": func(t *testing.T) fixture {
			doc, without, _ := parkedDeleteFixture(t)
			return fixture{doc, without}
		},
		"a parked struct and a parked delete-only update": func(t *testing.T) fixture {
			doc, without, _ := parkedDeleteFixture(t)
			require.NoError(t, doc.ApplyUpdate(gcStructUpdate(5, 3, 2)))
			require.Equal(t, 1, doc.PendingStats().Items)
			return fixture{doc, without}
		},
		"nothing parked": func(*testing.T) fixture {
			return fixture{newSpeculativeFixture(), newSpeculativeFixture()}
		},
	}
	for name, build := range fixtures {
		t.Run(name, func(t *testing.T) {
			f := build(t)
			stats, before := f.doc.PendingStats(), byteStateOf(f.doc)
			ranges := -1
			var pending []byte
			_, err := speculateWithin(t, f.doc, speculativeClient, nil, func(txn *Transaction) error {
				ranges = txn.PendingDeleteRanges()
				pending = txn.EncodePendingAsUpdateV1()
				return nil
			})
			require.NoError(t, err)
			require.Equal(t, stats.DeleteRanges, ranges)
			requireByteForByte(t, f.doc, before)
			if name == "nothing parked" {
				require.Empty(t, pending)
				return
			}
			require.NotEmpty(t, pending)
			require.NoError(t, ApplyUpdateV1(f.without, pending, nil))
			require.Equal(t, stats, f.without.PendingStats(), "the copy holds the same pending work")
			require.Equal(t, EncodeStateAsUpdateV1(f.doc, nil), EncodeStateAsUpdateV1(f.without, nil))
		})
	}

	t.Run("a prior that parks", func(t *testing.T) {
		doc := newSpeculativeFixture()
		prior := speculativePriors(doc)[1:]
		clone := withPriors(t, doc, prior)
		ranges := -1
		var pending []byte
		_, err := speculateWithin(t, doc, speculativeClient, prior, func(txn *Transaction) error {
			ranges = txn.PendingDeleteRanges()
			pending = txn.EncodePendingAsUpdateV1()
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, clone.PendingStats().DeleteRanges, ranges)
		var want []byte
		clone.Transact(func(txn *Transaction) { want = txn.EncodePendingAsUpdateV1() })
		require.NotEmpty(t, want)
		require.Equal(t, want, pending, "fn reads what the prior parked")
		require.Zero(t, doc.PendingStats().Items)
	})
}
