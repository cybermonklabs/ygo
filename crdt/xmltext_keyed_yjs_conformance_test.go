package crdt

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"testing"
	"unicode/utf16"
)

// Cross-language conformance for an XML text with keyed entries: the
// attributes of a Y.XmlText or Y.Text (setAttribute, the empty key included),
// which Yjs keeps out of the text's sequence and ygo keeps in the same linked
// list as the text. The scripts come from testutil/gen_fixtures_xmltext_keyed.js
// (`make fixtures`) and the pinned yjs. After every step ygo must match the
// Yjs editor that ran the same step: its text, length and attributes, its V1
// state unit by unit, Yjs's state as ygo reads it, its observer's deltas
// applied to the text, attributes included, and no sequence item may take
// its origin on an attribute. Each test's yjs_reads_ygo subtest then has a
// fresh Yjs read every ygo state the test reached.

// xmlKeyedEditor is the client the Yjs editor of every script writes as.
const xmlKeyedEditor = ClientID(5)

// The random script of the fixtures: the generator draws it from this seed
// and runs this many steps.
const (
	xmlKeyedRandomSeed  = 20261207
	xmlKeyedRandomSteps = 48
)

type xmlKeyedFixtures struct {
	Scripts []xmlKeyedScript `json:"scripts"`
	Random  struct {
		Seed   int64          `json:"seed"`
		Steps  int            `json:"steps"`
		Script xmlKeyedScript `json:"script"`
	} `json:"random"`
}

type xmlKeyedScript struct {
	Name     string         `json:"name"`
	Kind     string         `json:"kind"` // "xml": first child of fragment "x"; "text": root "t"
	Undo     bool           `json:"undo"`
	Base     string         `json:"base"`
	BaseView *xmlKeyedView  `json:"baseView"`
	Steps    []xmlKeyedStep `json:"steps"`
}

type xmlKeyedStep struct {
	Op     xmlKeyedOp    `json:"op"`
	View   *xmlKeyedView `json:"view"` // nil once the XML text node is gone
	Events [][]any       `json:"events"`
	V1     string        `json:"v1"`
}

type xmlKeyedOp struct {
	K       string           `json:"k"`
	I       int              `json:"i"`
	N       int              `json:"n"`
	S       string           `json:"s"`
	A       Attributes       `json:"a"` // nil: no attributes argument
	D       []map[string]any `json:"d"`
	Key     string           `json:"key"`
	Value   any              `json:"value"`
	Map     *string          `json:"map"` // a Y.Map value holding k=Map
	U       string           `json:"u"`
	Structs int              `json:"structs"`
	Pos     []xmlKeyedRelPos `json:"pos"`
}

type xmlKeyedRelPos struct {
	I     int    `json:"i"`
	Assoc int    `json:"assoc"`
	RP    string `json:"rp"`
	Index int    `json:"index"`
}

// xmlKeyedView is how Yjs reads a text: its UTF-16 length, its toDelta and
// its attributes, a shared-type value as its toJSON.
type xmlKeyedView struct {
	Len   int            `json:"len"`
	Delta []any          `json:"delta"`
	Attrs map[string]any `json:"attrs"`
}

// xmlKeyedState is ygo's state after one step, for Yjs to read.
type xmlKeyedState struct {
	Where string        `json:"-"`
	Kind  string        `json:"kind"`
	V1    string        `json:"v1"`
	Want  *xmlKeyedView `json:"-"`
}

func loadXmlKeyedFixtures(t *testing.T) xmlKeyedFixtures {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "xmltext_keyed_yjs_fixtures.json"))
	if err != nil {
		t.Fatalf("reading fixtures (run `make fixtures`): %v", err)
	}
	var fx xmlKeyedFixtures
	if err := json.Unmarshal(raw, &fx); err != nil {
		t.Fatal(err)
	}
	return fx
}

// scripts returns the named scripts.
func (fx *xmlKeyedFixtures) scripts(t *testing.T, names ...string) []xmlKeyedScript {
	t.Helper()
	out := make([]xmlKeyedScript, 0, len(names))
	for _, name := range names {
		found := false
		for _, sc := range fx.Scripts {
			if sc.Name == name {
				out = append(out, sc)
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("the fixtures have no script %q", name)
		}
	}
	return out
}

// xmlKeyedNode is the text a script edits, nil once the XML text node is
// gone. It takes the document lock: call it outside transactions.
func xmlKeyedNode(doc *Doc, kind string) *YText {
	if kind == "text" {
		return doc.GetText("t")
	}
	children := doc.GetXmlFragment("x").Children()
	if len(children) == 0 {
		return nil
	}
	xt, ok := children[0].(*YXmlText)
	if !ok {
		return nil
	}
	return &xt.YText
}

// xmlKeyedReplay replays a script on a ygo peer that writes as the Yjs
// editor did, with the editor's default GC.
type xmlKeyedReplay struct {
	t      *testing.T
	doc    *Doc
	kind   string
	um     *UndoManager
	states []xmlKeyedState
}

func newXmlKeyedReplay(t *testing.T, sc xmlKeyedScript) *xmlKeyedReplay {
	t.Helper()
	doc := New(WithClientID(xmlKeyedEditor))
	if err := ApplyUpdateV1(doc, mustHex(t, sc.Base), nil); err != nil {
		t.Fatalf("applying the Yjs base: %v", err)
	}
	requireXmlKeyedView(t, "base", doc, sc.Kind, sc.BaseView)
	r := &xmlKeyedReplay{t: t, doc: doc, kind: sc.Kind}
	if sc.Undo {
		var root SharedType = doc.GetXmlFragment("x")
		if sc.Kind == "text" {
			root = doc.GetText("t")
		}
		r.um = NewUndoManager(doc, []SharedType{root})
		t.Cleanup(r.um.Destroy)
	}
	return r
}

// runXmlKeyedScript runs every step of sc with its checks.
func runXmlKeyedScript(t *testing.T, sc xmlKeyedScript) *xmlKeyedReplay {
	t.Helper()
	r := newXmlKeyedReplay(t, sc)
	pre := sc.BaseView
	for i, st := range sc.Steps {
		r.step(fmt.Sprintf("%s step %d (%s)", sc.Name, i, st.Op.K), pre, st)
		pre = st.View
	}
	return r
}

// runXmlKeyedScripts runs each script in a subtest, then has a fresh Yjs
// read every ygo state they reached.
func runXmlKeyedScripts(t *testing.T, scripts ...xmlKeyedScript) {
	t.Helper()
	states := make([]xmlKeyedState, 0, len(scripts))
	for _, sc := range scripts {
		t.Run(sc.Name, func(t *testing.T) { states = append(states, runXmlKeyedScript(t, sc).states...) })
	}
	t.Run("yjs_reads_ygo", func(t *testing.T) { requireYjsReadsXmlKeyed(t, states) })
}

// step runs st's op and requires ygo to match the Yjs editor after it. It
// returns the deltas ygo's observer saw.
func (r *xmlKeyedReplay) step(where string, pre *xmlKeyedView, st xmlKeyedStep) [][]Delta {
	t := r.t
	t.Helper()
	events := r.do(st.Op)
	requireXmlKeyedView(t, where, r.doc, r.kind, st.View)
	requireXmlKeyedOrigins(t, r.doc, where)
	requireXmlKeyedEvents(t, where, pre, events, st.Events, st.View)
	state := EncodeStateAsUpdateV1(r.doc, nil)
	if got, want := xmlKeyedUnits(t, state), xmlKeyedUnits(t, mustHex(t, st.V1)); !reflect.DeepEqual(got, want) {
		t.Errorf("%s: the V1 state is not Yjs's\n got=%q\nwant=%q", where, got, want)
	}
	yjs := New(WithClientID(99))
	if err := ApplyUpdateV1(yjs, mustHex(t, st.V1), nil); err != nil {
		t.Fatalf("%s: applying Yjs's state: %v", where, err)
	}
	requireXmlKeyedView(t, where+", Yjs's state", yjs, r.kind, st.View)
	r.states = append(r.states, xmlKeyedState{Where: where, Kind: r.kind, V1: hex.EncodeToString(state), Want: st.View})
	return events
}

// do runs op on ygo and returns the deltas the text's observer saw meanwhile.
func (r *xmlKeyedReplay) do(op xmlKeyedOp) [][]Delta {
	t := r.t
	t.Helper()
	txt := xmlKeyedNode(r.doc, r.kind)
	var events [][]Delta
	if txt != nil {
		stop := txt.Observe(func(e YTextEvent) { events = append(events, e.Delta) })
		defer stop()
	}
	switch op.K {
	case "remote":
		if err := ApplyUpdateV1(r.doc, mustHex(t, op.U), "remote"); err != nil {
			t.Fatalf("applying the peer's update: %v", err)
		}
	case "refuse":
		r.doc.SetApplyBudget(func(any) ApplyBudget {
			return ApplyBudget{Decoded: -1, Structs: op.Structs, Bytes: -1, Split: -1}
		})
		err := ApplyUpdateV1(r.doc, mustHex(t, op.U), "remote")
		r.doc.SetApplyBudget(nil)
		var refused *RefusedUpdateError
		if !errors.Is(err, ErrApplyBudget) || !errors.As(err, &refused) {
			t.Fatalf("the update was applied with err %v, want %v", err, ErrApplyBudget)
		}
		if refused.Structs <= op.Structs {
			t.Fatalf("the refusal reports %d structs integrated, want more than the %d allowed: the rollback has them to take out", refused.Structs, op.Structs)
		}
	case "relpos":
		r.relpos(txt, op.Pos)
	case "undo":
		if !r.um.Undo() {
			t.Fatal("there was nothing to undo")
		}
	case "redo":
		if !r.um.Redo() {
			t.Fatal("there was nothing to redo")
		}
	case "ins", "del", "fmt", "delta", "set", "unset", "unlink":
		var frag *YXmlFragment
		if op.K == "unlink" {
			frag = r.doc.GetXmlFragment("x")
		}
		r.doc.Transact(func(txn *Transaction) {
			switch op.K {
			case "ins":
				txt.Insert(txn, op.I, op.S, op.A)
			case "del":
				txt.Delete(txn, op.I, op.N)
			case "fmt":
				txt.Format(txn, op.I, op.N, op.A)
			case "delta":
				txt.ApplyDelta(txn, textFormatDelta(op.D))
			case "set":
				setXmlKeyedEntry(txn, &txt.abstractType, op)
			case "unset":
				// Yjs's removeAttribute (typeMapDelete).
				if it := txt.itemMap[op.Key]; it != nil && !it.Deleted {
					it.delete(txn)
				}
			default:
				frag.Delete(txn, 0, 1)
			}
		})
		if r.um != nil {
			r.um.StopCapturing()
		}
	default:
		t.Fatalf("unknown op %q", op.K)
	}
	return events
}

// relpos requires ygo to encode each position as Yjs did, and to resolve the
// position Yjs encoded to the index Yjs resolved it to.
func (r *xmlKeyedReplay) relpos(txt *YText, pos []xmlKeyedRelPos) {
	t := r.t
	t.Helper()
	if len(pos) == 0 {
		t.Fatal("a relpos op with no positions")
	}
	for _, p := range pos {
		rp := CreateRelativePositionFromIndex(txt, p.I, p.Assoc)
		if got := hex.EncodeToString(EncodeRelativePosition(rp)); got != p.RP {
			t.Errorf("relative position at %d, assoc %d: %s, Yjs %s", p.I, p.Assoc, got, p.RP)
		}
		yrp, err := DecodeRelativePosition(mustHex(t, p.RP))
		if err != nil {
			t.Fatal(err)
		}
		if abs, ok := ToAbsolutePosition(r.doc, yrp); !ok || abs.Index != p.Index {
			t.Errorf("Yjs's relative position at %d, assoc %d resolves to (%+v, %v), Yjs %d", p.I, p.Assoc, abs, ok, p.Index)
		}
	}
}

// setXmlKeyedEntry sets op's key on at to op's value, or to a Y.Map holding
// k=op.Map, as Yjs's setAttribute does. ygo has no attribute setter for a
// text.
func setXmlKeyedEntry(txn *Transaction, at *abstractType, op xmlKeyedOp) {
	var content Content = NewContentAny(op.Value)
	if op.Map != nil {
		m := NewMapPrelim()
		m.Set(txn, "k", *op.Map)
		content = NewContentType(&m.abstractType)
	}
	setXmlKeyedContent(txn, at, op.Key, content)
}

// setXmlKeyedContent integrates c under key as Yjs's typeMapSet does: after
// the key's current entry, with that entry's last ID as its origin.
func setXmlKeyedContent(txn *Transaction, at *abstractType, key string, c Content) {
	var origin *ID
	left := at.itemMap[key]
	if left != nil {
		id := left.lastID()
		origin = &id
	}
	(&Item{
		ID:        ID{Client: txn.doc.clientID, Clock: txn.doc.store.NextClock(txn.doc.clientID)},
		Origin:    origin,
		Left:      left,
		Parent:    at,
		ParentSub: strPtr(key),
		Content:   c,
	}).integrate(txn, 0)
}

// requireXmlKeyedView requires doc's text to read as Yjs's view: its length,
// its delta and its attributes, and its length counter to count its
// sequence.
func requireXmlKeyedView(t *testing.T, where string, doc *Doc, kind string, want *xmlKeyedView) {
	t.Helper()
	txt := xmlKeyedNode(doc, kind)
	if txt == nil || want == nil {
		if (txt == nil) != (want == nil) {
			t.Fatalf("%s: ygo has a text node: %v, Yjs: %v", where, txt != nil, want != nil)
		}
		return
	}
	at := &txt.abstractType
	if got := txt.Len(); got != want.Len {
		t.Errorf("%s: length %d, Yjs %d", where, got, want.Len)
	}
	if got := xmlKeyedSequenceLength(at); got != at.length {
		t.Errorf("%s: the length counter holds %d, the sequence %d", where, at.length, got)
	}
	if got, w := xmlKeyedRuns(xmlKeyedDeltaJSON(t, txt.ToDelta())), xmlKeyedRuns(want.Delta); !reflect.DeepEqual(got, w) {
		t.Errorf("%s: delta\n got=%v\n Yjs=%v", where, got, w)
	}
	if got := xmlKeyedAttrs(t, at); !reflect.DeepEqual(got, want.Attrs) {
		t.Errorf("%s: attributes %v, Yjs %v", where, got, want.Attrs)
	}
}

// xmlKeyedSequenceLength is the length at's counter must hold: its live,
// countable items of its sequence, no map entry among them.
func xmlKeyedSequenceLength(at *abstractType) int {
	n := 0
	for it := at.start; it != nil; it = it.Right {
		if !it.Deleted && it.ParentSub == nil && it.Content.IsCountable() {
			n += nativeContentLen(it.Content)
		}
	}
	return n
}

// xmlKeyedAttrs reads at's live attributes as Yjs's getAttributes does, a
// shared-type value as its JSON, through JSON so they compare with the
// fixture's.
func xmlKeyedAttrs(t *testing.T, at *abstractType) map[string]any {
	t.Helper()
	attrs := map[string]any{}
	for key, item := range at.itemMap {
		if item.Deleted {
			continue
		}
		if ct, ok := item.Content.(*ContentType); ok {
			attrs[key] = toJSONValue(ct)
		} else if vals, ok := plainVals(item.Content); ok && len(vals) > 0 {
			attrs[key] = vals[len(vals)-1]
		}
	}
	b, err := json.Marshal(attrs)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// requireXmlKeyedOrigins requires no sequence item of doc to take its origin
// or right origin on a map entry. A Yjs peer takes the parent and the key of
// an item that has an origin from that origin, so it would read the item as
// a value of that key.
func requireXmlKeyedOrigins(t *testing.T, doc *Doc, where string) {
	t.Helper()
	for _, items := range doc.store.clients {
		for _, it := range items {
			if it.Parent == nil || it.ParentSub != nil {
				continue
			}
			for _, o := range []*ID{it.Origin, it.OriginRight} {
				if o == nil {
					continue
				}
				if n := doc.store.Find(*o); n != nil && n.ParentSub != nil {
					t.Fatalf("%s: %T %v takes an origin on the %q entry %v", where, it.Content, it.ID, *n.ParentSub, n.ID)
				}
			}
		}
	}
}

// xmlKeyedUnits lists a V1 update's clocks, one unit each, sorted. A unit is
// deleted when the delete set holds it or the update carries it as deleted
// content, and is then named by its ID alone, since Yjs and ygo collect
// deleted content differently. A live unit carries its origins, the key a
// struct without origins names on the wire, and its content, a nested type
// by its kind. Two updates of the same structs list the same units however
// they split, merge or order them.
func xmlKeyedUnits(t *testing.T, u []byte) []string {
	t.Helper()
	structs, ds, err := decodeStructsV1(New(), u)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, items := range structs {
		for _, it := range items {
			n += int(it.Content.Len())
		}
	}
	out := make([]string, 0, n)
	for c, items := range structs {
		for _, it := range items {
			_, gone := it.Content.(*ContentDeleted)
			var text []uint16
			if cs, ok := it.Content.(*ContentString); ok {
				text = utf16.Encode([]rune(cs.Str))
			}
			for k := range it.Content.Len() {
				id := ID{Client: c, Clock: it.ID.Clock + k}
				if gone || ds.IsDeleted(id) {
					out = append(out, fmt.Sprintf("%d:%d deleted", id.Client, id.Clock))
					continue
				}
				origin, key := it.Origin, "-"
				if k > 0 {
					origin = &ID{Client: c, Clock: id.Clock - 1}
				} else if it.ParentSub != nil {
					key = strconv.Quote(*it.ParentSub)
				}
				out = append(out, fmt.Sprintf("%d:%d o=%s r=%s key=%s %s",
					id.Client, id.Clock, xmlKeyedID(origin), xmlKeyedID(it.OriginRight), key, xmlKeyedUnit(it.Content, text, k)))
			}
		}
	}
	sort.Strings(out)
	return out
}

func xmlKeyedID(id *ID) string {
	if id == nil {
		return "-"
	}
	return fmt.Sprintf("%d:%d", id.Client, id.Clock)
}

// xmlKeyedUnit is unit k of content c; text is c's UTF-16 units for a string.
func xmlKeyedUnit(c Content, text []uint16, k uint64) string {
	switch ct := c.(type) {
	case *ContentString:
		return fmt.Sprintf("string %d", text[k])
	case *ContentType:
		if ct.Type != nil {
			return fmt.Sprintf("type %T", ct.Type.owner)
		}
		return "type"
	case *ContentFormat:
		return fmt.Sprintf("format %s=%v", ct.Key, ct.Val)
	}
	if vals, ok := plainVals(c); ok && k < uint64(len(vals)) {
		return fmt.Sprintf("value %v", vals[k])
	}
	return fmt.Sprintf("%T %+v", c, c)
}

// requireXmlKeyedEvents applies the step's observer deltas, ygo's and Yjs's,
// one per transaction in turn, to the text as Yjs read it before the step,
// attributes and all. ygo's must give Yjs's text after the step and pass
// through the same distinct texts as Yjs's: the two may cut one change into
// ops differently, and a transaction that changes nothing a reader sees (an
// attribute set, a format cleanup) may have an event on one side only.
func requireXmlKeyedEvents(t *testing.T, where string, pre *xmlKeyedView, got [][]Delta, want [][]any, post *xmlKeyedView) {
	t.Helper()
	if pre == nil {
		// No text node before the step, so neither side had an observer.
		if len(got) != 0 || len(want) != 0 {
			t.Errorf("%s: %d ygo and %d Yjs observer deltas with no text node before the step", where, len(got), len(want))
		}
		return
	}
	start := xmlKeyedRichText(pre.Delta)
	g := make([][]any, len(got))
	for i, d := range got {
		g[i] = xmlKeyedDeltaJSON(t, d)
	}
	ygo, err := xmlKeyedComposeAll(start, g)
	if err != nil {
		t.Errorf("%s: ygo's observer deltas %v: %v", where, g, err)
		return
	}
	yjs, err := xmlKeyedComposeAll(start, want)
	if err != nil {
		t.Fatalf("%s: Yjs's observer deltas %v: %v", where, want, err)
	}
	if post != nil {
		end := xmlKeyedRichText(post.Delta)
		if last := yjs[len(yjs)-1]; !reflect.DeepEqual(last, end) {
			t.Fatalf("%s: Yjs's own observer deltas %v give %v, its text is %v", where, want, xmlKeyedRichRuns(last), xmlKeyedRichRuns(end))
		}
		if last := ygo[len(ygo)-1]; !reflect.DeepEqual(last, end) {
			t.Errorf("%s: ygo's observer deltas %v give\n %v\n Yjs's text is\n %v", where, g, xmlKeyedRichRuns(last), xmlKeyedRichRuns(end))
			return
		}
	}
	if !reflect.DeepEqual(ygo, yjs) {
		t.Errorf("%s: ygo's observer deltas %v pass through %d texts, Yjs's %v through %d", where, g, len(ygo), want, len(yjs))
	}
}

// xmlKeyedDeltaJSON renders d in Yjs's delta shape, through JSON, so its
// values compare as the fixture's do.
func xmlKeyedDeltaJSON(t *testing.T, d []Delta) []any {
	t.Helper()
	ops := make([]map[string]any, 0, len(d))
	for _, op := range d {
		m := map[string]any{}
		switch op.Op {
		case DeltaOpInsert:
			m["insert"] = op.Insert
		case DeltaOpDelete:
			m["delete"] = op.Delete
		case DeltaOpRetain:
			m["retain"] = op.Retain
		}
		if len(op.Attributes) > 0 {
			m["attributes"] = op.Attributes
		}
		ops = append(ops, m)
	}
	b, err := json.Marshal(ops)
	if err != nil {
		t.Fatal(err)
	}
	var out []any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// xmlKeyedRuns joins adjacent text inserts with equal attributes: Yjs splits
// a run at every live marker, even one that changes nothing, where ygo's
// ToDelta joins them.
func xmlKeyedRuns(ops []any) []any {
	out := make([]any, 0, len(ops))
	for _, o := range ops {
		op := o.(map[string]any)
		if n := len(out); n > 0 {
			prev := out[n-1].(map[string]any)
			ps, ok1 := prev["insert"].(string)
			s, ok2 := op["insert"].(string)
			if ok1 && ok2 && reflect.DeepEqual(prev["attributes"], op["attributes"]) {
				joined := map[string]any{"insert": ps + s}
				if a, ok := prev["attributes"]; ok {
					joined["attributes"] = a
				}
				out[n-1] = joined
				continue
			}
		}
		out = append(out, op)
	}
	return out
}

// xmlKeyedRichUnit is one UTF-16 code unit of text, or one inserted value of
// another kind, with the attributes in effect on it (nil for none).
type xmlKeyedRichUnit struct {
	unit  uint16
	value any
	attrs map[string]any
}

// xmlKeyedRichText expands a toDelta into units.
func xmlKeyedRichText(delta []any) []xmlKeyedRichUnit {
	out := make([]xmlKeyedRichUnit, 0, len(delta))
	for _, o := range delta {
		op := o.(map[string]any)
		out = xmlKeyedAppendInsert(out, op["insert"], xmlKeyedInsertAttrs(op["attributes"]))
	}
	return out
}

// xmlKeyedInsertAttrs is an insert's attribute map without null values, nil
// when none is left.
func xmlKeyedInsertAttrs(v any) map[string]any {
	in, _ := v.(map[string]any)
	var out map[string]any
	for k, x := range in {
		if x == nil {
			continue
		}
		if out == nil {
			out = make(map[string]any, len(in))
		}
		out[k] = x
	}
	return out
}

func xmlKeyedAppendInsert(out []xmlKeyedRichUnit, v any, attrs map[string]any) []xmlKeyedRichUnit {
	s, ok := v.(string)
	if !ok {
		return append(out, xmlKeyedRichUnit{value: v, attrs: attrs})
	}
	for _, u := range utf16.Encode([]rune(s)) {
		out = append(out, xmlKeyedRichUnit{unit: u, attrs: attrs})
	}
	return out
}

// xmlKeyedCompose applies an observer delta to rich text as a Quill delta
// applies: an insert adds its value with its attributes, a delete drops
// units, and a retain keeps units, setting each attribute it names and
// removing each it names as null.
func xmlKeyedCompose(pre []xmlKeyedRichUnit, delta []any) ([]xmlKeyedRichUnit, error) {
	out := make([]xmlKeyedRichUnit, 0, len(pre))
	i := 0
	for _, o := range delta {
		op := o.(map[string]any)
		change, _ := op["attributes"].(map[string]any)
		if v, ok := op["insert"]; ok {
			out = xmlKeyedAppendInsert(out, v, xmlKeyedInsertAttrs(change))
			continue
		}
		n, isDelete := op["delete"].(float64)
		if !isDelete {
			r, ok := op["retain"].(float64)
			if !ok {
				return nil, fmt.Errorf("op %v is no insert, delete or retain", op)
			}
			n = r
		}
		end := i + int(n)
		if n < 1 || end > len(pre) {
			return nil, fmt.Errorf("op %v at unit %d does not fit the text's %d units", op, i, len(pre))
		}
		if !isDelete {
			for _, u := range pre[i:end] {
				u.attrs = xmlKeyedChangeAttrs(u.attrs, change)
				out = append(out, u)
			}
		}
		i = end
	}
	return append(out, pre[i:]...), nil
}

// xmlKeyedChangeAttrs is attrs with change applied: a null removes its key.
func xmlKeyedChangeAttrs(attrs, change map[string]any) map[string]any {
	if len(change) == 0 {
		return attrs
	}
	out := make(map[string]any, len(attrs)+len(change))
	for k, v := range attrs {
		out[k] = v
	}
	for k, v := range change {
		if v == nil {
			delete(out, k)
		} else {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// xmlKeyedComposeAll applies each delta in turn to start and returns the
// distinct texts it passes through, start first.
func xmlKeyedComposeAll(start []xmlKeyedRichUnit, deltas [][]any) ([][]xmlKeyedRichUnit, error) {
	states := make([][]xmlKeyedRichUnit, 1, len(deltas)+1)
	states[0] = start
	for _, d := range deltas {
		next, err := xmlKeyedCompose(states[len(states)-1], d)
		if err != nil {
			return nil, err
		}
		if !reflect.DeepEqual(next, states[len(states)-1]) {
			states = append(states, next)
		}
	}
	return states, nil
}

// xmlKeyedRichRuns renders units as delta inserts, for messages.
func xmlKeyedRichRuns(units []xmlKeyedRichUnit) []any {
	out := make([]any, 0, len(units))
	text := make([]uint16, 0, len(units))
	var attrs map[string]any
	flush := func() {
		if len(text) > 0 {
			out = append(out, map[string]any{"insert": string(utf16.Decode(text)), "attributes": attrs})
			text = text[:0]
		}
	}
	for _, u := range units {
		if u.value != nil {
			flush()
			out = append(out, map[string]any{"insert": u.value, "attributes": u.attrs})
			continue
		}
		if len(text) > 0 && !reflect.DeepEqual(u.attrs, attrs) {
			flush()
		}
		attrs = u.attrs
		text = append(text, u.unit)
	}
	flush()
	return out
}

// xmlKeyedYjs returns node and the pinned yjs under the repository's
// cross-impl policy (requireConformance in conformance_gate_test.go, which
// this package's tests cannot call): without them the test skips, and with
// YGO_REQUIRE_NODE=1 it fails.
func xmlKeyedYjs(t *testing.T) (node, yjs string) {
	t.Helper()
	dir, err := filepath.Abs(filepath.Join("..", "testutil"))
	if err != nil {
		t.Fatal(err)
	}
	node, lookErr := exec.LookPath("node")
	ok := lookErr == nil
	if ok {
		probe := exec.Command(node, "-e", "require('yjs')")
		probe.Dir = dir
		ok = probe.Run() == nil
	}
	if !ok {
		if os.Getenv("YGO_REQUIRE_NODE") == "1" {
			t.Fatal("YGO_REQUIRE_NODE=1 but node or the pinned yjs is unavailable (cd testutil && npm ci)")
		}
		t.Skip("node or yjs unavailable: skipping Yjs's read of ygo's states")
	}
	return node, filepath.Join(dir, "node_modules", "yjs")
}

// xmlKeyedReadJS reads each state in a fresh Yjs document, as
// gen_fixtures_xmltext_keyed.js reads the editor, and reports whether it
// left anything pending.
const xmlKeyedReadJS = `
const Y = require(process.argv[2])
const fs = require('fs')
const states = JSON.parse(fs.readFileSync(process.argv[3], 'utf8'))
const out = states.map(({ kind, v1 }) => {
	const doc = new Y.Doc()
	Y.applyUpdate(doc, Buffer.from(v1, 'hex'))
	let t
	if (kind === 'text') {
		t = doc.getText('t')
	} else {
		const x = doc.getXmlFragment('x')
		t = x.length > 0 ? x.get(0) : null
	}
	const pending = doc.store.pendingStructs !== null || doc.store.pendingDs !== null
	if (t === null) return { view: null, pending }
	const attrs = {}
	for (const [k, v] of Object.entries(t.getAttributes())) {
		attrs[k] = v instanceof Y.AbstractType ? v.toJSON() : v
	}
	return { view: { len: t.length, delta: t.toDelta(), attrs }, pending }
})
process.stdout.write(JSON.stringify(out))
`

// requireYjsReadsXmlKeyed has a fresh Yjs peer read each ygo state and
// requires it to read as the Yjs editor did at that step, attributes
// included.
func requireYjsReadsXmlKeyed(t *testing.T, states []xmlKeyedState) {
	t.Helper()
	if len(states) == 0 {
		t.Fatal("no ygo states to read")
	}
	node, yjs := xmlKeyedYjs(t)
	dir := t.TempDir()
	in, err := json.Marshal(states)
	if err != nil {
		t.Fatal(err)
	}
	statesPath := filepath.Join(dir, "states.json")
	scriptPath := filepath.Join(dir, "read.js")
	if err := os.WriteFile(statesPath, in, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(scriptPath, []byte(xmlKeyedReadJS), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command(node, scriptPath, yjs, statesPath).Output()
	if err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			t.Fatalf("yjs could not read ygo's states: %v\n%s", err, exit.Stderr)
		}
		t.Fatal(err)
	}
	var read []struct {
		View    *xmlKeyedView `json:"view"`
		Pending bool          `json:"pending"`
	}
	if err := json.Unmarshal(out, &read); err != nil {
		t.Fatalf("reading yjs's output: %v\n%s", err, out)
	}
	if len(read) != len(states) {
		t.Fatalf("yjs read %d states, want %d", len(read), len(states))
	}
	for i, s := range states {
		got, want := read[i].View, s.Want
		if read[i].Pending {
			t.Errorf("%s: yjs left part of ygo's state pending", s.Where)
		}
		if got == nil || want == nil {
			if (got == nil) != (want == nil) {
				t.Errorf("%s: yjs reads a text node in ygo's state: %v, in its own: %v", s.Where, got != nil, want != nil)
			}
			continue
		}
		if got.Len != want.Len {
			t.Errorf("%s: yjs reads ygo's text as length %d, its own as %d", s.Where, got.Len, want.Len)
		}
		if g, w := xmlKeyedRuns(got.Delta), xmlKeyedRuns(want.Delta); !reflect.DeepEqual(g, w) {
			t.Errorf("%s: yjs reads ygo's delta as\n %v\n its own as\n %v", s.Where, g, w)
		}
		if !reflect.DeepEqual(got.Attrs, want.Attrs) {
			t.Errorf("%s: yjs reads ygo's attributes as %v, its own as %v", s.Where, got.Attrs, want.Attrs)
		}
	}
}

// The reported case: Yjs's XML text "ab" with lang=en, whose attribute ygo's
// list holds first, has length 2, and an insert at 1 lands between the two
// characters, on their origins, as "aXb" with lang=en.
func TestConformance_YXmlText_KeyedEntryTakesNoLength(t *testing.T) {
	fx := loadXmlKeyedFixtures(t)
	sc := fx.scripts(t, "no_length_insert_interior")[0]
	t.Run("reported", func(t *testing.T) {
		if len(sc.Steps) != 1 || sc.Steps[0].Op.K != "ins" || sc.Steps[0].Op.I != 1 || sc.Steps[0].Op.S != "X" || sc.Steps[0].Op.A != nil {
			t.Fatalf("the script is not the reported insert: %+v", sc.Steps)
		}
		doc := New(WithClientID(xmlKeyedEditor))
		if err := ApplyUpdateV1(doc, mustHex(t, sc.Base), nil); err != nil {
			t.Fatal(err)
		}
		txt := xmlKeyedNode(doc, sc.Kind)
		at := &txt.abstractType
		lang := at.itemMap["lang"]
		if lang == nil || at.start != lang {
			t.Fatalf("lang is not first in the text's list: start %v, lang %v", at.start, lang)
		}
		if countable, _, _ := at.renderedStep(lang); countable {
			t.Fatal("renderedStep gives the attribute a position")
		}
		if got := txt.Len(); got != 2 {
			t.Fatalf("length %d, want 2", got)
		}
		if left, offset := at.leftNeighbourAt(1); left == nil || left.ParentSub != nil || offset != 1 {
			t.Fatalf("index 1 resolves to (%v, %d), want offset 1 inside the text", left, offset)
		}
		doc.Transact(func(txn *Transaction) { txt.Insert(txn, 1, "X", nil) })
		if got := txt.ToString(); got != "aXb" {
			t.Fatalf("text %q, want %q", got, "aXb")
		}
		if got := txt.Len(); got != 3 {
			t.Fatalf("length %d, want 3", got)
		}
		x := doc.store.clients[xmlKeyedEditor][0]
		a, b := ID{Client: 1, Clock: 1}, ID{Client: 1, Clock: 2}
		if !originIDEquals(x.Origin, &a) || !originIDEquals(x.OriginRight, &b) {
			t.Fatalf("the insert's origins are %v and %v, want the characters %v and %v", x.Origin, x.OriginRight, a, b)
		}
	})
	runXmlKeyedScripts(t, sc)
}

// Plain and formatted inserts at index 0 and at the end of an XML text whose
// attribute is its list's first item, or its last, take their origins on the
// text alone and write Yjs's state, through Insert and through ApplyDelta,
// whose cursor starts at index 0. The first op of each formatted script reads
// the cursor of a text never formatted before.
func TestConformance_YXmlText_KeyedEntryEdgeOrigins(t *testing.T) {
	fx := loadXmlKeyedFixtures(t)
	runXmlKeyedScripts(t, fx.scripts(t,
		"edges_first_plain",
		"edges_first_formatted_at_0",
		"edges_first_formatted_at_end",
		"edges_first_format_at_0",
		"edges_last_plain",
		"edges_last_formatted",
		"edges_empty_key_first",
		"edges_first_apply_delta",
	)...)
}

// Edits made in ygo and in Yjs, plain and formatted, across UTF-16
// surrogate pairs, read the same on both sides, including the format
// cleanup after a peer's concurrent format across an attribute.
func TestConformance_YXmlText_KeyedEntryEditAndReplay(t *testing.T) {
	fx := loadXmlKeyedFixtures(t)
	runXmlKeyedScripts(t, fx.scripts(t,
		"edit_plain",
		"edit_plain_attrs",
		"edit_formatted",
		"edit_utf16",
		"edit_peer",
		"edit_concurrent_format_cleanup",
	)...)
}

// An attribute removed and set again, the empty key too, by a peer or by
// the editor, leaves the text, its length and the next insert as Yjs has
// them.
func TestConformance_YXmlText_KeyedEntryDeletion(t *testing.T) {
	fx := loadXmlKeyedFixtures(t)
	runXmlKeyedScripts(t, fx.scripts(t, "deletion_peer", "deletion_editor")...)
}

// A remote update that sets attributes, replacing one, and inserts text is
// refused under a budget after its structs integrated, and rolled back. The
// rollback's restore of the replaced value and its unlink of what the update
// set keep the length counter's rule, so the text keeps Yjs's length, every
// attribute its value, and the next insert lands where Yjs's does.
func TestUnit_YXmlText_KeyedEntryRollback(t *testing.T) {
	fx := loadXmlKeyedFixtures(t)
	sc := fx.scripts(t, "rollback_refused")[0]
	r := newXmlKeyedReplay(t, sc)
	at := &xmlKeyedNode(r.doc, sc.Kind).abstractType
	lang := at.itemMap["lang"]
	if lang == nil {
		t.Fatal("the base has no lang attribute")
	}
	pre := sc.BaseView
	refusals, inserts := 0, 0
	for i, st := range sc.Steps {
		where := fmt.Sprintf("step %d (%s)", i, st.Op.K)
		if st.Op.K == "refuse" {
			refusals++
			// The control: applied, the update changes the attributes.
			twin := New(WithClientID(xmlKeyedEditor))
			if err := ApplyUpdateV1(twin, EncodeStateAsUpdateV1(r.doc, nil), nil); err != nil {
				t.Fatal(err)
			}
			if err := ApplyUpdateV1(twin, mustHex(t, st.Op.U), "remote"); err != nil {
				t.Fatalf("%s: the twin refused the update: %v", where, err)
			}
			if reflect.DeepEqual(xmlKeyedAttrs(t, &xmlKeyedNode(twin, sc.Kind).abstractType), st.View.Attrs) {
				t.Fatalf("%s: applied, the update changes no attribute, so it is no control", where)
			}
		}
		r.step(where, pre, st)
		pre = st.View
		switch st.Op.K {
		case "refuse":
			if at.itemMap["lang"] != lang || lang.Deleted {
				t.Fatalf("%s: lang does not hold its value from before the update", where)
			}
			if _, ok := at.itemMap[""]; ok {
				t.Fatalf("%s: the refused empty key is still set", where)
			}
		case "ins":
			inserts++
		}
	}
	if refusals != 2 || inserts != 1 {
		t.Fatalf("the script has %d refusals and %d inserts, want 2 and 1", refusals, inserts)
	}
	t.Run("yjs_reads_ygo", func(t *testing.T) { requireYjsReadsXmlKeyed(t, r.states) })
}

// A text long enough for search markers, with attributes set between its
// edits, reads as Yjs's at every step, and its markers stay at their items'
// rendered starts. A marker on an attribute at an insert's index is dropped
// when the insert's left neighbour has no position either, since it may sit
// on either side of the insert; shifted instead, it would steer a later
// lookup past the text it counts. Random edits and attribute sets read the
// same through markers as on a cold text.
func TestConformance_YXmlText_KeyedEntryMarkerWalks(t *testing.T) {
	fx := loadXmlKeyedFixtures(t)
	sc := fx.scripts(t, "markers_long_text")[0]
	var states []xmlKeyedState
	t.Run(sc.Name, func(t *testing.T) {
		r := newXmlKeyedReplay(t, sc)
		at := &xmlKeyedNode(r.doc, sc.Kind).abstractType
		pre := sc.BaseView
		used := false
		for i, st := range sc.Steps {
			where := fmt.Sprintf("step %d (%s)", i, st.Op.K)
			r.step(where, pre, st)
			pre = st.View
			requireXmlKeyedMarkers(t, at, where)
			used = used || len(at.markers) > 0
		}
		if !used {
			t.Fatal("no step left a search marker, so markers went untested")
		}
		states = r.states
	})
	t.Run("yjs_reads_ygo", func(t *testing.T) { requireYjsReadsXmlKeyed(t, states) })

	base := mustHex(t, fx.scripts(t, "no_length_insert_interior")[0].Base)
	t.Run("attribute_marker_beside_insert", func(t *testing.T) {
		doc := New(WithClientID(xmlKeyedEditor), WithGC(false))
		if err := ApplyUpdateV1(doc, base, nil); err != nil {
			t.Fatal(err)
		}
		txt := xmlKeyedNode(doc, "xml")
		at := &txt.abstractType
		lang := at.itemMap["lang"]
		// The list becomes "0", lang, "a" (deleted), "b".
		doc.Transact(func(txn *Transaction) { txt.Insert(txn, 0, "0", nil) })
		doc.Transact(func(txn *Transaction) { txt.Delete(txn, 1, 1) })
		if got := txt.ToString(); got != "0b" || at.start.Right != lang {
			t.Fatalf("text %q with %v after its first item, want \"0b\" with lang", got, at.start.Right)
		}
		at.clearMarkers()
		at.markPosition(lang, 1) // lang follows "0": its rendered start is 1
		requireXmlKeyedMarkers(t, at, "before the insert")
		// Its left neighbour is the deleted "a", so lang's marker may sit on
		// either side of the insert.
		doc.Transact(func(txn *Transaction) { txt.Insert(txn, 1, "Z", nil) })
		requireXmlKeyedMarkers(t, at, "after the insert")
		doc.Transact(func(txn *Transaction) { txt.Insert(txn, 3, "Y", nil) })
		requireXmlKeyedMarkers(t, at, "after the insert at the end")
		if got := txt.ToString(); got != "0ZbY" {
			t.Fatalf("text %q, want %q", got, "0ZbY")
		}
		requireXmlKeyedOrigins(t, doc, "after the inserts")
	})

	t.Run("random_against_cold", func(t *testing.T) {
		words := []string{"x", "yz", "w"}
		keys := []string{"lang", "", "meta"}
		used := false
		for seed := range uint64(raceSeeds(100)) {
			hot := New(WithClientID(xmlKeyedEditor), WithGC(false))
			cold := New(WithClientID(xmlKeyedEditor), WithGC(false))
			for _, d := range []*Doc{hot, cold} {
				if err := ApplyUpdateV1(d, base, nil); err != nil {
					t.Fatal(err)
				}
			}
			xmlKeyedNode(cold, "xml").disableMarkers = true
			model := "ab"
			r := rand.New(rand.NewPCG(seed, 0))
			for step := range 50 {
				where := fmt.Sprintf("seed %d step %d", seed, step)
				n := len(model)
				op, i, l := r.IntN(6), r.IntN(n+1), 1+r.IntN(3)
				s, key := words[r.IntN(len(words))], keys[r.IntN(len(keys))]
				if op == 1 && n == 0 {
					op = 0
				}
				if op == 1 {
					i = min(i, n-1)
					l = min(l, n-i)
				}
				for _, d := range []*Doc{hot, cold} {
					txt := xmlKeyedNode(d, "xml")
					at := &txt.abstractType
					d.Transact(func(txn *Transaction) {
						switch op {
						case 0:
							txt.Insert(txn, i, s, nil)
						case 1:
							txt.Delete(txn, i, l)
						case 2:
							txt.Insert(txn, i, s, Attributes{"bold": true})
						case 3:
							txt.Format(txn, i, l, Attributes{"bold": nil})
						case 4:
							setXmlKeyedContent(txn, at, key, NewContentAny(s))
						default:
							setXmlKeyedContent(txn, at, key, NewContentType(&NewMapPrelim().abstractType))
						}
					})
				}
				switch op {
				case 0, 2:
					model = model[:i] + s + model[i:]
				case 1:
					model = model[:i] + model[i+l:]
				}
				for _, d := range []*Doc{hot, cold} {
					txt := xmlKeyedNode(d, "xml")
					if got := txt.ToString(); got != model {
						t.Fatalf("%s: text %q, want %q", where, got, model)
					}
					if got := txt.Len(); got != len(model) {
						t.Fatalf("%s: length %d, want %d", where, got, len(model))
					}
				}
				hotText := xmlKeyedNode(hot, "xml")
				if got, want := hotText.ToDelta(), xmlKeyedNode(cold, "xml").ToDelta(); !reflect.DeepEqual(got, want) {
					t.Fatalf("%s: through markers %v, cold %v", where, got, want)
				}
				requireXmlKeyedMarkers(t, &hotText.abstractType, where)
				used = used || len(hotText.markers) > 0
			}
			requireXmlKeyedOrigins(t, hot, fmt.Sprintf("seed %d", seed))
		}
		if !used {
			t.Fatal("no edit left a search marker, so markers went untested")
		}
	})
}

// requireXmlKeyedMarkers requires every search marker of at to hold its
// item's rendered start, the invariant every marker lookup trusts.
func requireXmlKeyedMarkers(t *testing.T, at *abstractType, where string) {
	t.Helper()
	for _, m := range at.markers {
		idx := 0
		for it := at.start; it != nil && it != m.item; it = it.Right {
			if countable, n, _ := at.renderedStep(it); countable {
				idx += n
			}
		}
		if idx != m.index {
			t.Fatalf("%s: marker on %T at %d, rendered at %d", where, m.item.Content, m.index, idx)
		}
	}
}

// A relative position at each index of a text with attributes encodes in
// ygo as in Yjs, and Yjs's resolves in ygo to the index Yjs gives it.
func TestConformance_YXmlText_KeyedEntryRelativePosition(t *testing.T) {
	fx := loadXmlKeyedFixtures(t)
	runXmlKeyedScripts(t, fx.scripts(t, "relpos_xml", "relpos_text_root")...)
}

// An attribute whose value is a nested shared type, set, replaced and
// removed by a peer or by the editor, changes no text: the observer's delta
// holds no insert, delete or retain for it, as Yjs's holds none. A retain
// ends at a marker that closes a change, as Yjs's does.
func TestConformance_YXmlText_KeyedEntryObserverDelta(t *testing.T) {
	fx := loadXmlKeyedFixtures(t)
	scripts := fx.scripts(t, "delta_peer_nested", "delta_editor_nested", "delta_concurrent_delete_then_format")
	runXmlKeyedScripts(t, scripts...)
	for _, sc := range scripts[:2] {
		t.Run(sc.Name+"/attribute_only_steps", func(t *testing.T) {
			r := newXmlKeyedReplay(t, sc)
			pre := sc.BaseView
			checked := 0
			for i, st := range sc.Steps {
				where := fmt.Sprintf("step %d (%s)", i, st.Op.K)
				got := r.step(where, pre, st)
				pre = st.View
				if len(st.Events) == 0 || !xmlKeyedNoOps(st.Events) {
					continue
				}
				// Yjs's observer saw the step and no op in it.
				checked++
				if len(got) != len(st.Events) {
					t.Errorf("%s: ygo's observer fired %d times, Yjs's %d", where, len(got), len(st.Events))
				}
				for _, d := range got {
					if len(d) != 0 {
						t.Errorf("%s: ygo's observer delta %v for a step that changes only an attribute", where, d)
					}
				}
			}
			if checked == 0 {
				t.Fatal("no step changes only an attribute")
			}
		})
	}
}

// xmlKeyedNoOps reports whether every delta in events is empty.
func xmlKeyedNoOps(events [][]any) bool {
	for _, d := range events {
		if len(d) != 0 {
			return false
		}
	}
	return true
}

// Undo and redo of a delete next to an attribute, and of the whole XML text
// node whose attribute ygo lists after its text, restore on sequence
// neighbours alone, as Yjs does. An XML element's restored child skips the
// element's attribute ahead of it too.
func TestConformance_YXmlText_KeyedEntryUndoRedo(t *testing.T) {
	fx := loadXmlKeyedFixtures(t)
	runXmlKeyedScripts(t, fx.scripts(t, "undo_delete_after_attribute", "undo_unlinked_node")...)

	t.Run("xml_element_child", func(t *testing.T) {
		doc := New(WithClientID(1), WithGC(false))
		frag := doc.GetXmlFragment("x")
		el := NewYXmlElement("p")
		doc.Transact(func(txn *Transaction) { frag.Insert(txn, 0, el) })
		doc.Transact(func(txn *Transaction) { el.InsertElement(txn, 0, NewYXmlElement("b")) })
		doc.Transact(func(txn *Transaction) { el.SetAttribute(txn, "class", "c") })
		if el.start == nil || el.start.ParentSub == nil || el.start.Right == nil || el.start.Right.ParentSub != nil {
			t.Fatal("the element's list is not the attribute, then the child")
		}
		um := NewUndoManager(doc, []SharedType{frag})
		defer um.Destroy()
		doc.Transact(func(txn *Transaction) { el.Delete(txn, 0, 1) })
		if !um.Undo() {
			t.Fatal("the delete was not undone")
		}
		if got := el.Len(); got != 1 {
			t.Fatalf("the element has %d children, want 1", got)
		}
		if v, ok := el.GetAttribute("class"); !ok || v != "c" {
			t.Fatalf("class is (%q, %v), want \"c\"", v, ok)
		}
		requireXmlKeyedOrigins(t, doc, "after the undo")
	})
}

// A fixed-seed, fixed-length mix on an XML text whose attributes, a nested
// shared type among them, sit ahead of its text in ygo's list: the editor
// inserts (plain and with attributes), deletes and formats at the start, the
// end and between characters, and sets and removes attributes; a peer sets
// and removes attributes, the empty key included, and types plain text.
// Every step must pass every check of the curated scripts.
func TestConformance_YXmlText_KeyedEntryDifferential(t *testing.T) {
	fx := loadXmlKeyedFixtures(t)
	rnd := fx.Random
	if rnd.Seed != xmlKeyedRandomSeed || rnd.Steps != xmlKeyedRandomSteps || len(rnd.Script.Steps) != xmlKeyedRandomSteps {
		t.Fatalf("random script: seed %d, %d steps recorded of %d, want seed %d with %d steps",
			rnd.Seed, len(rnd.Script.Steps), rnd.Steps, xmlKeyedRandomSeed, xmlKeyedRandomSteps)
	}
	t.Logf("random script: seed %d, %d steps", rnd.Seed, rnd.Steps)
	runXmlKeyedScripts(t, rnd.Script)
}
