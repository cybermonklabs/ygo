package crdt

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// textItemsRow is one state Yjs built and Yjs's walk of a text in it, read in
// a fresh document that applied the state.
type textItemsRow struct {
	Name string `json:"name"`
	GC   bool   `json:"gc"`
	// Root names the text, or with XML the XML fragment from which the child
	// indexes in XML lead to a YXmlText.
	Root  string           `json:"root"`
	XML   []int            `json:"xml"`
	V1    string           `json:"v1"`
	V2    string           `json:"v2"`
	Items []textItemRecord `json:"items"`
}

// textItemRecord is a TextItem as the fixture writes it: IDs as [client,
// clock], the content's Yjs content reference (getRef, its tag in the update
// format) as kind, and the content as its text, its format key and value as a
// pair, its embed, or null.
type textItemRecord struct {
	ID      [2]uint64  `json:"id"`
	Origin  *[2]uint64 `json:"origin"`
	Right   *[2]uint64 `json:"right"`
	Index   int        `json:"index"`
	Len     uint64     `json:"len"`
	Deleted bool       `json:"deleted"`
	Kind    uint8      `json:"kind"`
	Content any        `json:"content"`
}

func textItemID(id *ID) *[2]uint64 {
	if id == nil {
		return nil
	}
	return &[2]uint64{uint64(id.Client), id.Clock}
}

// textItemRecords walks txt with EachTextItem and returns the records, passed
// through JSON as the fixture's are, so content values compare as JSON.
func textItemRecords(t *testing.T, txt interface{ EachTextItem(func(TextItem) bool) }) []textItemRecord {
	t.Helper()
	records := []textItemRecord{}
	txt.EachTextItem(func(it TextItem) bool {
		rec := textItemRecord{
			ID:      [2]uint64{uint64(it.ID.Client), it.ID.Clock},
			Origin:  textItemID(it.Origin),
			Right:   textItemID(it.OriginRight),
			Index:   it.Index,
			Len:     it.Len,
			Deleted: it.Deleted,
		}
		switch c := it.Content.(type) {
		case *ContentDeleted:
			rec.Kind = wireDeleted
		case *ContentString:
			rec.Kind, rec.Content = wireString, c.Str
		case *ContentEmbed:
			rec.Kind, rec.Content = wireEmbed, c.Val
		case *ContentFormat:
			rec.Kind, rec.Content = wireFormat, []any{c.Key, c.Val}
		case *ContentType:
			rec.Kind = wireType
		default:
			t.Fatalf("a text item holds %T, which no Yjs text holds", it.Content)
		}
		records = append(records, rec)
		return true
	})
	raw, err := json.Marshal(records)
	require.NoError(t, err)
	var decoded []textItemRecord
	require.NoError(t, json.Unmarshal(raw, &decoded))
	return decoded
}

// textItemsText is the text row names in doc. It is read after the state is
// applied, as the generator reads it, so neither side runs a format cleanup
// on a root text when the state arrives.
func textItemsText(t *testing.T, doc *Doc, row textItemsRow) interface{ EachTextItem(func(TextItem) bool) } {
	t.Helper()
	if len(row.XML) == 0 {
		return doc.GetText(row.Root)
	}
	parent := doc.GetXmlFragment(row.Root)
	last := len(row.XML) - 1
	for _, at := range row.XML[:last] {
		elem, ok := parent.Children()[at].(*YXmlElement)
		require.True(t, ok, "XML child %d is not an element", at)
		parent = &elem.YXmlFragment
	}
	text, ok := parent.Children()[row.XML[last]].(*YXmlText)
	require.True(t, ok, "XML child %d is not a text", row.XML[last])
	return text
}

// Fixtures: testutil/gen_fixtures_textitems.js. Each Yjs state is applied, V1
// and V2, to a fresh document with the row's GC setting, and EachTextItem
// must visit the items Yjs's walk of that state visits, in the same order,
// each with the same ID, origins, UTF-16 index, length, deletion and content.
func TestConformance_TextItems_MatchesYjs(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "textitems_yjs_fixtures.json"))
	require.NoError(t, err)
	var rows []textItemsRow
	require.NoError(t, json.Unmarshal(raw, &rows))
	require.NotEmpty(t, rows)
	for _, row := range rows {
		for _, form := range []struct {
			name  string
			state string
			apply func(*Doc, []byte, any) error
		}{{"v1", row.V1, ApplyUpdateV1}, {"v2", row.V2, ApplyUpdateV2}} {
			t.Run(row.Name+"/"+form.name, func(t *testing.T) {
				doc := New(WithClientID(1000), WithGC(row.GC))
				defer doc.Destroy()
				require.NoError(t, form.apply(doc, mustHex(t, form.state), nil))
				require.Equal(t, row.Items, textItemRecords(t, textItemsText(t, doc, row)))
			})
		}
	}
}
