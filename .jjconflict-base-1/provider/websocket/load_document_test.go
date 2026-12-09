package websocket_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/crdt"
	ygws "github.com/reearth/ygo/provider/websocket"
)

// documentLoader is contextLoader as a PersistenceAdapterLoadDocument: each
// LoadDocument answers the next of docs, or err, and records the value its
// context carries under loadContextKey.
type documentLoader struct {
	contextLoader
	docs     []*crdt.Doc
	err      error
	docLoads []any
}

func (a *documentLoader) LoadDocument(ctx context.Context, _ string) (*crdt.Doc, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.docLoads = append(a.docLoads, ctx.Value(loadContextKey{}))
	if a.err != nil {
		return nil, a.err
	}
	if len(a.docs) == 0 {
		return nil, nil
	}
	doc := a.docs[0]
	a.docs = a.docs[1:]
	return doc, nil
}

func (a *documentLoader) documentLoads() []any {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]any(nil), a.docLoads...)
}

// handedStoredDoc is a document holding the stored text, decoded from state.
func handedStoredDoc(t *testing.T, state []byte) *crdt.Doc {
	t.Helper()
	doc := crdt.New()
	require.NoError(t, crdt.ApplyUpdateV1(doc, state, nil))
	return doc
}

// A document LoadDocument hands over is the room's document, with no load of
// bytes and no second decode; the server's pending caps apply to it; nil loads
// the room from bytes as before; and an error fails the load, which the next
// call runs again.
func TestUnit_Server_LoadDocument_TheRoomTakesTheHandedDocument(t *testing.T) {
	stored := crdt.New(crdt.WithClientID(1))
	storedText := stored.GetText("t")
	stored.Transact(func(txn *crdt.Transaction) { storedText.Insert(txn, 0, "stored", nil) })
	state := crdt.EncodeStateAsUpdateV1(stored, nil)
	ctx := context.WithValue(context.Background(), loadContextKey{}, "caller")
	touch := func(doc *crdt.Doc, transact func(func(*crdt.Transaction))) {
		text := doc.GetText("t")
		transact(func(txn *crdt.Transaction) { text.Insert(txn, 0, "!", nil) })
	}

	t.Run("a handed document is the room's", func(t *testing.T) {
		handed := handedStoredDoc(t, state)
		adapter := &documentLoader{contextLoader: contextLoader{plainLoader: plainLoader{state: state}}, docs: []*crdt.Doc{handed}}
		srv := ygws.NewServerWithPersistence(adapter)
		t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

		require.NoError(t, srv.Apply(ctx, "room", touch))

		require.Same(t, handed, srv.GetDoc("room"), "the room's document")
		require.Equal(t, []any{"caller"}, adapter.documentLoads(), "the values LoadDocument saw on its context")
		require.Empty(t, adapter.seenValues(), "LoadDocContext ran though the adapter handed a document over")
		require.Zero(t, adapter.loadCount(), "LoadDoc ran though the adapter handed a document over")
		requireStoredText(t, srv)
	})

	t.Run("the server's pending caps apply to a handed document", func(t *testing.T) {
		adapter := &documentLoader{contextLoader: contextLoader{plainLoader: plainLoader{state: state}}, docs: []*crdt.Doc{handedStoredDoc(t, state)}}
		srv := ygws.NewServerWithPersistence(adapter)
		srv.MaxPendingDeleteRanges = 1
		t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

		require.NoError(t, srv.Apply(ctx, "room", touch))

		require.Error(t, crdt.ApplyUpdateV1(srv.GetDoc("room"), twoParkedDeleteRanges(t), nil),
			"an update parking two delete ranges was taken past the server's cap of one")
	})

	t.Run("nil loads the room from bytes", func(t *testing.T) {
		adapter := &documentLoader{contextLoader: contextLoader{plainLoader: plainLoader{state: state}}}
		srv := ygws.NewServerWithPersistence(adapter)
		t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

		require.NoError(t, srv.Apply(ctx, "room", touch))

		require.Equal(t, []any{"caller"}, adapter.documentLoads())
		require.Equal(t, []any{"caller"}, adapter.seenValues(), "LoadDocContext after a nil document")
		requireStoredText(t, srv)
	})

	t.Run("an error fails the load, and the next call loads again", func(t *testing.T) {
		refused := errors.New("refused")
		adapter := &documentLoader{contextLoader: contextLoader{plainLoader: plainLoader{state: state}}, err: refused}
		srv := ygws.NewServerWithPersistence(adapter)
		t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

		require.ErrorIs(t, srv.Apply(ctx, "room", touch), refused)
		require.Nil(t, srv.GetDoc("room"), "a failed load left the room")
		require.Empty(t, adapter.seenValues(), "LoadDocContext ran after LoadDocument failed")

		handed := handedStoredDoc(t, state)
		adapter.mu.Lock()
		adapter.err, adapter.docs = nil, []*crdt.Doc{handed}
		adapter.mu.Unlock()
		require.NoError(t, srv.Apply(ctx, "room", touch))
		require.Same(t, handed, srv.GetDoc("room"))
	})
}

// twoParkedDeleteRanges is an update holding only the delete set of two
// separate ranges of client 5's text, which a document without that text
// parks.
func twoParkedDeleteRanges(t *testing.T) []byte {
	t.Helper()
	author := crdt.New(crdt.WithClientID(5))
	text := author.GetText("t5")
	author.Transact(func(txn *crdt.Transaction) { text.Insert(txn, 0, "abcdef", nil) })
	inserted := author.StateVector()
	author.Transact(func(txn *crdt.Transaction) {
		text.Delete(txn, 1, 1)
		text.Delete(txn, 3, 1)
	})
	return crdt.EncodeStateAsUpdateV1(author, inserted)
}
