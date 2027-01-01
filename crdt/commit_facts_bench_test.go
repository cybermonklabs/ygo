package crdt

import "testing"

// BenchmarkTransact_CommitFactsOfALargeDeletion deletes a text of 20,000 words,
// every second one bold, in one commit whose facts are kept.
func BenchmarkTransact_CommitFactsOfALargeDeletion(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		doc := newTestDoc(1)
		txt := doc.GetText("text")
		doc.Transact(func(txn *Transaction) {
			for w := range 20_000 {
				txt.Insert(txn, 0, "word ", Attributes{"bold": w%2 == 0})
			}
		})
		doc.SetCommitFacts(true)
		doc.SetCommitNote(func(*Transaction, *ApplyView) any { return nil })
		b.StartTimer()

		doc.Transact(func(txn *Transaction) {
			txt.Delete(txn, 0, 5*20_000)
		})
	}
}
