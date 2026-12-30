package crdt

import "errors"

// ApplyOutcome is what one apply of ApplyUpdateV1Outcome did with its update.
type ApplyOutcome struct {
	// Integrated is the commit's own update: the bytes the document's
	// OnUpdate observers are handed, the very slice when there are any, so
	// the caller must not modify it. An apply that took several commits
	// (Doc.SetStagedReplay) has their updates merged into one here. It
	// carries what the apply integrated and deleted, what the drain of the
	// pending queue landed with it included, and nothing that parked. A
	// guarded landing is a commit of its own and is not in this outcome, not
	// even one that came before the first commit of the apply
	// (Doc.SetGuardedRetry) or between two of them: a caller that forwards
	// Integrated forwards those from Doc.OnGuardedCommit. It is nil when no
	// commit changed anything: the document already held all of the update, or
	// the update only parked, or the apply was refused whole.
	Integrated []byte
	// Parked is whether the apply left some of the update outside the
	// document's store once it stood: a struct the update carries, or a
	// clock it deletes, past the clocks the store holds of its client. Such a
	// struct waits in the ordinary pending queue, parked or merged into a
	// struct the queue held, is guarded (SetGuardedParking), or was discarded
	// with a drain the document took back. What the document already held,
	// and parked content the apply's own drain landed, the store holds; so
	// it does a guarded struct that landed before the apply returned, where
	// the document replays in stages. It is false for an apply that returned
	// an error other than one wrapping ErrApplyCheckDrain, which leaves the
	// update standing.
	Parked bool
	// Held is whether the document already held all of the update, so the
	// apply changed and parked nothing (ApplyUpdateV1Held).
	Held bool
	// Drained is whether the drain of the pending queue that ends each commit
	// of the apply landed anything: integrated a struct an earlier apply
	// parked, or applied a deletion one parked. What it landed is in
	// Integrated, and the update's sender lacks it as every other holder of
	// the document does, since the content waited outside the document. A
	// drain the document took back landed nothing.
	Drained bool
	// Landed is, for an apply that returned an error, what
	// ApplyUpdateV1Landed returns: what the call left in the document, the
	// ordinary structs and deletions it parked included, guarded structs
	// excluded; nil otherwise.
	Landed []byte
}

// ApplyUpdateV1Outcome is ApplyUpdateV1Held that also reports what the
// commit integrated, whether the drain of the pending queue landed anything,
// and whether the update stood with part of it parked (ApplyOutcome), read
// under the lock the apply holds, so a concurrent apply cannot change the
// answer. To report Parked it reads the update's structs and delete set once
// more, without decoding their content, after the apply; to report
// Integrated it encodes the commit's update when the commit changed the
// document, as it does for an OnUpdate observer.
//
// On a document that replays in stages (Doc.SetStagedReplay) the outcome is
// of all the commits of the call. Parked is then read after the last of them,
// under a lock of its own: what a concurrent apply has stored of the update by
// then is not parked, since the document holds it.
func ApplyUpdateV1Outcome(doc *Doc, update []byte, origin any) (out ApplyOutcome, err error) {
	err = ApplyUpdateV1OutcomeInto(doc, update, origin, &out)
	return out, err
}

// ApplyUpdateV1OutcomeInto is ApplyUpdateV1Outcome that reports into out, for a
// caller that recovers a panic of the document's callbacks. One can panic once
// the update, or a part of it, has committed. The panic goes on, and out then
// has what those commits integrated and whether their drains landed anything
// (Integrated, Drained): nothing where the panic took the update back. Parked
// and Landed tell nothing then. DocContainsUpdateV1 says whether the document
// holds all of the update.
func ApplyUpdateV1OutcomeInto(doc *Doc, update []byte, origin any, out *ApplyOutcome) (err error) {
	*out = ApplyOutcome{}
	if frame := doc.newStagedFrame(); frame != nil {
		return frame.applyReporting(doc, update, origin, out)
	}
	var failed *[]byte
	doc.Transact(func(txn *Transaction) {
		txn.Local = false // Yjs readUpdate: transact(..., local=false)
		txn.outcome = out
		err = applyV1Txn(txn, update)
		if err == nil || errors.Is(err, ErrApplyCheckDrain) {
			out.Parked = updatePastStore(txn.doc.store, update)
		}
		if err != nil {
			// Encoded at commit, after the GC, as OnUpdate's update is.
			failed = new([]byte)
			txn.landed = failed
		} else if !out.Parked && !txn.changesDoc() {
			// An apply that changed nothing and left nothing past the store
			// held all of update, as ApplyUpdateV1Held decides it.
			if structs, ds, decodeErr := decodeStructsV1(New(), update); decodeErr == nil {
				out.Held = storeContains(txn.doc.store, structs, ds)
			}
		}
	}, origin)
	if failed != nil {
		out.Landed = *failed
	}
	return err
}

// applyReporting is ApplyUpdateV1OutcomeInto of f.
func (f *stagedFrame) applyReporting(d *Doc, update []byte, origin any, out *ApplyOutcome) (err error) {
	f.relays, f.outcome = true, out
	held := false
	// Deferred, so that out is filled while a panic that run raises goes on.
	defer func() {
		out.Held = held && err == nil && f.commits == 0
		out.Integrated, err = joinCommits(f.integrated, err)
	}()
	err = f.run(d, origin, applyOptions{}, func(txn *Transaction) error {
		applyErr := applyV1Txn(txn, update)
		held = applyErr == nil && !txn.changesDoc() && holdsUpdate(txn, update)
		return applyErr
	})
	if err == nil || errors.Is(err, ErrApplyCheckDrain) {
		d.mu.RLock()
		out.Parked = updatePastStore(d.store, update)
		d.mu.RUnlock()
	}
	if err != nil {
		out.Landed, err = f.relayed(err)
	}
	return err
}

// reportsDrain is whether the drain in hand should look for what it landed:
// only an apply of ApplyUpdateV1Outcome reports it, and only until it has
// found something, so every other apply pays nothing for it.
func reportsDrain(txn *Transaction) bool {
	return txn.outcome != nil && !txn.outcome.Drained
}

// noteDrained records on txn's ApplyUpdateV1Outcome that the drain of the
// pending queue landed something (ApplyOutcome.Drained).
func noteDrained(txn *Transaction) {
	txn.outcome.Drained = true
}

// drainIntegrated is whether the drain integrated one of items, the parked
// structs it took up: one it took out of the queue (done) whose first clock
// the store now holds. A struct the drain dropped is out of the queue and
// not in the store.
func drainIntegrated(store *StructStore, items []*Item, done []bool) bool {
	for i, item := range items {
		if done[i] && store.NextClock(item.ID.Client) > item.ID.Clock {
			return true
		}
	}
	return false
}

// updatePastStore reports whether the V1 update carries a struct, other than
// a Skip, or deletes a clock, past the clocks store holds of its client. A
// client's structs enter the store in clock order, each once its
// dependencies are there, so every struct the store lacks of a client, and
// every deletion of a clock the store lacks, lies past the store's next clock
// for that client; what lies past it the apply parked, merged into the queue,
// or saw discarded. The structs are scanned without decoding their content.
// An update that does not scan reaches past nothing. The caller holds the
// document lock.
func updatePastStore(store *StructStore, update []byte) bool {
	s := newPendingScanner(update, false)
	groups := s.uint()
	for i := uint64(0); i < groups && s.err == nil; i++ {
		n := s.uint()
		c := s.client()
		at := s.uint()
		next := store.NextClock(c)
		for j := uint64(0); j < n && s.err == nil; j++ {
			length, skip, _, _ := s.item()
			end, err := structEnd(at, length)
			if s.err != nil || err != nil {
				return false
			}
			if !skip && end > next {
				return true
			}
			at = end
		}
	}
	clients := s.uint()
	for i := uint64(0); i < clients && s.err == nil; i++ {
		c := ClientID(s.uint())
		ranges := s.uint()
		next := store.NextClock(c)
		for j := uint64(0); j < ranges && s.err == nil; j++ {
			clock, length := s.uint(), s.uint()
			end, err := structEnd(clock, length)
			if s.err != nil || err != nil {
				return false
			}
			if length > 0 && end > next {
				return true
			}
		}
	}
	return false
}
