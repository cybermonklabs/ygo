package crdt

// shrunk is s, copied into a slice made at its length once it holds under a
// quarter of the array it was compacted or cut in, and s itself otherwise;
// an empty s gives nil. A slice compacted or cut in place keeps the array of
// the most it held, which no figure of the queue or the pending deletes
// counts, so a list that grew to a cap and fell to one entry would hold that
// array for as long as the entry stays. The check is one comparison, and a
// copy of under a quarter of the array follows more than three quarters of
// its entries going, so it costs less than one copied entry for each entry
// that went. The caller holds the document lock.
func shrunk[E any](s []E) []E {
	switch {
	case len(s) == 0:
		return nil
	case len(s) < cap(s)/4:
		fresh := make([]E, len(s))
		copy(fresh, s)
		return fresh
	}
	return s
}

// fittedMap is m after gone entries were deleted from it, copied into a map of its own
// size where more went than are left. A map never gives up the room that it grew to,
// and m keeps it where no more went than are left.
func fittedMap[K comparable, V any](m map[K]V, gone int) map[K]V {
	if gone <= len(m) {
		return m
	}
	fresh := make(map[K]V, len(m))
	for k, v := range m { // maps.Clone keeps the room
		fresh[k] = v
	}
	return fresh
}

// shrunkStructs is shrunk for a client's list of structs. A list of a few slots
// stays as it is: an edit that cuts a few structs and joins them again would
// otherwise make the list anew each time.
func shrunkStructs(structs []*Item) []*Item {
	const fewSlots = 16
	if cap(structs) <= fewSlots {
		return structs
	}
	return shrunk(structs)
}
