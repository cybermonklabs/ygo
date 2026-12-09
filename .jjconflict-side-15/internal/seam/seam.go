// Package seam holds hooks that let a test make a core package fail where
// that package's API gives no way to, so that a test of another package can
// reach the failure. Production code calls Run at a named point; only tests
// set a hook there. With no hook set anywhere, Run costs one atomic load.
//
// The points, each passed the transaction's origin (a point no code reaches
// never runs its hook):
//
//   - "crdt.buildPhase2": a document builds a committed transaction's
//     observer events, under its lock, before any type's event.
//   - "crdt.YText.prepareFire": an observed text builds its observer event,
//     under the document's lock.
package seam

import "sync/atomic"

// hooks is the hook of each point that has one, nil while none has.
var hooks atomic.Pointer[map[string]func(origin any)]

// Set makes fn run whenever code reaches point, with the origin Run is given:
// a panic in fn is a panic at that point. It returns a function that puts
// back the hook point had before. Set and its restore are meant for one test
// at a time.
func Set(point string, fn func(origin any)) (restore func()) {
	old := swap(point, fn)
	return func() { swap(point, old) }
}

// swap sets point's hook to fn (none for nil) and returns the one it had.
func swap(point string, fn func(origin any)) (old func(origin any)) {
	for {
		cur := hooks.Load()
		next := make(map[string]func(origin any))
		if cur != nil {
			for k, v := range *cur {
				next[k] = v
			}
			old = (*cur)[point]
		}
		if fn == nil {
			delete(next, point)
		} else {
			next[point] = fn
		}
		var store *map[string]func(origin any)
		if len(next) > 0 {
			store = &next
		}
		if hooks.CompareAndSwap(cur, store) {
			return old
		}
	}
}

// Run runs point's hook, if a test set one, with origin.
func Run(point string, origin any) {
	if m := hooks.Load(); m != nil {
		if fn := (*m)[point]; fn != nil {
			fn(origin)
		}
	}
}
