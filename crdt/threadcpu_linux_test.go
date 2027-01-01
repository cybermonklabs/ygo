//go:build linux

package crdt

import (
	"math"
	"runtime"
	"runtime/debug"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

// clockThreadCPUTimeID is CLOCK_THREAD_CPUTIME_ID, which counts the calling
// thread's CPU time to the nanosecond; getrusage(RUSAGE_THREAD) counts it too,
// but can lag behind for the running thread.
const clockThreadCPUTimeID = 3

// threadCPUClock measures the CPU time f runs on one locked thread, with the
// collector run before f and paused during it, so neither a wait for a core
// nor the marking f happens to assist changes the result. It skips the test
// where the clock counts in steps too long for the work these tests time, as
// it does in some sandboxes.
func threadCPUClock(tb testing.TB) func(f func()) time.Duration {
	const longest = 100 * time.Microsecond
	if step := threadCPUStep(); step > longest {
		tb.Skipf("the per-thread CPU clock of this machine counts in steps of %v, and this test needs at most %v", step, longest)
	}
	return func(f func()) time.Duration {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		runtime.GC()
		defer debug.SetGCPercent(debug.SetGCPercent(-1))
		start := threadCPUNow()
		f()
		return threadCPUNow() - start
	}
}

// threadCPUStep is the least by which the clock moves forward.
func threadCPUStep() time.Duration {
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	step := time.Duration(math.MaxInt64)
	for range 8 {
		start := threadCPUNow()
		next := start
		for next == start {
			next = threadCPUNow()
		}
		step = min(step, next-start)
	}
	return step
}

func threadCPUNow() time.Duration {
	var ts syscall.Timespec
	if _, _, errno := syscall.Syscall(syscall.SYS_CLOCK_GETTIME, clockThreadCPUTimeID, uintptr(unsafe.Pointer(&ts)), 0); errno != 0 {
		panic(errno)
	}
	return time.Duration(ts.Nano())
}
