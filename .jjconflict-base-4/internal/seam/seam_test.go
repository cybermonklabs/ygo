package seam

import (
	"slices"
	"testing"
)

// Run runs the hook set last at its point, with the origin it is given, and
// no other point's; restore puts back the hook before it, and with none left
// Run runs nothing.
func TestUnit_Run_RunsThePointsHookUntilRestored(t *testing.T) {
	Run("p", "unset") // no hook: nothing runs
	var got []string
	restore := Set("p", func(origin any) { got = append(got, "p:"+origin.(string)) })
	restoreQ := Set("q", func(origin any) { got = append(got, "q:"+origin.(string)) })
	Run("p", "a")
	Run("q", "a")
	inner := Set("p", func(origin any) { got = append(got, "inner:"+origin.(string)) })
	Run("p", "b")
	inner()
	Run("p", "c")
	restoreQ()
	Run("q", "c")
	restore()
	Run("p", "d")
	want := []string{"p:a", "q:a", "inner:b", "p:c"}
	if !slices.Equal(got, want) {
		t.Fatalf("hook calls = %v, want %v", got, want)
	}
	if hooks.Load() != nil {
		t.Fatal("hooks remain once every one is restored")
	}
}
