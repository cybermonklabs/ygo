package crdt

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAnUpdateTheLibraryWritesIsOneItReads(t *testing.T) {
	const half = int(maxV2Items / 2)
	merge := func(updates ...[]byte) func(t *testing.T) ([]byte, error) {
		return func(*testing.T) ([]byte, error) { return MergeUpdatesV1(updates...) }
	}
	mergeV2 := func(updates ...[]byte) func(t *testing.T) ([]byte, error) {
		return func(t *testing.T) ([]byte, error) {
			for i, update := range updates {
				converted, err := UpdateV1ToV2(update)
				require.NoError(t, err)
				updates[i] = converted
			}
			merged, err := MergeUpdatesV2(updates...)
			if err != nil {
				return nil, err
			}
			converted, err := UpdateV2ToV1(merged)
			require.NoError(t, err)
			return converted, nil
		}
	}
	cut := func(update []byte) func(t *testing.T) ([]byte, error) {
		return func(*testing.T) ([]byte, error) {
			kept, _, err := CutUpdateV1(update, map[ClientID][]ClockRange{1: {{Clock: 1, Len: 1}}})
			return kept, err
		}
	}
	for _, tc := range []struct {
		name    string
		write   func(t *testing.T) ([]byte, error)
		structs int
	}{
		{"a merge at the cap", merge(gcRunUpdate(1, half), gcRunUpdate(2, half)), 2 * half},
		{"a merge one past the cap", merge(gcRunUpdate(1, half), gcRunUpdate(2, half+1)), 2*half + 1},
		{"a merge with a gap, at the cap", merge(gcRunUpdate(1, half), gcRunFrom(ID{Client: 1, Clock: uint64(half) + 9}, 1, half-1)), 2 * half},
		{"a merge whose gap is one past the cap", merge(gcRunUpdate(1, half), gcRunFrom(ID{Client: 1, Clock: uint64(half) + 9}, 1, half)), 2*half + 1},
		{"a merge in the second format at the cap", mergeV2(gcRunUpdate(1, half), gcRunUpdate(2, half)), 2 * half},
		{"a merge in the second format, one past the cap", mergeV2(gcRunUpdate(1, half), gcRunUpdate(2, half+1)), 2*half + 1},
		{"a cut in the middle of a struct, at the cap", cut(gcRunFrom(ID{Client: 1}, 3, 2*half-2)), 2 * half},
		{"a cut in the middle of a struct, one past the cap", cut(gcRunFrom(ID{Client: 1}, 3, 2*half-1)), 2*half + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if raceEnabled && tc.structs <= int(maxV2Items) {
				t.Skip("one goroutine, and seconds a row under the race detector")
			}
			update, err := tc.write(t)
			if tc.structs > int(maxV2Items) {
				require.ErrorIs(t, err, ErrInvalidUpdate)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.structs, v1StructCount(t, update))
			_, _, err = ParseUpdateMeta(update)
			require.NoError(t, err)
		})
	}
}
