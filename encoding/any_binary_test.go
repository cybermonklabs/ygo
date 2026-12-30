package encoding_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/reearth/ygo/encoding"
)

// A binary value outlives the message it was read from, so it holds bytes of
// its own and not the message.
func TestUnit_Decoder_ReadAny_ABinaryValueSharesNothingWithTheBuffer(t *testing.T) {
	enc := encoding.NewEncoder()
	enc.WriteAny(map[string]any{"b": []any{[]byte{1, 2, 3}, []byte{}}})
	buffer := append([]byte{}, enc.Bytes()...)
	got, err := encoding.NewDecoder(buffer).ReadAny()
	require.NoError(t, err)
	clear(buffer)
	require.Equal(t, map[string]any{"b": []any{[]byte{1, 2, 3}, []byte{}}}, got)
}
