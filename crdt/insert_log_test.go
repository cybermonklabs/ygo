package crdt

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestUnit_InsertLog_TakenBackAnswersForWhatItHolds(t *testing.T) {
	log, text, other := &insertLog{}, &abstractType{}, &abstractType{}
	add := func(clock uint64, parent *abstractType, value string) {
		content := NewContentString(value)
		log.add(&Item{ID: ID{Client: 10, Clock: clock}, Parent: parent, Content: content}, content)
	}
	under := func(parent *abstractType) (read []string) {
		for item := range log.under(parent) {
			read = append(read, insertedAs(item))
		}
		return read
	}
	add(0, text, "a")
	kept := log.point()
	add(1, other, "b")
	assert.Equal(t, []string{`10:1 string "b"`}, under(other))

	log.truncate(kept)
	add(1, text, "c")

	assert.Equal(t, []string{`10:0 string "a"`, `10:1 string "c"`}, under(text))
	assert.Empty(t, under(other))
}
