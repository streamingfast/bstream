package iox

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestRange(t *testing.T) {
	data := []byte("0123456789")

	assert.True(t, Range{}.IsZero())
	head, tail := Range{}.Without(data)
	assert.Equal(t, data, head)
	assert.Empty(t, tail)
	assert.Nil(t, Range{}.Bytes(data))

	r := Range{Start: 3, End: 6}
	assert.False(t, r.IsZero())
	assert.Equal(t, 3, r.Len())
	assert.Equal(t, []byte("345"), r.Bytes(data))
	head, tail = r.Without(data)
	assert.Equal(t, []byte("012"), head)
	assert.Equal(t, []byte("6789"), tail)

	head, tail = Range{Start: 7, End: 10}.Without(data)
	assert.Equal(t, []byte("0123456"), head)
	assert.Empty(t, tail)
}
