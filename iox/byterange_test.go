package iox

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestByteRange(t *testing.T) {
	data := []byte("0123456789")

	assert.True(t, ByteRange{}.IsZero())
	head, tail := ByteRange{}.Without(data)
	assert.Equal(t, data, head)
	assert.Empty(t, tail)
	assert.Nil(t, ByteRange{}.Bytes(data))

	r := ByteRange{Start: 3, End: 6}
	assert.False(t, r.IsZero())
	assert.Equal(t, 3, r.Len())
	assert.Equal(t, []byte("345"), r.Bytes(data))
	head, tail = r.Without(data)
	assert.Equal(t, []byte("012"), head)
	assert.Equal(t, []byte("6789"), tail)

	head, tail = ByteRange{Start: 7, End: 10}.Without(data)
	assert.Equal(t, []byte("0123456"), head)
	assert.Empty(t, tail)
}
