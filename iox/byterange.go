// Package iox holds small byte level helpers shared by bstream packages that cannot import each
// other (for example the generated pbbstream package and bstream itself).
package iox

// ByteRange is a half open [Start, End) byte range inside a serialized message. The zero
// value means "absent".
type ByteRange struct {
	Start int
	End   int
}

// IsZero returns true when the range is absent.
func (r ByteRange) IsZero() bool { return r.End <= r.Start }

// Len returns the number of bytes covered by the range.
func (r ByteRange) Len() int { return max(r.End-r.Start, 0) }

// Bytes returns the sub slice of data covered by the range, without copy. data must be the
// buffer the range was obtained from.
func (r ByteRange) Bytes(data []byte) []byte {
	if r.IsZero() {
		return nil
	}
	return data[r.Start:r.End]
}

// Without returns data split in the (up to) two segments left once the range is removed,
// without copy and without re-marshaling. When the range is absent, or last in data (the
// canonical order), the second segment is empty.
func (r ByteRange) Without(data []byte) (head, tail []byte) {
	if r.IsZero() {
		return data, nil
	}
	return data[:r.Start], data[r.End:]
}
