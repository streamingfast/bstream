// Package iox holds small byte level helpers shared by bstream packages that cannot import each
// other (for example the generated pbbstream package and bstream itself).
package iox

// Range is a half open [Start, End) byte range inside a serialized message. The zero
// value means "absent".
type Range struct {
	Start int
	End   int
}

// IsZero returns true when the range is absent.
func (r Range) IsZero() bool { return r.End <= r.Start }

// Len returns the number of bytes covered by the range.
func (r Range) Len() int { return max(r.End-r.Start, 0) }

// Bytes returns the sub slice of data covered by the range, without copy. data must be the
// buffer the range was obtained from.
func (r Range) Bytes(data []byte) []byte {
	if r.IsZero() {
		return nil
	}
	return data[r.Start:r.End]
}

// Without returns data split in the (up to) two segments left once the range is removed,
// without copy and without re-marshaling. When the range is absent, or last in data (the
// canonical order), the second segment is empty.
func (r Range) Without(data []byte) (head, tail []byte) {
	if r.IsZero() {
		return data, nil
	}
	return data[:r.Start], data[r.End:]
}
