package pbbstream

import (
	"errors"
	"fmt"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// blockFieldTrailer is the field number of [Block.Trailer], always the highest of the message. A
// test walks the Block descriptor and fails when a field has no decode case in [unmarshalBlock].
const blockFieldTrailer protowire.Number = 30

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

// UnmarshalZeroCopy decodes a serialized Block into b, replacing its content, the same way
// proto.Unmarshal would but without copying the payload.
//
// ZERO-COPY CONTRACT: b.Payload.Value (and the deprecated b.PayloadBuffer) ALIASES data. The
// caller must not modify or reuse data for as long as b, or any slice taken from it, is in use,
// which means a buffer per block: never one recycled for the next block while b is alive.
// Appending to the aliased slices is safe (their capacity is clipped) but they must be treated
// as read only.
//
// Fields are visited in any order. Unknown fields, and known fields carrying an unexpected
// wire type, are skipped without failing. Like proto.Unmarshal, a singular scalar seen several
// times keeps its last value and a message field seen several times is merged.
//
// The returned ByteRange is the byte range, tag and length included, of the trailer (field 30)
// inside data, or the zero ByteRange when absent. Removing it from data gives a valid
// serialized Block without trailer, see [ByteRange.Without]. When the trailer is (invalidly)
// repeated, the range is the one of the last occurrence.
//
// On error, b is left partially filled and must not be used.
func (b *Block) UnmarshalZeroCopy(data []byte) (trailer ByteRange, err error) {
	return unmarshalBlock(data, b, false)
}

// UnmarshalHeaderZeroCopy is [Block.UnmarshalZeroCopy] without the payload: field 11 (and the
// deprecated payload_buffer) is skipped without any copy, so b.Payload stays nil. Use it when only
// the block header (number, id, timestamp, trailer, ...) is needed. The trailer range is returned
// the same way.
func (b *Block) UnmarshalHeaderZeroCopy(data []byte) (trailer ByteRange, err error) {
	return unmarshalBlock(data, b, true)
}

func unmarshalBlock(data []byte, b *Block, skipPayload bool) (trailer ByteRange, err error) {
	b.Reset()

	total := len(data)
	for len(data) > 0 {
		fieldStart := total - len(data)

		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return ByteRange{}, protowire.ParseError(n)
		}
		data = data[n:]

		switch typ {
		case protowire.VarintType:
			v, n := protowire.ConsumeVarint(data)
			if n < 0 {
				return ByteRange{}, protowire.ParseError(n)
			}
			data = data[n:]

			switch num {
			case 1:
				b.Number = v
			case 5:
				b.LibNum = v
			case 6:
				b.PayloadKind = Protocol(int32(v))
			case 7:
				b.PayloadVersion = int32(v)
			case 9:
				b.HeadNum = v
			case 10:
				b.ParentNum = v
			case 12:
				b.PartialIndex = int32(v)
			case 13:
				b.LastPartial = protowire.DecodeBool(v)
			}

		case protowire.BytesType:
			v, n := protowire.ConsumeBytes(data)
			if n < 0 {
				return ByteRange{}, protowire.ParseError(n)
			}
			data = data[n:]

			switch num {
			case 2:
				if !utf8.Valid(v) {
					return ByteRange{}, errors.New("block id is not valid UTF-8")
				}
				b.Id = string(v)
			case 3:
				if !utf8.Valid(v) {
					return ByteRange{}, errors.New("block parent_id is not valid UTF-8")
				}
				b.ParentId = string(v)
			case 4:
				if b.Timestamp == nil {
					b.Timestamp = &timestamppb.Timestamp{}
				}
				if err := unmarshalTimestamp(v, b.Timestamp); err != nil {
					return ByteRange{}, fmt.Errorf("timestamp: %w", err)
				}
			case 8:
				if !skipPayload {
					b.PayloadBuffer = v[:len(v):len(v)]
				}
			case 11:
				if skipPayload {
					break
				}
				if b.Payload == nil {
					b.Payload = &anypb.Any{}
				}
				if err := unmarshalAny(v, b.Payload); err != nil {
					return ByteRange{}, fmt.Errorf("payload: %w", err)
				}
			case blockFieldTrailer:
				if b.Trailer == nil {
					b.Trailer = &BlockTrailer{}
				}
				if err := unmarshalTrailer(v, b.Trailer); err != nil {
					return ByteRange{}, fmt.Errorf("trailer: %w", err)
				}
				trailer = ByteRange{Start: fieldStart, End: total - len(data)}
			}

		default:
			n := protowire.ConsumeFieldValue(num, typ, data)
			if n < 0 {
				return ByteRange{}, protowire.ParseError(n)
			}
			data = data[n:]
		}
	}

	return trailer, nil
}

func unmarshalAny(data []byte, a *anypb.Any) error {
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		data = data[n:]

		if typ == protowire.BytesType && (num == 1 || num == 2) {
			v, n := protowire.ConsumeBytes(data)
			if n < 0 {
				return protowire.ParseError(n)
			}
			data = data[n:]

			if num == 1 {
				if !utf8.Valid(v) {
					return errors.New("type_url is not valid UTF-8")
				}
				a.TypeUrl = string(v)
			} else {
				a.Value = v[:len(v):len(v)] // aliases the input
			}
			continue
		}

		n = protowire.ConsumeFieldValue(num, typ, data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		data = data[n:]
	}
	return nil
}

func unmarshalTrailer(data []byte, t *BlockTrailer) error {
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		data = data[n:]

		if typ == protowire.BytesType && num == 1 {
			v, n := protowire.ConsumeBytes(data)
			if n < 0 {
				return protowire.ParseError(n)
			}
			data = data[n:]

			if t.Timings == nil {
				t.Timings = &BlockTimings{}
			}
			if err := unmarshalTimings(v, t.Timings); err != nil {
				return fmt.Errorf("timings: %w", err)
			}
			continue
		}

		n = protowire.ConsumeFieldValue(num, typ, data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		data = data[n:]
	}
	return nil
}

func unmarshalTimings(data []byte, t *BlockTimings) error {
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		data = data[n:]

		if typ == protowire.BytesType && num >= 1 && num <= 3 {
			v, n := protowire.ConsumeBytes(data)
			if n < 0 {
				return protowire.ParseError(n)
			}
			data = data[n:]

			var target **timestamppb.Timestamp
			switch num {
			case 1:
				target = &t.StartedAt
			case 2:
				target = &t.EmittedAt
			case 3:
				target = &t.ReceivedAt
			}
			if *target == nil {
				*target = &timestamppb.Timestamp{}
			}
			if err := unmarshalTimestamp(v, *target); err != nil {
				return err
			}
			continue
		}

		n = protowire.ConsumeFieldValue(num, typ, data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		data = data[n:]
	}
	return nil
}

func unmarshalTimestamp(data []byte, ts *timestamppb.Timestamp) error {
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		data = data[n:]

		if typ == protowire.VarintType && (num == 1 || num == 2) {
			v, n := protowire.ConsumeVarint(data)
			if n < 0 {
				return protowire.ParseError(n)
			}
			data = data[n:]

			if num == 1 {
				ts.Seconds = int64(v)
			} else {
				ts.Nanos = int32(v)
			}
			continue
		}

		n = protowire.ConsumeFieldValue(num, typ, data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		data = data[n:]
	}
	return nil
}
