package pbbstream

import (
	"bytes"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/streamingfast/bstream/iox"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// blockFieldTrailer is the field number of [Block.Trailer], always the highest of the message. A
// test walks the Block descriptor and fails when a field has no decode case in [unmarshalBlock].
const blockFieldTrailer protowire.Number = 30

// UnmarshalZeroCopy decodes a serialized [Block] into b, replacing its content, the same way
// [google.golang.org/protobuf/proto.Unmarshal] would but without copying the payload.
//
// # Zero-copy contract
//
// [Block.Payload] value (and the deprecated [Block.PayloadBuffer]) ALIASES data. The caller must
// not modify or reuse data for as long as b, or any slice taken from it, is in use, which means
// a buffer per block: never one recycled for the next block while b is alive. Appending to the
// aliased slices is safe (their capacity is clipped) but they must be treated as read only. Use
// [Block.UnmarshalCopy] when the buffer cannot be kept.
//
// # Decoding rules
//
// Fields are visited in any order. Unknown fields, and known fields carrying an unexpected wire
// type, are skipped without failing. Like [google.golang.org/protobuf/proto.Unmarshal], a singular scalar seen several times
// keeps its last value and a message field seen several times is merged. On error, b is left
// partially filled and must not be used.
//
// # Trailer
//
// The returned [iox.ByteRange] is the byte range, tag and length included, of the [Block.Trailer]
// (field 30) inside data, or the zero [iox.ByteRange] when absent. Removing it from data (see
// [iox.ByteRange.Without]) gives a valid serialized [Block] without trailer. When the trailer is
// (invalidly) repeated, the range is the one of the last occurrence.
func (b *Block) UnmarshalZeroCopy(data []byte) (trailer iox.ByteRange, err error) {
	return unmarshalBlock(data, b, false)
}

// UnmarshalCopy is [Block.UnmarshalZeroCopy] for a buffer that cannot be kept: the payload is
// copied with a single allocation, so b does not reference data once it returns. It is still
// faster than [google.golang.org/protobuf/proto.Unmarshal] since the rest of the block is decoded by hand.
func (b *Block) UnmarshalCopy(data []byte) (trailer iox.ByteRange, err error) {
	trailer, err = unmarshalBlock(data, b, false)
	if err != nil {
		return iox.ByteRange{}, err
	}

	if b.Payload != nil {
		b.Payload.Value = bytes.Clone(b.Payload.Value)
	}
	b.PayloadBuffer = bytes.Clone(b.PayloadBuffer)
	return trailer, nil
}

// UnmarshalHeaderZeroCopy is [Block.UnmarshalZeroCopy] without the payload: field 11 (and the
// deprecated payload_buffer) is skipped without any copy, so [Block.Payload] stays nil. Use it
// when only the block header (number, id, timestamp, trailer, ...) is needed. The trailer range
// is returned the same way. Nothing in b references data afterwards.
func (b *Block) UnmarshalHeaderZeroCopy(data []byte) (trailer iox.ByteRange, err error) {
	return unmarshalBlock(data, b, true)
}

func unmarshalBlock(data []byte, b *Block, skipPayload bool) (trailer iox.ByteRange, err error) {
	b.Reset()

	total := len(data)
	for len(data) > 0 {
		fieldStart := total - len(data)

		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return iox.ByteRange{}, protowire.ParseError(n)
		}
		data = data[n:]

		switch typ {
		case protowire.VarintType:
			v, n := protowire.ConsumeVarint(data)
			if n < 0 {
				return iox.ByteRange{}, protowire.ParseError(n)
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
				return iox.ByteRange{}, protowire.ParseError(n)
			}
			data = data[n:]

			switch num {
			case 2:
				if !utf8.Valid(v) {
					return iox.ByteRange{}, errors.New("block id is not valid UTF-8")
				}
				b.Id = string(v)
			case 3:
				if !utf8.Valid(v) {
					return iox.ByteRange{}, errors.New("block parent_id is not valid UTF-8")
				}
				b.ParentId = string(v)
			case 4:
				if b.Timestamp == nil {
					b.Timestamp = &timestamppb.Timestamp{}
				}
				if err := unmarshalTimestamp(v, b.Timestamp); err != nil {
					return iox.ByteRange{}, fmt.Errorf("timestamp: %w", err)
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
					return iox.ByteRange{}, fmt.Errorf("payload: %w", err)
				}
			case blockFieldTrailer:
				if b.Trailer == nil {
					b.Trailer = &BlockTrailer{}
				}
				if err := unmarshalTrailer(v, b.Trailer); err != nil {
					return iox.ByteRange{}, fmt.Errorf("trailer: %w", err)
				}
				trailer = iox.ByteRange{Start: fieldStart, End: total - len(data)}
			}

		default:
			n := protowire.ConsumeFieldValue(num, typ, data)
			if n < 0 {
				return iox.ByteRange{}, protowire.ParseError(n)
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

		if typ == protowire.BytesType && num >= 1 && num <= 4 {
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
			case 4:
				target = &t.FirstSeenAt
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
