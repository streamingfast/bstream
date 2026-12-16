package pbbstream_test

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"
	"unsafe"

	"github.com/streamingfast/bstream/iox"
	pbbstream "github.com/streamingfast/bstream/pb/sf/bstream/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func testTrailer(r *rand.Rand, withReceived bool) *pbbstream.BlockTrailer {
	ts := func() *timestamppb.Timestamp {
		return &timestamppb.Timestamp{Seconds: r.Int64N(2e9), Nanos: int32(r.IntN(1e9))}
	}
	t := &pbbstream.BlockTimings{StartedAt: ts(), EmittedAt: ts()}
	if withReceived {
		t.ReceivedAt = ts()
		t.FirstSeenAt = ts()
	}
	return &pbbstream.BlockTrailer{Timings: t}
}

func testBlock(r *rand.Rand, payloadSize int, withTrailer bool) *pbbstream.Block {
	payload := make([]byte, payloadSize)
	for i := range payload {
		payload[i] = byte(r.IntN(256))
	}

	b := &pbbstream.Block{
		Number:         r.Uint64N(1 << 40),
		Id:             fmt.Sprintf("id-%d", r.Uint64()),
		ParentId:       fmt.Sprintf("parent-%d", r.Uint64()),
		ParentNum:      r.Uint64N(1 << 40),
		LibNum:         r.Uint64N(1 << 40),
		Timestamp:      timestamppb.New(time.Unix(r.Int64N(2e9), int64(r.IntN(1e9)))),
		Payload:        &anypb.Any{TypeUrl: "type.example.com/test.Block", Value: payload},
		PartialIndex:   int32(r.IntN(5)),
		LastPartial:    r.IntN(2) == 0,
		PayloadKind:    pbbstream.Protocol(r.IntN(6)),
		PayloadVersion: int32(r.IntN(10)),
		HeadNum:        r.Uint64N(1 << 40),
	}
	if r.IntN(2) == 0 {
		b.PayloadBuffer = []byte("legacy")
	}
	if withTrailer {
		b.Trailer = testTrailer(r, r.IntN(2) == 0)
	}
	return b
}

// fieldPieces returns the wire encoding of each populated field of m, one piece per field.
func fieldPieces(t *testing.T, m proto.Message) map[protoreflect.FieldNumber][]byte {
	t.Helper()

	pieces := map[protoreflect.FieldNumber][]byte{}
	m.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		single := m.ProtoReflect().New()
		single.Set(fd, v)
		out, err := proto.MarshalOptions{Deterministic: true}.Marshal(single.Interface())
		require.NoError(t, err)
		pieces[fd.Number()] = out
		return true
	})
	return pieces
}

func stripUnknown(m protoreflect.Message) {
	m.SetUnknown(nil)
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsList() && fd.Message() != nil:
			for i := range v.List().Len() {
				stripUnknown(v.List().Get(i).Message())
			}
		case fd.IsMap():
		case fd.Message() != nil:
			stripUnknown(v.Message())
		}
		return true
	})
}

func requireSameAsProto(t *testing.T, data []byte, got *pbbstream.Block) {
	t.Helper()

	want := &pbbstream.Block{}
	require.NoError(t, proto.Unmarshal(data, want))
	stripUnknown(want.ProtoReflect())

	assert.True(t, proto.Equal(want, got), "zero-copy result differs from proto.Unmarshal\nwant: %v\ngot:  %v", want, got)
}

func unknownField(num protowire.Number) []byte {
	return protowire.AppendString(protowire.AppendTag(nil, num, protowire.BytesType), "unknown")
}

func TestBlock_UnmarshalZeroCopy_EqualsProtoUnmarshal(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))

	for i := range 200 {
		t.Run(fmt.Sprintf("block_%d", i), func(t *testing.T) {
			block := testBlock(r, r.IntN(2048), i%3 != 0)
			if i%7 == 0 {
				block.Payload.Value = nil // empty payload
			}
			data, err := proto.Marshal(block)
			require.NoError(t, err)

			got := &pbbstream.Block{}
			trailer, err := got.UnmarshalZeroCopy(data)
			require.NoError(t, err)
			requireSameAsProto(t, data, got)

			if block.Trailer == nil {
				assert.True(t, trailer.IsZero())
			} else {
				assert.False(t, trailer.IsZero())
				// canonical order: trailer is last
				assert.Equal(t, len(data), trailer.End)
			}
		})
	}
}

func TestBlock_UnmarshalZeroCopy_TrailerPositionAndUnknownFields(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	block := testBlock(r, 512, true)
	pieces := fieldPieces(t, block)

	trailerPiece := pieces[30]
	var others [][]byte
	for num, p := range pieces {
		if num != 30 {
			others = append(others, p)
		}
	}
	unknowns := [][]byte{unknownField(100), protowire.AppendVarint(protowire.AppendTag(nil, 200, protowire.VarintType), 7)}

	build := func(trailerAt int) (data []byte, trailerStart int) {
		segments := append(slicesClone(others), unknowns...)
		segments = append(segments[:trailerAt], append([][]byte{trailerPiece}, segments[trailerAt:]...)...)
		for _, s := range segments {
			if &s[0] == &trailerPiece[0] {
				trailerStart = len(data)
			}
			data = append(data, s...)
		}
		return
	}

	for _, at := range []int{0, 3, len(others) + len(unknowns)} {
		t.Run(fmt.Sprintf("trailer_at_%d", at), func(t *testing.T) {
			data, start := build(at)

			got := &pbbstream.Block{}
			trailer, err := got.UnmarshalZeroCopy(data)
			require.NoError(t, err)
			requireSameAsProto(t, data, got)

			assert.Equal(t, iox.ByteRange{Start: start, End: start + len(trailerPiece)}, trailer)
			assert.Equal(t, trailerPiece, trailer.Bytes(data))

			// removing the trailer gives a valid block without trailer
			head, tail := trailer.Without(data)
			stripped := append(slicesClone(head), tail...)
			without := &pbbstream.Block{}
			require.NoError(t, proto.Unmarshal(stripped, without))
			stripUnknown(without.ProtoReflect())
			assert.Nil(t, without.Trailer)
			want := proto.Clone(block).(*pbbstream.Block)
			want.Trailer = nil
			assert.True(t, proto.Equal(want, without))
		})
	}
}

func slicesClone[T any](s []T) []T { return append([]T(nil), s...) }

func TestBlock_UnmarshalZeroCopy_RepeatedTrailerMergeLikeProto(t *testing.T) {
	first := &pbbstream.Block{Trailer: &pbbstream.BlockTrailer{Timings: &pbbstream.BlockTimings{
		StartedAt: &timestamppb.Timestamp{Seconds: 1},
		EmittedAt: &timestamppb.Timestamp{Seconds: 2},
	}}}
	second := &pbbstream.Block{Trailer: &pbbstream.BlockTrailer{Timings: &pbbstream.BlockTimings{
		EmittedAt:  &timestamppb.Timestamp{Seconds: 20},
		ReceivedAt: &timestamppb.Timestamp{Seconds: 30},
	}}}
	a, err := proto.Marshal(first)
	require.NoError(t, err)
	b, err := proto.Marshal(second)
	require.NoError(t, err)
	data := append(slicesClone(a), b...)

	got := &pbbstream.Block{}
	trailer, err := got.UnmarshalZeroCopy(data)
	require.NoError(t, err)
	requireSameAsProto(t, data, got)
	assert.Equal(t, iox.ByteRange{Start: len(a), End: len(data)}, trailer, "range is the last occurrence")
}

func TestBlock_UnmarshalZeroCopy_FirstSeenAt(t *testing.T) {
	started := &timestamppb.Timestamp{Seconds: 100, Nanos: 5}
	emitted := &timestamppb.Timestamp{Seconds: 101, Nanos: 6}
	received := &timestamppb.Timestamp{Seconds: 102, Nanos: 7}
	firstSeen := &timestamppb.Timestamp{Seconds: 99, Nanos: 999}

	tests := []struct {
		name    string
		timings *pbbstream.BlockTimings
		expect  func(t *testing.T, got *pbbstream.BlockTimings)
	}{
		{"present alone", &pbbstream.BlockTimings{FirstSeenAt: firstSeen}, func(t *testing.T, got *pbbstream.BlockTimings) {
			assert.True(t, proto.Equal(firstSeen, got.FirstSeenAt))
			assert.Nil(t, got.StartedAt)
		}},
		{"absent", &pbbstream.BlockTimings{StartedAt: started, EmittedAt: emitted}, func(t *testing.T, got *pbbstream.BlockTimings) {
			assert.Nil(t, got.FirstSeenAt, "absent means unknown")
		}},
		{"equal to started_at", &pbbstream.BlockTimings{FirstSeenAt: started, StartedAt: started}, func(t *testing.T, got *pbbstream.BlockTimings) {
			assert.True(t, proto.Equal(got.StartedAt, got.FirstSeenAt))
		}},
		{"with all others", &pbbstream.BlockTimings{FirstSeenAt: firstSeen, StartedAt: started, EmittedAt: emitted, ReceivedAt: received}, func(t *testing.T, got *pbbstream.BlockTimings) {
			assert.True(t, proto.Equal(firstSeen, got.FirstSeenAt))
			assert.True(t, proto.Equal(started, got.StartedAt))
			assert.True(t, proto.Equal(emitted, got.EmittedAt))
			assert.True(t, proto.Equal(received, got.ReceivedAt))
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			block := &pbbstream.Block{Number: 1, Id: "b1", Trailer: &pbbstream.BlockTrailer{Timings: test.timings}}
			data, err := proto.Marshal(block)
			require.NoError(t, err)

			got := &pbbstream.Block{}
			_, err = got.UnmarshalZeroCopy(data)
			require.NoError(t, err)
			requireSameAsProto(t, data, got)
			test.expect(t, got.Trailer.Timings)
		})
	}

	t.Run("unknown fields still skipped", func(t *testing.T) {
		// BlockTimings field 5 is not defined: it must be skipped, not mistaken for a timestamp.
		raw := protowire.AppendTag(nil, 4, protowire.BytesType)
		raw = protowire.AppendBytes(raw, mustMarshal(t, firstSeen))
		raw = protowire.AppendTag(raw, 5, protowire.BytesType)
		raw = protowire.AppendBytes(raw, []byte("unknown"))
		raw = protowire.AppendTag(raw, 6, protowire.VarintType)
		raw = protowire.AppendVarint(raw, 42)

		trailer := protowire.AppendTag(nil, 1, protowire.BytesType)
		trailer = protowire.AppendBytes(trailer, raw)
		data := protowire.AppendTag(nil, 30, protowire.BytesType)
		data = protowire.AppendBytes(data, trailer)

		got := &pbbstream.Block{}
		_, err := got.UnmarshalZeroCopy(data)
		require.NoError(t, err)
		assert.True(t, proto.Equal(firstSeen, got.Trailer.Timings.FirstSeenAt))
		assert.Nil(t, got.Trailer.Timings.StartedAt)
		assert.Nil(t, got.Trailer.Timings.ReceivedAt)
	})
}

func mustMarshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	data, err := proto.Marshal(m)
	require.NoError(t, err)
	return data
}

func TestBlock_UnmarshalZeroCopy_PayloadAliasesInput(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	block := testBlock(r, 4096, true)
	data, err := proto.Marshal(block)
	require.NoError(t, err)

	got := &pbbstream.Block{}
	_, err = got.UnmarshalZeroCopy(data)
	require.NoError(t, err)

	start := uintptr(unsafe.Pointer(&data[0]))
	end := start + uintptr(len(data))
	p := uintptr(unsafe.Pointer(&got.Payload.Value[0]))
	assert.True(t, p >= start && p < end, "payload.value does not alias the input buffer")
	assert.Equal(t, len(got.Payload.Value), cap(got.Payload.Value), "capacity must be clipped")

	// a write in the buffer is visible through the payload
	data[int(p-start)] ^= 0xff
	assert.Equal(t, data[int(p-start)], got.Payload.Value[0])
}

func TestBlock_UnmarshalZeroCopy_Errors(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	data, err := proto.Marshal(testBlock(r, 64, true))
	require.NoError(t, err)

	for _, cut := range []int{1, 5, len(data) / 2, len(data) - 1} {
		_, err := (&pbbstream.Block{}).UnmarshalZeroCopy(data[:cut])
		assert.Error(t, err, "truncated at %d", cut)
	}

	invalidID := protowire.AppendBytes(protowire.AppendTag(nil, 2, protowire.BytesType), []byte{0xff, 0xfe})
	_, err = (&pbbstream.Block{}).UnmarshalZeroCopy(invalidID)
	assert.Error(t, err)
}

func TestBlock_UnmarshalCopy(t *testing.T) {
	r := rand.New(rand.NewPCG(17, 18))
	block := testBlock(r, 4096, true)
	data, err := proto.Marshal(block)
	require.NoError(t, err)

	got := &pbbstream.Block{}
	trailer, err := got.UnmarshalCopy(data)
	require.NoError(t, err)
	requireSameAsProto(t, data, got)
	assert.Equal(t, len(data), trailer.End)

	// the block does not reference the buffer: overwriting it changes nothing
	want := proto.Clone(got)
	clear(data)
	assert.True(t, proto.Equal(want, got))
}

func TestBlock_UnmarshalHeaderZeroCopy(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 10))
	block := testBlock(r, 1024, true)
	data, err := proto.Marshal(block)
	require.NoError(t, err)

	got := &pbbstream.Block{}
	trailer, err := got.UnmarshalHeaderZeroCopy(data)
	require.NoError(t, err)

	assert.Nil(t, got.Payload)
	assert.Nil(t, got.PayloadBuffer)
	assert.False(t, trailer.IsZero())

	want := proto.Clone(block).(*pbbstream.Block)
	want.Payload = nil
	want.PayloadBuffer = nil
	assert.True(t, proto.Equal(want, got))
}

// TestBlock_UnmarshalZeroCopy_CoversAllFields walks the Block descriptor and fails when a field is
// not decoded: each field is encoded alone with a non-zero value and must survive the decoder.
func TestBlock_UnmarshalZeroCopy_CoversAllFields(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 12))
	full := testBlock(r, 32, true)
	full.Trailer.Timings.ReceivedAt = &timestamppb.Timestamp{Seconds: 5, Nanos: 6}
	full.Trailer.Timings.FirstSeenAt = &timestamppb.Timestamp{Seconds: 7, Nanos: 8}
	full.PartialIndex = 3
	full.LastPartial = true
	full.PayloadKind = pbbstream.Protocol_ETH
	full.PayloadVersion = 2
	full.HeadNum = 9
	full.PayloadBuffer = []byte("legacy")

	requireFullyPopulated(t, full.Trailer.ProtoReflect())

	fields := full.ProtoReflect().Descriptor().Fields()
	for i := range fields.Len() {
		fd := fields.Get(i)
		t.Run(string(fd.Name()), func(t *testing.T) {
			require.True(t, full.ProtoReflect().Has(fd), "test fixture does not populate field %s, extend it", fd.Name())

			single := full.ProtoReflect().New()
			single.Set(fd, full.ProtoReflect().Get(fd))
			data, err := proto.Marshal(single.Interface())
			require.NoError(t, err)

			got := &pbbstream.Block{}
			_, err = got.UnmarshalZeroCopy(data)
			require.NoError(t, err)
			assert.True(t, proto.Equal(single.Interface(), got), "field %s (%d) has no decode case", fd.Name(), fd.Number())
		})
	}

	// BlockMeta mirrors Block's non payload fields, it must keep the same numbers and kinds.
	meta := (&pbbstream.BlockMeta{}).ProtoReflect().Descriptor().Fields()
	for i := range meta.Len() {
		mf := meta.Get(i)
		bf := fields.ByNumber(mf.Number())
		require.NotNil(t, bf, "BlockMeta field %s has no Block counterpart", mf.Name())
		assert.Equal(t, bf.Name(), mf.Name())
		assert.Equal(t, bf.Kind(), mf.Kind())
	}
	assert.NotNil(t, meta.ByNumber(30), "BlockMeta must mirror Block.trailer")
}

// requireFullyPopulated makes sure the fixture sets every field, recursively, so the coverage walk
// above also exercises the nested decoders.
func requireFullyPopulated(t *testing.T, m protoreflect.Message) {
	t.Helper()

	fields := m.Descriptor().Fields()
	for i := range fields.Len() {
		fd := fields.Get(i)
		require.True(t, m.Has(fd), "fixture does not populate %s.%s, extend it", m.Descriptor().Name(), fd.Name())
		if fd.Message() != nil {
			requireFullyPopulated(t, m.Get(fd).Message())
		}
	}
}

func TestBlockTrailerIsHighestField(t *testing.T) {
	fields := (&pbbstream.Block{}).ProtoReflect().Descriptor().Fields()
	for i := range fields.Len() {
		assert.LessOrEqual(t, int(fields.Get(i).Number()), 30)
	}
}

func FuzzBlock_UnmarshalZeroCopy(f *testing.F) {
	r := rand.New(rand.NewPCG(13, 14))
	for i := range 6 {
		data, err := proto.Marshal(testBlock(r, i*40, i%2 == 0))
		require.NoError(f, err)
		f.Add(data)
	}
	f.Add([]byte{})
	f.Add(unknownField(77))

	f.Fuzz(func(t *testing.T, data []byte) {
		got := &pbbstream.Block{}
		trailer, err := got.UnmarshalZeroCopy(data)

		want := &pbbstream.Block{}
		if proto.Unmarshal(data, want) != nil {
			return // we may be more lenient than proto on malformed input, never panic
		}
		require.NoError(t, err, "proto accepts what the zero-copy decoder rejects")
		stripUnknown(want.ProtoReflect())
		require.True(t, proto.Equal(want, got), "want %v got %v", want, got)

		if !trailer.IsZero() {
			require.LessOrEqual(t, trailer.End, len(data))
			head, tail := trailer.Without(data)
			require.Equal(t, len(data)-trailer.Len(), len(head)+len(tail))
		}

		header := &pbbstream.Block{}
		_, err = header.UnmarshalHeaderZeroCopy(data)
		require.NoError(t, err)
	})
}

func BenchmarkUnmarshalBlock(b *testing.B) {
	r := rand.New(rand.NewPCG(15, 16))

	for _, size := range []int{350 << 10, 2300 << 10, 100 << 20} {
		data, err := proto.Marshal(testBlock(r, size, true))
		require.NoError(b, err)

		b.Run(fmt.Sprintf("proto/payload=%dKiB", size>>10), func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				blk := &pbbstream.Block{}
				if err := proto.Unmarshal(data, blk); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("zerocopy/payload=%dKiB", size>>10), func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				blk := &pbbstream.Block{}
				if _, err := blk.UnmarshalZeroCopy(data); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("copy/payload=%dKiB", size>>10), func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				blk := &pbbstream.Block{}
				if _, err := blk.UnmarshalCopy(data); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("header/payload=%dKiB", size>>10), func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				blk := &pbbstream.Block{}
				if _, err := blk.UnmarshalHeaderZeroCopy(data); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMarshalBlock(b *testing.B) {
	r := rand.New(rand.NewPCG(19, 20))

	for _, size := range []int{350 << 10, 2300 << 10} {
		block := testBlock(r, size, true)

		b.Run(fmt.Sprintf("proto/payload=%dKiB", size>>10), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := proto.Marshal(block); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("vtproto/payload=%dKiB", size>>10), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := block.MarshalVT(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
