package bstream

import (
	"testing"

	pbbstream "github.com/streamingfast/bstream/pb/sf/bstream/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func validBlock() *pbbstream.Block {
	return &pbbstream.Block{
		Number:    10,
		Id:        "b10",
		ParentId:  "b9",
		ParentNum: 9,
		LibNum:    5,
		Timestamp: timestamppb.Now(),
		Payload:   &anypb.Any{TypeUrl: "type.example.com/test.Block"},
	}
}

func TestValidateBlock(t *testing.T) {
	require.NoError(t, ValidateBlock(validBlock()))

	genesis := validBlock()
	genesis.Number, genesis.ParentId, genesis.ParentNum, genesis.LibNum = 0, "", 0, 0
	require.NoError(t, ValidateBlock(genesis))

	tests := []struct {
		name   string
		mutate func(b *pbbstream.Block)
		expect string
	}{
		{"no id", func(b *pbbstream.Block) { b.Id = "" }, "id is required"},
		{"no parent id", func(b *pbbstream.Block) { b.ParentId = "" }, "parent_id is required"},
		{"no timestamp", func(b *pbbstream.Block) { b.Timestamp = nil }, "timestamp is required"},
		{"invalid timestamp", func(b *pbbstream.Block) { b.Timestamp = &timestamppb.Timestamp{Nanos: -1} }, "timestamp is invalid"},
		{"no payload", func(b *pbbstream.Block) { b.Payload = nil }, "payload is required"},
		{"no type url", func(b *pbbstream.Block) { b.Payload.TypeUrl = "" }, "payload.type_url is required"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := validBlock()
			test.mutate(b)
			assert.ErrorContains(t, ValidateBlock(b), test.expect)
		})
	}

	t.Run("all errors reported", func(t *testing.T) {
		err := ValidateBlock(&pbbstream.Block{Number: 3})
		for _, s := range []string{"id is required", "parent_id is required", "timestamp is required", "payload is required"} {
			assert.ErrorContains(t, err, s)
		}
	})

	assert.Error(t, ValidateBlock(nil))
}

func TestValidateProtocolInit(t *testing.T) {
	fd := func(n int32) *pbbstream.Features {
		return &pbbstream.Features{Transport: &pbbstream.Features_Fd{Fd: &pbbstream.Fd{Number: n}}}
	}

	require.NoError(t, ValidateProtocolInit(&pbbstream.ProtocolInit{}))
	require.NoError(t, ValidateProtocolInit(&pbbstream.ProtocolInit{Features: fd(3)}))
	require.NoError(t, ValidateProtocolInit(&pbbstream.ProtocolInit{
		Features: &pbbstream.Features{Encoding: pbbstream.Encoding_BINARY, Compression: pbbstream.Compression_S2},
		Info:     &pbbstream.Info{Node: &pbbstream.NodeInfo{Name: "geth", Version: "1.0.0"}},
	}))

	tests := []struct {
		name   string
		init   *pbbstream.ProtocolInit
		expect string
	}{
		{"fd without number", &pbbstream.ProtocolInit{Features: fd(0)}, "features.fd: number is required"},
		{"fd nil", &pbbstream.ProtocolInit{Features: &pbbstream.Features{Transport: &pbbstream.Features_Fd{}}}, "features.fd: number is required"},
		{"unknown encoding", &pbbstream.ProtocolInit{Features: &pbbstream.Features{Encoding: 42}}, "features.encoding: unknown value 42"},
		{"unknown compression", &pbbstream.ProtocolInit{Features: &pbbstream.Features{Compression: 42}}, "features.compression: unknown value 42"},
		{"unknown checksum", &pbbstream.ProtocolInit{Features: &pbbstream.Features{Checksum: 42}}, "features.checksum: unknown value 42"},
		{"node without name", &pbbstream.ProtocolInit{Info: &pbbstream.Info{Node: &pbbstream.NodeInfo{}}}, "info.node: name is required"},
		{"node without version", &pbbstream.ProtocolInit{Info: &pbbstream.Info{Node: &pbbstream.NodeInfo{Name: "geth"}}}, "info.node: version is required"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.ErrorContains(t, ValidateProtocolInit(test.init), test.expect)
		})
	}

	assert.Error(t, ValidateProtocolInit(nil))
}
