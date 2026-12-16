package pbbstream_test

import (
	"testing"

	pbbstream "github.com/streamingfast/bstream/pb/sf/bstream/v1"
	"github.com/stretchr/testify/assert"
	"go.uber.org/zap/zapcore"
)

func TestProtocolInit_MarshalLogObject(t *testing.T) {
	var _ zapcore.ObjectMarshaler = (*pbbstream.ProtocolInit)(nil)

	enc := zapcore.NewMapObjectEncoder()
	init := &pbbstream.ProtocolInit{
		Features: &pbbstream.Features{
			Transport:   &pbbstream.Features_Fd{Fd: &pbbstream.Fd{Number: 3}},
			Encoding:    pbbstream.Encoding_BINARY,
			Compression: pbbstream.Compression_S2,
		},
		Info: &pbbstream.Info{Node: &pbbstream.NodeInfo{Name: "geth", Version: "1.0.0"}},
	}
	assert.NoError(t, init.MarshalLogObject(enc))
	assert.Equal(t, map[string]any{
		"transport":    "fd(3)",
		"encoding":     "BINARY",
		"compression":  "S2",
		"checksum":     "CRC32C",
		"node_name":    "geth",
		"node_version": "1.0.0",
	}, enc.Fields)

	enc = zapcore.NewMapObjectEncoder()
	assert.NoError(t, (&pbbstream.ProtocolInit{}).MarshalLogObject(enc))
	assert.Equal(t, map[string]any{"transport": "inline", "encoding": "BASE64", "compression": "NONE", "checksum": "CRC32C"}, enc.Fields)
}
