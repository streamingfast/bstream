package pbbstream

import (
	"fmt"
	"time"

	"go.uber.org/zap/zapcore"
)

func (b *Block) Time() time.Time {
	if b == nil {
		return time.Time{}
	}
	if err := b.Timestamp.CheckValid(); err != nil {
		return time.Time{}
	}

	return b.Timestamp.AsTime()
}
func (b *Block) AsRef() BasicBlockRef {
	if b == nil {
		return BasicBlockRef{"", 0}
	}

	return BasicBlockRef{b.Id, b.Number}
}
func (b *Block) PreviousRef() *BasicBlockRef {
	if b == nil || b.ParentNum == 0 || b.ParentId == "" {
		return &BasicBlockRef{"", 0}
	}
	return &BasicBlockRef{b.ParentId, b.ParentNum}
}

func (b *Block) ToBlocKMeta() *BlockMeta {
	if b == nil {
		return nil
	}

	return &BlockMeta{
		Id:        b.Id,
		Number:    b.Number,
		ParentId:  b.ParentId,
		ParentNum: b.ParentNum,
		LibNum:    b.LibNum,
		Timestamp: b.Timestamp,
	}
}

func (b *Block) GetFirehoseBlockID() string           { return b.Id }
func (b *Block) GetFirehoseBlockNumber() uint64       { return b.Number }
func (b *Block) GetFirehoseBlockParentID() string     { return b.ParentId }
func (b *Block) GetFirehoseBlockParentNumber() uint64 { return b.ParentNum }
func (b *Block) GetFirehoseBlockTime() time.Time      { return b.Time() }

type BasicBlockRef struct {
	id  string
	num uint64
}

func (e BasicBlockRef) Num() uint64 { return e.num }
func (e BasicBlockRef) ID() string  { return e.id }
func (e BasicBlockRef) String() string {
	if e.id == "" && e.num == 0 {
		return "Block <nil>"
	}

	return fmt.Sprintf("#%d (%s)", e.num, e.id)
}

// MarshalLogObject implements zapcore.ObjectMarshaler, logging the declared transport, encoding,
// compression and checksum as well as the node name and version when known.
func (p *ProtocolInit) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	if p == nil {
		return nil
	}

	features := p.GetFeatures()
	switch t := features.GetTransport().(type) {
	case *Features_Fd:
		enc.AddString("transport", fmt.Sprintf("fd(%d)", t.Fd.GetNumber()))
	default:
		enc.AddString("transport", "inline")
	}
	enc.AddString("encoding", features.GetEncoding().String())
	enc.AddString("compression", features.GetCompression().String())
	enc.AddString("checksum", features.GetChecksum().String())

	if node := p.GetInfo().GetNode(); node != nil {
		enc.AddString("node_name", node.GetName())
		enc.AddString("node_version", node.GetVersion())
	}

	return nil
}
