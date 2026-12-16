package bstream

import (
	"errors"
	"fmt"

	pbbstream "github.com/streamingfast/bstream/pb/sf/bstream/v1"
)

// ValidateBlock checks the fields a tracer is REQUIRED to set on a pbbstream.Block: number, id,
// parent_id, parent_num, timestamp, lib_num and a payload with a non-empty type_url. It returns
// every violation joined in one error, nil when the block is valid.
//
// parent_id is not required on the genesis block (number 0), which has no parent. number,
// parent_num and lib_num are plain integers whose zero value is valid, so only their presence in
// the encoding could be checked, which a decoded message does not keep.
func ValidateBlock(b *pbbstream.Block) error {
	if b == nil {
		return errors.New("block is nil")
	}

	var errs []error
	fail := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if b.Id == "" {
		fail("block %d: id is required", b.Number)
	}
	if b.Number > 0 {
		if b.ParentId == "" {
			fail("block %d: parent_id is required", b.Number)
		}
	}
	if b.Timestamp == nil {
		fail("block %d: timestamp is required", b.Number)
	} else if err := b.Timestamp.CheckValid(); err != nil {
		fail("block %d: timestamp is invalid: %w", b.Number, err)
	}
	if b.Payload == nil {
		fail("block %d: payload is required", b.Number)
	} else if b.Payload.TypeUrl == "" {
		fail("block %d: payload.type_url is required", b.Number)
	}

	return errors.Join(errs...)
}

// ValidateProtocolInit checks a decoded ProtocolInit: the `fd` transport requires a positive
// number, encoding, compression and checksum must be known values and a node info, when present,
// requires a name and a version. It returns every violation joined in one error, nil when valid.
func ValidateProtocolInit(init *pbbstream.ProtocolInit) error {
	if init == nil {
		return errors.New("protocol init is nil")
	}

	var errs []error
	fail := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if f := init.Features; f != nil {
		switch t := f.Transport.(type) {
		case nil, *pbbstream.Features_Inline:
		case *pbbstream.Features_Fd:
			if t.Fd == nil || t.Fd.Number <= 0 {
				fail("features.fd: number is required and must be positive")
			}
		default:
			fail("features.transport: unknown transport %T", t)
		}

		if _, ok := pbbstream.Encoding_name[int32(f.Encoding)]; !ok {
			fail("features.encoding: unknown value %d", int32(f.Encoding))
		}
		if _, ok := pbbstream.Compression_name[int32(f.Compression)]; !ok {
			fail("features.compression: unknown value %d", int32(f.Compression))
		}
		if _, ok := pbbstream.Checksum_name[int32(f.Checksum)]; !ok {
			fail("features.checksum: unknown value %d", int32(f.Checksum))
		}
	}

	if node := init.GetInfo().GetNode(); node != nil {
		if node.Name == "" {
			fail("info.node: name is required")
		}
		if node.Version == "" {
			fail("info.node: version is required")
		}
	}

	return errors.Join(errs...)
}
