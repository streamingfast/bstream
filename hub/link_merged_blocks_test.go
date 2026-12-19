package hub

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/streamingfast/bstream"
	pbbstream "github.com/streamingfast/bstream/pb/sf/bstream/v1"
	"github.com/streamingfast/dstore"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// chainBlock is block num of a linear test chain whose LIB trails by one block.
func chainBlock(num uint64) *pbbstream.Block {
	return bstream.TestBlockWithLIBNum(fmt.Sprintf("%08x", num), fmt.Sprintf("%08x", num-1), num-1)
}

func chainBlocks(from, to uint64) (out []*pbbstream.Block) {
	for num := from; num <= to; num++ {
		out = append(out, chainBlock(num))
	}
	return
}

// addMergedBlocksFile writes blocks into store as the merged-blocks file starting at base.
func addMergedBlocksFile(t *testing.T, store *dstore.MockStore, base uint64, blocks ...*pbbstream.Block) {
	t.Helper()

	buffer := bytes.NewBuffer(nil)
	writer, err := bstream.NewDBinBlockWriter(buffer)
	require.NoError(t, err)
	for _, blk := range blocks {
		require.NoError(t, writer.Write(blk))
	}
	store.SetFile(mergedBlocksFilename(base), buffer.Bytes())
}

// laggingHub is a hub that bootstrapped from blocks 1 to 6 (LIB 5), then lost its live
// source while the chain went on to block 40. The merger, with 20-block files, bundled
// blocks 0 to 19 and deleted their one-block files: only blocks 20 to 40 are left in the
// one-block store. With linkFromMerged, the hub is built with WithLinkFromMergedBlocks.
func laggingHub(t *testing.T, linkFromMerged bool) (*ForkableHub, *dstore.MockStore, *dstore.MockStore) {
	t.Helper()

	oneBlocks := dstore.NewMockStore(nil)
	merged := dstore.NewMockStore(nil)

	var opts []Option
	if linkFromMerged {
		opts = append(opts, WithLinkFromMergedBlocks(merged, 20))
	}
	fh := NewForkableHubWithOptions(bstream.NewTestSourceFactory().NewSource, 0, oneBlocks, opts)

	AddToMockStore(t, oneBlocks, chainBlocks(1, 6)...)
	require.NoError(t, fh.bootstrap())
	require.True(t, fh.forkable.ForkDBHasLib())
	require.Equal(t, uint64(6), fh.forkable.HeadNum())

	// the merger bundles 0-19 and deletes those one-block files
	oneBlocks.Files = map[string][]byte{}
	addMergedBlocksFile(t, merged, 0, chainBlocks(1, 19)...)
	AddToMockStore(t, oneBlocks, chainBlocks(20, 40)...)

	return fh, oneBlocks, merged
}

func TestForkableHub_LinkLive_FromMergedBlocks(t *testing.T) {
	fh, _, _ := laggingHub(t, true)

	require.NoError(t, fh.ProcessBlock(chainBlock(41), nil))

	assert.Equal(t, uint64(41), fh.forkable.HeadNum(), "the live block links through the merged and one-block files")
}

func TestForkableHub_LinkLive_WithoutMergedBlocks_StaysUnlinkable(t *testing.T) {
	fh, _, _ := laggingHub(t, false)

	require.NoError(t, fh.ProcessBlock(chainBlock(41), nil))

	assert.Equal(t, uint64(6), fh.forkable.HeadNum(), "without merged blocks, blocks 7 to 19 are missing and the live block does not link")
}

func TestForkableHub_LinkLive_FileMergedAwayMidDecode_WalksAgain(t *testing.T) {
	fh, oneBlocks, merged := laggingHub(t, true)

	// Blocks 20 to 39 are listed, but the merger bundles them before they are read: the
	// first time block 25's file is opened, 20-39 are deleted and their merged-blocks
	// file appears.
	var lock sync.Mutex
	mergedAway := false
	oneBlocks.OpenObjectFunc = func(ctx context.Context, name string) (io.ReadCloser, error) {
		lock.Lock()
		defer lock.Unlock()
		if !mergedAway && name == bstream.BlockFileName(chainBlock(25)) {
			mergedAway = true
			for _, blk := range chainBlocks(20, 39) {
				delete(oneBlocks.Files, bstream.BlockFileName(blk))
			}
			addMergedBlocksFile(t, merged, 20, chainBlocks(20, 39)...)
		}
		data, ok := oneBlocks.Files[name]
		if !ok {
			return nil, dstore.ErrNotFound
		}
		return io.NopCloser(bytes.NewReader(data)), nil
	}

	require.NoError(t, fh.ProcessBlock(chainBlock(41), nil))

	assert.True(t, mergedAway)
	assert.Equal(t, uint64(41), fh.forkable.HeadNum(), "after walking again, the merged part is read from the merged-blocks files")
}

func TestForkableHub_LinkLive_FileMergedAwayMidDecode_WithoutMergedBlocks_Errors(t *testing.T) {
	fh, oneBlocks, _ := laggingHub(t, false)

	// a live block whose LIB the hub has, so linking only needs one-block files
	AddToMockStore(t, oneBlocks, chainBlocks(7, 19)...)
	oneBlocks.OpenObjectFunc = func(ctx context.Context, name string) (io.ReadCloser, error) {
		if name == bstream.BlockFileName(chainBlock(15)) {
			return nil, dstore.ErrNotFound
		}
		return io.NopCloser(bytes.NewReader(oneBlocks.Files[name])), nil
	}

	err := fh.ProcessBlock(chainBlock(41), nil)
	assert.ErrorIs(t, err, dstore.ErrNotFound, "unchanged without a merged-blocks store: the source reconnects")
}
