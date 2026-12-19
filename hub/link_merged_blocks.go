package hub

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/streamingfast/bstream"
	"github.com/streamingfast/dstore"
	"go.uber.org/zap"
)

// WithLinkFromMergedBlocks lets the hub read from the merged-blocks store the blocks it
// needs to link a live block, when the merger already deleted their one-block files.
//
// A hub with a LIB links a live block it cannot link yet by reading the one-block files
// between its blocks and the live block. When every reader was stopped for a while, that
// range can be hours long, and the merger, catching up through the same range, bundles
// and deletes those files while the hub reads them. Without this option the hub then
// reconnects its live source and walks the same range again, and keeps doing so until
// the merger has caught up. With it, the hub reads the bundled part from store and the
// rest from the one-block store, and links the live block.
//
// Only the linking reads store: unlike WithMergedBlocksStore, the hub keeps its final
// blocks as before. WithMergedBlocksStore does not turn this on.
//
// bundleSize is the number of blocks per merged-blocks file in store (0 means
// bstream.DefaultMergedBlocksBundleSize).
func WithLinkFromMergedBlocks(store dstore.Store, bundleSize uint64) Option {
	return func(h *ForkableHub) {
		h.linkMergedStore = store
		h.linkMergedBundleSize = bstream.SanitizeBundleSize(bundleSize)
	}
}

// linkMergedBlocksStore is the merged-blocks store linkLiveUsingOneBlocks reads, with its
// bundle size: the one of WithLinkFromMergedBlocks, or none.
func (h *ForkableHub) linkMergedBlocksStore() (dstore.Store, uint64) {
	return h.linkMergedStore, h.linkMergedBundleSize
}

// linkFromMergedBlocks processes into the forkable, in order, the blocks from `from` up
// to, but not including, `to`, read from the merged-blocks files of store. Blocks the
// forkable already has are skipped.
//
// It stops without an error at the first merged-blocks file that is not there: the
// blocks it would hold are then not bundled yet, and the live block stays unlinkable
// like it would without this lookup.
func (h *ForkableHub) linkFromMergedBlocks(ctx context.Context, store dstore.Store, bundleSize, from, to uint64) error {
	h.logger.Info("linking live block using merged blocks", zap.Uint64("from_block", from), zap.Uint64("to_block", to))

	for base := from / bundleSize * bundleSize; base < to; base += bundleSize {
		read, err := h.processMergedBlocksFile(ctx, store, base, from, to)
		if errors.Is(err, dstore.ErrNotFound) {
			h.logger.Warn("merged-blocks file not found while linking live block, it is not bundled yet",
				zap.String("merged_blocks_file", mergedBlocksFilename(base)))
			return nil
		}
		if err != nil {
			return err
		}
		metricLinkLookupMergedBlocks.AddInt(read, h.hubMetricsName())
	}
	return nil
}

// processMergedBlocksFile processes into the forkable the blocks of the merged-blocks file
// starting at base that are in [from, to) and not known yet, and returns how many it
// processed.
func (h *ForkableHub) processMergedBlocksFile(ctx context.Context, store dstore.Store, base, from, to uint64) (int, error) {
	filename := mergedBlocksFilename(base)
	reader, err := store.OpenObject(ctx, filename)
	if err != nil {
		return 0, fmt.Errorf("opening merged-blocks file %s: %w", filename, err)
	}
	defer reader.Close()

	blockReader, err := bstream.NewDBinBlockReader(reader)
	if err != nil {
		return 0, fmt.Errorf("reading merged-blocks file %s: %w", filename, err)
	}

	processed := 0
	for {
		blk, err := blockReader.Read()
		if errors.Is(err, io.EOF) {
			return processed, nil
		}
		if err != nil {
			return processed, fmt.Errorf("reading merged-blocks file %s: %w", filename, err)
		}

		if blk.Number < from {
			continue
		}
		if blk.Number >= to {
			return processed, nil
		}
		if h.forkable.GetBlockByHash(blk.Id) != nil {
			continue
		}

		if err := h.forkable.ProcessBlock(blk, nil); err != nil {
			return processed, fmt.Errorf("processing block %d from merged-blocks file %s: %w", blk.Number, filename, err)
		}
		processed++
	}
}
