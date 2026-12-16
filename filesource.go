// Copyright 2019 dfuse Platform Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package bstream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	pbbstream "github.com/streamingfast/bstream/pb/sf/bstream/v1"

	"github.com/streamingfast/dstore"
	"github.com/streamingfast/shutter"
	"go.uber.org/zap"
)

var currentOpenFiles int64

type FileSource struct {
	*shutter.Shutter

	// blocksStore is where we access the blocks archives.
	blocksStore dstore.Store

	startBlockNum uint64
	stopBlockNum  uint64
	bundleSize    uint64

	preprocFunc PreprocessFunc
	// gates incoming blocks based on Gator type BEFORE pre-processing
	gator Gator

	handler Handler

	// retryDelay determines the time between attempts to retry the
	// download of blocks archives (most of the time, waiting for the
	// blocks archive to be written by some other process in semi
	// real-time)
	retryDelay              time.Duration
	preprocessorThreadCount int

	// fileStream is a chan of blocks coming from blocks archives, ordered
	// and parallel processed
	fileStream                chan *incomingBlocksFile
	highestFileProcessedBlock BlockRef
	blockIndexProvider        BlockIndexProvider
	blockIndexDisabled        atomic.Bool // set by the reader once the index stops being usable, read by the stream readers
	errorOutOnMissingFile     bool

	// liveBlockFloorGetter, when set, returns the lowest block number currently held
	// in the live (reversible) buffer. Block-index skipping is only ever correct for
	// strictly-historical blocks (the index is produced after merged-blocks), so once
	// the reader reaches the overlap with the live buffer it stops consulting the
	// index and emits every block. This lets the joining source re-join the live
	// source instead of waiting for a not-yet-merged file (firehose-core issue #109).
	// The per-block filtering seen by the client is unaffected: that is done by the
	// preprocessor, not the index.
	liveBlockFloorGetter func() uint64

	// these blocks will be included even if the filter does not want them.
	// If we are on a chain that skips block numbers, the NEXT block will be sent.
	whitelistedBlocks map[uint64]bool

	// if no blocks match filter in a big range, we will still send "some" blocks to help mark progress
	// every time we have not matched any blocks for that duration
	timeBetweenProgressBlocks time.Duration

	logger *zap.Logger
}

type FileSourceOption = func(s *FileSource)

func FileSourceWithConcurrentPreprocess(preprocFunc PreprocessFunc, threadCount int) FileSourceOption {
	return func(s *FileSource) {
		s.preprocessorThreadCount = threadCount
		s.preprocFunc = preprocFunc
	}
}

func FileSourceWithWhitelistedBlocks(nums ...uint64) FileSourceOption {
	return func(s *FileSource) {
		if s.whitelistedBlocks == nil {
			s.whitelistedBlocks = make(map[uint64]bool)
		}
		for _, num := range nums {
			s.whitelistedBlocks[num] = true
		}
	}
}

func FileSourceWithRetryDelay(delay time.Duration) FileSourceOption {
	return func(s *FileSource) {
		s.retryDelay = delay
	}
}
func FileSourceWithStopBlock(stopBlock uint64) FileSourceOption {
	return func(s *FileSource) {
		s.stopBlockNum = stopBlock
	}
}

func FileSourceWithBundleSize(bundleSize uint64) FileSourceOption {
	return func(s *FileSource) {
		s.bundleSize = bundleSize
	}
}

func FileSourceWithBlockIndexProvider(prov BlockIndexProvider) FileSourceOption {
	return func(s *FileSource) {
		s.blockIndexProvider = prov
	}
}

// FileSourceWithLiveBlockFloorGetter makes the file source stop using its
// blockIndexProvider (i.e. stop skipping non-matching blocks) once it reaches
// blocks that also live in the reversible buffer, as reported by getter(). This
// guarantees the joining source can re-join the live source near HEAD. A getter
// returning 0 disables the behaviour (e.g. live buffer not ready yet).
func FileSourceWithLiveBlockFloorGetter(getter func() uint64) FileSourceOption {
	return func(s *FileSource) {
		s.liveBlockFloorGetter = getter
	}
}

// FileSourceErrorOnMissingMergedBlocksFile will make the file source fail if the merged blocks file is missing
// instead of waiting for it forever.
//
// Useful for tools that leverage FileSource but expects all files to be present.
func FileSourceErrorOnMissingMergedBlocksFile() FileSourceOption {
	return func(s *FileSource) {
		s.errorOutOnMissingFile = true
	}
}

type FileSourceFactory struct {
	mergedBlocksStore dstore.Store
	forkedBlocksStore dstore.Store
	logger            *zap.Logger
	options           []FileSourceOption
}

func NewFileSourceFactory(
	mergedBlocksStore dstore.Store,
	forkedBlocksStore dstore.Store,
	logger *zap.Logger,
	options ...FileSourceOption,
) *FileSourceFactory {
	return &FileSourceFactory{
		mergedBlocksStore: mergedBlocksStore,
		forkedBlocksStore: forkedBlocksStore,
		logger:            logger,
		options:           options,
	}
}

func (g *FileSourceFactory) SourceFromBlockNum(start uint64, h Handler) Source {
	return NewFileSource(
		g.mergedBlocksStore,
		start,
		h,
		g.logger,
		g.options...,
	)
}

func (g *FileSourceFactory) SourceFromCursor(cursor *Cursor, h Handler) Source {
	return NewFileSourceFromCursor(
		g.mergedBlocksStore,
		g.forkedBlocksStore,
		cursor,
		h,
		g.logger,
		g.options...,
	)
}

func (g *FileSourceFactory) SourceThroughCursor(start uint64, cursor *Cursor, h Handler) Source {
	return NewFileSourceThroughCursor(
		g.mergedBlocksStore,
		g.forkedBlocksStore,
		start,
		cursor,
		h,
		g.logger,
		g.options...,
	)
}

// HasForkedBlock says whether the forked-blocks store holds the block at blockNum whose
// ID ends with idSuffix. It is what tells a cursor sitting on a fork the live source no
// longer holds from one naming a block that never existed, without waiting for the merged
// files to catch up to it.
//
// One-block files are named after their block number, so the search is that one height:
// the same ID at another height is another block, and a suffix that matches there says
// nothing about the one being looked for.
func (g *FileSourceFactory) HasForkedBlock(ctx context.Context, idSuffix string, blockNum uint64) (bool, error) {
	if g.forkedBlocksStore == nil {
		return false, nil
	}

	found := false
	err := g.forkedBlocksStore.Walk(ctx, fmt.Sprintf("%010d", blockNum), func(filename string) error {
		oneBlockFile, err := NewOneBlockFile(filename)
		if err != nil {
			return nil
		}
		if oneBlockFile.Num == blockNum && strings.HasSuffix(oneBlockFile.ID, idSuffix) {
			found = true
			return dstore.StopIteration
		}
		return nil
	})
	if err != nil && !errors.Is(err, dstore.StopIteration) {
		return false, err
	}

	return found, nil
}

func NewFileSourceFromCursor(
	mergedBlocksStore dstore.Store,
	forkedBlocksStore dstore.Store,
	cursor *Cursor,
	h Handler,
	logger *zap.Logger,
	options ...FileSourceOption,
) *FileSource {

	wrappedHandler := newCursorResolverHandler(forkedBlocksStore, cursor, false, h, logger)

	// first block after cursor's block/lib will be sent even if they don't match filter
	// cursor's block/lib also need to match
	tweakedOptions := append(options, FileSourceWithWhitelistedBlocks(
		cursor.LIB.Num(),
		cursor.LIB.Num()+1,
		cursor.Block.Num(),
		cursor.Block.Num()+1,
	))

	return NewFileSource(
		mergedBlocksStore,
		cursor.LIB.Num(),
		wrappedHandler,
		logger,
		tweakedOptions...)

}

func NewFileSourceThroughCursor(
	mergedBlocksStore dstore.Store,
	forkedBlocksStore dstore.Store,
	startBlockNum uint64,
	cursor *Cursor,
	h Handler,
	logger *zap.Logger,
	options ...FileSourceOption,
) *FileSource {

	wrappedHandler := newCursorResolverHandler(forkedBlocksStore, cursor, true, h, logger)

	// first block after cursor's block/lib will be sent even if they don't match filter
	// cursor's block/lib also need to match
	tweakedOptions := append(options, FileSourceWithWhitelistedBlocks(
		startBlockNum,
		cursor.LIB.Num(),
		cursor.LIB.Num()+1,
		cursor.Block.Num(),
		cursor.Block.Num()+1,
	))

	return NewFileSource(
		mergedBlocksStore,
		startBlockNum,
		wrappedHandler,
		logger,
		tweakedOptions...)

}

func NewFileSource(
	blocksStore dstore.Store,
	startBlockNum uint64,
	h Handler,
	logger *zap.Logger,
	options ...FileSourceOption,

) *FileSource {
	s := &FileSource{
		startBlockNum:             startBlockNum,
		bundleSize:                DefaultMergedBlocksBundleSize,
		blocksStore:               blocksStore,
		fileStream:                make(chan *incomingBlocksFile, 1),
		Shutter:                   shutter.New(),
		retryDelay:                1 * time.Second,
		timeBetweenProgressBlocks: 30 * time.Second,
		handler:                   h,
		logger:                    logger,
	}

	for _, option := range options {
		option(s)
	}

	s.bundleSize = SanitizeBundleSize(s.bundleSize)

	return s
}

func (s *FileSource) Run() {
	s.Shutdown(s.run())
}

func (s *FileSource) checkExists(baseBlockNum uint64) (exists bool, baseFilename string, err error) {
	baseFilename = fmt.Sprintf("%010d", baseBlockNum)
	timeout := 4 * time.Second
	for i := 1; i <= 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		exists, err = s.blocksStore.FileExists(ctx, baseFilename)
		cancel()
		if err != nil {
			timeout += time.Duration(i) * time.Second
			continue
		}
		break
	}
	return
}

func (s *FileSource) run() (err error) {

	// if there is a blockIndexProvider, some blocks may be skipped, so we don't check continuity here.
	// Read before launching the reader, which drops the provider when the index stops
	// being usable.
	validateBlockOrder := s.blockIndexProvider == nil

	go s.launchReader()

	var lastBlockID string
	for {
		select {
		case <-s.Terminating():
			s.logger.Info("blocks archive streaming was asked to stop")
			return
		case incomingFile, ok := <-s.fileStream:
			if !ok {
				return nil
			}
			if incomingFile.err != nil {
				return incomingFile.err
			}

			s.logger.Debug("feeding from incoming file", zap.String("filename", incomingFile.filename))

			// Reading from the blocks channel must stay cancellable: when the goroutine
			// reading that file fails before it gets a chance to close the channel (an
			// unreadable file, for example), it calls Shutdown() and nothing will ever be
			// pushed here. A plain 'range' would then block forever, turning a stream error
			// into a stalled request.
		feedFile:
			for {
				var preBlock *PreprocessedBlock
				select {
				case <-s.Terminating():
					return nil
				case pb, ok := <-incomingFile.blocks:
					if !ok {
						break feedFile
					}
					preBlock = pb
				}

				if validateBlockOrder {
					if lastBlockID != "" && preBlock.Block.ParentId != lastBlockID {
						return fmt.Errorf("found non-sequential blocks in merged blocks file (%q has previousID %q and does not follow %q). You will have to fix or reprocess %q", preBlock.Block.AsRef().String(), preBlock.Block.ParentId, lastBlockID, incomingFile.filename)
					}
					lastBlockID = preBlock.Block.Id
				}

				if err := s.handler.ProcessBlock(preBlock.Block, preBlock.Obj); err != nil {
					return err
				}
				if s.highestFileProcessedBlock != nil && preBlock.Num() > s.highestFileProcessedBlock.Num() {
					s.highestFileProcessedBlock = preBlock
				}
			}
		}
	}

}

func (s *FileSource) tweakRangeIndexResults(baseBlock uint64, inBlocks []uint64) []uint64 {
	var addBlocks []uint64
	for wl := range s.whitelistedBlocks {
		if wl < baseBlock {
			delete(s.whitelistedBlocks, wl)
			continue
		}
		if wl < baseBlock+s.bundleSize {
			addBlocks = append(addBlocks, wl)
			delete(s.whitelistedBlocks, wl)
			continue
		}
	}
	if baseBlock <= s.startBlockNum && baseBlock+s.bundleSize > s.startBlockNum {
		addBlocks = append(addBlocks, s.startBlockNum)
	}

	if s.stopBlockNum != 0 && baseBlock <= s.stopBlockNum && baseBlock+s.bundleSize > s.stopBlockNum {
		addBlocks = append(addBlocks, s.stopBlockNum)
	}

	if addBlocks == nil {
		return inBlocks
	}

	allBlocks := append(inBlocks, addBlocks...)
	sort.Slice(allBlocks, func(i, j int) bool { return allBlocks[i] < allBlocks[j] })

	var uniqueBoundedBlocks []uint64

	seen := make(map[uint64]bool)
	for _, blk := range allBlocks {
		if blk < s.startBlockNum {
			continue
		}
		if s.stopBlockNum != 0 && blk > s.stopBlockNum {
			continue
		}
		if _, ok := seen[blk]; !ok {
			seen[blk] = true
			uniqueBoundedBlocks = append(uniqueBoundedBlocks, blk)
		}
	}

	return uniqueBoundedBlocks
}

func (s *FileSource) lookupBlockIndex(in uint64) (baseBlock uint64, outBlocks []uint64, noMoreIndex bool) {
	if s.stopBlockNum != 0 && in > s.stopBlockNum {
		return in, nil, true
	}

	begin := time.Now()
	baseBlock = in
	for {
		// Once this bundle may overlap the live buffer, stop using the index: the
		// index only ever covers strictly-historical blocks, and we must emit every
		// block from here so the joining source can re-join the live source.
		if s.liveBlockFloorGetter != nil {
			if floor := s.liveBlockFloorGetter(); floor != 0 && baseBlock+s.bundleSize > floor {
				return baseBlock, nil, true
			}
		}

		filteredBlocks, err := s.blockIndexProvider.BlocksInRange(baseBlock, s.bundleSize)
		if err != nil {
			s.logger.Debug("blocks_in_range returns error, deactivating",
				zap.Uint64("base_block", baseBlock),
				zap.Error(err),
			)
			return baseBlock, nil, true
		}

		outBlocks := s.tweakRangeIndexResults(baseBlock, filteredBlocks)
		if outBlocks == nil {
			if time.Since(begin) >= s.timeBetweenProgressBlocks {
				return baseBlock, []uint64{baseBlock}, false
			}
			baseBlock += s.bundleSize
			continue
		}

		return baseBlock, outBlocks, false
	}
}

func (s *FileSource) streamReader(blockReader *DBinBlockReader, prevLastBlockRead BlockRef, incomingBlockFile *incomingBlocksFile) (err error) {
	var previousLastBlockPassed bool
	if prevLastBlockRead == nil {
		previousLastBlockPassed = true
	}

	done := make(chan any)
	preprocessed := make(chan chan *PreprocessedBlock, s.preprocessorThreadCount)

	go func() {
		defer close(done)
		defer close(incomingBlockFile.blocks)

		for {
			select {
			case <-s.Terminating():
				return
			case ppChan, ok := <-preprocessed:
				if !ok {
					return
				}
				select {
				case <-s.Terminating():
					return
				case preprocessBlock := <-ppChan:
					select {
					case <-s.Terminating():
						return
					case incomingBlockFile.blocks <- preprocessBlock:
					}
				}
			}
		}
	}()

	// if there is a blockIndexProvider, we check continuity directly here
	validateBlockOrder := s.blockIndexProvider != nil && !s.blockIndexDisabled.Load()

	var lastBlockID string
	for {
		if s.IsTerminating() {
			return
		}

		var blk *pbbstream.Block
		blk, err = blockReader.Read()
		if err != nil && err != io.EOF {
			close(preprocessed)
			return err
		}

		if err == io.EOF && (blk == nil || blk.Number == 0) {
			close(preprocessed)
			break
		}
		blockNum := blk.Number

		// historically, we were saving the last block of the previous bundle in here. We don't do it anymore but we will skip such blocks.
		if blockNum < s.startBlockNum {
			continue
		}

		if validateBlockOrder {
			if lastBlockID != "" && blk.ParentId != lastBlockID {
				return fmt.Errorf("found non-sequential blocks in merged blocks file (%q has previousID %q and does not follow %q). You will have to fix or reprocess %q", blk.AsRef().String(), blk.ParentId, lastBlockID, incomingBlockFile.filename)
			}
			lastBlockID = blk.Id
		}

		if blockNum < incomingBlockFile.baseNum {
			s.logger.Debug("skipping invalid block in file", zap.Uint64("file_base_num", incomingBlockFile.baseNum), zap.Uint64("block_num", blockNum))
			continue
		}

		if blockNum >= incomingBlockFile.baseNum+s.bundleSize {
			return fmt.Errorf("merged blocks file %q contains block %d, beyond the configured bundle size of %d blocks: the store most likely contains files bigger than the configured bundle size, check your merged-blocks-bundle-size configuration", incomingBlockFile.filename, blockNum, s.bundleSize)
		}

		if !incomingBlockFile.PassesFilter(blockNum) {
			continue
		}

		if !previousLastBlockPassed {
			s.logger.Debug("skipping because this is not the first attempt and we have not seen prevLastBlockRead yet", zap.Stringer("block", blk.AsRef()), zap.Stringer("prev_last_block_read", prevLastBlockRead))
			if prevLastBlockRead.ID() == blk.Id {
				previousLastBlockPassed = true
			}
			continue
		}

		if s.gator != nil && !s.gator.Pass(blk) {
			s.logger.Debug("gator not passed dropping block")
			continue
		}

		out := make(chan *PreprocessedBlock, 1)

		select {
		case <-s.Terminating():
			<-done
			return
		case preprocessed <- out:
		}
		go s.preprocess(blk, out)
	}

	<-done
	return nil
}

func (s *FileSource) preprocess(block *pbbstream.Block, out chan *PreprocessedBlock) {
	var obj any
	var err error
	if s.preprocFunc != nil {
		obj, err = s.preprocFunc(block)
		if err != nil {
			s.Shutdown(fmt.Errorf("preprocess block: %s: %w", block, err))
			return
		}
	}
	obj = &wrappedObject{
		obj: obj,
		cursor: &Cursor{
			Step:      StepNewIrreversible,
			Block:     block.AsRef(),
			LIB:       block.AsRef(),
			HeadBlock: block.AsRef(),
		}}

	select {
	case <-s.Terminating():
		return
	case out <- &PreprocessedBlock{Block: block, Obj: obj}:
	}
}

func (s *FileSource) streamIncomingFile(newIncomingFile *incomingBlocksFile, blocksStore dstore.Store) error {
	atomic.AddInt64(&currentOpenFiles, 1)
	s.logger.Debug("open files", zap.Int64("count", atomic.LoadInt64(&currentOpenFiles)), zap.String("filename", newIncomingFile.filename))
	defer atomic.AddInt64(&currentOpenFiles, -1)

	var skipBlocksBefore BlockRef

	reader, err := blocksStore.OpenObject(context.Background(), newIncomingFile.filename)
	if err != nil {
		return fmt.Errorf("fetching %s from block store: %w", newIncomingFile.filename, err)
	}
	defer func() {
		if err := reader.Close(); err != nil {
			s.logger.Error("unable to close reader", zap.Error(err))
		}
	}()

	//blockReader, err := s.blockReaderFactory.New(reader)
	blockReader, err := NewDBinBlockReader(reader)
	if err != nil {
		return fmt.Errorf("unable to create block reader: %w", err)
	}

	if err := s.streamReader(blockReader, skipBlocksBefore, newIncomingFile); err != nil {
		return fmt.Errorf("error processing incoming file: %w", err)
	}
	return nil
}

func (s *FileSource) launchReader() {
	baseBlockNum := lowBoundary(s.startBlockNum, s.bundleSize)
	var delay time.Duration

	defer close(s.fileStream)
	for {
		select {
		case <-s.Terminating():
			return
		case <-time.After(delay):
		}

		var filteredBlocks []uint64
		if s.blockIndexProvider != nil && !s.blockIndexDisabled.Load() {
			nextBase, matching, noMoreIndex := s.lookupBlockIndex(baseBlockNum)
			if noMoreIndex {
				s.blockIndexDisabled.Store(true)

				exists, _, _ := s.checkExists(nextBase)
				if !exists && nextBase > baseBlockNum {
					matching = nil
					nextBase -= s.bundleSize
					s.logger.Debug("index pushing us farther than the last bundle, reading previous one entirely", zap.Uint64("next_base", nextBase))
				} else {
					if nextExists, _, _ := s.checkExists(nextBase + s.bundleSize); !nextExists {
						matching = nil
						s.logger.Debug("index pushing us to the last bundle, reading it entirely", zap.Uint64("next_base", nextBase))
					}
				}
			}

			filteredBlocks = matching
			baseBlockNum = nextBase
		}

		now := time.Now()
		exists, baseFilename, err := s.checkExists(baseBlockNum)
		if err != nil {
			s.logger.Warn("storage returned an error reading blocks file", zap.Error(err))
			s.Shutdown(fmt.Errorf("filesource reading file existence: %w, since %s", err, time.Since(now)))
			return
		}

		if !exists {
			if s.errorOutOnMissingFile {
				// Send the error in-band instead of calling Shutdown() directly: Shutdown() fires
				// Terminating() immediately, which makes the consuming loop and the per-file reader
				// goroutines abort mid-flight, discarding blocks from files that were already read
				// but not yet processed. Pushing the error through the ordered fileStream (like the
				// stop-block path does) lets the consumer drain every queued block first and only
				// then surface the missing-file error.
				select {
				case <-s.Terminating():
				case s.fileStream <- &incomingBlocksFile{err: fmt.Errorf("filesource: missing file %q", s.blocksStore.ObjectPath(baseFilename))}:
				}
				return
			}

			s.logger.Debug("reading from blocks store: file does not (yet?) exist, retrying in", zap.String("filename", s.blocksStore.ObjectPath(baseFilename)), zap.String("base_filename", baseFilename), zap.Any("retry_delay", s.retryDelay))
			delay = s.retryDelay
			continue
		}
		delay = 0 * time.Second

		// container that is sent to s.fileStream
		newIncomingFile := newIncomingBlocksFile(baseBlockNum, baseFilename, filteredBlocks)

		select {
		case <-s.Terminating():
			return
		case s.fileStream <- newIncomingFile:
			zlog.Debug("new incoming file", zap.String("filename", newIncomingFile.filename))
		}

		go func() {
			s.logger.Debug("launching processing of file", zap.String("base_filename", baseFilename))
			if err := s.streamIncomingFile(newIncomingFile, s.blocksStore); err != nil {
				s.Shutdown(fmt.Errorf("processing of file %q failed: %w", baseFilename, err))
			}
		}()

		baseBlockNum += s.bundleSize
		if s.stopBlockNum != 0 && baseBlockNum > s.stopBlockNum {
			select {
			case <-s.Terminating():
				return
			case s.fileStream <- &incomingBlocksFile{err: ErrStopBlockReached}:
				zlog.Debug("stop block reached")
			}
			return
		}
	}

}

func (s *FileSource) SetLogger(logger *zap.Logger) {
	s.logger = logger
}
