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

package hub

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/streamingfast/dstore"

	"github.com/streamingfast/bstream"
	"github.com/streamingfast/bstream/forkable"
	pbbstream "github.com/streamingfast/bstream/pb/sf/bstream/v1"
	"github.com/streamingfast/shutter"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// ForkableHub gives you block Sources for blocks close to head
// it keeps reversible segment in a Forkable
// it keeps small final segment in a buffer
type ForkableHub struct {
	*shutter.Shutter

	logger *zap.Logger

	forkable        *forkable.Forkable
	forkableOptions []forkable.Option

	keepFinalBlocks int

	subscribersLock   sync.Mutex // subscribe only runs under the forkable's read lock
	subscribers       []*Subscription
	sourceChannelSize int

	liveSourceFactory bstream.SourceFactory
	oneBlocksStore    dstore.Store

	Ready chan struct{}

	maxConsecutiveUnlinkableBlocks int // 0 means disabled
	consecutiveUnlinkableBlocks    int

	oneBlockDownloadConcurrency int

	mergedBlocks          *mergedBlocksTracker // nil unless WithMergedBlocksStore is used
	mergedBlocksLagMetric forkable.Uint64Metric

	// linkMergedStore is where linkLiveUsingOneBlocks reads the blocks whose one-block
	// files the merger already deleted. nil unless WithLinkFromMergedBlocks is used.
	linkMergedStore      dstore.Store
	linkMergedBundleSize uint64

	name string // `hub` label of the metrics, see WithName

	lastProgressLog time.Time

	// while not ready, since when live blocks do not link to the blocks loaded from
	// one-block files, and when that was last logged
	notLinkingSince   time.Time
	lastNotLinkingLog time.Time
}

const defaultOneBlockDownloadConcurrency = 32

// progressLogInterval is how often "processing block" is logged at Info. The hub sees
// every block of every live source, including each partial of a flash block, which is far
// too many to log individually; one line per interval is enough to show it is progressing.
const progressLogInterval = 10 * time.Second

func NewForkableHub(liveSourceFactory bstream.SourceFactory, keepFinalBlocks int, oneBlocksStore dstore.Store, extraForkableOptions ...forkable.Option) *ForkableHub {
	return newForkableHub(liveSourceFactory, keepFinalBlocks, oneBlocksStore, nil, extraForkableOptions...)
}

// NewForkableHubWithOptions is like NewForkableHub but also accepts hub-level
// options such as WithMaxConsecutiveUnlinkableBlocks.
func NewForkableHubWithOptions(liveSourceFactory bstream.SourceFactory, keepFinalBlocks int, oneBlocksStore dstore.Store, hubOptions []Option, extraForkableOptions ...forkable.Option) *ForkableHub {
	return newForkableHub(liveSourceFactory, keepFinalBlocks, oneBlocksStore, hubOptions, extraForkableOptions...)
}

func newForkableHub(liveSourceFactory bstream.SourceFactory, keepFinalBlocks int, oneBlocksStore dstore.Store, hubOptions []Option, extraForkableOptions ...forkable.Option) *ForkableHub {
	hub := &ForkableHub{
		Shutter:           shutter.New(),
		logger:            zlog,
		liveSourceFactory: liveSourceFactory,
		keepFinalBlocks:   keepFinalBlocks,
		sourceChannelSize: SubscriptionMaxBufferedBlocks,
		oneBlocksStore:    oneBlocksStore,
		Ready:             make(chan struct{}),

		oneBlockDownloadConcurrency: defaultOneBlockDownloadConcurrency,
	}

	// Apply hub-level options first so that a customized logger (via WithLogger)
	// is propagated to the inner forkable created below.
	for _, opt := range hubOptions {
		opt(hub)
	}

	forkableOptions := append([]forkable.Option{
		forkable.WithLogger(hub.logger),
		forkable.HoldBlocksUntilLIB(),
		forkable.WithKeptFinalBlocks(keepFinalBlocks),
		forkable.WithFilters(bstream.StepsAllWithPartial),
	}, extraForkableOptions...)

	if hub.mergedBlocks != nil {
		t := hub.mergedBlocks
		t.maxKeptFinalBlocks = max(t.maxKeptFinalBlocks, 2*t.bundleSize, uint64(keepFinalBlocks))
		forkableOptions = append(forkableOptions, forkable.WithFinalBlocksPurgeLimit(hub.mergedBlocks.purgeLimit))
	}

	hub.forkableOptions = forkableOptions
	hub.forkable = forkable.New(bstream.HandlerFunc(hub.broadcastBlock), forkableOptions...)

	hub.logger.Info("New forkable hub initialized",
		zap.Int("subscription_max_buffered_blocks", SubscriptionMaxBufferedBlocks),
		zap.Duration("subscription_catch_up_timeout", SubscriptionCatchUpTimeout),
		zap.Int("keep_final_blocks", keepFinalBlocks),
	)

	hub.OnTerminating(func(err error) {
		for _, sub := range hub.currentSubscribers() {
			sub.Shutdown(err)
		}
	})

	return hub
}

// Option configures a ForkableHub.
type Option func(h *ForkableHub)

// WithMaxConsecutiveUnlinkableBlocks instructs the hub to shut itself down
// (with errRestartRequired) if it has already passed readiness and it receives
// count consecutive blocks that cannot be linked to its current head, even
// after attempting to fill the gap from the one-block store.
// A count of 0 (the default) disables the check.
func WithMaxConsecutiveUnlinkableBlocks(count int) Option {
	return func(h *ForkableHub) {
		h.maxConsecutiveUnlinkableBlocks = count
	}
}

// WithLogger sets the logger used by the hub and, by default, propagated to its
// inner forkable. When unset, the package-level "bstream" logger is used, which
// makes every hub instance log under the same identifier. Callers should pass
// their component logger (e.g. relayer, firehose, tier1) so log lines such as
// "processing block" are attributed to the right component.
func WithLogger(logger *zap.Logger) Option {
	return func(h *ForkableHub) {
		h.logger = logger
	}
}

// WithOneBlockDownloadConcurrency sets how many one-block files the hub downloads at once
// while bootstrapping and while filling the gap before a live block it cannot link. Blocks
// are still processed in block order. Defaults to 32; values below 1 are treated as 1.
func WithOneBlockDownloadConcurrency(count int) Option {
	return func(h *ForkableHub) {
		h.oneBlockDownloadConcurrency = max(count, 1)
	}
}

// LowestBlockNum is the lowest block number the hub holds in memory, 0 while not ready.
func (h *ForkableHub) LowestBlockNum() uint64 {
	if h != nil && h.IsReady() {
		return h.forkable.LowestBlockNum()
	}
	return 0
}

func (h *ForkableHub) GetBlock(num uint64, id string) (out *pbbstream.Block) {
	if id == "" {
		return h.forkable.CanonicalBlockAt(num)
	}
	for _, blk := range h.forkable.AllBlocksAt(num) {
		if id == blk.Id {
			return blk
		}
	}
	return nil
}

func (h *ForkableHub) GetBlockByHash(id string) (out *pbbstream.Block) {
	return h.forkable.GetBlockByHash(id)
}

func (h *ForkableHub) HeadInfo() (headNum uint64, headID string, headTime time.Time, libNum uint64, err error) {
	if h != nil && h.IsReady() {
		headNum, headID, headTime, libNum, err = h.forkable.HeadInfo()
		h.logger.Debug("forkable hub head info", zap.Uint64("head_num", headNum), zap.String("head_id", headID), zap.Time("head_time", headTime), zap.Uint64("lib_num", libNum))
		return
	}
	zlog.Debug("forkable hub not ready")
	err = fmt.Errorf("not ready")
	return
}

func (h *ForkableHub) HeadNum() uint64 {
	if h != nil && h.IsReady() {
		return h.forkable.HeadNum()
	}
	return 0
}
func (h *ForkableHub) MatchSuffix(req string) bool {
	ids := h.forkable.AllIDs()
	for _, id := range ids {
		if strings.HasSuffix(id, req) {
			return true
		}
	}
	return false
}

func (h *ForkableHub) IsReady() bool {
	select {
	case <-h.Ready:
		return true
	default:
		return false
	}
}

// subscribe must be called while the forkable is locked (a read lock is enough)
func (h *ForkableHub) subscribe(handler bstream.Handler, initialBlocks []*bstream.PreprocessedBlock, withPartials bool) *Subscription {
	chanSize := h.sourceChannelSize + len(initialBlocks)
	sub := NewSubscription(handler, chanSize, withPartials)
	for _, ppblk := range initialBlocks {
		_ = sub.push(ppblk)
	}

	h.subscribersLock.Lock()
	h.subscribers = append(h.subscribers, sub)
	h.subscribersLock.Unlock()
	return sub
}

// currentSubscribers returns a snapshot, safe to range over without the lock
func (h *ForkableHub) currentSubscribers() []*Subscription {
	h.subscribersLock.Lock()
	defer h.subscribersLock.Unlock()
	return h.subscribers
}

func (h *ForkableHub) unsubscribe(removeSub *Subscription) {
	h.subscribersLock.Lock()
	defer h.subscribersLock.Unlock()

	var newSubscriber []*Subscription
	for _, sub := range h.subscribers {
		if sub != removeSub {
			newSubscriber = append(newSubscriber, sub)
		}
	}
	h.subscribers = newSubscriber
}

func (h *ForkableHub) SourceFromBlockNum(num uint64, handler bstream.Handler) (out bstream.Source) {
	return h.sourceFromBlockNum(num, handler, true)
}

func (h *ForkableHub) sourceFromBlockNum(num uint64, handler bstream.Handler, withPartials bool) (out bstream.Source) {
	if h == nil {
		return nil
	}
	defer func() { out = h.countSourceRequest("block_num", out) }()

	err := h.forkable.CallWithBlocksFromNum(num, func(blocks []*bstream.PreprocessedBlock) { // Running callback func while forkable is locked
		out = h.subscribe(handler, blocks, withPartials)
	}, false)
	if err != nil {
		h.logger.Debug("error getting source_from_block_num", zap.Error(err))
		return nil
	}
	return
}

func (h *ForkableHub) SourceFromBlockNumWithForks(num uint64, handler bstream.Handler, withPartials bool) (out bstream.Source) {
	if h == nil {
		return nil
	}
	defer func() { out = h.countSourceRequest("block_num_with_forks", out) }()

	err := h.forkable.CallWithBlocksFromNum(num, func(blocks []*bstream.PreprocessedBlock) { // Running callback func while forkable is locked
		out = h.subscribe(handler, blocks, withPartials)
	}, true)
	if err != nil {
		h.logger.Debug("error getting source_from_block_num", zap.Error(err))
		return nil
	}
	return
}

func (h *ForkableHub) SourceFromCursor(cursor *bstream.Cursor, handler bstream.Handler) (out bstream.Source) {
	return h.sourceFromCursor(cursor, handler, true)
}

func (h *ForkableHub) sourceFromCursor(cursor *bstream.Cursor, handler bstream.Handler, withPartials bool) (out bstream.Source) {
	if h == nil {
		return nil
	}
	defer func() { out = h.countSourceRequest("cursor", out) }()

	err := h.forkable.CallWithBlocksFromCursor(cursor, func(blocks []*bstream.PreprocessedBlock) { // Running callback func while forkable is locked
		out = h.subscribe(handler, blocks, withPartials)
	})
	if err != nil {
		h.logger.Debug("error getting source_from_cursor", zap.Error(err))
		return nil
	}
	return
}

func (h *ForkableHub) SourceThroughCursor(startBlock uint64, cursor *bstream.Cursor, handler bstream.Handler) (out bstream.Source) {
	return h.sourceThroughCursor(startBlock, cursor, handler, true)
}

func (h *ForkableHub) sourceThroughCursor(startBlock uint64, cursor *bstream.Cursor, handler bstream.Handler, withPartials bool) (out bstream.Source) {
	if h == nil {
		return nil
	}

	// cursor has already passed, ignoring it
	if cursor.Block.Num() < startBlock {
		return h.sourceFromBlockNum(startBlock, handler, withPartials)
	}

	defer func() { out = h.countSourceRequest("through_cursor", out) }()

	err := h.forkable.CallWithBlocksThroughCursor(startBlock, cursor, func(blocks []*bstream.PreprocessedBlock) { // Running callback func while forkable is locked
		out = h.subscribe(handler, blocks, withPartials)
	})
	if err != nil {
		h.logger.Debug("error getting source_from_cursor", zap.Error(err))
		return nil
	}
	return
}

// WithoutPartials returns the hub as a source factory whose sources leave out
// partial blocks, delivering the last partial of a block as the complete block,
// like the relayer does for a client that does not ask for partial blocks. It
// lets an app that does not handle partial blocks share a hub fed with them.
func (h *ForkableHub) WithoutPartials() bstream.ForkableSourceFactory {
	return withoutPartials{hub: h}
}

type withoutPartials struct {
	hub *ForkableHub
}

// The hub's view of the live range is the same whether or not partials are left out: the
// JoiningSource reads the lowest block from the factory (LowSourceLimitGetter) and resolves
// cursors against it (LiveBlockKnower).

func (w withoutPartials) LowestBlockNum() uint64 { return w.hub.LowestBlockNum() }
func (w withoutPartials) HeadNum() uint64        { return w.hub.HeadNum() }
func (w withoutPartials) GetBlockByHash(id string) *pbbstream.Block {
	return w.hub.GetBlockByHash(id)
}

func (w withoutPartials) SourceFromBlockNum(num uint64, handler bstream.Handler) bstream.Source {
	return w.hub.sourceFromBlockNum(num, handler, false)
}

func (w withoutPartials) SourceFromCursor(cursor *bstream.Cursor, handler bstream.Handler) bstream.Source {
	return w.hub.sourceFromCursor(cursor, handler, false)
}

func (w withoutPartials) SourceThroughCursor(startBlock uint64, cursor *bstream.Cursor, handler bstream.Handler) bstream.Source {
	return w.hub.sourceThroughCursor(startBlock, cursor, handler, false)
}

// bootstrapMaxAttempts bounds the retries bootstrap() performs when the one-block
// listing looks torn by a concurrent merger deletion (see bootstrapRetryDelay).
const bootstrapMaxAttempts = 3

// bootstrapRetryDelay is how long bootstrap() waits between attempts. It is a var so
// tests can shrink it; the merger deletion race it waits out settles in milliseconds.
var bootstrapRetryDelay = 100 * time.Millisecond

// errMostRecentBlockNotLinkable is returned when the most recent one-block file cannot
// be linked back to the rest of the chain that was fed to the forkable.
var errMostRecentBlockNotLinkable = errors.New("most recent one block is not linkable")

// bootstrap builds a candidate forkable from the one-block store and, only once it is
// known good, swaps it in as h.forkable. A failed attempt never touches h.forkable, so
// a caller falling back to live bootstrapping after an error still finds it in its
// initial, empty state.
//
// The one-block listing races with the merger deleting the files of a bundle it just
// merged: a Walk can come back with gaps, or a file present at Walk time can be gone by
// the time it is opened for decoding. Both look like a torn snapshot rather than a real
// gap in the chain, so bootstrap retries a few times before giving up.
func (h *ForkableHub) bootstrap() (err error) {
	ctx := context.Background()

	start := time.Now()
	defer func() {
		result := "success"
		if err != nil {
			result = "failure"
		}
		metricBootstraps.Inc(h.hubMetricsName(), result)
		metricBootstrapDuration.ObserveDuration(time.Since(start), h.hubMetricsName())
	}()

	var lastErr error
	for attempt := range bootstrapMaxAttempts {
		if attempt > 0 {
			time.Sleep(bootstrapRetryDelay)
		}

		err := h.bootstrapOnce(ctx)
		if err == nil {
			return nil
		}

		lastErr = err
		if !isRetryableBootstrapError(err) {
			return err
		}
	}

	return lastErr
}

// isRetryableBootstrapError reports whether err looks like a snapshot torn by a
// concurrent one-block deletion rather than a genuine gap in the chain: the most
// recent one block failing to link, or a file that was listed but is gone by the time
// it is opened (a dstore not-found error, wrapped by decodeOneBlocksInOrder).
func isRetryableBootstrapError(err error) bool {
	return errors.Is(err, errMostRecentBlockNotLinkable) || errors.Is(err, dstore.ErrNotFound)
}

func (h *ForkableHub) bootstrapOnce(ctx context.Context) error {
	sortedOneBlocksFiles, err := h.WalkOneBlocksStore(ctx)
	if err != nil {
		return fmt.Errorf("walking through one blocks files: %w", err)
	}

	if len(sortedOneBlocksFiles) == 0 {
		return fmt.Errorf("no one blocks found")
	}

	mostRecentOneBlock := sortedOneBlocksFiles[len(sortedOneBlocksFiles)-1]

	_, _, _, refLibNum, _, err := bstream.ParseFilename(mostRecentOneBlock)
	if err != nil {
		return fmt.Errorf("parsing filename: %w", err)
	}
	lowestBlockNum := h.lowestBlockNumToLoad(ctx, refLibNum)

	filenames, err := h.unknownOneBlockFiles(sortedOneBlocksFiles, lowestBlockNum)
	if err != nil {
		return err
	}

	candidate := forkable.New(bstream.HandlerFunc(h.broadcastBlock), h.forkableOptions...)

	var mostRecentBlock *pbbstream.Block
	err = decodeOneBlocksInOrder(ctx, h.oneBlocksStore, filenames, h.oneBlockDownloadConcurrency, func(blk *pbbstream.Block) error {
		mostRecentBlock = blk
		if err := candidate.ProcessBlock(blk, nil); err != nil {
			return fmt.Errorf("processing block: %w", err)
		}
		return nil
	})
	if err != nil {
		return err
	}

	if mostRecentBlock == nil {
		return fmt.Errorf("no one blocks above libRef found")
	}

	if !candidate.Linkable(mostRecentBlock) {
		return errMostRecentBlockNotLinkable
	}

	h.forkable = candidate
	return nil
}

// lowestBlockNumToLoad is the block from which a hub that holds nothing yet loads one-block
// files, given the LIB of the most recent block it knows.
//
// A hub following the merged-blocks store starts at its last file, so it covers every
// block the files do not hold. Otherwise it starts keepFinalBlocks below LIB, rounded down
// to a merged-blocks file boundary.
//
// It runs for every live block the hub cannot link until it has a LIB, so the store is
// only searched until a search succeeds, and at most once per mergedBlocksPollInterval
// while searches fail.
func (h *ForkableHub) lowestBlockNumToLoad(ctx context.Context, libNum uint64) uint64 {
	if h.mergedBlocks == nil {
		bundleSize := bstream.SanitizeBundleSize(bstream.DefaultMergedBlocksBundleSize)
		return substractAndRoundDownBlocks(libNum, uint64(h.keepFinalBlocks), bundleSize)
	}

	t := h.mergedBlocks
	if start, ok := t.knownStart(libNum); ok {
		return start
	}

	ctx, cancel := context.WithTimeout(ctx, mergedBlocksLookupTimeout)
	defer cancel()

	// two files below LIB is where the last merged-blocks file is when the merger keeps up
	assumedStart := substractAndRoundDownBlocks(libNum, 2*t.bundleSize, t.bundleSize)
	if t.lookupFailedRecently() {
		return assumedStart
	}

	located, err := t.locate(ctx, libNum)
	if err != nil {
		t.lookupFailedAt.Store(time.Now().UnixNano())
		h.logger.Warn("cannot find the last merged-blocks file, assuming the merger keeps up", zap.Error(err))
		return assumedStart
	}
	return located
}

func (h *ForkableHub) Run() {
	go h.trackMetrics()

	liveSource := h.liveSourceFactory(h)
	liveSource.OnTerminating(h.reconnect)

	err := h.bootstrap()
	if err != nil {
		h.logger.Warn("bootstrapping from one-block-files incomplete. Will bootstrap from incoming live blocks", zap.Error(err))
	} else {
		h.logger.Info("Hub is ready")
		close(h.Ready)
	}

	if h.mergedBlocks != nil {
		go h.trackMergedBlocks()
	}

	liveSource.Run()

}

// isNonFinalPartial reports whether the block is a flash block that is not the last one of
// its block number, i.e. a preview of a block that has not been completed yet.
func isNonFinalPartial(blk *pbbstream.Block) bool {
	return blk.PartialIndex != 0 && !blk.LastPartial
}

func (h *ForkableHub) ProcessBlock(blk *pbbstream.Block, obj any) error {
	if !h.IsReady() && isNonFinalPartial(blk) {
		return nil // we don't get ready with partial blocks...
	}

	progressLevel := zapcore.DebugLevel
	if time.Since(h.lastProgressLog) >= progressLogInterval {
		h.lastProgressLog = time.Now()
		progressLevel = zapcore.InfoLevel
	}
	if ce := h.logger.Check(progressLevel, "processing block"); ce != nil {
		ce.Write(zap.Uint64("block_number", blk.Number), zap.String("block_Id", blk.Id), zap.Uint64("block_lib", blk.LibNum), zap.Duration("age", time.Since(blk.Time())))
	}

	ctx := context.Background()

	h.logger.Debug("forkable state", zap.Uint64("forkable_LibNum", h.forkable.LowestBlockNum()), zap.Uint64("forkable_headNum", h.forkable.HeadNum()))

	if h.forkable.ForkDBHasLib() && blk.Number < h.forkable.LIBNum() {
		// The forkable drops blocks below LIB. Checked against LIB rather than the lowest
		// kept block so a redundant source re-sending a final block kept below LIB does
		// not trigger a one-block store lookup.
		return nil
	}

	if !h.forkable.Linkable(blk) {
		if err := h.linkLiveUsingOneBlocks(ctx, blk); err != nil {
			// these would be unexpected errors, not just the case where it cannot be linked
			return err
		}
	}

	if !h.forkable.Linkable(blk) {
		// A non-final flash block is not counted. Every partial of a block fails this same
		// check for the same reason, so on a chain delivering four of them per block the
		// limit would be reached after a quarter of the blocks it names — and the check is
		// there to catch a gap the one-block store can no longer bridge, which the block's
		// final partial reports just as well. A real block and a final flash block count.
		if !h.IsReady() {
			h.logNotLinking(blk)
		}
		if !isNonFinalPartial(blk) {
			metricUnlinkableBlocks.Inc(h.hubMetricsName())
		}
		if h.maxConsecutiveUnlinkableBlocks != 0 && !isNonFinalPartial(blk) {
			h.consecutiveUnlinkableBlocks++
			h.logger.Warn("block not linkable after one-block lookup",
				zap.Uint64("block_num", blk.Number),
				zap.Int("consecutive_unlinkable", h.consecutiveUnlinkableBlocks),
				zap.Int("max_consecutive_unlinkable", h.maxConsecutiveUnlinkableBlocks),
			)
			if h.IsReady() && h.consecutiveUnlinkableBlocks >= h.maxConsecutiveUnlinkableBlocks {
				return fmt.Errorf("received %d consecutive unlinkable blocks, %w", h.consecutiveUnlinkableBlocks, errRestartRequired)
			}
		}
	} else { // linkable
		h.consecutiveUnlinkableBlocks = 0
		h.notLinkingSince = time.Time{}
		if !h.IsReady() {
			h.logger.Info("Hub is ready")
			close(h.Ready)
		}
	}

	h.forkable.SetLiveMetrics()

	return h.forkable.ProcessBlock(blk, obj)
}

var errRestartRequired = errors.New("restart required")

// notLinkingLogInterval is how long live blocks must fail to link to the blocks a hub
// loaded from one-block files before it says so, and how often it says it again.
var notLinkingLogInterval = 30 * time.Second

// logNotLinking explains why a hub that loaded blocks from one-block files is not ready:
// the live blocks do not link to them, because one-block files are missing in between.
// The hub does not skip over the missing blocks, since streams going from merged blocks
// to live blocks would miss them; it gets ready once the files show up.
func (h *ForkableHub) logNotLinking(blk *pbbstream.Block) {
	if !h.forkable.ForkDBHasLib() {
		// still bootstrapping from live blocks
		return
	}

	now := time.Now()
	if h.notLinkingSince.IsZero() {
		h.notLinkingSince = now
	}
	if now.Sub(h.notLinkingSince) < notLinkingLogInterval || now.Sub(h.lastNotLinkingLog) < notLinkingLogInterval {
		return
	}
	h.lastNotLinkingLog = now

	// the lowest block the live blocks reach by following parent links
	lowestLive := blk
	for {
		parent := h.forkable.GetBlockByHash(lowestLive.ParentId)
		if parent == nil {
			break
		}
		lowestLive = parent
	}

	h.logger.Warn("hub not ready: one-block files are missing between the blocks loaded from one-block files and the live blocks, waiting for them to show up",
		zap.Uint64("missing_from_block", h.forkable.HeadNum()+1),
		zap.Uint64("missing_up_to_block", lowestLive.Number-1),
		zap.Uint64("lib_num", h.forkable.LIBNum()),
		zap.Uint64("live_block_num", blk.Number),
		zap.Duration("not_linking_for", now.Sub(h.notLinkingSince)),
	)
}

func (h *ForkableHub) linkLiveUsingOneBlocks(ctx context.Context, blk *pbbstream.Block) error {

	lastKnownLib := h.forkable.LowestBlockNum()
	if !h.forkable.ForkDBHasLib() {
		lastKnownLib = blk.LibNum
		if h.mergedBlocks != nil {
			// same starting point as bootstrap
			lastKnownLib = min(lastKnownLib, h.lowestBlockNumToLoad(ctx, blk.LibNum))
		}
	}

	h.logger.Info("linking live block using one blocks", zap.Uint64("processed_block", blk.Number), zap.Uint64("last_know_lib", lastKnownLib))
	metricLinkLookups.Inc(h.hubMetricsName())

	mergedStore, mergedBundleSize := h.linkMergedBlocksStore()

	// A hub that fell far behind its live source (every reader stopped for hours, then
	// one came back) races the merger: by the time the walk below is decoded, the merger
	// can have bundled and deleted part of what it listed. Without a merged-blocks store
	// that is an error and the source reconnects; with one, the deleted part is read from
	// the merged-blocks files and the one-block store is walked again for the rest.
	for attempt := 1; ; attempt++ {
		err := h.linkLiveUsingOneBlocksOnce(ctx, blk, lastKnownLib, mergedStore, mergedBundleSize)
		if err == nil {
			return nil
		}
		if mergedStore == nil || !errors.Is(err, dstore.ErrNotFound) || attempt >= linkMaxAttempts {
			return err
		}
		h.logger.Info("one-block file merged away while linking live block, walking the one-block store again",
			zap.Uint64("processed_block", blk.Number), zap.Int("attempt", attempt), zap.Error(err))
	}
}

// linkMaxAttempts bounds how many times linkLiveUsingOneBlocks walks the one-block store
// again after a file it listed was merged away before it could be read.
const linkMaxAttempts = 5

func (h *ForkableHub) linkLiveUsingOneBlocksOnce(ctx context.Context, blk *pbbstream.Block, lastKnownLib uint64, mergedStore dstore.Store, mergedBundleSize uint64) error {
	// Only blocks up to the live block can link it. Files above it (a reader that got
	// ahead before a restart, blocks stranded above a gap) are left for later, otherwise
	// they would all be decoded and kept in the forkable for this one lookup.
	sortedOneBlocksFiles, err := h.WalkOneBlocksStoreRange(ctx, lastKnownLib, blk.Number)
	if err != nil {
		return fmt.Errorf("walking through one blocks files: %w", err)
	}

	filenames, err := h.unknownOneBlockFiles(sortedOneBlocksFiles, 0)
	if err != nil {
		return err
	}

	if mergedStore != nil && h.forkable.ForkDBHasLib() {
		// The blocks between the forkable's head and the lowest one-block file left are
		// gone from the one-block store only if the merger bundled them, so they are in
		// the merged-blocks files.
		from := h.forkable.HeadNum() + 1
		to := blk.Number
		if len(filenames) > 0 {
			lowest, _, _, _, _, err := bstream.ParseFilename(filenames[0])
			if err != nil {
				return fmt.Errorf("parsing filename: %w", err)
			}
			to = min(to, lowest)
		}
		if from < to {
			if err := h.linkFromMergedBlocks(ctx, mergedStore, mergedBundleSize, from, to); err != nil {
				return err
			}
		}
	}

	if len(sortedOneBlocksFiles) == 0 {
		h.logger.Warn("no one blocks found while trying to link live block", zap.Uint64("processed_block", blk.Number))
		return nil
	}

	return decodeOneBlocksInOrder(ctx, h.oneBlocksStore, filenames, h.oneBlockDownloadConcurrency, func(blockFromFile *pbbstream.Block) error {
		metricLinkLookupBlocks.Inc(h.hubMetricsName())
		// Only a hub that was already ready can have reconnected: before that point,
		// a still-unlinkable block is just bootstrapping from live blocks, handled
		// below by the ordinary unlinkable-block bookkeeping instead of being fatal.
		if h.IsReady() && blockFromFile.Number == blk.LibNum && h.forkable.ForkDBHasLib() {
			if !h.forkable.Linkable(blockFromFile) {
				return fmt.Errorf("cannot link block after reconnection, %w", errRestartRequired)
			}
		}

		if err := h.forkable.ProcessBlock(blockFromFile, nil); err != nil {
			return fmt.Errorf("processing block %d: %w", blockFromFile.Number, err)
		}
		return nil
	})
}

// unknownOneBlockFiles returns, in their original order, the files at or above
// lowestBlockNum holding a block the forkable does not have yet. When several files hold
// the same block (uploaded by different readers), only the first one is kept.
func (h *ForkableHub) unknownOneBlockFiles(filenames []string, lowestBlockNum uint64) ([]string, error) {
	type blockKey struct {
		num      uint64
		suffixID string
	}
	seen := make(map[blockKey]bool)

	var out []string
	for _, filename := range filenames {
		blockNum, suffixID, _, _, _, err := bstream.ParseFilename(filename)
		if err != nil {
			return nil, fmt.Errorf("parsing filename: %w", err)
		}

		if blockNum < lowestBlockNum {
			continue
		}

		if known := h.forkable.GetBlockByHashSuffix(suffixID); known != nil && known.Number == blockNum {
			continue
		}

		key := blockKey{blockNum, suffixID}
		if seen[key] {
			continue
		}
		seen[key] = true

		out = append(out, filename)
	}
	return out, nil
}

// decodeOneBlocksInOrder downloads filenames from store with at most concurrency downloads
// in flight, and hands each decoded block to process in the order of filenames. It stops
// at the first download or process error and returns it.
func decodeOneBlocksInOrder(ctx context.Context, store dstore.Store, filenames []string, concurrency int, process func(*pbbstream.Block) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type download struct {
		filename string
		blk      *pbbstream.Block
		err      error
	}

	// Each queued entry is a download already started. The consumer waits on one more
	// download it has taken off the queue, hence the capacity of concurrency-1.
	queue := make(chan chan download, concurrency-1)
	go func() {
		defer close(queue)
		for _, filename := range filenames {
			result := make(chan download, 1)
			select {
			case queue <- result:
			case <-ctx.Done():
				return
			}
			go func() {
				blk, err := decodeOneBlockFromFilename(ctx, filename, store)
				result <- download{filename: filename, blk: blk, err: err}
			}()
		}
	}()

	for result := range queue {
		d := <-result
		if d.err != nil {
			return fmt.Errorf("decoding %s from block store: %w", d.filename, d.err)
		}
		if err := process(d.blk); err != nil {
			return err
		}
	}
	return nil
}
func (h *ForkableHub) WalkOneBlocksStore(ctx context.Context) ([]string, error) {
	sortedOneBlocksFiles := make([]string, 0)
	err := h.oneBlocksStore.Walk(
		ctx,
		"",
		func(filename string) error {
			sortedOneBlocksFiles = append(sortedOneBlocksFiles, filename)
			return nil
		})
	return sortedOneBlocksFiles, err
}

// WalkOneBlocksStoreRange lists the one-block files from startingBlock to stopBlock,
// inclusively, in order.
func (h *ForkableHub) WalkOneBlocksStoreRange(ctx context.Context, startingBlock, stopBlock uint64) ([]string, error) {
	startingPoint := fmt.Sprintf("%010d", startingBlock)
	sortedOneBlocksFiles := make([]string, 0)
	err := h.oneBlocksStore.WalkFrom(
		ctx,
		"",
		startingPoint,
		func(filename string) error {
			num, err := strconv.ParseUint(strings.SplitN(filename, "-", 2)[0], 10, 64)
			if err != nil {
				return fmt.Errorf("parsing block number of one-block file %q: %w", filename, err)
			}
			if num > stopBlock {
				return dstore.StopIteration
			}
			sortedOneBlocksFiles = append(sortedOneBlocksFiles, filename)
			return nil
		})
	return sortedOneBlocksFiles, err
}

func (h *ForkableHub) WalkOneBlocksStoreFrom(ctx context.Context, startingBlock uint64) ([]string, error) {
	startingPoint := fmt.Sprintf("%010d", startingBlock)
	sortedOneBlocksFiles := make([]string, 0)
	err := h.oneBlocksStore.WalkFrom(
		ctx,
		"",
		startingPoint,
		func(filename string) error {
			sortedOneBlocksFiles = append(sortedOneBlocksFiles, filename)
			return nil
		})
	return sortedOneBlocksFiles, err
}

func decodeOneBlockFromFilename(ctx context.Context, filename string, store dstore.Store) (*pbbstream.Block, error) {
	reader, err := store.OpenObject(ctx, filename)
	if err != nil {
		return nil, fmt.Errorf("fetching %s from block store: %w", filename, err)
	}

	defer reader.Close()

	readerData, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("reading %s from block store: %w", filename, err)
	}

	return bstream.DecodeOneblockfileData(readerData)
}

// Notes: that function is called by the forkable when a block is processed
func (h *ForkableHub) broadcastBlock(blk *pbbstream.Block, obj any) error {
	h.logger.Debug("process_block", zap.Stringer("blk", blk.AsRef()), zap.Any("obj", obj.(*forkable.ForkableObject).Step()))

	// broadcastBlock is called on LIVE blocks only
	if liveable, ok := obj.(bstream.Liveable); ok {
		liveable.SetLiveBlock(true)
	}

	preprocBlock := &bstream.PreprocessedBlock{Block: blk, Obj: obj}

	for _, sub := range h.currentSubscribers() {
		err := sub.push(preprocBlock)
		if err != nil {
			h.unsubscribe(sub)
			metricSubscriptionsClosed.Inc(h.hubMetricsName(), subscriptionCloseReason(err))
			sub.Shutdown(err)
		}

	}
	return nil
}

func (h *ForkableHub) reconnect(err error) {
	metricReconnects.Inc(h.hubMetricsName())
	if errors.Is(err, errRestartRequired) {
		h.Shutdown(err)
		return
	}

	h.logger.Info("reconnecting hub after disconnection. expecting to reconnect",
		zap.Error(err))

	liveSource := h.liveSourceFactory(h)
	liveSource.OnTerminating(func(err error) {
		h.reconnect(err)
	})
	go liveSource.Run()
}

// substractAndRoundDownBlocks rounds down to a merged-blocks bundle boundary so
// the hub's lowest buffered block lines up with a file boundary, letting the
// joining source hand off from a merged-blocks file.
func substractAndRoundDownBlocks(blknum, sub, bundleSize uint64) uint64 {
	bundleSize = bstream.SanitizeBundleSize(bundleSize)

	var out uint64
	if blknum < sub {
		out = 0
	} else {
		out = blknum - sub
	}
	out = out / bundleSize * bundleSize

	if out < bstream.GetProtocolFirstStreamableBlock {
		return bstream.GetProtocolFirstStreamableBlock
	}

	return out
}
