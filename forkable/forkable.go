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

package forkable

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	pbbstream "github.com/streamingfast/bstream/pb/sf/bstream/v1"
	"github.com/streamingfast/dmetrics"

	"github.com/streamingfast/bstream"
	"go.uber.org/zap"
)

type Forkable struct {
	sync.RWMutex
	logger        *zap.Logger
	handler       bstream.Handler
	forkDB        *ForkDB
	lastBlockSent *pbbstream.Block
	lastLIBSeen   bstream.BlockRef
	filterSteps   bstream.StepType

	ensureBlockFlows                   bstream.BlockRef
	ensureBlockFlowed                  bool
	ensureAllBlocksTriggerLongestChain bool

	holdBlocksUntilLIB bool // if true, never passthrough anything before a LIB is set
	keptFinalBlocks    int  // how many blocks we keep behind LIB

	// finalBlocksPurgeLimit, when set, can lower the block number under which final
	// blocks are dropped, see WithFinalBlocksPurgeLimit.
	finalBlocksPurgeLimit func(libNum, cutoff uint64) uint64

	includeInitialLIB bool

	failOnUnlinkableBlocksCount       int
	failOnUnlinkableBlocksGracePeriod time.Duration
	warnOnUnlinkableBlocksCount       int
	consecutiveUnlinkableBlocks       int
	unlinkableBlocksSince             time.Time

	liveMetrics               bool
	metricsHeadBlockNum       *dmetrics.HeadBlockNum
	metricsHeadTimeDrift      *dmetrics.HeadTimeDrift
	metricsRelativeBlockDrift *dmetrics.HeadBlockRelativeTime
	metricsFinalizedBlockNum  Uint64Metric

	lastLongestChain []*Block
}

func (p *Forkable) AllBlocksAt(num uint64) (out []*pbbstream.Block) {
	p.RLock()
	defer p.RUnlock()
	for id, n := range p.forkDB.nums {
		if n == num {
			out = append(out, p.forkDB.objects[id].(*ForkableBlock).Block)
		}
	}
	return
}

func (p *Forkable) CanonicalBlockAt(num uint64) *pbbstream.Block {
	p.RLock()
	defer p.RUnlock()
	if p.lastBlockSent == nil {
		return nil
	}
	blkref := p.forkDB.BlockInCurrentChain(bstream.NewBlockRef(p.lastBlockSent.Id, p.lastBlockSent.Number), num)
	if id := blkref.ID(); id != "" {
		if out, ok := p.forkDB.objects[id]; ok {
			return out.(*ForkableBlock).Block
		}
	}
	return nil
}

func (p *Forkable) GetBlockByHash(id string) (out *pbbstream.Block) {
	p.RLock()
	defer p.RUnlock()

	block := p.forkDB.objects[id]
	if block == nil {
		return nil
	}

	return block.(*ForkableBlock).Block
}

func (p *Forkable) GetBlockByHashSuffix(suffix string) (out *pbbstream.Block) {
	p.RLock()
	defer p.RUnlock()

	for key, block := range p.forkDB.objects {
		if strings.HasSuffix(key, suffix) {
			return block.(*ForkableBlock).Block
		}
	}
	return nil
}

func (p *Forkable) CallWithBlocksFromNum(num uint64, callback func([]*bstream.PreprocessedBlock), withForks bool) (err error) {
	p.RLock()
	defer p.RUnlock()

	var blocks []*bstream.PreprocessedBlock
	if withForks {
		blocks, err = p.blocksFromNumWithForks(num)
		if err != nil {
			return err
		}
	} else {
		blocks, err = p.blocksFromNum(num)
		if err != nil {
			return err
		}
	}
	callback(blocks)
	return nil
}

func (p *Forkable) CallWithBlocksFromCursor(cursor *bstream.Cursor, callback func([]*bstream.PreprocessedBlock)) error {
	p.RLock()
	defer p.RUnlock()
	blks, err := p.blocksFromCursor(cursor)
	if err != nil {
		return err
	}
	callback(blks)
	return nil
}

func (p *Forkable) CallWithBlocksThroughCursor(startBlock uint64, cursor *bstream.Cursor, callback func([]*bstream.PreprocessedBlock)) error {
	p.RLock()
	defer p.RUnlock()
	blks, err := p.blocksThroughCursor(startBlock, cursor)
	if err != nil {
		return err
	}
	callback(blks)
	return nil
}

// blocksFromNumWithForks will *NOT* output information about steps
func (p *Forkable) blocksFromNumWithForks(startNum uint64) ([]*bstream.PreprocessedBlock, error) {
	if !p.forkDB.HasLIB() {
		return nil, fmt.Errorf("no lib")
	}

	var wantedBlocks []*ForkableBlock
	for id, num := range p.forkDB.nums {
		if num >= startNum {
			wantedBlocks = append(wantedBlocks, p.forkDB.objects[id].(*ForkableBlock))
		}
	}

	sort.Slice(wantedBlocks, func(i, j int) bool {
		return wantedBlocks[i].Block.Number < wantedBlocks[j].Block.Number
	})

	var out []*bstream.PreprocessedBlock
	for _, blk := range wantedBlocks {
		out = append(out, &bstream.PreprocessedBlock{
			Block: blk.Block,
			Obj:   blk.Obj,
		})
	}

	return out, nil
}

func (p *Forkable) blocksFromNum(num uint64) ([]*bstream.PreprocessedBlock, error) {
	if !p.forkDB.HasLIB() {
		return nil, fmt.Errorf("no lib")
	}

	head := p.lastBlockSent
	if head == nil {
		return nil, fmt.Errorf("no head")
	}
	headRef := head.AsRef()

	seg, reachLIB := p.forkDB.CompleteSegment(headRef)
	if !reachLIB {
		return nil, fmt.Errorf("head segment does not reach LIB")
	}

	if len(seg) == 0 || num < seg[0].BlockNum {
		return nil, fmt.Errorf("block num %d is below the lowest block of the complete segment from head %d (%s)", num, head.Number, head.Id)
	}

	libNum := p.forkDB.libRef.Num()

	var out []*bstream.PreprocessedBlock
	var seenBlock bool
	for i := range seg {
		ref := seg[i].AsRef()
		if !seenBlock && ref.Num() >= num {
			seenBlock = true
		}

		if !seenBlock {
			if tracer.Enabled() {
				p.logger.Debug("skipping until seenBlock", zap.Stringer("ref", ref), zap.Uint64("looking_for_num", num))
			}
			continue
		}
		lib := p.forkDB.libRef
		if lib.Num() > ref.Num() {
			lib = ref // never send cursor with LIB > Block
		}
		step := bstream.StepNew
		if ref.Num() <= libNum {
			step = bstream.StepNewIrreversible
		}
		out = append(out, wrapBlockForkableObject(seg[i].Object.(*ForkableBlock), step, headRef, lib, nil))
	}
	if out == nil {
		return nil, fmt.Errorf("no block found in complete segment from head %d (%s), looking for block num %d", head.Number, head.Id, num)
	}
	return out, nil
}

func (p *Forkable) Linkable(blk *pbbstream.Block) bool {
	if !p.forkDB.HasLIB() {
		return false
	}

	targetLib := p.forkDB.LIBNum()

	// blk is already in the forkdb
	if _, ok := p.forkDB.links[blk.Id]; ok {
		return !bstream.IsEmpty(p.forkDB.BlockInCurrentChain(blk.AsRef(), targetLib))
	}

	// blk is not in the forkdb yet, look for it's parent and start there
	prevID := blk.ParentId
	prevNum, found := p.forkDB.nums[prevID]
	if !found {
		return false
	}

	if prev, ok := p.forkDB.objects[prevID]; ok && invalidPartialLink(prev) {
		return false
	}
	return !bstream.IsEmpty(p.forkDB.BlockInCurrentChain(bstream.NewBlockRef(prevID, prevNum), targetLib))
}

func blockIn(id string, array []*Block) bool {
	for _, b := range array {
		if id == b.BlockID {
			return true
		}
	}
	return false
}

func (p *Forkable) blocksFromCursor(cursor *bstream.Cursor) ([]*bstream.PreprocessedBlock, error) {
	if !p.forkDB.HasLIB() {
		return nil, fmt.Errorf("no lib")
	}

	head := p.lastBlockSent.AsRef()

	seg, reachLIB := p.forkDB.CompleteSegment(head)
	if !reachLIB {
		return nil, fmt.Errorf("head segment does not reach LIB")
	}

	if len(seg) == 0 {
		return nil, fmt.Errorf("no complete segment")
	}

	if cursor.LIB.Num() < seg[0].BlockNum {
		// The cursor's LIB is older than the oldest block still held in the live
		// buffer. A cursor block that is itself below the buffer is purely historical
		// and can only be served from the merged-blocks (archive).
		if cursor.Block.Num() < seg[0].BlockNum {
			return nil, fmt.Errorf("complete segment does not include cursor block (lowest block: %d, cursor block: %d, cursor lib: %d)", seg[0].BlockNum, cursor.Block.Num(), cursor.LIB.Num())
		}

		// The cursor block is in the live range. Only clamp the stale LIB up to the
		// buffer floor when the block is on the canonical chain: seg[0] is then one of
		// its (irreversible) ancestors, so the client loses nothing and we avoid the
		// archive fallback that would hang while the merger is behind
		// (https://github.com/streamingfast/firehose-core/issues/109). A forked cursor
		// block does NOT descend from seg[0], so we must
		// not move its LIB there: leave it untouched and let the forked-cursor path
		// below resolve it (it re-joins the canonical chain, or errors if that would
		// require blocks already purged below the buffer floor).
		if blockIn(cursor.Block.ID(), seg) {
			clamped := *cursor
			clamped.LIB = seg[0].AsRef()
			cursor = &clamped
		}
	}

	// cursor is not forked, we can bring it quickly to forkDB HEAD
	if blockIn(cursor.Block.ID(), seg) && blockIn(cursor.LIB.ID(), seg) {
		out := []*bstream.PreprocessedBlock{}
		for i := range seg {
			if seg[i].BlockNum <= cursor.LIB.Num() {
				continue
			}

			// send irreversible notifications up to forkdb LIB
			if seg[i].BlockNum <= p.forkDB.LIBNum() {
				stepType := bstream.StepIrreversible
				if seg[i].BlockNum > cursor.Block.Num() {
					stepType = bstream.StepNewIrreversible
				}
				out = append(out, wrapBlockForkableObject(seg[i].Object.(*ForkableBlock), stepType, head, seg[i].AsRef(), nil))
				continue
			}

			// send NEW from cursor's block up to forkdb Head
			if seg[i].BlockNum > cursor.Block.Num() ||
				cursor.Step.Matches(bstream.StepUndo) && seg[i].BlockNum == cursor.Block.Num() {
				out = append(out, wrapBlockForkableObject(seg[i].Object.(*ForkableBlock), bstream.StepNew, head, p.forkDB.libRef, nil))
				continue
			}

		}
		return out, nil
	}

	// cursor is forked, trying to bring user back to the canonical chain
	var undos []*ForkableBlock
	blockID := cursor.Block.ID()
	for {
		found := p.forkDB.BlockForID(blockID)
		if found == nil {
			return nil, fmt.Errorf("cannot find block with ID %s", blockID)
		}
		fb := found.Object.(*ForkableBlock)

		alreadyUndone := blockID == cursor.Block.ID() && cursor.Step == bstream.StepUndo
		if !alreadyUndone {
			undos = append(undos, fb)
		}

		blockID = found.PreviousBlockID
		if blockIn(blockID, seg) {
			break
		}
	}
	reorgJunctionBlock := p.forkDB.BlockForID(blockID)
	preprocessedUndos := make([]*bstream.PreprocessedBlock, len(undos))
	for i := range undos {
		preprocessedUndos[i] = wrapBlockForkableObject(undos[i], bstream.StepUndo, head, cursor.LIB, reorgJunctionBlock.AsRef())
	}

	newCursor := &bstream.Cursor{
		Step:      bstream.StepNew,
		Block:     bstream.NewBlockRef(blockID, p.forkDB.BlockForID(blockID).BlockNum),
		HeadBlock: head,
		LIB:       cursor.LIB,
	}

	// recursive call, now that we have a non-forked cursor
	newBlocks, err := p.blocksFromCursor(newCursor)
	if err != nil {
		return nil, err
	}

	return append(preprocessedUndos, newBlocks...), nil
}

func (p *Forkable) blocksThroughCursor(startBlock uint64, cursor *bstream.Cursor) ([]*bstream.PreprocessedBlock, error) {
	if !p.forkDB.HasLIB() {
		return nil, fmt.Errorf("no lib")
	}

	head := p.lastBlockSent.AsRef()
	seg, reachLIB := p.forkDB.CompleteSegment(head)
	if !reachLIB {
		return nil, fmt.Errorf("head segment does not reach LIB")
	}
	if len(seg) == 0 {
		return nil, fmt.Errorf("no complete segment")
	}

	if seg[0].BlockNum > startBlock {
		return nil, fmt.Errorf("startBlock not contained in segment")
	}
	libRef := p.forkDB.libRef
	if blockIn(cursor.Block.ID(), seg) {
		out := []*bstream.PreprocessedBlock{}
		for i := range seg {
			if seg[i].BlockNum < startBlock {
				continue
			}

			stepType := bstream.StepNew
			if seg[i].BlockNum <= libRef.Num() {
				stepType = bstream.StepNewIrreversible
			}

			out = append(out, wrapBlockForkableObject(seg[i].Object.(*ForkableBlock), stepType, head, libRef, nil))
			continue
		}
		return out, nil
	}

	seg, reachLIB = p.forkDB.CompleteSegment(cursor.Block)
	if !reachLIB {
		return nil, fmt.Errorf("head segment does not reach LIB")
	}
	if len(seg) == 0 {
		return nil, fmt.Errorf("no complete segment")
	}
	if startBlock < seg[0].BlockNum {
		return nil, fmt.Errorf("complete segment does not include startBlock %d (lowest segment block: %d)", startBlock, seg[0].BlockNum)
	}

	var matched bool
	out := []*bstream.PreprocessedBlock{}
	for i := range seg {
		if seg[i].BlockNum < startBlock {
			continue
		}

		stepType := bstream.StepNew
		if seg[i].BlockNum <= cursor.LIB.Num() {
			stepType = bstream.StepNewIrreversible
		}

		block := seg[i].Object.(*ForkableBlock)

		if block.Block.Number < cursor.Block.Num() ||
			block.Block.Number == cursor.Block.Num() && !cursor.Step.Matches(bstream.StepUndo) {
			out = append(out, wrapBlockForkableObject(block, stepType, head, cursor.LIB, nil))
		}

		if block.Block.Number == cursor.Block.Num() {
			matched = true
			break
		}
	}
	if !matched {
		return nil, fmt.Errorf("error in blocksThroughCursor, cannot match requested block. This is likely a bug.")
	}

	backToCanonical, err := p.blocksFromCursor(cursor)
	if err != nil {
		return nil, err
	}

	out = append(out, backToCanonical...)
	return out, nil
}

func wrapBlockForkableObject(blk *ForkableBlock, step bstream.StepType, head bstream.BlockRef, lib bstream.BlockRef, reorgJunctionBlock bstream.BlockRef) *bstream.PreprocessedBlock {
	if blk.Block.PartialIndex != 0 && step == bstream.StepNew {
		if blk.Block.LastPartial {
			step = bstream.StepNewPartial
		} else {
			step = bstream.StepPartial
		}
	}
	return &bstream.PreprocessedBlock{
		Block: blk.Block,
		Obj: &ForkableObject{
			step:               step,
			headBlock:          head,
			block:              blk.Block.AsRef(),
			parentBlock:        bstream.NewBlockRef(blk.Block.ParentId, blk.Block.ParentNum),
			lastLIBSent:        lib,
			Obj:                blk.Obj,
			reorgJunctionBlock: reorgJunctionBlock,
		},
	}
}

type ForkableObject struct {
	step bstream.StepType

	// The three following fields are filled when handling multi-block steps, like when passing Irreversibile segments, the whole segment is represented in here.
	StepCount          int                          // Total number of steps in multi-block steps.
	StepIndex          int                          // Index for the current block
	StepBlocks         []*bstream.PreprocessedBlock // You can decide to process them when StepCount == StepIndex +1 or when StepIndex == 0 only.
	reorgJunctionBlock bstream.BlockRef

	parentBlock bstream.BlockRef
	headBlock   bstream.BlockRef
	block       bstream.BlockRef
	lastLIBSent bstream.BlockRef

	// Object that was returned by PreprocessBlock(). Could be nil
	Obj  any
	live bool
}

func (fobj *ForkableObject) IsLiveBlock() bool {
	return fobj.live
}

func (fobj *ForkableObject) SetLiveBlock(live bool) {
	fobj.live = live
}

func (fobj *ForkableObject) Step() bstream.StepType {
	return fobj.step
}

func (fobj *ForkableObject) FinalBlockHeight() uint64 {
	return fobj.lastLIBSent.Num()
}

func (fobj *ForkableObject) ReorgJunctionBlock() bstream.BlockRef {
	if !fobj.step.Matches(bstream.StepUndo | bstream.StepUndoPartial) {
		return nil
	}
	return fobj.reorgJunctionBlock
}

func (fobj *ForkableObject) WrappedObject() any {
	return fobj.Obj
}

func (fobj *ForkableObject) Cursor() *bstream.Cursor {
	if fobj == nil ||
		fobj.block == nil ||
		fobj.headBlock == nil ||
		fobj.lastLIBSent == nil {
		return bstream.EmptyCursor
	}

	lib := fobj.lastLIBSent
	if lib.Num() > fobj.block.Num() {
		lib = fobj.block
	}

	if fobj.step == bstream.StepPartial {
		return &bstream.Cursor{
			Step:      fobj.step,
			Block:     fobj.block,
			HeadBlock: fobj.parentBlock,
			LIB:       lib,
		}
	}

	return &bstream.Cursor{
		Step:      fobj.step,
		Block:     fobj.block,
		HeadBlock: fobj.headBlock,
		LIB:       lib,
	}
}

type ForkableBlock struct {
	Block     *pbbstream.Block
	Obj       any
	sentAsNew bool
}

var p Partialer = &ForkableBlock{}

func (p *ForkableBlock) IsPartial() bool {
	return p.Block.PartialIndex != 0
}

func (p *ForkableBlock) IsLastPartial() bool {
	return p.Block.LastPartial
}

func (p *ForkableBlock) Number() uint64 {
	return p.Block.Number
}

func (p *ForkableBlock) ID() string {
	return p.Block.Id
}

func New(h bstream.Handler, opts ...Option) *Forkable {
	f := &Forkable{
		filterSteps:      bstream.StepsAllWithoutPartial,
		handler:          h,
		forkDB:           NewForkDB(),
		ensureBlockFlows: bstream.BlockRefEmpty,
		lastLIBSeen:      bstream.BlockRefEmpty,
		logger:           zlog,
	}

	for _, opt := range opts {
		opt(f)
	}

	// Done afterwards so forkdb can get configured forkable logger from options
	f.forkDB.logger = f.logger

	return f
}

func (p *Forkable) ForkDBHasLib() bool {
	return p.forkDB.HasLIB()
}

func (p *Forkable) targetChainBlock(blk bstream.BlockRef) bstream.BlockRef {
	if p.ensureBlockFlows.ID() != "" && !p.ensureBlockFlowed {
		return p.ensureBlockFlows
	}

	return blk
}

func (p *Forkable) matchFilter(step bstream.StepType) bool {
	return p.filterSteps&step != 0
}

// SetLiveMetrics tells the forkable to start aggregating live metrics, e.g. p.metricsRelativeBlockDrift
func (p *Forkable) SetLiveMetrics() {
	p.liveMetrics = true
}

type pbBlockPartialer struct {
	blk *pbbstream.Block
}

func (p *Forkable) computeNewLongestChain(ppBlk *ForkableBlock) []*Block {
	longestChain := p.lastLongestChain
	blk := ppBlk.Block

	canSkipRecompute := false
	if len(longestChain) != 0 &&
		blk.ParentId == longestChain[len(longestChain)-1].BlockID && // optimize if adding block linearly
		p.forkDB.LIBID() == longestChain[0].PreviousBlockID { // do not optimize if the lib moved (should truncate up to lib)
		canSkipRecompute = true

		// check if parent block is "unchainable"
		if prev, ok := p.forkDB.objects[blk.ParentId]; ok && invalidPartialLink(prev) {
			canSkipRecompute = false
		}
	}

	if canSkipRecompute {
		longestChain = append(longestChain, &Block{
			BlockID:         blk.Id, // NOTE: we don't want "Previous" because ReversibleSegment does not give them
			BlockNum:        blk.Number,
			Object:          ppBlk,
			PreviousBlockID: ppBlk.Block.ParentId,
		})
	} else {
		longestChain, _ = p.forkDB.ReversibleSegment(p.targetChainBlock(blk.AsRef()))
	}
	p.lastLongestChain = longestChain
	return longestChain

}

func (p *Forkable) ProcessBlock(blk *pbbstream.Block, obj any) error {
	p.Lock()
	defer p.Unlock()

	if blk.Id == blk.ParentId {
		return fmt.Errorf("invalid block ID detected on block %s (previousID: %s), bad data", blk.AsRef().String(), blk.ParentId)
	}

	zlogBlk := p.logger.With(zap.Stringer("block", blk.AsRef()))

	if blk.LibNum > blk.Number {
		// A reader bug can emit a block whose announced lib_num is higher than the block's
		// own number. BlockInCurrentChain resolves LIB purely by walking parent links until it
		// finds that num, so a lib_num above the chain's current head returns a ref stitching
		// together an unrelated ID with that too-high num. MoveLIB then stores that mismatched
		// ref, and every subsequent ReversibleSegment walk bails out as soon as it sees a real
		// block num below that fake LIB num, without ever reaching the stored ID: the forkable
		// stalls forever while still silently linking incoming blocks. Clamping here keeps the
		// forkDB's invariant (lib_num <= block number) intact instead of trying to special-case
		// every LIB consumer downstream. Mirrors utils.ClampLibNum in firehose-core (defense in
		// depth at the reader, streamingfast/firehose-core#284).
		zlogBlk.Error("block has lib_num greater than its own block number, clamping lib_num to block number",
			zap.Uint64("block_num", blk.Number),
			zap.String("block_id", blk.Id),
			zap.Uint64("original_lib_num", blk.LibNum),
		)
		blk.LibNum = blk.Number
	}

	if blk.Number < p.forkDB.LIBNum() && p.lastBlockSent != nil {
		return nil
	}

	// TODO: consider an `initialHeadBlockID`, triggerNewLongestChain also when the initialHeadBlockID's BlockNum == blk.Num()
	triggersNewLongestChain := p.triggersNewLongestChain(blk)

	if tracer.Enabled() {
		zlogBlk.Debug("processing block", zap.Bool("new_longest_chain", triggersNewLongestChain))
	} else if blk.Number%600 == 0 {
		zlogBlk.Debug("processing block (1/600 sampling)", zap.Bool("new_longest_chain", triggersNewLongestChain))
	}

	if p.includeInitialLIB && p.lastBlockSent == nil && blk.Id == p.forkDB.LIBID() {
		return p.processInitialInclusiveIrreversibleBlock(blk, obj, true)
	}

	ppBlk := &ForkableBlock{Block: blk, Obj: obj}

	var reorgJunctionBlock bstream.BlockRef
	var undos, partialUndos, redos []*ForkableBlock
	if p.matchFilter(bstream.StepUndo) {
		if triggersNewLongestChain && p.lastBlockSent != nil {
			undos, partialUndos, redos, reorgJunctionBlock = p.sentChainSwitchSegments(p.lastBlockSent.Id, ppBlk, blk.ParentId)
		}
	}

	if exists, _ := p.forkDB.AddLink(blk.AsRef(), blk.ParentId, ppBlk); exists {
		return nil
	}

	var firstIrreverbleBlock *Block
	if !p.forkDB.HasLIB() { // always skip processing until LIB is set
		if blk.PartialIndex == 0 || blk.LastPartial { // never set LIB on a "non-last" partial block
			p.forkDB.SetLIB(blk.AsRef(), blk.LibNum)
		}
		if p.forkDB.HasLIB() { //this is an edge case. forkdb will not is returning the 1st lib in the forkDB.HasNewIrreversibleSegment call
			if p.forkDB.libRef.Num() == blk.Number { // this block just came in and was determined as LIB, it is probably first streamable block and must be processed.
				return p.processInitialInclusiveIrreversibleBlock(blk, obj, true)
			}
			firstIrreverbleBlock = p.forkDB.BlockForID(p.forkDB.libRef.ID())
		} else {
			if p.holdBlocksUntilLIB {
				return nil
			}
		}
	}

	longestChain := p.computeNewLongestChain(ppBlk)
	if p.failOnUnlinkableBlocksCount != 0 || p.warnOnUnlinkableBlocksCount != 0 {
		if longestChain == nil && p.forkDB.HasLIB() {
			if p.consecutiveUnlinkableBlocks == 0 {
				p.unlinkableBlocksSince = time.Now()
			}
			p.consecutiveUnlinkableBlocks++
			if p.failOnUnlinkableBlocksCount != 0 &&
				p.consecutiveUnlinkableBlocks > p.failOnUnlinkableBlocksCount &&
				time.Since(p.unlinkableBlocksSince) > p.failOnUnlinkableBlocksGracePeriod {
				zlogBlk.Warn("too many consecutive unlinkable blocks")
				return fmt.Errorf("too many consecutive unlinkable blocks")
			}
			if p.warnOnUnlinkableBlocksCount != 0 &&
				p.consecutiveUnlinkableBlocks > p.warnOnUnlinkableBlocksCount &&
				p.consecutiveUnlinkableBlocks%p.warnOnUnlinkableBlocksCount == 0 {
				zlogBlk.Warn("too many consecutive unlinkable blocks",
					zap.Int("consecutive_unlinkable_blocks", p.consecutiveUnlinkableBlocks),
					zap.Stringer("last_block_sent", p.lastBlockSent),
				)
			}
		} else {
			p.consecutiveUnlinkableBlocks = 0
		}
	}
	if !triggersNewLongestChain || len(longestChain) == 0 {
		return nil
	}

	if tracer.Enabled() {
		zlogBlk.Debug("got longest chain", zap.Int("chain_length", len(longestChain)), zap.Int("undos_length", len(undos)), zap.Int("partial_undos_length", len(partialUndos)), zap.Int("redos_length", len(redos)))
	} else if blk.Number%600 == 0 {
		zlogBlk.Debug("got longest chain (1/600 sampling)", zap.Int("chain_length", len(longestChain)), zap.Int("undos_length", len(undos)), zap.Int("partial_undos_length", len(partialUndos)), zap.Int("redos_length", len(redos)))
	}

	if p.matchFilter(bstream.StepUndo) {
		if err := p.processCompleteBlocks(blk, undos, bstream.StepUndo, reorgJunctionBlock); err != nil {
			return err
		}
	}

	if p.matchFilter(bstream.StepUndoPartial) {
		if err := p.processCompleteBlocks(blk, partialUndos, bstream.StepUndoPartial, reorgJunctionBlock); err != nil {
			return err
		}
	}

	if p.matchFilter(bstream.StepNew) {
		if err := p.processCompleteBlocks(blk, redos, bstream.StepNew, nil); err != nil {
			return err
		}
	}

	if err := p.processNewBlocks(longestChain); err != nil {
		return err
	}

	if p.liveMetrics {
		// we have longest chain and we just sent it, we update drift metrics
		if p.metricsHeadBlockNum != nil {
			p.metricsHeadBlockNum.SetUint64(blk.Number)
		}
		if p.metricsHeadTimeDrift != nil {
			p.metricsHeadTimeDrift.SetBlockTime(blk.Time())
		}
		if p.metricsRelativeBlockDrift != nil {
			p.metricsRelativeBlockDrift.SetLastBlock(blk.Time())
		}
		if p.metricsFinalizedBlockNum != nil {
			p.metricsFinalizedBlockNum.SetUint64(blk.LibNum)
		}
	}

	if p.lastBlockSent == nil {
		return nil
	}

	if !p.forkDB.HasLIB() {
		return nil
	}

	if p.lastBlockSent.PartialIndex != 0 && !p.lastBlockSent.LastPartial {
		return nil // never move LIB based on a partial block unless it is the last partial block
	}

	// All this code isn't reachable unless a LIB is set in the ForkDB

	newLIBNum := p.lastBlockSent.LibNum
	newHeadBlock := p.lastBlockSent.AsRef()

	libRef := p.forkDB.BlockInCurrentChain(newHeadBlock, newLIBNum)
	if libRef.ID() == "" {

		// this happens when the lib was set initially and we have not yet filled the lib->head buffer
		if tracer.Enabled() {
			zlogBlk.Debug("missing links to reach lib_num", zap.Stringer("new_head_block", newHeadBlock), zap.Uint64("new_lib_num", newLIBNum))
		} else if newHeadBlock.Num()%600 == 0 {
			zlogBlk.Debug("missing links to reach lib_num (1/600 sampling)", zap.Stringer("new_head_block", newHeadBlock), zap.Uint64("new_lib_num", newLIBNum))
		}

		return nil
	}

	// TODO: check preconditions here, and decide on whether we
	// continue or not early return would be perfect if there's no
	// `irreversibleSegment` or `stalledBlocks` to process.
	hasNew, irreversibleSegment, stalledBlocks := p.forkDB.HasNewIrreversibleSegment(libRef)
	if firstIrreverbleBlock != nil {
		irreversibleSegment = append(irreversibleSegment, firstIrreverbleBlock)
	}
	if !hasNew && firstIrreverbleBlock == nil {
		return nil
	}

	if tracer.Enabled() {
		zlogBlk.Debug("moving lib", zap.Stringer("lib", libRef))
	} else if libRef.Num()%600 == 0 {
		zlogBlk.Debug("moving lib (1/600)", zap.Stringer("lib", libRef))
	}

	p.forkDB.MoveLIB(libRef)
	headBlockNum := newHeadBlock.Num()

	_ = p.forkDB.PurgeBeforeLIBAndPartials(p.finalBlocksToKeep(libRef.Num()), &headBlockNum)

	if err := p.processIrreversibleSegment(irreversibleSegment, ppBlk.Block.AsRef()); err != nil {
		return err
	}

	if err := p.processStalledSegment(stalledBlocks, ppBlk.Block.AsRef()); err != nil {
		return err
	}

	return nil
}

// finalBlocksToKeep is how many blocks are kept below a LIB at libNum: keptFinalBlocks,
// or more when finalBlocksPurgeLimit holds the purge back.
func (p *Forkable) finalBlocksToKeep(libNum uint64) int {
	if p.finalBlocksPurgeLimit == nil {
		return p.keptFinalBlocks
	}

	var cutoff uint64
	if libNum > uint64(p.keptFinalBlocks) {
		cutoff = libNum - uint64(p.keptFinalBlocks)
	}

	limit := p.finalBlocksPurgeLimit(libNum, cutoff)
	if limit >= cutoff {
		return p.keptFinalBlocks
	}
	return int(libNum - limit)
}

func ids(blocks []*ForkableBlock) (ids []string) {
	ids = make([]string, len(blocks))
	for i, obj := range blocks {
		ids[i] = obj.Block.Id
	}

	return
}

func (p *Forkable) sentChainSwitchSegments(currentHeadBlockID string, newHeadBlock Partialer, newHeadsPreviousID string) (undos []*ForkableBlock, partialUndos []*ForkableBlock, redos []*ForkableBlock, junctionBlock bstream.BlockRef) {
	if currentHeadBlockID == newHeadsPreviousID {
		return
	}

	undoIDs, partialUndoIDs, redoIDs, junctionBlockID := p.forkDB.ChainSwitchSegments(currentHeadBlockID, newHeadBlock, newHeadsPreviousID)

	if undoIDs != nil || partialUndoIDs != nil {
		if junction := p.forkDB.BlockForID(junctionBlockID); junction != nil {
			junctionBlock = junction.AsRef()
		}
	}

	undos = p.sentChainSegment(undoIDs, false)
	partialUndos = p.sentChainSegment(partialUndoIDs, false)
	redos = p.sentChainSegment(redoIDs, true)
	return
}

func (p *Forkable) sentChainSegment(ids []string, doingRedos bool) (ppBlocks []*ForkableBlock) {
	for _, blockID := range ids {
		blkObj := p.forkDB.BlockForID(blockID)
		if blkObj == nil {
			panic(fmt.Errorf("block for id returned nil for id %q, this would panic later on", blockID))
		}

		ppBlock := blkObj.Object.(*ForkableBlock)
		if doingRedos && !ppBlock.sentAsNew {
			continue
		}

		ppBlocks = append(ppBlocks, ppBlock)
	}
	return
}

func (p *Forkable) processCompleteBlocks(currentBlock *pbbstream.Block, blocks []*ForkableBlock, step bstream.StepType, reorgJunctionBlock bstream.BlockRef) error {
	var objs []*bstream.PreprocessedBlock

	for _, block := range blocks {
		objs = append(objs, &bstream.PreprocessedBlock{
			Block: block.Block,
			Obj:   block.Obj,
		})
	}

	for idx, block := range blocks {
		//if block.Block.PartialIndex != 0 {
		//	continue
		//}

		lib := p.lastLIBSeen
		if bstream.IsEmpty(lib) {
			lib = p.forkDB.libRef
		}
		fo := &ForkableObject{
			step:               step,
			lastLIBSent:        lib,
			Obj:                block.Obj,
			headBlock:          currentBlock.AsRef(),
			block:              block.Block.AsRef(),
			reorgJunctionBlock: reorgJunctionBlock,
			parentBlock:        block.Block.PreviousRef(),

			StepIndex:  idx,
			StepCount:  len(blocks),
			StepBlocks: objs,
		}

		err := p.handler.ProcessBlock(block.Block, fo)

		p.logger.Debug("sent block", zap.Stringer("block", block.Block.AsRef()), zap.Stringer("step_type", step))
		if err != nil {
			return fmt.Errorf("process block [%s] step=%q: %w", block.Block, step, err)
		}
	}
	return nil
}

func (p *Forkable) processNewBlocks(longestChain []*Block) (err error) {
	headBlock := longestChain[len(longestChain)-1]
	for _, b := range longestChain {
		ppBlk := b.Object.(*ForkableBlock)
		if ppBlk.sentAsNew {
			// Sadly, there was a debug log line here, but it's so a pain to have when debug, since longuest
			// chain is iterated over and over again generating tons of this (now gone) log line. For this,
			// it was removed to make it easier to track what happen.
			continue
		}

		step := bstream.StepNew
		if ppBlk.Block.PartialIndex != 0 {
			if ppBlk.Block.LastPartial {
				step = bstream.StepNewPartial
			} else {
				step = bstream.StepPartial
			}
		}
		if p.matchFilter(step) {
			lib := p.lastLIBSeen
			if bstream.IsEmpty(lib) {
				lib = p.forkDB.libRef
			}
			fo := &ForkableObject{
				headBlock:   headBlock.AsRef(),
				parentBlock: ppBlk.Block.PreviousRef(),
				block:       b.AsRef(),
				step:        step,
				lastLIBSent: lib,
				Obj:         ppBlk.Obj,
			}

			err = p.handler.ProcessBlock(ppBlk.Block, fo)
			if err != nil {
				return
			}
		}

		if tracer.Enabled() {
			p.logger.Debug("sending block as new to consumer", zap.Stringer("block", ppBlk.Block.AsRef()))
		} else if ppBlk.Block.Number%600 == 0 {
			p.logger.Debug("sending block as new to consumer (1/600 sampling)", zap.Stringer("block", ppBlk.Block.AsRef()))
		}

		zlog.Debug("block sent as new", zap.Stringer("pblk.block", ppBlk.Block.AsRef()), zap.Duration("age", time.Since(ppBlk.Block.Time())))
		p.blockFlowed(ppBlk.Block.AsRef())
		ppBlk.sentAsNew = true
		p.lastBlockSent = ppBlk.Block
	}

	return
}

func (p *Forkable) processInitialInclusiveIrreversibleBlock(blk *pbbstream.Block, obj any, sendAsNew bool) error {
	// Normally extracted from ForkDB, we create it here:
	singleBlock := &Block{
		BlockID:  blk.Id,
		BlockNum: blk.Number,
		// Other fields not needed by `processNewBlocks`
		Object: &ForkableBlock{
			// WARN: this ForkDB doesn't have a reference to the current block, hopefully downstream doesn't need that (!)
			Block: blk,
			Obj:   obj,
		},
	}

	tinyChain := []*Block{singleBlock}

	if sendAsNew {
		if err := p.processNewBlocks(tinyChain); err != nil {
			return err
		}
	}

	if err := p.processIrreversibleSegment(tinyChain, blk.AsRef()); err != nil {
		return err
	}

	return nil
}

func (p *Forkable) processIrreversibleSegment(irreversibleSegment []*Block, headBlock bstream.BlockRef) error {
	if p.matchFilter(bstream.StepIrreversible) {
		var irrGroup []*bstream.PreprocessedBlock
		for _, irrBlock := range irreversibleSegment {
			preprocBlock := irrBlock.Object.(*ForkableBlock)
			irrGroup = append(irrGroup, &bstream.PreprocessedBlock{
				Block: preprocBlock.Block,
				Obj:   preprocBlock.Obj,
			})
		}

		for idx, irrBlock := range irreversibleSegment {
			preprocBlock := irrBlock.Object.(*ForkableBlock)

			blkRef := preprocBlock.Block.AsRef()
			objWrap := &ForkableObject{
				step:        bstream.StepIrreversible,
				lastLIBSent: blkRef, // we are that lastLIBSent
				Obj:         preprocBlock.Obj,
				block:       blkRef,
				headBlock:   headBlock,

				StepIndex:  idx,
				StepCount:  len(irreversibleSegment),
				StepBlocks: irrGroup,
			}

			if err := p.handler.ProcessBlock(preprocBlock.Block, objWrap); err != nil {
				return err
			}
		}
	}

	// Always set the last LIB sent used in the cursor to define where to start back the ForkDB
	if len(irreversibleSegment) > 0 {
		irrBlock := irreversibleSegment[len(irreversibleSegment)-1]
		p.lastLIBSeen = irrBlock.AsRef()
	}

	return nil
}

func (p *Forkable) processStalledSegment(stalledBlocks []*Block, headBlock bstream.BlockRef) error {
	if p.matchFilter(bstream.StepStalled) {
		var stalledGroup []*bstream.PreprocessedBlock
		for _, staleBlock := range stalledBlocks {
			preprocBlock := staleBlock.Object.(*ForkableBlock)
			stalledGroup = append(stalledGroup, &bstream.PreprocessedBlock{
				Block: preprocBlock.Block,
				Obj:   preprocBlock.Obj,
			})
		}

		for idx, staleBlock := range stalledBlocks {
			preprocBlock := staleBlock.Object.(*ForkableBlock)

			objWrap := &ForkableObject{
				step:        bstream.StepStalled,
				lastLIBSent: p.lastLIBSeen,
				Obj:         preprocBlock.Obj,
				block:       staleBlock.AsRef(),
				headBlock:   headBlock,

				StepIndex:  idx,
				StepCount:  len(stalledBlocks),
				StepBlocks: stalledGroup,
			}

			if err := p.handler.ProcessBlock(preprocBlock.Block, objWrap); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *Forkable) blockFlowed(blockRef bstream.BlockRef) {
	if p.ensureBlockFlows.ID() == "" {
		return
	}

	if p.ensureBlockFlowed {
		return
	}

	if blockRef.ID() == p.ensureBlockFlows.ID() {
		p.ensureBlockFlowed = true
	}
}

func (p *Forkable) triggersNewLongestChain(blk *pbbstream.Block) bool {
	if p.ensureAllBlocksTriggerLongestChain {
		return true
	}

	if p.lastBlockSent == nil {
		return true
	}

	if blk.Number > p.lastBlockSent.Number {
		return true
	}

	if blk.Number == p.lastBlockSent.Number {
		if p.lastBlockSent.PartialIndex == 0 {
			return false // we already had the full version of that block
		}
		if blk.PartialIndex == 0 {
			return true // we have the full version of block that was previously partial
		}
		if p.lastBlockSent.LastPartial && !blk.LastPartial {
			return false // the block is settled by its 'last partial': further non-last partial versions are noise until a reorg replaces it
		}
		return blk.PartialIndex > p.lastBlockSent.PartialIndex
	}
	return false
}

func (p *Forkable) HeadInfo() (headNum uint64, headID string, headTime time.Time, libNum uint64, err error) {
	p.RLock()
	defer p.RUnlock()
	if p.lastBlockSent == nil {
		err = fmt.Errorf("cannot get head info")
		return
	}
	return p.lastBlockSent.Number, p.lastBlockSent.Id, p.lastBlockSent.Time(), p.lastBlockSent.LibNum, nil
}

func (p *Forkable) AllIDs() (out []string) {
	p.RLock()
	defer p.RUnlock()
	for id := range p.forkDB.links {
		out = append(out, id)
	}
	return
}

// Snapshot is the state of a Forkable gathered for metrics.
type Snapshot struct {
	HeadNum uint64
	LIBNum  uint64
	// LowestBlockNum is the lowest block of the complete segment from head to LIB, 0 when there is none.
	LowestBlockNum uint64
	// Blocks counts every block held, forks included, PayloadBytes the bytes of their payloads.
	Blocks       int
	PayloadBytes uint64
}

// Snapshot gathers the numbers a metric needs under a single read lock, so a periodic
// reader takes the lock once per refresh instead of once per number.
func (p *Forkable) Snapshot() (out Snapshot) {
	p.RLock()
	defer p.RUnlock()

	if p.lastBlockSent != nil {
		out.HeadNum = p.lastBlockSent.Number
		if segment, reachLib := p.forkDB.CompleteSegment(p.lastBlockSent.AsRef()); reachLib {
			out.LowestBlockNum = segment[0].BlockNum
		}
	}
	if p.forkDB.HasLIB() {
		out.LIBNum = p.forkDB.LIBNum()
	}
	for _, obj := range p.forkDB.objects {
		out.Blocks++
		if fb, ok := obj.(*ForkableBlock); ok && fb.Block != nil {
			if fb.Block.Payload != nil {
				out.PayloadBytes += uint64(len(fb.Block.Payload.Value))
			}
			out.PayloadBytes += uint64(len(fb.Block.PayloadBuffer))
		}
	}
	return
}

func (p *Forkable) HeadNum() uint64 {
	p.RLock()
	defer p.RUnlock()
	if p.lastBlockSent != nil {
		return p.lastBlockSent.Number
	}
	return 0
}

// LIBNum returns the number of the forkdb's last irreversible block, or 0 when it has none yet.
func (p *Forkable) LIBNum() uint64 {
	p.RLock()
	defer p.RUnlock()
	if !p.forkDB.HasLIB() {
		return 0
	}
	return p.forkDB.LIBNum()
}

func (p *Forkable) LowestBlockNum() uint64 {
	p.RLock()
	defer p.RUnlock()
	if p.lastBlockSent == nil {
		return 0
	}
	if segment, reachLib := p.forkDB.CompleteSegment(p.lastBlockSent.AsRef()); reachLib {
		return segment[0].BlockNum
	}
	return 0
}
