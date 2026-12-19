package hub

import (
	"errors"
	"math"
	"time"

	"github.com/streamingfast/bstream"
	"github.com/streamingfast/dmetrics"
)

// Metrics holds the hub's Prometheus metrics. Nothing registers them: like bstream.Metrics,
// the application decides, by calling hub.Metrics.Register() once at startup (idempotent),
// so importing the package never touches the default registry. The hub updates them
// whether or not they are registered. Every metric carries a `hub` label, the name given
// with WithName ("default" when unset), to tell apart the hubs of a process serving
// several chains.
var Metrics = dmetrics.NewSet(dmetrics.PrefixNameWith("bstream_hub"))

var (
	// state, refreshed every metricsRefreshInterval
	metricReady                 = Metrics.NewGaugeVec("ready", []string{"hub"}, "1 when the hub is ready to serve sources, 0 otherwise")
	metricBlocksInMemory        = Metrics.NewGaugeVec("blocks_in_memory", []string{"hub"}, "Number of blocks (all forks, final and reversible) the hub holds in memory")
	metricBytesInMemory         = Metrics.NewGaugeVec("payload_bytes_in_memory", []string{"hub"}, "Bytes of block payloads the hub holds in memory, the figure that grows when blocks get big")
	metricHeadBlockNum          = Metrics.NewGaugeVec("head_block_num", []string{"hub"}, "Number of the hub's head block")
	metricLIBBlockNum           = Metrics.NewGaugeVec("lib_block_num", []string{"hub"}, "Number of the hub's last irreversible block")
	metricLowestBlockNum        = Metrics.NewGaugeVec("lowest_block_num", []string{"hub"}, "Lowest block number held in memory (LowestBlockNum)")
	metricFinalBlocksHeld       = Metrics.NewGaugeVec("final_blocks_held", []string{"hub"}, "Final blocks in memory: LIB minus the lowest block held. What the purge limit costs in memory")
	metricMergedUpTo            = Metrics.NewGaugeVec("merged_blocks_up_to_block_num", []string{"hub"}, "First block number not found in a merged-blocks file (0 without WithMergedBlocksStore or before it located them)")
	metricHoleBlocks            = Metrics.NewGaugeVec("merged_blocks_hole_blocks", []string{"hub"}, "Blocks between the last merged-blocks file and the lowest in-memory block: what neither the files nor the hub serve. 0 when they overlap")
	metricPurgeLimit            = Metrics.NewGaugeVec("purge_limit_block_num", []string{"hub"}, "Block number below which the merged-blocks purge limit lets final blocks go (0 without WithMergedBlocksStore)")
	metricSubscribers           = Metrics.NewGaugeVec("subscribers", []string{"hub"}, "Number of subscriptions currently connected to the hub")
	metricSubscribersQueue      = Metrics.NewGaugeVec("subscribers_queued_blocks_max", []string{"hub"}, "Blocks waiting in the queue of the slowest subscription (closed at SubscriptionMaxBufferedBlocks)")
	metricSubscribersQueueTotal = Metrics.NewGaugeVec("subscribers_queued_blocks_total", []string{"hub"}, "Blocks waiting in the queues of all subscriptions")

	// events
	metricSourceRequests         = Metrics.NewCounterVec("source_requests_total", []string{"hub", "kind", "result"}, "Sources asked of the hub; kind is block_num, block_num_with_forks, cursor or through_cursor, result is hub (served from memory) or none")
	metricSubscriptionsClosed    = Metrics.NewCounterVec("subscriptions_closed_total", []string{"hub", "reason"}, "Subscriptions the hub closed itself; reason is channel_full, behind or other")
	metricUnlinkableBlocks       = Metrics.NewCounterVec("unlinkable_blocks_total", []string{"hub"}, "Live blocks that could not be linked to the hub's chain even after looking in the one-block store")
	metricLinkLookups            = Metrics.NewCounterVec("link_lookups_total", []string{"hub"}, "Times a live block did not link and the one-block store was walked to fill the gap")
	metricLinkLookupBlocks       = Metrics.NewCounterVec("link_lookup_blocks_total", []string{"hub"}, "One-block files downloaded to link live blocks")
	metricLinkLookupMergedBlocks = Metrics.NewCounterVec("link_lookup_merged_blocks_total", []string{"hub"}, "Blocks read from merged-blocks files to link live blocks, their one-block files already merged")
	metricBootstraps             = Metrics.NewCounterVec("bootstraps_total", []string{"hub", "result"}, "Bootstraps from the one-block store; result is success or failure")
	metricBootstrapDuration      = Metrics.NewHistogramVec("bootstrap_duration_seconds", []string{"hub"}, "Time a bootstrap from the one-block store takes, retries included")
	metricReconnects             = Metrics.NewCounterVec("live_source_reconnects_total", []string{"hub"}, "Times the hub reconnected its live source")
)

// metricsRefreshInterval is how often the state gauges are refreshed.
var metricsRefreshInterval = 5 * time.Second

// hubMetricsName is the value of the `hub` label.
func (h *ForkableHub) hubMetricsName() string {
	if h.name == "" {
		return "default"
	}
	return h.name
}

// WithName sets the value of the `hub` label of the hub's metrics ("default" when unset),
// for a process running several hubs.
func WithName(name string) Option {
	return func(h *ForkableHub) {
		h.name = name
	}
}

func (h *ForkableHub) countSourceRequest(kind string, src bstream.Source) bstream.Source {
	result := "none"
	switch src.(type) {
	case *Subscription:
		result = "hub"
	}
	metricSourceRequests.Inc(h.hubMetricsName(), kind, result)
	return src
}

// refreshMetrics sets the state gauges. It does nothing but read.
func (h *ForkableHub) refreshMetrics() {
	name := h.hubMetricsName()
	if !h.IsReady() {
		metricReady.SetUint64(0, name)
		return
	}
	metricReady.SetUint64(1, name)

	snap := h.forkable.Snapshot() // one lock for everything the forkable tells
	metricBlocksInMemory.SetUint64(uint64(snap.Blocks), name)
	metricBytesInMemory.SetUint64(snap.PayloadBytes, name)

	head, lib, lowest := snap.HeadNum, snap.LIBNum, snap.LowestBlockNum
	metricHeadBlockNum.SetUint64(head, name)
	metricLIBBlockNum.SetUint64(lib, name)
	metricLowestBlockNum.SetUint64(lowest, name)
	if lib > lowest {
		metricFinalBlocksHeld.SetUint64(lib-lowest, name)
	} else {
		metricFinalBlocksHeld.SetUint64(0, name)
	}

	upTo, ok := h.MergedBlocksUpTo()
	if !ok {
		upTo = 0
	}
	metricMergedUpTo.SetUint64(upTo, name)
	if ok && lowest > upTo {
		metricHoleBlocks.SetUint64(lowest-upTo, name)
	} else {
		metricHoleBlocks.SetUint64(0, name)
	}
	if h.mergedBlocks != nil {
		metricPurgeLimit.SetUint64(h.mergedBlocks.purgeLimit(lib, math.MaxUint64), name)
	}

	subs := h.currentSubscribers()
	var maxQueued, totalQueued int
	for _, sub := range subs {
		queued := sub.queued()
		maxQueued = max(maxQueued, queued)
		totalQueued += queued
	}
	metricSubscribers.SetUint64(uint64(len(subs)), name)
	metricSubscribersQueue.SetUint64(uint64(maxQueued), name)
	metricSubscribersQueueTotal.SetUint64(uint64(totalQueued), name)
}

// trackMetrics refreshes the state gauges until the hub terminates.
func (h *ForkableHub) trackMetrics() {
	ticker := time.NewTicker(metricsRefreshInterval)
	defer ticker.Stop()
	for {
		select {
		case <-h.Terminating():
			return
		case <-ticker.C:
			h.refreshMetrics()
		}
	}
}

// subscriptionCloseReason labels why the hub closed a subscription.
func subscriptionCloseReason(err error) string {
	switch {
	case errors.Is(err, ErrSubscriptionBehind):
		return "behind"
	case errors.Is(err, ErrSubscriptionChannelFull):
		return "channel_full"
	}
	return "other"
}
