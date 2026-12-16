package hub

import (
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/streamingfast/bstream"
	pbbstream "github.com/streamingfast/bstream/pb/sf/bstream/v1"
	"github.com/streamingfast/dmetrics"
	"github.com/streamingfast/dstore"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHubMetrics(t *testing.T) {
	store := dstore.NewMockStore(nil)
	fh := NewForkableHub(bstream.NewTestSourceFactory().NewSource, 1000, store)
	fh.name = fmt.Sprintf("metrics-test-%s-%d", t.Name(), time.Now().UnixNano()) // metrics are process-wide
	name := fh.name

	gauge := func(g *dmetrics.GaugeVec) float64 { return testutil.ToFloat64(g.Native().WithLabelValues(name)) }
	counter := func(c *dmetrics.CounterVec, labels ...string) float64 {
		return testutil.ToFloat64(c.Native().WithLabelValues(append([]string{name}, labels...)...))
	}

	fh.refreshMetrics()
	assert.Equal(t, 0.0, gauge(metricReady))

	for _, blk := range []*pbbstream.Block{
		bstream.TestBlockWithNumbers("00000a", "000009", 10, 9),
		bstream.TestBlockWithNumbers("00000b", "00000a", 11, 10),
		bstream.TestBlockWithNumbers("00000c", "00000b", 12, 11),
	} {
		blk.LibNum = 10
		require.NoError(t, fh.forkable.ProcessBlock(blk, nil))
	}
	close(fh.Ready)

	fh.refreshMetrics()
	assert.Equal(t, 1.0, gauge(metricReady))
	assert.Equal(t, 3.0, gauge(metricBlocksInMemory))
	assert.Equal(t, 12.0, gauge(metricHeadBlockNum))
	assert.Equal(t, 10.0, gauge(metricLIBBlockNum))
	assert.Equal(t, 10.0, gauge(metricLowestBlockNum))
	assert.Equal(t, 0.0, gauge(metricFinalBlocksHeld))
	assert.Equal(t, 0.0, gauge(metricSubscribers))
	assert.Equal(t, 0.0, gauge(metricHoleBlocks), "no merged blocks store")

	src := fh.SourceFromBlockNum(10, bstream.HandlerFunc(func(*pbbstream.Block, any) error { return nil }))
	require.NotNil(t, src)
	assert.Nil(t, fh.SourceFromBlockNum(5, bstream.HandlerFunc(func(*pbbstream.Block, any) error { return nil })))
	assert.Equal(t, 1.0, counter(metricSourceRequests, "block_num", "hub"))
	assert.Equal(t, 1.0, counter(metricSourceRequests, "block_num", "none"))

	fh.refreshMetrics()
	assert.Equal(t, 1.0, gauge(metricSubscribers))
	assert.Equal(t, 3.0, gauge(metricSubscribersQueueTotal), "the blocks of the burst wait for the consumer")
}

func TestSubscriptionCloseReason(t *testing.T) {
	assert.Equal(t, "behind", subscriptionCloseReason(ErrSubscriptionBehind))
	assert.Equal(t, "channel_full", subscriptionCloseReason(ErrSubscriptionChannelFull))
	assert.Equal(t, "other", subscriptionCloseReason(fmt.Errorf("x")))
}

func TestHubMetrics_UnlinkableBlock(t *testing.T) {
	fh := NewForkableHub(bstream.NewTestSourceFactory().NewSource, 1000, dstore.NewMockStore(nil))
	fh.name = fmt.Sprintf("metrics-test-%s-%d", t.Name(), time.Now().UnixNano())

	blk := bstream.TestBlockWithNumbers("00000f", "00000e", 15, 14)
	blk.LibNum = 10
	require.NoError(t, fh.ProcessBlock(blk, nil))

	assert.Equal(t, 1.0, testutil.ToFloat64(metricUnlinkableBlocks.Native().WithLabelValues(fh.name)))
	assert.Equal(t, 1.0, testutil.ToFloat64(metricLinkLookups.Native().WithLabelValues(fh.name)))
}
