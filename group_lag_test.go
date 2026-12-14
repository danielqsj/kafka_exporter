package main

import (
	"slices"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// A group's offsets for a topic deleted after the topic walk must not cost a
// metadata refresh (with retries) for every partition of that topic. A failing
// partition of a topic that still exists must not hide the healthy ones.
func TestGroupLagStopsOnDeletedTopic(t *testing.T) {
	const partitions = 20
	tests := []struct {
		name string
		// leader of the target topic's partitions in the cached metadata
		cachedLeader int32
		// error the broker returns for the offsets of the first `failing` partitions
		offsetErr sarama.KError
		failing   int32
		// whether the target topic is still in the cluster's metadata
		exists bool
	}{
		// The broker answers the offset request with UNKNOWN_TOPIC_OR_PARTITION.
		{name: "offset lookup fails", cachedLeader: 0, offsetErr: sarama.ErrUnknownTopicOrPartition, failing: partitions},
		// The cached leader is unknown, so the leader lookup refreshes metadata.
		{name: "leader lookup fails", cachedLeader: 99, offsetErr: sarama.ErrUnknownTopicOrPartition, failing: partitions},
		// One partition is unknown but the refresh still lists the topic.
		{name: "unknown partition of a live topic", cachedLeader: 0, offsetErr: sarama.ErrUnknownTopicOrPartition, failing: 1, exists: true},
		// A different partition-level error on a topic that still exists.
		{name: "other error keeps going", cachedLeader: 0, offsetErr: sarama.ErrNotLeaderForPartition, failing: partitions, exists: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testGroupLagWithFailingTopic(t, partitions, tt.cachedLeader, tt.offsetErr, tt.failing, tt.exists)
		})
	}
}

func testGroupLagWithFailingTopic(t *testing.T, partitions, cachedLeader int32, offsetErr sarama.KError, failing int32, exists bool) {
	initGroupMetricDescs()

	mock := sarama.NewMockBroker(t, 0)
	t.Cleanup(mock.Close)

	metadata := func(withTarget bool, leader int32) *sarama.MockMetadataResponse {
		m := sarama.NewMockMetadataResponse(t).SetBroker(mock.Addr(), mock.BrokerID())
		for p := int32(0); withTarget && p < partitions; p++ {
			m.SetLeader("target", p, leader)
		}
		return m
	}
	mock.SetHandlerByMap(map[string]sarama.MockResponse{"MetadataRequest": metadata(true, cachedLeader)})

	config := sarama.NewConfig()
	config.ApiVersionsRequest = false
	config.Metadata.Retry.Max = 3
	config.Metadata.Retry.Backoff = time.Millisecond
	client, err := sarama.NewClient([]string{mock.Addr()}, config)
	if err != nil {
		t.Fatalf("create client: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	offsets := &sarama.OffsetResponse{Version: sarama.NewOffsetRequest(config.Version).Version}
	offsets.Blocks = map[string]map[int32]*sarama.OffsetResponseBlock{"target": {}}
	groupOffsets := sarama.NewMockOffsetFetchResponse(t)
	// The topic walk listed every partition before the topic was deleted.
	offsetMap := map[string]map[int32]int64{"target": {}}
	for p := int32(0); p < partitions; p++ {
		if p < failing {
			offsets.Blocks["target"][p] = &sarama.OffsetResponseBlock{Err: offsetErr}
		} else {
			offsets.AddTopicPartition("target", p, 10)
		}
		groupOffsets.SetOffset("g", "target", p, 5, "", sarama.ErrNoError)
		offsetMap["target"][p] = 10
	}
	mock.SetHandlerByMap(map[string]sarama.MockResponse{
		"MetadataRequest":    metadata(exists, mock.BrokerID()),
		"OffsetRequest":      sarama.NewMockWrapper(offsets),
		"OffsetFetchRequest": groupOffsets,
	})

	e := &Exporter{client: client, offsetShowAll: true}
	ch := make(chan prometheus.Metric, 1000)
	e.emitGroupMetrics(consumerGroupInfo{id: "g"}, sarama.NewBroker(mock.Addr()), offsetMap, func(m prometheus.Metric) { ch <- m })
	close(ch)

	var groupOffsetMetrics, lagMetrics, lagSums int32
	for m := range ch {
		switch m.Desc() {
		case consumergroupCurrentOffset:
			groupOffsetMetrics++
		case consumergroupLag:
			lagMetrics++
		case consumergroupLagSum:
			lagSums++
		}
	}
	if groupOffsetMetrics == 0 {
		t.Fatal("no consumer group offsets emitted: the lag loop did not run")
	}

	if exists {
		if want := partitions - failing; lagMetrics != want {
			t.Errorf("got %d lag metrics, want %d: lag loop stopped on an error that is not a deleted topic", lagMetrics, want)
		}
		if lagSums != 1 {
			t.Errorf("got %d lag sum metrics, want 1", lagSums)
		}
		return
	}
	if lagMetrics != 0 || lagSums != 0 {
		t.Errorf("got %d lag and %d lag sum metrics for a deleted topic, want none", lagMetrics, lagSums)
	}
	var targetLookups int
	for _, rr := range mock.History() {
		if req, ok := rr.Request.(*sarama.MetadataRequest); ok && slices.Contains(req.Topics, "target") {
			targetLookups++
		}
	}
	// The first partition only: GetOffset's leader lookup refreshes metadata, then
	// GetOffset refreshes once more itself, each with its retries.
	if limit := 2 * (config.Metadata.Retry.Max + 1); targetLookups > limit {
		t.Errorf("deleted topic cost %d metadata requests, want at most %d", targetLookups, limit)
	}
}

func initGroupMetricDescs() {
	desc := func(name string, variableLabels ...string) *prometheus.Desc {
		return prometheus.NewDesc(prometheus.BuildFQName(namespace, "", name), name, variableLabels, nil)
	}
	consumergroupCurrentOffset = desc("consumergroup_current_offset", "consumergroup", "topic", "partition")
	consumergroupCurrentOffsetSum = desc("consumergroup_current_offset_sum", "consumergroup", "topic")
	consumergroupLag = desc("consumergroup_lag", "consumergroup", "topic", "partition")
	consumergroupLagSum = desc("consumergroup_lag_sum", "consumergroup", "topic")
	consumergroupMembers = desc("consumergroup_members", "consumergroup")
}

// A consumer that commits between the read of the newest offset and the read of
// its own offsets is ahead of the newest offset we hold. Its lag is 0, never
// negative, and it must not pull the topic's lag sum down. A partition without
// a committed offset keeps reporting -1.
func TestGroupLagIsNotNegative(t *testing.T) {
	initGroupMetricDescs()

	mock := sarama.NewMockBroker(t, 0)
	t.Cleanup(mock.Close)

	metadata := sarama.NewMockMetadataResponse(t).SetBroker(mock.Addr(), mock.BrokerID())
	for p := int32(0); p < 4; p++ {
		metadata.SetLeader("target", p, mock.BrokerID())
	}
	mock.SetHandlerByMap(map[string]sarama.MockResponse{"MetadataRequest": metadata})

	config := sarama.NewConfig()
	config.ApiVersionsRequest = false
	client, err := sarama.NewClient([]string{mock.Addr()}, config)
	if err != nil {
		t.Fatalf("create client: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	// The newest offset of every partition is 10.
	offsets := sarama.NewMockOffsetResponse(t)
	groupOffsets := sarama.NewMockOffsetFetchResponse(t)
	offsetMap := map[string]map[int32]int64{"target": {}}
	// partition -> committed offset: caught up, ahead by 1, ahead by 2, behind by 6.
	committed := map[int32]int64{0: 10, 1: 11, 2: 12, 3: 4}
	for p, c := range committed {
		offsets.SetOffset("target", p, sarama.OffsetNewest, 10)
		groupOffsets.SetOffset("g", "target", p, c, "", sarama.ErrNoError)
		offsetMap["target"][p] = 10
	}
	mock.SetHandlerByMap(map[string]sarama.MockResponse{
		"MetadataRequest":    metadata,
		"OffsetRequest":      offsets,
		"OffsetFetchRequest": groupOffsets,
	})

	e := &Exporter{client: client, offsetShowAll: true}
	ch := make(chan prometheus.Metric, 100)
	e.emitGroupMetrics(consumerGroupInfo{id: "g"}, sarama.NewBroker(mock.Addr()), offsetMap, func(m prometheus.Metric) { ch <- m })
	close(ch)

	lags := map[string]float64{}
	var lagSum float64
	var sums int
	for m := range ch {
		var out dto.Metric
		if err := m.Write(&out); err != nil {
			t.Fatalf("write metric: %v", err)
		}
		switch m.Desc() {
		case consumergroupLag:
			for _, l := range out.Label {
				if l.GetName() == "partition" {
					lags[l.GetValue()] = out.Gauge.GetValue()
				}
			}
		case consumergroupLagSum:
			sums++
			lagSum = out.Gauge.GetValue()
		}
	}
	want := map[string]float64{"0": 0, "1": 0, "2": 0, "3": 6}
	if len(lags) != len(want) {
		t.Fatalf("got lag for partitions %v, want %v", lags, want)
	}
	for p, w := range want {
		if got := lags[p]; got != w {
			t.Errorf("partition %s: lag %v, want %v", p, got, w)
		}
	}
	if sums != 1 || lagSum != 6 {
		t.Errorf("got %d lag sum metrics with value %v, want 1 with value 6", sums, lagSum)
	}
}
