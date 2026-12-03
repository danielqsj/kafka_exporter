package main

import (
	"regexp"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// A broker that leads no partition is known from the metadata but nothing has
// opened a connection to it. The groups it coordinates must still be reported.
func TestCollectListsGroupsOfBrokersWithoutAnOpenConnection(t *testing.T) {
	initTopicMetricDescs()
	initGroupMetricDescs()

	leader, coordinator := sarama.NewMockBroker(t, 1), sarama.NewMockBroker(t, 2)
	t.Cleanup(leader.Close)
	t.Cleanup(coordinator.Close)

	metadata := sarama.NewMockMetadataResponse(t).
		SetBroker(leader.Addr(), leader.BrokerID()).
		SetBroker(coordinator.Addr(), coordinator.BrokerID()).
		SetLeader("t", 0, leader.BrokerID())
	leader.SetHandlerByMap(map[string]sarama.MockResponse{
		"MetadataRequest": metadata,
		"OffsetRequest": sarama.NewMockOffsetResponse(t).
			SetOffset("t", 0, sarama.OffsetNewest, 10).
			SetOffset("t", 0, sarama.OffsetOldest, 0),
		"ListGroupsRequest": sarama.NewMockListGroupsResponse(t),
	})
	coordinator.SetHandlerByMap(map[string]sarama.MockResponse{
		"MetadataRequest":   metadata,
		"ListGroupsRequest": sarama.NewMockListGroupsResponse(t).AddGroup("g", "consumer"),
		"DescribeGroupsRequest": sarama.NewMockDescribeGroupsResponse(t).
			AddGroupDescription("g", &sarama.GroupDescription{GroupId: "g", State: "Empty"}),
		"OffsetFetchRequest": sarama.NewMockOffsetFetchResponse(t).
			SetOffset("g", "t", 0, 4, "", sarama.ErrNoError),
	})

	config := sarama.NewConfig()
	config.ApiVersionsRequest = false
	client, err := sarama.NewClient([]string{leader.Addr()}, config)
	if err != nil {
		t.Fatalf("create client: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	e := &Exporter{
		client:              client,
		topicFilter:         regexp.MustCompile(".*"),
		topicExclude:        regexp.MustCompile("^$"),
		groupFilter:         regexp.MustCompile(".*"),
		groupExclude:        regexp.MustCompile("^$"),
		nextMetadataRefresh: time.Now().Add(time.Hour),
		offsetShowAll:       true,
		topicWorkers:        1,
		groupWorkers:        1,
		groupMetricsTimeout: time.Second,
	}
	ch := make(chan prometheus.Metric, 1000)
	e.collect(ch)

	var groups []string
	for _, m := range drain(ch) {
		if m.Desc() != consumergroupMembers {
			continue
		}
		var out dto.Metric
		if err := m.Write(&out); err != nil {
			t.Fatalf("write metric: %v", err)
		}
		for _, l := range out.GetLabel() {
			if l.GetName() == "consumergroup" {
				groups = append(groups, l.GetValue())
			}
		}
	}
	if len(groups) != 1 || groups[0] != "g" {
		t.Fatalf("got consumer groups %v, want [g]: the group of a broker without an open connection is missing", groups)
	}
}
