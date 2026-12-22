package main

import (
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// With offset.show-all=false the partitions come from the group's assignment,
// which also lists topics that topic.filter and topic.exclude leave out.
func TestAssignedTopicsRespectTopicFilters(t *testing.T) {
	initTopicMetricDescs()
	initGroupMetricDescs()

	mock := sarama.NewMockBroker(t, 1)
	t.Cleanup(mock.Close)

	metadata := sarama.NewMockMetadataResponse(t).SetBroker(mock.Addr(), mock.BrokerID())
	offsets := sarama.NewMockOffsetResponse(t)
	groups := sarama.NewMockListGroupsResponse(t)
	descriptions := sarama.NewMockDescribeGroupsResponse(t)
	groupOffsets := sarama.NewMockOffsetFetchResponse(t)
	// One group per topic: the mock broker answers with every offset of a group,
	// not only with the requested ones.
	for _, topic := range []string{"keep-a", "keep-b-skip", "other"} {
		group := "group-" + topic
		metadata.SetLeader(topic, 0, mock.BrokerID())
		offsets.SetOffset(topic, 0, sarama.OffsetNewest, 10).SetOffset(topic, 0, sarama.OffsetOldest, 0)
		groups.AddGroup(group, "consumer")
		descriptions.AddGroupDescription(group, &sarama.GroupDescription{
			GroupId: group,
			State:   "Stable",
			Members: map[string]*sarama.GroupMemberDescription{
				"m": {MemberId: "m", MemberAssignment: encodeClassicAssignment(t, map[string][]int32{topic: {0}})},
			},
		})
		groupOffsets.SetOffset(group, topic, 0, 4, "", sarama.ErrNoError)
	}
	mock.SetHandlerByMap(map[string]sarama.MockResponse{
		"MetadataRequest":       metadata,
		"OffsetRequest":         offsets,
		"ListGroupsRequest":     groups,
		"DescribeGroupsRequest": descriptions,
		"OffsetFetchRequest":    groupOffsets,
	})

	config := sarama.NewConfig()
	config.ApiVersionsRequest = false
	client, err := sarama.NewClient([]string{mock.Addr()}, config)
	if err != nil {
		t.Fatalf("create client: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	e := &Exporter{
		client:              client,
		topicFilter:         regexp.MustCompile("^keep-"),
		topicExclude:        regexp.MustCompile("-skip$"),
		groupFilter:         regexp.MustCompile(".*"),
		groupExclude:        regexp.MustCompile("^$"),
		nextMetadataRefresh: time.Now().Add(time.Hour),
		offsetShowAll:       false,
		topicWorkers:        1,
		groupWorkers:        1,
		groupMetricsTimeout: time.Second,
	}
	ch := make(chan prometheus.Metric, 1000)
	e.collect(ch)

	var topics []string
	members := 0
	for _, m := range drain(ch) {
		if m.Desc() == consumergroupMembers {
			members++
		}
		if m.Desc() != consumergroupLag {
			continue
		}
		var out dto.Metric
		if err := m.Write(&out); err != nil {
			t.Fatalf("write metric: %v", err)
		}
		for _, l := range out.GetLabel() {
			if l.GetName() == "topic" {
				topics = append(topics, l.GetValue())
			}
		}
	}
	if want := []string{"keep-a"}; !slices.Equal(topics, want) {
		t.Errorf("got lag for topics %v, want %v", topics, want)
	}
	if members != 3 {
		t.Errorf("got members of %d groups, want 3", members)
	}
}
