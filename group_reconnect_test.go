package main

import (
	"fmt"
	"io"
	"net"
	"os"
	"regexp"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// cutProxy forwards connections to target and can close the open ones.
type cutProxy struct {
	listener net.Listener
	target   string
	mu       sync.Mutex
	conns    []net.Conn
}

func newCutProxy(t *testing.T, target string) *cutProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	p := &cutProxy{listener: listener, target: target}
	t.Cleanup(func() {
		_ = listener.Close()
		p.cut()
	})
	go p.serve()
	return p
}

func (p *cutProxy) addr() string { return p.listener.Addr().String() }

func (p *cutProxy) serve() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}
		server, err := net.Dial("tcp", p.target)
		if err != nil {
			_ = client.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, client, server)
		p.mu.Unlock()
		go func() { _, _ = io.Copy(server, client); _ = server.Close() }()
		go func() { _, _ = io.Copy(client, server); _ = client.Close() }()
	}
}

func (p *cutProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

func TestCollectListsGroupsAfterTheServerClosedTheConnection(t *testing.T) {
	initTopicMetricDescs()
	initGroupMetricDescs()

	leader, coordinator := sarama.NewMockBroker(t, 1), sarama.NewMockBroker(t, 2)
	t.Cleanup(leader.Close)
	t.Cleanup(coordinator.Close)
	proxy := newCutProxy(t, coordinator.Addr())

	metadata := sarama.NewMockMetadataResponse(t).
		SetBroker(leader.Addr(), leader.BrokerID()).
		SetBroker(proxy.addr(), coordinator.BrokerID()).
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

	if groups := collectGroups(t, e); len(groups) != 1 {
		t.Fatalf("first scrape: got consumer groups %v, want [g]", groups)
	}

	proxy.cut()

	if groups := collectGroups(t, e); len(groups) != 1 || groups[0] != "g" {
		t.Fatalf("got consumer groups %v, want [g]: the group is missing after the server closed the connection", groups)
	}
}

func collectGroups(t *testing.T, e *Exporter) []string {
	t.Helper()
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
	return groups
}

func TestIsClosedConnection(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"EOF", io.EOF, true},
		{"wrapped EOF", fmt.Errorf("read: %w", io.EOF), true},
		{"unexpected EOF", io.ErrUnexpectedEOF, true},
		{"broken pipe", &net.OpError{Op: "write", Err: os.NewSyscallError("write", syscall.EPIPE)}, true},
		{"connection reset", &net.OpError{Op: "read", Err: os.NewSyscallError("read", syscall.ECONNRESET)}, true},
		{"closed connection", net.ErrClosed, true},
		{"connection refused", &net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}, false},
		{"not connected", sarama.ErrNotConnected, false},
		{"kafka error code", sarama.ErrClusterAuthorizationFailed, false},
	}
	for _, c := range cases {
		if got := isClosedConnection(c.err); got != c.want {
			t.Errorf("%s: isClosedConnection(%v) = %v, want %v", c.name, c.err, got, c.want)
		}
	}
}

type countingDialer struct {
	refused string
	mu      sync.Mutex
	dials   int
}

func (d *countingDialer) Dial(network, addr string) (net.Conn, error) {
	if addr == d.refused {
		d.mu.Lock()
		d.dials++
		d.mu.Unlock()
		return nil, &net.OpError{Op: "dial", Net: network, Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	}
	return net.Dial(network, addr)
}

func (d *countingDialer) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dials
}

func TestCollectDoesNotRetryABrokerThatCannotBeReached(t *testing.T) {
	initTopicMetricDescs()
	initGroupMetricDescs()

	leader := sarama.NewMockBroker(t, 1)
	t.Cleanup(leader.Close)
	dead := "127.0.0.1:1"

	metadata := sarama.NewMockMetadataResponse(t).
		SetBroker(leader.Addr(), leader.BrokerID()).
		SetBroker(dead, 2).
		SetLeader("t", 0, leader.BrokerID())
	leader.SetHandlerByMap(map[string]sarama.MockResponse{
		"MetadataRequest": metadata,
		"OffsetRequest": sarama.NewMockOffsetResponse(t).
			SetOffset("t", 0, sarama.OffsetNewest, 10).
			SetOffset("t", 0, sarama.OffsetOldest, 0),
		"ListGroupsRequest": sarama.NewMockListGroupsResponse(t),
	})

	dialer := &countingDialer{refused: dead}
	config := sarama.NewConfig()
	config.ApiVersionsRequest = false
	config.Net.Proxy.Enable = true
	config.Net.Proxy.Dialer = dialer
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
	collectGroups(t, e)

	if n := dialer.count(); n != 1 {
		t.Fatalf("broker that cannot be reached was dialed %d times in one scrape, want 1", n)
	}
}
