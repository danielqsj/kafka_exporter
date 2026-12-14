package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/alecthomas/kingpin/v2"
	"github.com/aws/aws-msk-iam-sasl-signer-go/signer"
	"github.com/krallistic/kazoo-go"
	"github.com/panjf2000/ants/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	plog "github.com/prometheus/common/promlog"
	plogflag "github.com/prometheus/common/promlog/flag"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"

	versionCollector "github.com/prometheus/client_golang/prometheus/collectors/version"
	"github.com/prometheus/common/version"
	"github.com/rcrowley/go-metrics"
	"k8s.io/klog/v2"
)

const (
	namespace = "kafka"
	clientID  = "kafka_exporter"
)

const (
	INFO  = 0
	DEBUG = 1
	TRACE = 2
)

var (
	clusterBrokers                     *prometheus.Desc
	clusterBrokerInfo                  *prometheus.Desc
	topicPartitions                    *prometheus.Desc
	topicCurrentOffset                 *prometheus.Desc
	topicOldestOffset                  *prometheus.Desc
	topicPartitionLeader               *prometheus.Desc
	topicPartitionReplicas             *prometheus.Desc
	topicPartitionInSyncReplicas       *prometheus.Desc
	topicPartitionUsesPreferredReplica *prometheus.Desc
	topicUnderReplicatedPartition      *prometheus.Desc
	topicConfig                        *prometheus.Desc
	topicConfigInfo                    *prometheus.Desc
	consumergroupCurrentOffset         *prometheus.Desc
	consumergroupCurrentOffsetSum      *prometheus.Desc
	consumergroupLag                   *prometheus.Desc
	consumergroupLagSum                *prometheus.Desc
	consumergroupLagZookeeper          *prometheus.Desc
	consumergroupMembers               *prometheus.Desc
)

// Exporter collects Kafka stats from the given server and exports them using
// the prometheus metrics package.
type Exporter struct {
	client                  sarama.Client
	topicFilter             *regexp.Regexp
	topicExclude            *regexp.Regexp
	groupFilter             *regexp.Regexp
	groupExclude            *regexp.Regexp
	mu                      sync.Mutex
	useZooKeeperLag         bool
	zookeeperClient         *kazoo.Kazoo
	nextMetadataRefresh     time.Time
	metadataRefreshInterval time.Duration
	offsetShowAll           bool
	topicWorkers            int
	groupWorkers            int
	allowConcurrent         bool
	sgMutex                 sync.Mutex
	sgWaitCh                chan struct{}
	sgChans                 []chan<- prometheus.Metric
	consumerGroupFetchAll   bool
	groupMetricsTimeout     time.Duration
	topicConfigs            []string
	admin                   topicConfigDescriber
	// Optional: when set, tracks in-flight emitGroupMetrics ants tasks so tests
	// can wait for workers abandoned after group.metrics-timeout.
	groupTaskWG *sync.WaitGroup
}

type kafkaOpts struct {
	uri                      []string
	useSASL                  bool
	useSASLHandshake         bool
	saslUsername             string
	saslPassword             string
	saslMechanism            string
	saslDisablePAFXFast      bool
	saslAwsRegion            string
	saslOAuthBearerTokenUrl  string
	saslOAuthBearerTokenFile string
	saslOAuthBearerScopes    string
	useTLS                   bool
	tlsServerName            string
	tlsCAFile                string
	tlsCertFile              string
	tlsKeyFile               string
	serverUseTLS             bool
	serverMutualAuthEnabled  bool
	serverTlsCAFile          string
	serverTlsCertFile        string
	serverTlsKeyFile         string
	tlsInsecureSkipTLSVerify bool
	kafkaVersion             string
	useZooKeeperLag          bool
	uriZookeeper             []string
	labels                   string
	metadataRefreshInterval  string
	serviceName              string
	kerberosConfigPath       string
	realm                    string
	keyTabPath               string
	kerberosAuthType         string
	offsetShowAll            bool
	topicWorkers             int
	groupWorkers             int
	allowConcurrent          bool
	allowAutoTopicCreation   bool
	verbosityLogLevel        int
	groupMetricsTimeout      string
	topicConfigs             []string
}

type MSKAccessTokenProvider struct {
	region string
}

func (m *MSKAccessTokenProvider) Token() (*sarama.AccessToken, error) {
	token, _, err := signer.GenerateAuthToken(context.TODO(), m.region)
	return &sarama.AccessToken{Token: token}, err
}

type OAuth2Config interface {
	Token(ctx context.Context) (*oauth2.Token, error)
}

type oauthbearerTokenProvider struct {
	tokenExpiration time.Time
	token           string
	oauth2Config    OAuth2Config
}

func newOauthbearerTokenProvider(oauth2Config OAuth2Config) *oauthbearerTokenProvider {
	return &oauthbearerTokenProvider{
		tokenExpiration: time.Time{},
		token:           "",
		oauth2Config:    oauth2Config,
	}
}

func (o *oauthbearerTokenProvider) Token() (*sarama.AccessToken, error) {
	var accessToken string
	var err error

	if o.token != "" && time.Now().Before(o.tokenExpiration.Add(time.Duration(-2)*time.Second)) {
		accessToken = o.token
		err = nil
	} else {
		token, err := o.oauth2Config.Token(context.Background())
		if err == nil {
			accessToken = token.AccessToken
			o.token = token.AccessToken
			o.tokenExpiration = token.Expiry
		}
	}

	return &sarama.AccessToken{Token: accessToken}, err
}

// fileTokenProvider returns a bearer token read from a file on every call,
// supporting credentials that are rotated on disk (e.g. Kubernetes projected
// service account tokens).
type fileTokenProvider struct {
	path string
}

func (f *fileTokenProvider) Token() (*sarama.AccessToken, error) {
	data, err := os.ReadFile(f.path)
	if err != nil {
		return nil, fmt.Errorf("read oauthbearer token file %q: %w", f.path, err)
	}
	return &sarama.AccessToken{Token: strings.TrimSpace(string(data))}, nil
}

// CanReadCertAndKey returns true if the certificate and key files already exists,
// otherwise returns false. If lost one of cert and key, returns error.
func CanReadCertAndKey(certPath, keyPath string) (bool, error) {
	certReadable := canReadFile(certPath)
	keyReadable := canReadFile(keyPath)

	if !certReadable && !keyReadable {
		return false, nil
	}

	if !certReadable {
		return false, fmt.Errorf("error reading %s, certificate and key must be supplied as a pair", certPath)
	}

	if !keyReadable {
		return false, fmt.Errorf("error reading %s, certificate and key must be supplied as a pair", keyPath)
	}

	return true, nil
}

// If the file represented by path exists and
// readable, returns true otherwise returns false.
func canReadFile(path string) bool {
	f, err := os.Open(path)
	if err != nil {
		return false
	}

	defer f.Close()

	return true
}

// NewExporter returns an initialized Exporter.
func NewExporter(opts kafkaOpts, topicFilter string, topicExclude string, groupFilter string, groupExclude string) (*Exporter, error) {
	var zookeeperClient *kazoo.Kazoo
	config := sarama.NewConfig()
	config.ClientID = clientID
	kafkaVersion, err := sarama.ParseKafkaVersion(opts.kafkaVersion)
	if err != nil {
		return nil, err
	}
	config.Version = kafkaVersion

	if opts.useSASL {
		// Convert to lowercase so that SHA512 and SHA256 is still valid
		opts.saslMechanism = strings.ToLower(opts.saslMechanism)

		saslUsername := opts.saslUsername
		if saslUsername == "" {
			saslUsername = os.Getenv("SASL_USER_NAME")
		}

		saslPassword := opts.saslPassword
		if saslPassword == "" {
			saslPassword = os.Getenv("SASL_USER_PASSWORD")
		}

		switch opts.saslMechanism {
		case "scram-sha512":
			config.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient { return &XDGSCRAMClient{HashGeneratorFcn: SHA512} }
			config.Net.SASL.Mechanism = sarama.SASLMechanism(sarama.SASLTypeSCRAMSHA512)
		case "scram-sha256":
			config.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient { return &XDGSCRAMClient{HashGeneratorFcn: SHA256} }
			config.Net.SASL.Mechanism = sarama.SASLMechanism(sarama.SASLTypeSCRAMSHA256)
		case "gssapi":
			config.Net.SASL.Mechanism = sarama.SASLMechanism(sarama.SASLTypeGSSAPI)
			config.Net.SASL.GSSAPI.ServiceName = opts.serviceName
			config.Net.SASL.GSSAPI.KerberosConfigPath = opts.kerberosConfigPath
			config.Net.SASL.GSSAPI.Realm = opts.realm
			config.Net.SASL.GSSAPI.Username = saslUsername
			if opts.kerberosAuthType == "keytabAuth" {
				config.Net.SASL.GSSAPI.AuthType = sarama.KRB5_KEYTAB_AUTH
				config.Net.SASL.GSSAPI.KeyTabPath = opts.keyTabPath
			} else {
				config.Net.SASL.GSSAPI.AuthType = sarama.KRB5_USER_AUTH
				config.Net.SASL.GSSAPI.Password = saslPassword
			}
			if opts.saslDisablePAFXFast {
				config.Net.SASL.GSSAPI.DisablePAFXFAST = true
			}
		case "awsiam":
			config.Net.SASL.Mechanism = sarama.SASLMechanism(sarama.SASLTypeOAuth)
			config.Net.SASL.TokenProvider = &MSKAccessTokenProvider{region: opts.saslAwsRegion}
		case "oauthbearer":
			config.Net.SASL.Mechanism = sarama.SASLMechanism(sarama.SASLTypeOAuth)
			tokenFile := opts.saslOAuthBearerTokenFile
			if tokenFile == "" {
				tokenFile = os.Getenv("SASL_OAUTHBEARER_TOKEN_FILE")
			}
			if tokenFile != "" {
				config.Net.SASL.TokenProvider = &fileTokenProvider{path: tokenFile}
			} else {
				tokenUrl := opts.saslOAuthBearerTokenUrl
				if tokenUrl == "" {
					tokenUrl = os.Getenv("SASL_OAUTHBEARER_TOKEN_URL")
				}
				if tokenUrl == "" {
					log.Fatalf("[ERROR] sasl.oauthbearer-token-url or sasl.oauthbearer-token-file must be configured (or SASL_OAUTHBEARER_TOKEN_URL / SASL_OAUTHBEARER_TOKEN_FILE environment variable must be set) when using the OAuthBearer SASL mechanism")
				}
				if saslUsername == "" {
					log.Fatalf("[ERROR] sasl.username must be configured or SASL_USER_NAME environment variable must be set when using the OAuthBearer SASL mechanism with sasl.oauthbearer-token-url")
				}
				oauth2Config := clientcredentials.Config{
					TokenURL:     tokenUrl,
					ClientID:     saslUsername,
					ClientSecret: saslPassword,
					Scopes:       strings.Split(opts.saslOAuthBearerScopes, ","),
				}
				config.Net.SASL.TokenProvider = newOauthbearerTokenProvider(&oauth2Config)
			}
		case "", "plain":
		default:
			return nil, fmt.Errorf(
				`invalid sasl mechanism %q: can only be "scram-sha256", "scram-sha512", "gssapi", "awsiam" or "plain"`,
				opts.saslMechanism,
			)
		}

		config.Net.SASL.Enable = true
		config.Net.SASL.Handshake = opts.useSASLHandshake

		if saslUsername != "" {
			config.Net.SASL.User = saslUsername
		}

		if saslPassword != "" {
			config.Net.SASL.Password = saslPassword
		}
	}

	if opts.useTLS {
		config.Net.TLS.Enable = true

		config.Net.TLS.Config = &tls.Config{
			ServerName:         opts.tlsServerName,
			InsecureSkipVerify: opts.tlsInsecureSkipTLSVerify,
		}

		if opts.tlsCAFile != "" {
			if ca, err := os.ReadFile(opts.tlsCAFile); err == nil {
				config.Net.TLS.Config.RootCAs = x509.NewCertPool()
				if !config.Net.TLS.Config.RootCAs.AppendCertsFromPEM(ca) {
					return nil, fmt.Errorf("no PEM certificates found in tls.ca-file %q", opts.tlsCAFile)
				}
			} else {
				return nil, err
			}
		}

		canReadCertAndKey, err := CanReadCertAndKey(opts.tlsCertFile, opts.tlsKeyFile)
		if err != nil {
			return nil, fmt.Errorf("error reading cert and key: %w", err)
		}
		if canReadCertAndKey {
			cert, err := tls.LoadX509KeyPair(opts.tlsCertFile, opts.tlsKeyFile)
			if err == nil {
				config.Net.TLS.Config.Certificates = []tls.Certificate{cert}
			} else {
				return nil, err
			}
		}
	}

	if opts.useZooKeeperLag {
		klog.V(DEBUG).Infoln("Using zookeeper lag, so connecting to zookeeper")
		zookeeperClient, err = kazoo.NewKazoo(opts.uriZookeeper, nil)
		if err != nil {
			return nil, fmt.Errorf("error connecting to zookeeper: %w", err)
		}
	}

	groupMetricsTimeout, err := time.ParseDuration(opts.groupMetricsTimeout)
	if err != nil {
		return nil, fmt.Errorf("Cannot parse group metrics timeout: %w", err)
	}

	interval, err := time.ParseDuration(opts.metadataRefreshInterval)
	if err != nil {
		return nil, fmt.Errorf("Cannot parse metadata refresh interval: %w", err)
	}

	config.Metadata.RefreshFrequency = interval

	config.Metadata.AllowAutoTopicCreation = opts.allowAutoTopicCreation

	client, err := sarama.NewClient(opts.uri, config)
	if err != nil {
		return nil, fmt.Errorf("Error Init Kafka Client: %w", err)
	}

	topicConfigs := normalizeTopicConfigs(opts.topicConfigs)
	var admin topicConfigDescriber
	if len(topicConfigs) > 0 {
		clusterAdmin, err := sarama.NewClusterAdminFromClient(client)
		if err != nil {
			return nil, fmt.Errorf("Error Init Kafka Admin Client: %w", err)
		}
		admin = clusterAdmin
	}

	klog.V(TRACE).Infoln("Done Init Clients")
	// Init our exporter.
	return &Exporter{
		client:                  client,
		topicFilter:             regexp.MustCompile(topicFilter),
		topicExclude:            regexp.MustCompile(topicExclude),
		groupFilter:             regexp.MustCompile(groupFilter),
		groupExclude:            regexp.MustCompile(groupExclude),
		useZooKeeperLag:         opts.useZooKeeperLag,
		zookeeperClient:         zookeeperClient,
		nextMetadataRefresh:     time.Now(),
		metadataRefreshInterval: interval,
		offsetShowAll:           opts.offsetShowAll,
		topicWorkers:            opts.topicWorkers,
		groupWorkers:            opts.groupWorkers,
		allowConcurrent:         opts.allowConcurrent,
		sgMutex:                 sync.Mutex{},
		sgWaitCh:                nil,
		sgChans:                 []chan<- prometheus.Metric{},
		consumerGroupFetchAll:   config.Version.IsAtLeast(sarama.V2_0_0_0),
		groupMetricsTimeout:     groupMetricsTimeout,
		topicConfigs:            topicConfigs,
		admin:                   admin,
	}, nil
}

func (e *Exporter) fetchOffsetVersion() int16 {
	version := e.client.Config().Version
	if e.client.Config().Version.IsAtLeast(sarama.V2_0_0_0) {
		return 4
	} else if version.IsAtLeast(sarama.V0_10_2_0) {
		return 2
	} else if version.IsAtLeast(sarama.V0_8_2_2) {
		return 1
	}
	return 0
}

// Describe describes all the metrics ever exported by the Kafka exporter. It
// implements prometheus.Collector.
func (e *Exporter) Describe(ch chan<- *prometheus.Desc) {
	ch <- clusterBrokers
	ch <- topicCurrentOffset
	ch <- topicOldestOffset
	ch <- topicPartitions
	ch <- topicPartitionLeader
	ch <- topicPartitionReplicas
	ch <- topicPartitionInSyncReplicas
	ch <- topicPartitionUsesPreferredReplica
	ch <- topicUnderReplicatedPartition
	// Registered only on request: the config and value labels may collide with
	// --kafka.labels of users who do not collect topic configs.
	if len(e.topicConfigs) > 0 {
		ch <- topicConfig
		ch <- topicConfigInfo
	}
	ch <- consumergroupCurrentOffset
	ch <- consumergroupCurrentOffsetSum
	ch <- consumergroupLag
	ch <- consumergroupLagZookeeper
	ch <- consumergroupLagSum
}

// Collect fetches the stats from configured Kafka location and delivers them
// as Prometheus metrics. It implements prometheus.Collector.
func (e *Exporter) Collect(ch chan<- prometheus.Metric) {
	if e.allowConcurrent {
		e.collect(ch)
		return
	}
	// Locking to avoid race add
	e.sgMutex.Lock()
	e.sgChans = append(e.sgChans, ch)
	// Safe to compare length since we own the Lock
	if len(e.sgChans) == 1 {
		e.sgWaitCh = make(chan struct{})
		go e.collectChans(e.sgWaitCh)
	} else {
		klog.V(TRACE).Info("concurrent calls detected, waiting for first to finish")
	}
	// Put in another variable to ensure not overwriting it in another Collect once we wait
	waiter := e.sgWaitCh
	e.sgMutex.Unlock()
	// Released lock, we have insurance that our chan will be part of the collectChan slice
	<-waiter
	// collectChan finished
}

func (e *Exporter) collectChans(quit chan struct{}) {
	original := make(chan prometheus.Metric)
	container := make([]prometheus.Metric, 0, 100)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for metric := range original {
			container = append(container, metric)
		}
	}()
	e.collect(original)
	close(original)
	<-done
	// Lock to avoid modification on the channel slice
	e.sgMutex.Lock()
	for _, ch := range e.sgChans {
		for _, metric := range container {
			ch <- metric
		}
	}
	// Reset the slice
	e.sgChans = e.sgChans[:0]
	// Notify remaining waiting Collect they can return
	close(quit)
	// Release the lock so Collect can append to the slice again
	e.sgMutex.Unlock()
}

// topicGone reports whether err means the topic itself was deleted. sarama
// refreshes metadata before returning ErrUnknownTopicOrPartition and drops the
// topic from its cache only if the topic is gone; an unknown partition of a
// live topic is left as is.
func (e *Exporter) topicGone(topic string, err error) bool {
	if !errors.Is(err, sarama.ErrUnknownTopicOrPartition) {
		return false
	}
	topics, err := e.client.Topics()
	return err == nil && !slices.Contains(topics, topic)
}

func (e *Exporter) collect(ch chan<- prometheus.Metric) {
	wg := sync.WaitGroup{}
	ch <- prometheus.MustNewConstMetric(
		clusterBrokers, prometheus.GaugeValue, float64(len(e.client.Brokers())),
	)
	for _, b := range e.client.Brokers() {
		ch <- prometheus.MustNewConstMetric(
			clusterBrokerInfo, prometheus.GaugeValue, 1, strconv.Itoa(int(b.ID())), b.Addr(),
		)
	}

	offset := make(map[string]map[int32]int64)

	now := time.Now()

	if now.After(e.nextMetadataRefresh) {
		klog.V(DEBUG).Info("Refreshing client metadata")

		if err := e.client.RefreshMetadata(); err != nil {
			klog.Errorf("Cannot refresh topics, using cached data: %v", err)
		}

		klog.V(DEBUG).Infof("Took %v to refresh metadata", time.Since(now))
		e.nextMetadataRefresh = now.Add(e.metadataRefreshInterval)
	}

	now = time.Now()
	topics, err := e.client.Topics()
	if err != nil {
		klog.Errorf("Cannot get topics: %v", err)
		return
	}

	klog.V(DEBUG).Infof("Took %v to get topics", time.Since(now))
	klog.V(DEBUG).Infof("Found %v topics", len(topics))
	topicChannel := make(chan string)
	version := e.client.Config().Version
	newestOffsets := newOffsetBatch(version, sarama.OffsetNewest)
	oldestOffsets := newOffsetBatch(version, sarama.OffsetOldest)
	meta := newCollectMetadata(e.client)

	getTopicMetrics := func(topic string) {
		defer wg.Done()

		if !e.topicFilter.MatchString(topic) || e.topicExclude.MatchString(topic) {
			return
		}

		partitions, err := e.client.Partitions(topic)
		if err != nil {
			klog.Errorf("Cannot get partitions of topic %s: %v", topic, err)
			return
		}
		ch <- prometheus.MustNewConstMetric(
			topicPartitions, prometheus.GaugeValue, float64(len(partitions)), topic,
		)
		e.mu.Lock()
		offset[topic] = make(map[int32]int64, len(partitions))
		e.mu.Unlock()
		// A deleted topic costs metadata retries on every remaining partition and
		// stalls the collect.
		topicGone := func(err error) bool {
			if !e.topicGone(topic, err) {
				return false
			}
			klog.Warningf("Topic %s no longer exists, skipping its remaining partitions", topic)
			meta.markDeleted(topic)
			return true
		}
		for _, partition := range partitions {
			var broker *sarama.Broker
			var err error = sarama.ErrLeaderNotAvailable
			if meta.hasLeader(topic, partition) {
				broker, err = e.client.Leader(topic, partition)
			}
			if err != nil {
				klog.Errorf("Cannot get leader of topic %s partition %d: %v", topic, partition, err)
				if topicGone(err) {
					return
				}
			} else {
				ch <- prometheus.MustNewConstMetric(
					topicPartitionLeader, prometheus.GaugeValue, float64(broker.ID()), topic, strconv.FormatInt(int64(partition), 10),
				)
				newestOffsets.add(broker, topic, partition)
				oldestOffsets.add(broker, topic, partition)
			}

			replicas, err := e.client.Replicas(topic, partition)
			if err != nil {
				klog.Errorf("Cannot get replicas of topic %s partition %d: %v", topic, partition, err)
				if topicGone(err) {
					return
				}
			} else {
				ch <- prometheus.MustNewConstMetric(
					topicPartitionReplicas, prometheus.GaugeValue, float64(len(replicas)), topic, strconv.FormatInt(int64(partition), 10),
				)
			}

			inSyncReplicas, err := e.client.InSyncReplicas(topic, partition)
			if err != nil {
				klog.Errorf("Cannot get in-sync replicas of topic %s partition %d: %v", topic, partition, err)
				if topicGone(err) {
					return
				}
			} else {
				ch <- prometheus.MustNewConstMetric(
					topicPartitionInSyncReplicas, prometheus.GaugeValue, float64(len(inSyncReplicas)), topic, strconv.FormatInt(int64(partition), 10),
				)
			}

			if broker != nil && replicas != nil && len(replicas) > 0 && broker.ID() == replicas[0] {
				ch <- prometheus.MustNewConstMetric(
					topicPartitionUsesPreferredReplica, prometheus.GaugeValue, float64(1), topic, strconv.FormatInt(int64(partition), 10),
				)
			} else {
				ch <- prometheus.MustNewConstMetric(
					topicPartitionUsesPreferredReplica, prometheus.GaugeValue, float64(0), topic, strconv.FormatInt(int64(partition), 10),
				)
			}

			if replicas != nil && inSyncReplicas != nil && len(inSyncReplicas) < len(replicas) {
				ch <- prometheus.MustNewConstMetric(
					topicUnderReplicatedPartition, prometheus.GaugeValue, float64(1), topic, strconv.FormatInt(int64(partition), 10),
				)
			} else {
				ch <- prometheus.MustNewConstMetric(
					topicUnderReplicatedPartition, prometheus.GaugeValue, float64(0), topic, strconv.FormatInt(int64(partition), 10),
				)
			}
		}
	}

	loopTopics := func() {
		ok := true
		for ok {
			topic, open := <-topicChannel
			ok = open
			if open {
				getTopicMetrics(topic)
			}
		}
	}

	minx := func(x int, y int) int {
		if x < y {
			return x
		} else {
			return y
		}
	}

	N := len(topics)
	if N > 1 {
		N = minx(N/2, e.topicWorkers)
	}

	for w := 1; w <= N; w++ {
		go loopTopics()
	}

	for _, topic := range topics {
		if e.topicFilter.MatchString(topic) && !e.topicExclude.MatchString(topic) {
			wg.Add(1)
			topicChannel <- topic
		}
	}
	close(topicChannel)

	now = time.Now()
	wg.Wait()
	klog.V(DEBUG).Infof("Took %v to get topic metrics", time.Since(now))

	now = time.Now()
	results := e.fetchOffsets(meta, newestOffsets, oldestOffsets)
	newest, oldest := results[0], results[1]
	klog.V(DEBUG).Infof("Took %v to get topic offsets", time.Since(now))

	for topic, partitions := range newest.offsets {
		for partition, currentOffset := range partitions {
			offset[topic][partition] = currentOffset
			ch <- prometheus.MustNewConstMetric(
				topicCurrentOffset, prometheus.GaugeValue, float64(currentOffset), topic, strconv.FormatInt(int64(partition), 10),
			)
		}
	}
	for topic, partitions := range oldest.offsets {
		for partition, oldestOffset := range partitions {
			ch <- prometheus.MustNewConstMetric(
				topicOldestOffset, prometheus.GaugeValue, float64(oldestOffset), topic, strconv.FormatInt(int64(partition), 10),
			)
		}
	}

	if e.useZooKeeperLag {
		for topic, partitions := range newest.offsets {
			for partition, currentOffset := range partitions {
				ConsumerGroups, err := e.zookeeperClient.Consumergroups()
				if err != nil {
					klog.Errorf("Cannot get consumer group %v", err)
				}

				for _, group := range ConsumerGroups {
					offset, _ := group.FetchOffset(topic, partition)
					if offset > 0 {
						consumerGroupLag := currentOffset - offset
						ch <- prometheus.MustNewConstMetric(
							consumergroupLagZookeeper, prometheus.GaugeValue, float64(consumerGroupLag), group.Name, topic, strconv.FormatInt(int64(partition), 10),
						)
					}
				}
			}
		}
	}

	if len(e.topicConfigs) > 0 {
		now = time.Now()
		e.collectTopicConfigs(ch, topics)
		klog.V(DEBUG).Infof("Took %v to get topic configs", time.Since(now))
	}

	pool, err := ants.NewPool(e.groupWorkers)
	if err != nil {
		klog.Errorf("Cannot create pool: %v", err)
		return
	}
	// Defer pool release here in case function exits early due to error.
	// Even though we do another release below, this is fine (double release is a no-op).
	defer pool.Release()

	// Group tasks still running when ReleaseTimeout gives up must not send on ch
	// once collect has returned: the caller closes it.
	groupMetrics := &metricSink{ch: ch}
	defer groupMetrics.close()

	getConsumerGroupMetrics := func(broker *sarama.Broker) {
		defer wg.Done()

		// client.Brokers() also returns the brokers nothing has talked to yet, such as
		// one that leads no partition. Without a connection, ListGroups fails and the
		// groups that broker coordinates are missing from the scrape.
		if err := broker.Open(e.client.Config()); err != nil && err != sarama.ErrAlreadyConnected {
			klog.Errorf("Cannot connect to broker %d: %v", broker.ID(), err)
			return
		}

		version := e.client.Config().Version
		groups, err := broker.ListGroups(newListGroupsRequest(version))
		if isClosedConnection(err) {
			// sarama dropped the connection the server closed; reconnect once
			klog.V(DEBUG).Infof("Reconnecting to broker %d after: %v", broker.ID(), err)
			if err := broker.Open(e.client.Config()); err != nil && err != sarama.ErrAlreadyConnected {
				klog.Errorf("Cannot connect to broker %d: %v", broker.ID(), err)
				return
			}
			groups, err = broker.ListGroups(newListGroupsRequest(version))
		}
		if err != nil {
			klog.Errorf("Cannot get consumer group: %v", err)
			return
		}
		groupIds := make([]string, 0)
		for groupId := range groups.Groups {
			if e.groupFilter.MatchString(groupId) && !e.groupExclude.MatchString(groupId) {
				groupIds = append(groupIds, groupId)
			}
		}
		groupInfos, err := describeGroupsByType(broker, groupIds, groups.GroupsData, version, !e.offsetShowAll)
		if err != nil {
			klog.Errorf("Cannot describe all consumer groups on broker %s: %v", broker.Addr(), err)
		}

		for _, group := range groupInfos {
			if e.groupTaskWG != nil {
				e.groupTaskWG.Add(1)
			}
			err := pool.Submit(func() {
				if e.groupTaskWG != nil {
					defer e.groupTaskWG.Done()
				}
				e.emitGroupMetricsIn(meta, group, broker, offset, groupMetrics.send)
			})
			if err != nil {
				if e.groupTaskWG != nil {
					e.groupTaskWG.Done()
				}
				klog.Errorf("Cannot submit task to pool: %v", err)
				return
			}
		}
	}

	klog.V(DEBUG).Info("Fetching consumer group metrics")
	if len(e.client.Brokers()) > 0 {
		uniqueBrokerAddresses := make(map[string]bool)
		var servers []string
		for _, broker := range e.client.Brokers() {
			normalizedAddress := strings.ToLower(broker.Addr())
			if !uniqueBrokerAddresses[normalizedAddress] {
				uniqueBrokerAddresses[normalizedAddress] = true
				servers = append(servers, broker.Addr())
			}
		}
		klog.V(DEBUG).Infof("Fetching consumer group metrics from brokers %v", servers)
		for _, broker := range e.client.Brokers() {
			for _, server := range servers {
				if server == broker.Addr() {
					wg.Add(1)
					go getConsumerGroupMetrics(broker)
				}
			}
		}
		now = time.Now()
		wg.Wait()
		err = pool.ReleaseTimeout(e.groupMetricsTimeout)
		if err != nil {
			klog.Errorf("Failed to release pool: %v", err)
		}

		klog.V(DEBUG).Infof("Took %v to get consumer group metrics", time.Since(now))
	} else {
		klog.Errorln("No valid broker, cannot get consumer group metrics")
	}
}

// metricSink forwards metrics to a collect channel until it is closed, then
// drops them.
type metricSink struct {
	mu     sync.RWMutex
	ch     chan<- prometheus.Metric
	closed bool
}

func (s *metricSink) send(m prometheus.Metric) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.closed {
		s.ch <- m
	}
}

// close waits for sends in flight, which the collect channel's reader still
// drains, and drops every later one.
func (s *metricSink) close() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
}

func (e *Exporter) emitGroupMetrics(group consumerGroupInfo, broker *sarama.Broker, offsetMap map[string]map[int32]int64, send func(prometheus.Metric)) {
	e.emitGroupMetricsIn(newCollectMetadata(e.client), group, broker, offsetMap, send)
}

func (e *Exporter) emitGroupMetricsIn(meta *collectMetadata, group consumerGroupInfo, broker *sarama.Broker, offsetMap map[string]map[int32]int64, send func(prometheus.Metric)) {
	send(prometheus.MustNewConstMetric(
		consumergroupMembers, prometheus.GaugeValue, float64(group.memberCount), group.id,
	))

	partitions := groupOffsetPartitions(group, offsetMap, e.offsetShowAll)
	if !e.offsetShowAll && len(partitions) == 0 {
		return
	}

	offsetFetchRequest := sarama.OffsetFetchRequest{ConsumerGroup: group.id, Version: e.fetchOffsetVersion()}
	for topic, topicPartitions := range partitions {
		for _, partition := range topicPartitions {
			offsetFetchRequest.AddPartition(topic, partition)
		}
	}

	// make a copy of the broker since each broker object does not support concurrent requests
	brokerCopy := sarama.NewBroker(broker.Addr())
	if err := brokerCopy.Open(e.client.Config()); err != nil {
		klog.Errorf("Cannot connect to broker %s: %v", brokerCopy.Addr(), err)
		return
	}
	defer brokerCopy.Close()
	offsetFetchResponse, err := brokerCopy.FetchOffset(&offsetFetchRequest)
	if err != nil {
		klog.Errorf("Cannot get offset of group %s: %v", group.id, err)
		return
	}

	consumed := make(map[string]map[int32]*sarama.OffsetFetchResponseBlock)
	for topic, partitions := range offsetFetchResponse.Blocks {
		// If the topic is not consumed by that consumer group, skip it
		for _, offsetFetchResponseBlock := range partitions {
			// Kafka will return -1 if there is no offset associated with a topic-partition under that consumer group
			if offsetFetchResponseBlock.Offset != -1 {
				consumed[topic] = partitions
				break
			}
		}
	}

	// The newest offsets are read after the group's, so lag is not negative.
	newestOffsets := newOffsetBatch(e.client.Config().Version, sarama.OffsetNewest)
	deleted := make(map[string]bool)
	for topic, partitions := range consumed {
		if meta.isDeleted(topic) {
			deleted[topic] = true
			continue
		}
		for partition, offsetFetchResponseBlock := range partitions {
			if offsetFetchResponseBlock.Err != sarama.ErrNoError || !meta.hasLeader(topic, partition) {
				continue
			}
			leader, err := e.client.Leader(topic, partition)
			if err != nil {
				klog.Errorf("Cannot get leader of topic %s partition %d: %v", topic, partition, err)
				// A group's offsets for a deleted topic still reach this loop; without
				// this, every partition repeats the metadata retries.
				if e.topicGone(topic, err) {
					klog.Warningf("Topic %s no longer exists, skipping its remaining partitions for group %s", topic, group.id)
					meta.markDeleted(topic)
					deleted[topic] = true
					break
				}
				continue
			}
			newestOffsets.add(leader, topic, partition)
		}
	}
	newest := e.fetchOffsets(meta, newestOffsets)[0]
	for topic, err := range newest.errs {
		if !deleted[topic] && (meta.isDeleted(topic) || e.topicGone(topic, err)) {
			klog.Warningf("Topic %s no longer exists, skipping its lag for group %s", topic, group.id)
			meta.markDeleted(topic)
			deleted[topic] = true
		}
	}

	for topic, partitions := range consumed {
		var currentOffsetSum int64
		var lagSum int64
		// another group may have confirmed the deletion after this one's checks
		gone := deleted[topic] || meta.isDeleted(topic)
		for partition, offsetFetchResponseBlock := range partitions {
			err := offsetFetchResponseBlock.Err
			if err != sarama.ErrNoError {
				klog.Errorf("Error for  partition %d :%v", partition, err.Error())
				continue
			}
			currentOffset := offsetFetchResponseBlock.Offset
			if currentOffset != -1 {
				currentOffsetSum += currentOffset
			}
			send(prometheus.MustNewConstMetric(
				consumergroupCurrentOffset, prometheus.GaugeValue, float64(currentOffset), group.id, topic, strconv.FormatInt(int64(partition), 10),
			))
			if gone {
				continue
			}
			currentPartitionOffset, ok := newest.offsets[topic][partition]
			if !ok {
				continue
			}
			var lag int64
			if offsetFetchResponseBlock.Offset == -1 {
				lag = -1
			} else {
				// writes to the offset map are only performed in the topic phase of collect(), which is guaranteed to be done before this point
				// no mutex required for concurrent reads
				if offset, ok := offsetMap[topic][partition]; ok {
					if currentPartitionOffset == -1 {
						currentPartitionOffset = offset
					}
				}
				lag = currentPartitionOffset - offsetFetchResponseBlock.Offset
				// The newest offset is read before the group's committed offset. A consumer
				// that commits in between ends up ahead of the newest offset we hold: the
				// group has no lag, it must not be reported as a negative one.
				if lag < 0 {
					lag = 0
				}
				lagSum += lag
			}

			send(prometheus.MustNewConstMetric(
				consumergroupLag, prometheus.GaugeValue, float64(lag), group.id, topic, strconv.FormatInt(int64(partition), 10),
			))
		}
		if gone {
			continue
		}
		send(prometheus.MustNewConstMetric(
			consumergroupCurrentOffsetSum, prometheus.GaugeValue, float64(currentOffsetSum), group.id, topic,
		))
		send(prometheus.MustNewConstMetric(
			consumergroupLagSum, prometheus.GaugeValue, float64(lagSum), group.id, topic,
		))
	}
}

func init() {
	metrics.UseNilMetrics = true
	prometheus.MustRegister(versionCollector.NewCollector("kafka_exporter"))
}

//func toFlag(name string, help string) *kingpin.FlagClause {
//	flag.CommandLine.String(name, "", help) // hack around flag.Parse and klog.init flags
//	return kingpin.Flag(name, help)
//}

// hack around flag.Parse and klog.init flags
func toFlagString(name string, help string, value string) *string {
	flag.CommandLine.String(name, value, help) // hack around flag.Parse and klog.init flags
	return kingpin.Flag(name, help).Default(value).String()
}

func toFlagBool(name string, help string, value bool, valueString string) *bool {
	flag.CommandLine.Bool(name, value, help) // hack around flag.Parse and klog.init flags
	return kingpin.Flag(name, help).Default(valueString).Bool()
}

func toFlagStringsVar(name string, help string, value string, target *[]string) {
	flag.CommandLine.String(name, value, help) // hack around flag.Parse and klog.init flags
	kingpin.Flag(name, help).Default(value).StringsVar(target)
}

func toFlagStringVar(name string, help string, value string, target *string) {
	flag.CommandLine.String(name, value, help) // hack around flag.Parse and klog.init flags
	kingpin.Flag(name, help).Default(value).StringVar(target)
}

func toFlagBoolVar(name string, help string, value bool, valueString string, target *bool) {
	flag.CommandLine.Bool(name, value, help) // hack around flag.Parse and klog.init flags
	kingpin.Flag(name, help).Default(valueString).BoolVar(target)
}

func toFlagIntVar(name string, help string, value int, valueString string, target *int) {
	flag.CommandLine.Int(name, value, help) // hack around flag.Parse and klog.init flags
	kingpin.Flag(name, help).Default(valueString).IntVar(target)
}

func main() {
	var (
		listenAddress = toFlagString("web.listen-address", "Address to listen on for web interface and telemetry.", ":9308")
		metricsPath   = toFlagString("web.telemetry-path", "Path under which to expose metrics.", "/metrics")
		topicFilter   = toFlagString("topic.filter", "Regex that determines which topics to collect.", ".*")
		topicExclude  = toFlagString("topic.exclude", "Regex that determines which topics to exclude.", "^$")
		groupFilter   = toFlagString("group.filter", "Regex that determines which consumer groups to collect.", ".*")
		groupExclude  = toFlagString("group.exclude", "Regex that determines which consumer groups to exclude.", "^$")
		logSarama     = toFlagBool("log.enable-sarama", "Turn on Sarama logging, default is false.", false, "false")

		opts = kafkaOpts{}
	)

	toFlagStringsVar("kafka.server", "Address (host:port) of Kafka server.", "kafka:9092", &opts.uri)
	toFlagBoolVar("sasl.enabled", "Connect using SASL/PLAIN, default is false.", false, "false", &opts.useSASL)
	toFlagBoolVar("sasl.handshake", "Only set this to false if using a non-Kafka SASL proxy, default is true.", true, "true", &opts.useSASLHandshake)
	toFlagStringVar("sasl.username", "SASL user name.", "", &opts.saslUsername)
	toFlagStringVar("sasl.password", "SASL user password.", "", &opts.saslPassword)
	toFlagStringVar("sasl.aws-region", "The AWS region for IAM SASL authentication", os.Getenv("AWS_REGION"), &opts.saslAwsRegion)
	toFlagStringVar("sasl.oauthbearer-token-url", "The url to retrieve OAuthBearer tokens from, for OAuthBearer SASL authentication", "", &opts.saslOAuthBearerTokenUrl)
	toFlagStringVar("sasl.oauthbearer-token-file", "Path to a file containing an OAuthBearer token (e.g. a Kubernetes projected service account token). The file is re-read on each SASL handshake. Takes precedence over sasl.oauthbearer-token-url.", "", &opts.saslOAuthBearerTokenFile)
	toFlagStringVar("sasl.oauthbearer-scopes", "The comma-separated scopes to use for OAuthBearer SASL authentication", "", &opts.saslOAuthBearerScopes)
	toFlagStringVar("sasl.mechanism", "SASL SCRAM SHA algorithm: sha256 or sha512 or SASL mechanism: gssapi, awsiam or oauthbearer", "", &opts.saslMechanism)
	toFlagStringVar("sasl.service-name", "Service name when using kerberos Auth", "", &opts.serviceName)
	toFlagStringVar("sasl.kerberos-config-path", "Kerberos config path", "", &opts.kerberosConfigPath)
	toFlagStringVar("sasl.realm", "Kerberos realm", "", &opts.realm)
	toFlagStringVar("sasl.kerberos-auth-type", "Kerberos auth type. Either 'keytabAuth' or 'userAuth'", "", &opts.kerberosAuthType)
	toFlagStringVar("sasl.keytab-path", "Kerberos keytab file path", "", &opts.keyTabPath)
	toFlagBoolVar("sasl.disable-PA-FX-FAST", "Configure the Kerberos client to not use PA_FX_FAST, default is false.", false, "false", &opts.saslDisablePAFXFast)
	toFlagBoolVar("tls.enabled", "Connect to Kafka using TLS, default is false.", false, "false", &opts.useTLS)
	toFlagStringVar("tls.server-name", "Used to verify the hostname on the returned certificates unless tls.insecure-skip-tls-verify is given. The kafka server's name should be given.", "", &opts.tlsServerName)
	toFlagStringVar("tls.ca-file", "The optional certificate authority file for Kafka TLS client authentication.", "", &opts.tlsCAFile)
	toFlagStringVar("tls.cert-file", "The optional certificate file for Kafka client authentication.", "", &opts.tlsCertFile)
	toFlagStringVar("tls.key-file", "The optional key file for Kafka client authentication.", "", &opts.tlsKeyFile)
	toFlagBoolVar("server.tls.enabled", "Enable TLS for web server, default is false.", false, "false", &opts.serverUseTLS)
	toFlagBoolVar("server.tls.mutual-auth-enabled", "Enable TLS client mutual authentication, default is false.", false, "false", &opts.serverMutualAuthEnabled)
	toFlagStringVar("server.tls.ca-file", "The certificate authority file for the web server.", "", &opts.serverTlsCAFile)
	toFlagStringVar("server.tls.cert-file", "The certificate file for the web server.", "", &opts.serverTlsCertFile)
	toFlagStringVar("server.tls.key-file", "The key file for the web server.", "", &opts.serverTlsKeyFile)
	toFlagBoolVar("tls.insecure-skip-tls-verify", "If true, the server's certificate will not be checked for validity. This will make your HTTPS connections insecure. Default is false", false, "false", &opts.tlsInsecureSkipTLSVerify)
	toFlagStringVar("kafka.version", "Kafka broker version", sarama.V2_0_0_0.String(), &opts.kafkaVersion)
	toFlagBoolVar("use.consumelag.zookeeper", "if you need to use a group from zookeeper, default is false", false, "false", &opts.useZooKeeperLag)
	toFlagStringsVar("zookeeper.server", "Address (hosts) of zookeeper server.", "localhost:2181", &opts.uriZookeeper)
	toFlagStringVar("kafka.labels", "Kafka cluster name", "", &opts.labels)
	toFlagStringVar("refresh.metadata", "Metadata refresh interval", "30s", &opts.metadataRefreshInterval)
	toFlagBoolVar("offset.show-all", "Whether show the offset/lag for all consumer group, otherwise, only show connected consumer groups, default is true", true, "true", &opts.offsetShowAll)
	toFlagBoolVar("concurrent.enable", "If true, all scrapes will trigger kafka operations otherwise, they will share results. WARN: This should be disabled on large clusters. Default is false", false, "false", &opts.allowConcurrent)
	toFlagIntVar("topic.workers", "Number of topic workers", 100, "100", &opts.topicWorkers)
	toFlagIntVar("group.workers", "Number of consumer group workers", 100, "100", &opts.groupWorkers)
	toFlagBoolVar("kafka.allow-auto-topic-creation", "If true, the broker may auto-create topics that we requested which do not already exist, default is false.", false, "false", &opts.allowAutoTopicCreation)
	toFlagIntVar("verbosity", "Verbosity log level", 0, "0", &opts.verbosityLogLevel)
	toFlagStringsVar("topic.config", "Topic configuration to export as kafka_topic_config, e.g. retention.ms. Can be repeated. Nothing is exported when not set.", "", &opts.topicConfigs)
	toFlagStringVar("group.metrics.timeout", "Timeout for emitting consumer group metrics", "5m", &opts.groupMetricsTimeout)

	plConfig := plog.Config{}
	plogflag.AddFlags(kingpin.CommandLine, &plConfig)
	kingpin.Version(version.Print("kafka_exporter"))
	kingpin.HelpFlag.Short('h')
	kingpin.Parse()

	labels := parseLabels(opts.labels)

	setup(*listenAddress, *metricsPath, *topicFilter, *topicExclude, *groupFilter, *groupExclude, *logSarama, opts, labels)
}

// parseLabels parses the --kafka.labels value, a comma separated list of
// name=value pairs. Only the first "=" separates the name from the value, so
// values may contain "=". Entries without "=" are ignored.
func parseLabels(s string) map[string]string {
	labels := make(map[string]string)
	if s == "" {
		return labels
	}
	for _, label := range strings.Split(s, ",") {
		name, value, ok := strings.Cut(label, "=")
		if ok {
			labels[name] = value
		}
	}
	return labels
}

func newHTTPHandler(metricsPath string, metricsHandler http.Handler) http.Handler {
	mux := http.NewServeMux()

	mux.Handle(metricsPath, metricsHandler)
	if metricsPath != "/" {
		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			_, err := w.Write([]byte(`<html>
	        <head><title>Kafka Exporter</title></head>
	        <body>
	        <h1>Kafka Exporter</h1>
	        <p><a href='` + metricsPath + `'>Metrics</a></p>
	        </body>
	        </html>`))
			if err != nil {
				klog.Error("Error handle / request", err)
			}
		})
	}
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		// need more specific sarama check
		_, err := w.Write([]byte("ok"))
		if err != nil {
			klog.Error("Error handle /healthz request", err)
		}
	})

	return mux
}

func setup(
	listenAddress string,
	metricsPath string,
	topicFilter string,
	topicExclude string,
	groupFilter string,
	groupExclude string,
	logSarama bool,
	opts kafkaOpts,
	labels map[string]string,
) {
	klog.InitFlags(flag.CommandLine)
	if err := flag.Set("logtostderr", "true"); err != nil {
		klog.Errorf("Error on setting logtostderr to true: %v", err)
	}
	err := flag.Set("v", strconv.Itoa(opts.verbosityLogLevel))
	if err != nil {
		klog.Errorf("Error on setting v to %v: %v", strconv.Itoa(opts.verbosityLogLevel), err)
	}
	defer klog.Flush()

	klog.V(INFO).Infoln("Starting kafka_exporter", version.Info())
	klog.V(DEBUG).Infoln("Build context", version.BuildContext())

	clusterBrokers = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "", "brokers"),
		"Number of Brokers in the Kafka Cluster.",
		nil, labels,
	)
	clusterBrokerInfo = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "", "broker_info"),
		"Information about the Kafka Broker.",
		[]string{"id", "address"}, labels,
	)
	topicPartitions = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "topic", "partitions"),
		"Number of partitions for this Topic",
		[]string{"topic"}, labels,
	)
	topicCurrentOffset = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "topic", "partition_current_offset"),
		"Current Offset of a Broker at Topic/Partition",
		[]string{"topic", "partition"}, labels,
	)
	topicOldestOffset = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "topic", "partition_oldest_offset"),
		"Oldest Offset of a Broker at Topic/Partition",
		[]string{"topic", "partition"}, labels,
	)

	topicPartitionLeader = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "topic", "partition_leader"),
		"Leader Broker ID of this Topic/Partition",
		[]string{"topic", "partition"}, labels,
	)

	topicPartitionReplicas = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "topic", "partition_replicas"),
		"Number of Replicas for this Topic/Partition",
		[]string{"topic", "partition"}, labels,
	)

	topicPartitionInSyncReplicas = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "topic", "partition_in_sync_replica"),
		"Number of In-Sync Replicas for this Topic/Partition",
		[]string{"topic", "partition"}, labels,
	)

	topicPartitionUsesPreferredReplica = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "topic", "partition_leader_is_preferred"),
		"1 if Topic/Partition is using the Preferred Broker",
		[]string{"topic", "partition"}, labels,
	)

	topicUnderReplicatedPartition = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "topic", "partition_under_replicated_partition"),
		"1 if Topic/Partition is under Replicated",
		[]string{"topic", "partition"}, labels,
	)

	topicConfig = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "topic", "config"),
		"Value of a numeric Topic configuration, e.g. retention.ms",
		[]string{"topic", "config"}, labels,
	)

	topicConfigInfo = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "topic", "config_info"),
		"Value of a non-numeric Topic configuration, e.g. cleanup.policy",
		[]string{"topic", "config", "value"}, labels,
	)

	consumergroupCurrentOffset = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "consumergroup", "current_offset"),
		"Current Offset of a ConsumerGroup at Topic/Partition",
		[]string{"consumergroup", "topic", "partition"}, labels,
	)

	consumergroupCurrentOffsetSum = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "consumergroup", "current_offset_sum"),
		"Current Offset of a ConsumerGroup at Topic for all partitions",
		[]string{"consumergroup", "topic"}, labels,
	)

	consumergroupLag = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "consumergroup", "lag"),
		"Current Approximate Lag of a ConsumerGroup at Topic/Partition",
		[]string{"consumergroup", "topic", "partition"}, labels,
	)

	consumergroupLagZookeeper = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "consumergroupzookeeper", "lag_zookeeper"),
		"Current Approximate Lag(zookeeper) of a ConsumerGroup at Topic/Partition",
		[]string{"consumergroup", "topic", "partition"}, nil,
	)

	consumergroupLagSum = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "consumergroup", "lag_sum"),
		"Current Approximate Lag of a ConsumerGroup at Topic for all partitions",
		[]string{"consumergroup", "topic"}, labels,
	)

	consumergroupMembers = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, "consumergroup", "members"),
		"Amount of members in a consumer group",
		[]string{"consumergroup"}, labels,
	)

	if logSarama {
		sarama.Logger = log.New(os.Stdout, "[sarama] ", log.LstdFlags)
	}

	if len(normalizeTopicConfigs(opts.topicConfigs)) > 0 {
		if err := validateTopicConfigLabels(labels); err != nil {
			klog.Fatalln(err)
		}
	}

	exporter, err := NewExporter(opts, topicFilter, topicExclude, groupFilter, groupExclude)
	if err != nil {
		klog.Fatalln(err)
	}
	defer exporter.client.Close()
	prometheus.MustRegister(exporter)

	mux := newHTTPHandler(metricsPath, promhttp.Handler())

	if opts.serverUseTLS {
		klog.V(INFO).Infoln("Listening on HTTPS", listenAddress)

		_, err := CanReadCertAndKey(opts.serverTlsCertFile, opts.serverTlsKeyFile)
		if err != nil {
			klog.Error("error reading server cert and key")
		}

		clientAuthType := tls.NoClientCert
		if opts.serverMutualAuthEnabled {
			clientAuthType = tls.RequireAndVerifyClientCert
		}

		certPool := x509.NewCertPool()
		if opts.serverTlsCAFile != "" {
			if caCert, err := os.ReadFile(opts.serverTlsCAFile); err == nil {
				if !certPool.AppendCertsFromPEM(caCert) {
					klog.Errorf("no PEM certificates found in server.tls.ca-file %q", opts.serverTlsCAFile)
				}
			} else {
				klog.Error("error reading server ca")
			}
		}

		tlsConfig := &tls.Config{
			ClientCAs:        certPool,
			ClientAuth:       clientAuthType,
			MinVersion:       tls.VersionTLS12,
			CurvePreferences: []tls.CurveID{tls.CurveP521, tls.CurveP384, tls.CurveP256},
			CipherSuites: []uint16{
				tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
				tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
				tls.TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA,
				tls.TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256,
				tls.TLS_RSA_WITH_AES_256_GCM_SHA384,
				tls.TLS_RSA_WITH_AES_256_CBC_SHA,
				tls.TLS_RSA_WITH_AES_128_CBC_SHA256,
			},
		}
		server := &http.Server{
			Addr:      listenAddress,
			Handler:   mux,
			TLSConfig: tlsConfig,
		}
		klog.Fatal(server.ListenAndServeTLS(opts.serverTlsCertFile, opts.serverTlsKeyFile))
	}

	server := &http.Server{
		Addr:    listenAddress,
		Handler: mux,
	}

	klog.V(INFO).Infoln("Listening on HTTP", listenAddress)
	klog.Fatal(server.ListenAndServe())
}
