package main

import (
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

var bootstrap_servers = []string{"localhost:9092"}

func TestSmoke(t *testing.T) {
	log.Print("testing " + t.Name())

	if !assumeKafka() {
		t.Skip("Kafka is not running ... skipping the test")
		return
	}

	go runServer()

	execute(func(resp *http.Response) {
		log.Println(resp.Status)

		defer resp.Body.Close()
		bytes, err := io.ReadAll(resp.Body)
		if err != nil {
			log.Fatalln(err)
		} else {
			log.Println(string(bytes))
		}
	})
}

func TestBoundedWorkerCount(t *testing.T) {
	tests := []struct {
		name  string
		total int
		limit int
		want  int
	}{
		{name: "no work", total: 0, limit: 100, want: 0},
		{name: "zero limit uses all work", total: 3, limit: 0, want: 3},
		{name: "negative limit uses all work", total: 3, limit: -1, want: 3},
		{name: "limit above work caps at work", total: 3, limit: 100, want: 3},
		{name: "limit below work is used", total: 10, limit: 4, want: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := boundedWorkerCount(tt.total, tt.limit); got != tt.want {
				t.Fatalf("boundedWorkerCount(%d, %d) = %d, want %d", tt.total, tt.limit, got, tt.want)
			}
		})
	}
}

func assumeKafka() bool {
	client, err := sarama.NewClient(bootstrap_servers, nil)
	if err != nil {
		return false
	}
	defer client.Close()
	_, err = client.Topics()
	return err == nil
}

func execute(handler func(response *http.Response)) {
	e := errors.New("dummy")
	for e != nil {
		resp, err := http.Get("http://localhost:9304/metrics")
		if err != nil {
			time.Sleep(time.Millisecond * 100)
		}
		e = err
		if resp != nil {
			handler(resp)
		}
	}
}

func runServer() {
	opts := kafkaOpts{}
	opts.uri = bootstrap_servers
	opts.uriZookeeper = []string{"localhost:2181"}
	opts.kafkaVersion = sarama.V1_0_0_0.String()
	opts.metadataRefreshInterval = "30s"
	setup("localhost:9304", "/metrics", ".*", "^$", ".*", "^$", false, opts, nil)
}

func TestFileTokenProvider_ReadsToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("eyJhbGciOiJSUzI1NiJ9.payload.sig"), 0600); err != nil {
		t.Fatalf("write token: %v", err)
	}

	p := &fileTokenProvider{path: path}
	tok, err := p.Token()
	if err != nil {
		t.Fatalf("Token() returned error: %v", err)
	}
	if tok.Token != "eyJhbGciOiJSUzI1NiJ9.payload.sig" {
		t.Errorf("unexpected token: %q", tok.Token)
	}
}

func TestFileTokenProvider_TrimsWhitespace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte("  the-token\n"), 0600); err != nil {
		t.Fatalf("write token: %v", err)
	}

	p := &fileTokenProvider{path: path}
	tok, err := p.Token()
	if err != nil {
		t.Fatalf("Token() returned error: %v", err)
	}
	if tok.Token != "the-token" {
		t.Errorf("expected trimmed token, got %q", tok.Token)
	}
}

func TestFileTokenProvider_MissingFile(t *testing.T) {
	p := &fileTokenProvider{path: filepath.Join(t.TempDir(), "does-not-exist")}
	_, err := p.Token()
	if err == nil {
		t.Fatal("expected error for missing token file, got nil")
	}
	if !strings.Contains(err.Error(), "oauthbearer token file") {
		t.Errorf("error %q does not mention the token file context", err)
	}
}

// SASL enabled without --sasl.mechanism must connect with PLAIN, as the
// README documents, instead of rejecting the empty mechanism.
func TestNewExporter_SASLDefaultMechanism(t *testing.T) {
	for _, mechanism := range []string{"", "plain"} {
		t.Run("mechanism="+mechanism, func(t *testing.T) {
			mock := sarama.NewMockBroker(t, 0)
			t.Cleanup(mock.Close)
			mock.SetHandlerByMap(map[string]sarama.MockResponse{
				"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t).SetApiKeys([]sarama.ApiVersionsResponseKey{
					{ApiKey: 3, MaxVersion: 5},  // Metadata
					{ApiKey: 17, MaxVersion: 1}, // SaslHandshake
					{ApiKey: 36, MaxVersion: 0}, // SaslAuthenticate
				}),
				"SaslHandshakeRequest":    sarama.NewMockSaslHandshakeResponse(t).SetEnabledMechanisms([]string{sarama.SASLTypePlaintext}),
				"SaslAuthenticateRequest": sarama.NewMockSaslAuthenticateResponse(t),
				"MetadataRequest":         sarama.NewMockMetadataResponse(t).SetBroker(mock.Addr(), mock.BrokerID()),
			})

			opts := kafkaOpts{
				uri:                     []string{mock.Addr()},
				useSASL:                 true,
				useSASLHandshake:        true,
				saslUsername:            "user",
				saslPassword:            "pass",
				saslMechanism:           mechanism,
				kafkaVersion:            "2.0.0",
				metadataRefreshInterval: "30s",
				groupMetricsTimeout:     "5m",
			}
			e, err := NewExporter(opts, ".*", "^$", ".*", "^$")
			if err != nil {
				t.Fatalf("NewExporter returned error: %v", err)
			}
			t.Cleanup(func() { _ = e.client.Close() })
		})
	}
}

// A tls.ca-file without any PEM certificate must be rejected at startup
// instead of leaving an empty root pool that fails every handshake with
// "certificate signed by unknown authority".
func TestNewExporter_TLSCAFileWithoutCertificates(t *testing.T) {
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, []byte("not a certificate\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	opts := kafkaOpts{
		uri:                     []string{"localhost:0"},
		useTLS:                  true,
		tlsCAFile:               caFile,
		kafkaVersion:            "2.0.0",
		metadataRefreshInterval: "30s",
		groupMetricsTimeout:     "5m",
	}
	_, err := NewExporter(opts, ".*", "^$", ".*", "^$")
	if err == nil || !strings.Contains(err.Error(), "no PEM certificates found") {
		t.Fatalf("NewExporter error = %v, want a no PEM certificates error", err)
	}
}
