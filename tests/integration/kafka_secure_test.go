//go:build integration

// Integration tests of the consumer against a Kafka that allows only SASL/SCRAM over TLS and enforces ACLs, set up like
// the cluster's: the topic orders.placed is declared, the user order-service may only read and describe it and read the
// group order-service, the user checkout-service may write it (platform-demo local/compose.secure.yaml does this).
// The service itself must not be running against that broker (the tests use its consumer group). Run with:
//
//	TEST_DATABASE_URL=postgres://...                    a Postgres, as for the other tests
//	TEST_KAFKA_SECURE_BROKERS=kafka:9092
//	TEST_KAFKA_SECURE_CA_FILE=/path/ca.crt
//	TEST_KAFKA_SECURE_PASSWORD=...                      of the user order-service
//	TEST_KAFKA_SECURE_PRODUCER_PASSWORD=...             of the user checkout-service
//	  go test -count=1 -tags integration -run SecureKafka ./tests/integration/
package integration

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"order-service/internal/events"
	pb "order-service/proto"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

type secureKafka struct{ brokers, caFile, password, producerPassword string }

func secureBroker(t *testing.T) secureKafka {
	t.Helper()
	k := secureKafka{
		brokers: os.Getenv("TEST_KAFKA_SECURE_BROKERS"), caFile: os.Getenv("TEST_KAFKA_SECURE_CA_FILE"),
		password: os.Getenv("TEST_KAFKA_SECURE_PASSWORD"), producerPassword: os.Getenv("TEST_KAFKA_SECURE_PRODUCER_PASSWORD"),
	}
	if k.brokers == "" {
		t.Skip("TEST_KAFKA_SECURE_BROKERS not set")
	}
	return k
}

// config is the service's own configuration, built from its variables.
func (k secureKafka) config(overrides map[string]string) events.Config {
	env := map[string]string{
		"KAFKA_BROKERS": k.brokers, "KAFKA_SECURITY_PROTOCOL": "SASL_SSL", "KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
		"KAFKA_SASL_USERNAME": "order-service", "KAFKA_SASL_PASSWORD": k.password, "KAFKA_SSL_CA_FILE": k.caFile,
	}
	for name, v := range overrides {
		env[name] = v
	}
	return events.ConfigFromEnv(func(n string) string { return env[n] })
}

// client is a bare client of one user, for what the service itself does not do.
func (k secureKafka) client(t *testing.T, user, password string) *kgo.Client {
	t.Helper()
	ca, err := os.ReadFile(k.caFile)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(ca)
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(k.brokers, ",")...),
		kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pool}),
		kgo.SASL(scram.Auth{User: user, Pass: password}.AsSha512Mechanism()),
		kgo.RecordDeliveryTimeout(kafkaWait),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

func TestSecureKafkaConsumesAsTheServiceUser(t *testing.T) {
	k := secureBroker(t)
	svc, _, _ := setup(t)
	id := uniq("ord")
	createPending(t, svc, id)
	cfg := k.config(nil)
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	var logs syncBuffer
	l := logrus.New()
	l.SetOutput(&logs)
	l.SetLevel(logrus.DebugLevel) // even at debug no log line may hold the password
	src, err := events.NewKafkaSource(cfg, l)
	if err != nil {
		t.Fatal(err)
	}
	c := &events.Consumer{Source: src, Handler: &events.ConfirmHandler{Orders: svc, Log: l}, Log: l, Metrics: events.NewMetrics(prometheus.NewRegistry()), Group: cfg.Group}
	g := events.Start(context.Background(), c)
	t.Cleanup(func() { g.Stop(15 * time.Second) })

	ctx, cancel := context.WithTimeout(context.Background(), kafkaWait)
	defer cancel()
	rec := &kgo.Record{Topic: events.Topic, Key: []byte(id), Value: eventValue(id, "TRK-S", "TXN-S")}
	if err := k.client(t, "checkout-service", k.producerPassword).ProduceSync(ctx, rec).FirstErr(); err != nil {
		t.Fatalf("produce as checkout-service: %v", err)
	}
	until(t, "order PLACED over SASL_SSL", isPlaced(t, svc, id))
	if o := getOrder(t, svc, id); o.Status == pb.OrderStatus_ORDER_STATUS_PENDING || o.ShippingTrackingId != "TRK-S" {
		t.Errorf("order: %v", o)
	}
	if !g.Stop(15 * time.Second) {
		t.Error("consumer did not stop")
	}
	if strings.Contains(logs.String(), k.password) {
		t.Error("the password is in the log")
	}
}

// KF-8: the service's user cannot create topics at all (the service does not try; this is the broker's side).
func TestSecureKafkaServiceUserCannotCreateTopics(t *testing.T) {
	k := secureBroker(t)
	cl := k.client(t, "order-service", k.password)
	ctx, cancel := context.WithTimeout(context.Background(), kafkaWait)
	defer cancel()
	topic := uniq("must.not.exist")
	req := kmsg.NewPtrCreateTopicsRequest()
	rt := kmsg.NewCreateTopicsRequestTopic()
	rt.Topic, rt.NumPartitions, rt.ReplicationFactor = topic, 1, 1
	req.Topics = append(req.Topics, rt)
	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		t.Fatal(err)
	}
	if got := kerr.ErrorForCode(resp.Topics[0].ErrorCode); !errors.Is(got, kerr.TopicAuthorizationFailed) {
		t.Errorf("create as order-service: %v, want TOPIC_AUTHORIZATION_FAILED", got)
	}
}

// A topic or group the user has no rights on (wrong KAFKA_TOPIC_PREFIX or KAFKA_CONSUMER_GROUP) is named as such.
func TestSecureKafkaMissingRightsAreAClearError(t *testing.T) {
	k := secureBroker(t)
	err, _ := pollError(t, k.config(map[string]string{"KAFKA_TOPIC_PREFIX": "nope."}))
	if err == nil || !strings.Contains(err.Error(), "Read and Describe on the topic") {
		t.Errorf("foreign topic: %v", err)
	}
	err, _ = pollError(t, k.config(map[string]string{"KAFKA_CONSUMER_GROUP": uniq("not-my-group")}))
	if err == nil || !strings.Contains(err.Error(), "Read on the consumer group") {
		t.Errorf("foreign group: %v", err)
	}
}

// pollError starts a source with cfg and returns the first error Poll reports, plus everything that was logged.
func pollError(t *testing.T, cfg events.Config) (error, string) {
	t.Helper()
	var logs syncBuffer
	l := logrus.New()
	l.SetOutput(&logs)
	l.SetLevel(logrus.DebugLevel)
	src, err := events.NewKafkaSource(cfg, l)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*kafkaWait)
	defer cancel()
	start := time.Now()
	recs, err := src.Poll(ctx)
	if len(recs) != 0 || ctx.Err() != nil {
		t.Fatalf("want an error from Poll, got %d records, ctx %v", len(recs), ctx.Err())
	}
	t.Logf("Poll after %s: %v", time.Since(start).Round(time.Millisecond), err)
	_ = src.Finish(ctx, nil)
	return err, logs.String()
}

func TestSecureKafkaWrongPasswordIsAClearError(t *testing.T) {
	k := secureBroker(t)
	const wrong = "wrong-password-3f9a1c"
	err, logs := pollError(t, k.config(map[string]string{"KAFKA_SASL_PASSWORD": wrong}))
	if err == nil || !strings.Contains(err.Error(), "check KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD") {
		t.Errorf("error without the hint: %v", err)
	}
	if strings.Contains(logs, wrong) || (err != nil && strings.Contains(err.Error(), wrong)) {
		t.Error("the password is in the error or the log")
	}
}

func TestSecureKafkaWrongCAIsAClearError(t *testing.T) {
	k := secureBroker(t)
	err, logs := pollError(t, k.config(map[string]string{"KAFKA_SSL_CA_FILE": otherCA(t)}))
	if err == nil || !strings.Contains(err.Error(), "check KAFKA_SSL_CA_FILE") {
		t.Errorf("error without the hint: %v", err)
	}
	if strings.Contains(logs, k.password) {
		t.Error("the password is in the log")
	}
}

// otherCA writes a CA certificate that did not sign anything.
func otherCA(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "some other CA"},
		NotBefore: time.Now().Add(-24 * time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "other-ca.crt")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// syncBuffer is a log sink the consumer goroutine and the test may use at once.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
