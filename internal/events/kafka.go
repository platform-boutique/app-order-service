package events

import (
	"context"
	"errors"
	"fmt"
	"time"

	"order-service/internal/obs"

	"github.com/sirupsen/logrus"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// kgoSource is the franz-go implementation of Source: one group member, offsets committed by hand.
type kgoSource struct {
	cl    *kgo.Client
	meta  requester // cl; tests inject a fake
	log   *logrus.Logger
	topic string
	// topicSeen is true once the broker has described the topic; until then every Poll asks first. missing says that it
	// was not there at least once. Poll is called by one goroutine, so no lock.
	topicSeen, missing bool
}

// describeTopicTimeout bounds one question about the topic.
const describeTopicTimeout = 10 * time.Second

// NewKafkaSource connects (lazily: an unreachable broker is not an error here, Poll reports it and the consumer backs
// off) as a member of cfg.Group on Topic. A new group starts at the earliest offset. Auto commit is off and
// rebalances are blocked while a polled batch is being handled, so a partition is never taken away mid-batch.
func NewKafkaSource(cfg Config, log *logrus.Logger) (Source, error) {
	if cfg.Topic == "" {
		cfg.Topic = cfg.TopicPrefix + Topic
	}
	secure, err := cfg.Security.options()
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	cl, err := kgo.NewClient(append(secure,
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		// a topic that does not exist yet (nobody has published) is picked up within this time once it appears
		kgo.MetadataMaxAge(15*time.Second),
		kgo.WithLogger(kgoLogger{l: log, limit: obs.NewRepeatLimiter(kafkaRepeatWindow)}),
	)...)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}
	return &kgoSource{cl: cl, meta: cl, log: log, topic: cfg.Topic}, nil
}

// requester is what describeTopic needs from the client (*kgo.Client); tests inject a fake.
type requester interface {
	Request(ctx context.Context, req kmsg.Request) (kmsg.Response, error)
}

// describeTopic asks the broker about the topic, which needs only the right to describe it. The topic is declared
// outside the services (KF-8): nothing here creates it, and the request forbids the broker's automatic creation.
// The question is asked because a fetch of a topic that is not there, or from a broker that refuses the client, just
// stays silent.
func describeTopic(ctx context.Context, cl requester, topic string) error {
	req := kmsg.NewPtrMetadataRequest()
	req.AllowAutoTopicCreation = false
	rt := kmsg.NewMetadataRequestTopic()
	rt.Topic = kmsg.StringPtr(topic)
	req.Topics = append(req.Topics, rt)
	resp, err := cl.Request(ctx, req)
	if err != nil {
		return fmt.Errorf("describe topic %s: %w", topic, err)
	}
	r, ok := resp.(*kmsg.MetadataResponse)
	if !ok {
		return fmt.Errorf("describe topic %s: unexpected response %T", topic, resp)
	}
	for _, t := range r.Topics {
		switch ke := kerr.ErrorForCode(t.ErrorCode); {
		case ke == nil:
			if len(t.Partitions) > 0 {
				return nil
			}
		case errors.Is(ke, kerr.UnknownTopicOrPartition), errors.Is(ke, kerr.LeaderNotAvailable):
			return fmt.Errorf("%w: %s (%s)", ErrTopicNotAvailable, topic, kerrName(ke))
		default:
			return fmt.Errorf("describe topic %s: %w", topic, ke)
		}
	}
	return fmt.Errorf("%w: %s", ErrTopicNotAvailable, topic)
}

// kerrName is the protocol name of a broker error ("UNKNOWN_TOPIC_OR_PARTITION") without its long description.
func kerrName(err error) string {
	var ke *kerr.Error
	if errors.As(err, &ke) {
		return ke.Message
	}
	return err.Error()
}

// await returns nil once the broker has described the topic.
func (s *kgoSource) await(ctx context.Context) error {
	if s.topicSeen {
		return nil
	}
	cctx, cancel := context.WithTimeout(ctx, describeTopicTimeout)
	defer cancel()
	if err := describeTopic(cctx, s.meta, s.topic); err != nil {
		if errors.Is(err, ErrTopicNotAvailable) {
			s.missing = true
		}
		return err
	}
	s.topicSeen = true
	if s.missing {
		s.missing = false
		s.log.Infof("kafka topic %s is there now", s.topic)
		if s.cl != nil {
			s.cl.ForceMetadataRefresh() // do not wait for the client's next refresh
		}
	}
	return nil
}

func (s *kgoSource) Poll(ctx context.Context) ([]Record, error) {
	if err := s.await(ctx); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, withHint(err)
	}
	fetches := s.cl.PollFetches(ctx)
	if fetches.IsClientClosed() {
		return nil, ErrSourceClosed
	}
	if ctx.Err() != nil {
		s.cl.AllowRebalance()
		return nil, ctx.Err()
	}
	var errs []error
	topicMissing := false
	seen := map[string]bool{}
	fetches.EachError(func(topic string, partition int32, err error) {
		if errors.Is(err, kerr.UnknownTopicOrPartition) || errors.Is(err, kerr.UnknownTopicID) {
			topicMissing = true
			return
		}
		var group *kgo.ErrGroupSession
		if !errors.As(err, &group) { // a group error belongs to no partition
			err = fmt.Errorf("%s/%d: %w", topic, partition, err)
		}
		if !seen[err.Error()] { // the client queues the same group error once per attempt made since the last poll
			seen[err.Error()] = true
			errs = append(errs, withHint(err))
		}
	})
	var out []Record
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		for _, r := range p.Records {
			hs := make([]obs.KafkaHeader, len(r.Headers))
			for i, h := range r.Headers {
				hs[i] = obs.KafkaHeader{Key: h.Key, Value: h.Value}
			}
			out = append(out, Record{Topic: r.Topic, Partition: r.Partition, Offset: r.Offset, Key: r.Key, Value: r.Value,
				HighWatermark: p.HighWatermark, Headers: hs, raw: r})
		}
	})
	if len(out) == 0 {
		s.cl.AllowRebalance()
		if len(errs) == 0 && topicMissing {
			s.topicSeen, s.missing = false, true
			return nil, fmt.Errorf("%w: %s", ErrTopicNotAvailable, s.topic)
		}
		return nil, errors.Join(errs...)
	}
	if len(errs) > 0 {
		s.log.Warnf("kafka fetch errors alongside records: %v", errors.Join(errs...))
	}
	return out, nil
}

func (s *kgoSource) Finish(ctx context.Context, handled []Record) error {
	defer s.cl.AllowRebalance()
	if len(handled) == 0 {
		return nil
	}
	recs := make([]*kgo.Record, len(handled))
	for i, h := range handled {
		recs[i] = h.raw.(*kgo.Record)
	}
	return s.cl.CommitRecords(ctx, recs...)
}

func (s *kgoSource) Close() { s.cl.CloseAllowingRebalance() }

// kafkaRepeatWindow is how often the same warning of the Kafka client is written while it goes on (an outage repeats
// them on every attempt; the consumer's own warnings are paced by its backoff).
const kafkaRepeatWindow = 30 * time.Second

// kgoLogger passes franz-go's warnings and errors to logrus (its info/debug chatter stays off).
type kgoLogger struct {
	l     *logrus.Logger
	limit *obs.RepeatLimiter // nil = every line
}

// Level follows the logrus level, but never goes below warn: info and debug chatter only with a debug/trace logger.
func (k kgoLogger) Level() kgo.LogLevel {
	switch {
	case k.l.IsLevelEnabled(logrus.DebugLevel):
		return kgo.LogLevelDebug
	default:
		return kgo.LogLevelWarn
	}
}

func (k kgoLogger) Log(level kgo.LogLevel, msg string, keyvals ...any) {
	f := logrus.Fields{}
	for i := 0; i+1 < len(keyvals); i += 2 {
		f[fmt.Sprint(keyvals[i])] = keyvals[i+1]
	}
	if level == kgo.LogLevelWarn || level == kgo.LogLevelError {
		held, ok := k.limit.Allow(msg)
		if !ok {
			return
		}
		if held > 0 {
			f["suppressed"] = held
		}
	}
	e := k.l.WithFields(f)
	switch level {
	case kgo.LogLevelError:
		e.Error("kafka client: " + msg)
	case kgo.LogLevelWarn:
		e.Warn("kafka client: " + msg)
	default:
		e.Debug("kafka client: " + msg)
	}
}
