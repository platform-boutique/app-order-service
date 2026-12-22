package events

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// fakeBroker answers a metadata request with a fixed topic error code and partition count (or fails the request) and
// remembers what was asked.
type fakeBroker struct {
	code       int16
	partitions int
	err        error
	asked      []kmsg.Request
}

func (f *fakeBroker) Request(_ context.Context, req kmsg.Request) (kmsg.Response, error) {
	f.asked = append(f.asked, req)
	if f.err != nil {
		return nil, f.err
	}
	resp := kmsg.NewPtrMetadataResponse()
	rt := kmsg.NewMetadataResponseTopic()
	rt.ErrorCode = f.code
	for i := range f.partitions {
		p := kmsg.NewMetadataResponseTopicPartition()
		p.Partition = int32(i)
		rt.Partitions = append(rt.Partitions, p)
	}
	resp.Topics = append(resp.Topics, rt)
	return resp, nil
}

// KF-8: the only thing asked about the topic is its metadata, with automatic creation forbidden.
func TestDescribeTopicNeverCreates(t *testing.T) {
	b := &fakeBroker{partitions: 6}
	if err := describeTopic(context.Background(), b, "dev.orders.placed"); err != nil {
		t.Fatal(err)
	}
	r, ok := b.asked[0].(*kmsg.MetadataRequest)
	if !ok || len(b.asked) != 1 {
		t.Fatalf("asked: %d requests, first %T", len(b.asked), b.asked[0])
	}
	if r.AllowAutoTopicCreation || len(r.Topics) != 1 || *r.Topics[0].Topic != "dev.orders.placed" {
		t.Fatalf("request: %+v", r)
	}
}

func TestDescribeTopicAnswers(t *testing.T) {
	ctx := context.Background()
	for name, b := range map[string]*fakeBroker{
		"unknown topic":        {code: kerr.UnknownTopicOrPartition.Code},
		"no leader yet":        {code: kerr.LeaderNotAvailable.Code},
		"no partitions listed": {},
	} {
		if err := describeTopic(ctx, b, "orders.placed"); !errors.Is(err, ErrTopicNotAvailable) {
			t.Errorf("%s: %v, want ErrTopicNotAvailable", name, err)
		}
	}
	err := describeTopic(ctx, &fakeBroker{code: kerr.TopicAuthorizationFailed.Code}, "orders.placed")
	if errors.Is(err, ErrTopicNotAvailable) || !errors.Is(err, kerr.TopicAuthorizationFailed) {
		t.Errorf("authorization failure = %v", err)
	}
	if got := withHint(err).Error(); !strings.Contains(got, "Read and Describe on the topic") {
		t.Errorf("no hint: %s", got)
	}
	boom := errors.New("broker unreachable")
	if err := describeTopic(ctx, &fakeBroker{err: boom}, "orders.placed"); !errors.Is(err, boom) {
		t.Errorf("request error = %v, want the broker error wrapped", err)
	}
}

// While the topic is not there every Poll asks again; once it was described it is not asked any more.
func TestSourceAsksUntilTheTopicIsThere(t *testing.T) {
	var logs lockedBuffer
	l := logrus.New()
	l.SetOutput(&logs)
	b := &fakeBroker{code: kerr.UnknownTopicOrPartition.Code}
	s := &kgoSource{meta: b, log: l, topic: "orders.placed"}
	for range 3 {
		if _, err := s.Poll(context.Background()); !errors.Is(err, ErrTopicNotAvailable) {
			t.Fatalf("missing topic: %v", err)
		}
	}
	b.code, b.partitions = 0, 6
	if err := s.await(context.Background()); err != nil || !s.topicSeen {
		t.Fatalf("topic there: err=%v seen=%v", err, s.topicSeen)
	}
	asked := len(b.asked)
	if err := s.await(context.Background()); err != nil || len(b.asked) != asked {
		t.Fatalf("asked again: %d -> %d (err %v)", asked, len(b.asked), err)
	}
	if !strings.Contains(logs.String(), "kafka topic orders.placed is there now") {
		t.Errorf("log: %s", logs.String())
	}
}
