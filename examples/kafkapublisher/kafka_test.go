package kafkapublisher

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/chimixiong/gorm-outbox/outbox/message"
	"github.com/chimixiong/gorm-outbox/outbox/publish"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// fakeProducer 按 topic 决定回执结果，并记录收到的 record。
type fakeProducer struct {
	mu      sync.Mutex
	records []*kgo.Record
	errs    map[string]error
}

func (f *fakeProducer) Produce(_ context.Context, r *kgo.Record, promise func(*kgo.Record, error)) {
	f.mu.Lock()
	f.records = append(f.records, r)
	err := f.errs[r.Topic]
	f.mu.Unlock()
	promise(r, err)
}

func (f *fakeProducer) got() []*kgo.Record {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*kgo.Record(nil), f.records...)
}

// TestNew 验证 New 返回带客户端的 Publisher，nil 客户端直接报错。
func TestNew(t *testing.T) {
	if p, err := New(nil); err == nil || p != nil {
		t.Fatalf("New(nil) = %v, %v, want nil, error", p, err)
	}
	client, err := kgo.NewClient()
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	p, err := New(client)
	if err != nil {
		t.Fatal(err)
	}
	if p == nil || p.client != client {
		t.Fatalf("New 返回 %+v", p)
	}
}

// TestPublishAttributionAndHeaders 验证逐条归因、透传 topic/payload/消息头与 outbox-id。
func TestPublishAttributionAndHeaders(t *testing.T) {
	brokerErr := kerr.InvalidTopicException
	fake := &fakeProducer{errs: map[string]error{"bad": brokerErr}}
	p := &Publisher{client: fake}
	msgs := []*message.Message{
		{ID: 11, Route: "ok", Payload: []byte("a"), Headers: []message.Header{{Key: "k", Value: "v"}, {Key: "outbox-id", Value: "999"}}},
		{ID: 12, Route: "bad", Payload: []byte("b")},
	}

	errs := p.Publish(context.Background(), msgs)
	if len(errs) != 2 {
		t.Fatalf("返回 %d 个错误, want 2", len(errs))
	}
	if errs[0] != nil {
		t.Fatalf("第 1 条应成功: %v", errs[0])
	}
	if !publish.IsPermanent(errs[1]) || !errors.Is(errs[1], brokerErr) {
		t.Fatalf("第 2 条应保留原始永久错误: %v", errs[1])
	}

	records := fake.got()
	if len(records) != 2 {
		t.Fatalf("Produce 次数 = %d, want 2", len(records))
	}
	for i, want := range []struct {
		topic   string
		payload string
		id      string
	}{
		{"ok", "a", "11"},
		{"bad", "b", "12"},
	} {
		rec := records[i]
		if rec.Topic != want.topic || string(rec.Value) != want.payload {
			t.Errorf("record[%d] = topic %q payload %q", i, rec.Topic, rec.Value)
		}
		headers := map[string]string{}
		counts := map[string]int{}
		for _, h := range rec.Headers {
			headers[h.Key] = string(h.Value)
			counts[h.Key]++
		}
		if headers["outbox-id"] != want.id || counts["outbox-id"] != 1 {
			t.Errorf("record[%d] outbox-id = %q (count %d), want 1 个 %q",
				i, headers["outbox-id"], counts["outbox-id"], want.id)
		}
		if i == 0 && headers["k"] != "v" {
			t.Errorf("record[0] 丢失原始消息头: %v", headers)
		}
	}
}

// TestClassify 验证只有明确不可重试的 Kafka 协议错误才是永久失败；
// context、franz-go 客户端哨兵、传输错误与可重试 broker 错误都保持可重试。
func TestClassify(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		permanent bool
	}{
		{"nil", nil, false},
		{"context canceled", context.Canceled, false},
		{"context deadline", context.DeadlineExceeded, false},
		{"retriable kafka", kerr.RequestTimedOut, false},
		{"permanent kafka", kerr.InvalidTopicException, true},
		{"unknown server error", kerr.UnknownServerError, false},
		{"plain transport error", errors.New("unable to dial: connection refused"), false},
		{"client closed", kgo.ErrClientClosed, false},
		{"max buffered", kgo.ErrMaxBuffered, false},
		{"record timeout", kgo.ErrRecordTimeout, false},
		{"record retries", kgo.ErrRecordRetries, false},
		{"aborting", kgo.ErrAborting, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classify(tc.err)
			if publish.IsPermanent(got) != tc.permanent {
				t.Fatalf("classify(%v) permanent = %v, want %v", tc.err, publish.IsPermanent(got), tc.permanent)
			}
			if tc.err != nil && !errors.Is(got, tc.err) {
				t.Errorf("classify 丢失原始错误: %v", got)
			}
		})
	}
}
