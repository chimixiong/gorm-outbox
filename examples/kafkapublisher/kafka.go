// Package kafkapublisher 是 publish.Publisher 的 franz-go 适配器示例。
//
// 它演示三条容易写错的契约：逐条归因、透传 Message.ID、永久失败分类。
package kafkapublisher

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"

	"github.com/chimixiong/gorm-outbox/outbox/message"
	"github.com/chimixiong/gorm-outbox/outbox/publish"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// producer 是 Publish 需要的最小 franz-go 能力，*kgo.Client 天然满足。
type producer interface {
	Produce(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error))
}

// Publisher 把 msg.Route 当 topic、msg.Payload 当 value，并透传 outbox-id 与消息头。
type Publisher struct {
	client producer
}

// New 用已有的 kgo.Client 构造 Publisher；client 为 nil 时返回 error。
func New(client *kgo.Client) (*Publisher, error) {
	if client == nil {
		return nil, errors.New("outbox: kafkapublisher.New 的 client 不能为 nil")
	}
	return &Publisher{client: client}, nil
}

// Publish 逐条 Produce，等待全部回执后按原下标返回错误。
func (p *Publisher) Publish(ctx context.Context, msgs []*message.Message) []error {
	errs := make([]error, len(msgs))
	var wg sync.WaitGroup

	for i := range msgs {
		msg := msgs[i]
		headers := make([]kgo.RecordHeader, 0, len(msg.Headers)+1)
		for _, h := range msg.Headers {
			// outbox-id 由适配器统一写入，业务消息头里的同名键跳过，避免下游拿到两个值。
			if strings.EqualFold(h.Key, "outbox-id") {
				continue
			}
			headers = append(headers, kgo.RecordHeader{Key: h.Key, Value: []byte(h.Value)})
		}
		headers = append(headers, kgo.RecordHeader{
			Key:   "outbox-id",
			Value: []byte(strconv.FormatInt(msg.ID, 10)),
		})

		rec := &kgo.Record{
			Topic:   msg.Route,
			Value:   msg.Payload,
			Headers: headers,
		}

		idx := i
		wg.Add(1)
		p.client.Produce(ctx, rec, func(_ *kgo.Record, err error) {
			defer wg.Done()
			errs[idx] = classify(err)
		})
	}
	wg.Wait()
	return errs
}

// classify 只把明确不可重试的 Kafka 协议错误包成 Permanent，其余一律可重试。
//
// franz-go 的客户端哨兵（ErrClientClosed / ErrMaxBuffered / ErrRecordTimeout /
// ErrRecordRetries / ErrAborting）、传输错误（拨号、TLS、DNS）都不是 *kerr.Error，
// kerr.IsRetriable 对它们恒为 false；按"默认永久"处理会让 client 重启、网络抖动
// 直接把消息烧进死信。只有 *kerr.Error 且 Retriable=false 才真的重试无意义。
//
// UnknownServerError 是例外：broker 内部异常或客户端不认识的新错误码，重试可能恢复，
// 不能仅凭 Retriable=false 判死信。
func classify(err error) error {
	if err == nil {
		return nil
	}
	var ke *kerr.Error
	if errors.As(err, &ke) && !ke.Retriable && !errors.Is(err, kerr.UnknownServerError) {
		return publish.Permanent(err)
	}
	return err
}
