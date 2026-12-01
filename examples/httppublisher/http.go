// Package httppublisher 是一个把 outbox 消息投递到 HTTP 端点的 Publisher 示例。
//
// route 即完整 URL；4xx（408/425/429 除外）视为永久失败，5xx/网络错误可重试。
package httppublisher

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"

	"github.com/chimixiong/gorm-outbox/outbox/message"
	"github.com/chimixiong/gorm-outbox/outbox/publish"
)

// Publisher 把 msg.Route 当 URL、msg.Payload 当请求体投递，并带上 outbox-id 头。
type Publisher struct {
	// Client 是 HTTP 客户端；New 会为 nil 填入 http.DefaultClient。
	Client *http.Client
}

// New 创建 Publisher；client 为 nil 时使用 http.DefaultClient。
func New(client *http.Client) *Publisher {
	if client == nil {
		client = http.DefaultClient
	}
	return &Publisher{Client: client}
}

// Publish 实现 publish.Publisher，逐条归因。
func (p *Publisher) Publish(ctx context.Context, msgs []*message.Message) []error {
	return publish.PublishEach(ctx, msgs, p.publishOne)
}

// publishOne 发一次 POST：2xx 成功，408/425/429 与网络错误可重试，其余 4xx 永久失败，5xx 可重试。
func (p *Publisher) publishOne(ctx context.Context, msg *message.Message) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, msg.Route, nil)
	if err != nil {
		return publish.Permanent(err)
	}
	req.Body = io.NopCloser(bytes.NewReader(msg.Payload))
	req.ContentLength = int64(len(msg.Payload))
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("outbox-id", strconv.FormatInt(msg.ID, 10))
	for _, h := range msg.Headers {
		req.Header.Add(h.Key, h.Value)
	}

	resp, err := p.Client.Do(req)
	if err != nil {
		return fmt.Errorf("http 投递失败: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return nil
	case resp.StatusCode == http.StatusRequestTimeout,
		resp.StatusCode == http.StatusTooEarly,
		resp.StatusCode == http.StatusTooManyRequests:
		return fmt.Errorf("http 投递失败: %s", resp.Status)
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return publish.Permanent(fmt.Errorf("http 永久失败: %s", resp.Status))
	default:
		return fmt.Errorf("http 投递失败: %s", resp.Status)
	}
}
