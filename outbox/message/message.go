// Package message 定义 outbox 消息与函数选项，是各包共用的数据契约。
package message

// Header 消息头。键值都是字符串，便于落 JSON 列、也便于跨协议映射。
// 同一 key 可以出现多次，顺序保留；HTTP 适配器使用 Add，Kafka 头也保留重复。
type Header struct {
	// Key 是消息头键。
	Key string `json:"key"`
	// Value 是消息头值。
	Value string `json:"value"`
}

// Message 是一条 outbox 消息。
//
// 写侧只需填 Route / Payload，Headers 可选；ID 与 Attempts 由数据库和领取过程提供，
// 写侧不应关心。写侧不能指定 ScheduledAt，Insert 也不返回生成的 ID。
type Message struct {
	// ID 由数据库生成，单表自增序列通常递增，但跨主切换或手工修复后不保证严格单调；
	// 消费端可用它去重或重组顺序。
	ID int64
	// Route 是目的地，必填；Drainer 只领取与自身 Config.Route 相同的行。
	Route string
	// Payload 是消息体，必填。
	Payload []byte
	// Headers 是消息头，可空。
	Headers []Header
	// Attempts 是已领取次数，投递侧只读：Claim 时自增，作为写回的栅栏值。
	Attempts int32
}

// MessageOption 修改 Message。
type MessageOption func(*Message)

// NewMessage 构造一条消息。除 payload 外全部可选。
func NewMessage(payload []byte, opts ...MessageOption) *Message {
	m := &Message{Payload: payload}
	for _, opt := range opts {
		opt(m)
	}
	return m
}

// WithRoute 设置目的地（必填）。
func WithRoute(route string) MessageOption {
	return func(m *Message) { m.Route = route }
}

// WithHeader 追加一个消息头。
func WithHeader(k, v string) MessageOption {
	return func(m *Message) { m.Headers = append(m.Headers, Header{Key: k, Value: v}) }
}

// WithHeaders 批量追加消息头（如从 trace 恢复）；重复 key 会保留，不覆盖。
func WithHeaders(hs ...Header) MessageOption {
	return func(m *Message) { m.Headers = append(m.Headers, hs...) }
}
