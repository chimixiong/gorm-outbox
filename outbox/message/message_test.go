package message

import (
	"bytes"
	"fmt"
	"testing"
)

// TestNewMessageDefaults 验证只设置 payload，其他字段为零值。
func TestNewMessageDefaults(t *testing.T) {
	payload := []byte(`{"order_id":1}`)
	m := NewMessage(payload)
	if m == nil {
		t.Fatal("NewMessage 不应返回 nil")
	}
	if !bytes.Equal(m.Payload, payload) {
		t.Fatalf("Payload = %q", m.Payload)
	}
	if m.ID != 0 || m.Attempts != 0 {
		t.Fatalf("ID/Attempts 应为零值: %+v", m)
	}
	if m.Route != "" {
		t.Fatalf("Route 应为空: %q", m.Route)
	}
	if m.Headers != nil {
		t.Fatalf("Headers 应为 nil: %+v", m.Headers)
	}
}

// TestMessageOptionsCompose 验证 route 与多个 header option 按顺序组合。
func TestMessageOptionsCompose(t *testing.T) {
	m := NewMessage([]byte("x"),
		WithRoute("order.created"),
		WithHeader("traceparent", "00-abc-def-01"),
		WithHeaders(
			Header{Key: "k1", Value: "v1"},
			Header{Key: "k2", Value: "v2"},
		),
	)

	if m.Route != "order.created" {
		t.Fatalf("Route = %q", m.Route)
	}
	want := []Header{
		{Key: "traceparent", Value: "00-abc-def-01"},
		{Key: "k1", Value: "v1"},
		{Key: "k2", Value: "v2"},
	}
	if len(m.Headers) != len(want) {
		t.Fatalf("Headers = %+v, want %+v", m.Headers, want)
	}
	for i := range want {
		if m.Headers[i] != want[i] {
			t.Fatalf("Headers[%d] = %+v, want %+v", i, m.Headers[i], want[i])
		}
	}
}

// TestMessageOptionLastWins 验证同一字段的后者覆盖前者。
func TestMessageOptionLastWins(t *testing.T) {
	m := NewMessage([]byte("x"),
		WithRoute("first"),
		WithRoute("second"),
	)
	if m.Route != "second" {
		t.Fatalf("Route = %q, want second", m.Route)
	}
}

// TestMessageOptionsAreReusable 验证 option 可复用且不同消息的 header 不共享底层数组。
func TestMessageOptionsAreReusable(t *testing.T) {
	route := WithRoute("order.created")
	header := WithHeader("k", "v")

	m1 := NewMessage([]byte("1"), route, header)
	m2 := NewMessage([]byte("2"), route, header)

	if m1.Route != "order.created" || m2.Route != "order.created" {
		t.Fatalf("route 复用失败: %q, %q", m1.Route, m2.Route)
	}
	if len(m1.Headers) != 1 || len(m2.Headers) != 1 {
		t.Fatalf("header 复用发生串扰: m1=%+v m2=%+v", m1.Headers, m2.Headers)
	}
	// 复用同一个 header option 不应把两个消息的 headers 指向同一片底层数组。
	m1.Headers[0].Value = "changed"
	if m2.Headers[0].Value != "v" {
		t.Fatalf("m1/m2 headers 共享了底层数组: %+v", m2.Headers)
	}
}

// TestNewMessagePointersAreIndependent 验证每次构造返回独立消息。
func TestNewMessagePointersAreIndependent(t *testing.T) {
	m1 := NewMessage([]byte("1"), WithRoute("a"))
	m2 := NewMessage([]byte("2"), WithRoute("b"))
	if m1 == m2 {
		t.Fatal("两次 NewMessage 返回了同一个指针")
	}
	m1.Route = "changed"
	if m2.Route != "b" {
		t.Fatalf("m1 修改影响了 m2: %q", m2.Route)
	}
}

// ExampleNewMessage 展示构造带 route 的消息。
func ExampleNewMessage() {
	msg := NewMessage([]byte(`{"order_id":1}`), WithRoute("order.created"))
	fmt.Println(msg.Route, len(msg.Payload))
	// Output: order.created 14
}
