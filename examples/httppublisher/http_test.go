package httppublisher

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/chimixiong/gorm-outbox/outbox/message"
	"github.com/chimixiong/gorm-outbox/outbox/publish"
)

// TestPublish 验证 2xx、4xx、5xx 的逐条结果和 outbox-id 透传。
func TestPublish(t *testing.T) {
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(b))
		if r.Header.Get("outbox-id") == "" {
			t.Error("缺少 outbox-id 头")
		}
		switch r.URL.Path {
		case "/bad":
			w.WriteHeader(http.StatusBadRequest)
		case "/fail":
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()

	p := New(srv.Client())
	msgs := []*message.Message{
		{ID: 1, Route: srv.URL + "/ok", Payload: []byte("a")},
		{ID: 2, Route: srv.URL + "/bad", Payload: []byte("b")},
		{ID: 3, Route: srv.URL + "/fail", Payload: []byte("c")},
	}
	errs := p.Publish(context.Background(), msgs)
	if errs[0] != nil {
		t.Fatalf("2xx = %v", errs[0])
	}
	if !publish.IsPermanent(errs[1]) {
		t.Fatalf("400 应为永久失败: %v", errs[1])
	}
	if errs[2] == nil || publish.IsPermanent(errs[2]) {
		t.Fatalf("500 应为可重试失败: %v", errs[2])
	}
	if len(bodies) != 3 {
		t.Fatalf("请求数 = %d", len(bodies))
	}
}

// TestPublishDuplicateHeaders 验证同名消息头不会被 Set 覆盖。
func TestPublishDuplicateHeaders(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Values("X-Test"); len(got) != 2 || got[0] != "a" || got[1] != "b" {
			t.Errorf("X-Test = %v, want [a b]", got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	err := New(srv.Client()).Publish(context.Background(), []*message.Message{{
		ID:      1,
		Route:   srv.URL,
		Payload: []byte("x"),
		Headers: []message.Header{{Key: "X-Test", Value: "a"}, {Key: "X-Test", Value: "b"}},
	}})[0]
	if err != nil {
		t.Fatal(err)
	}
}

// TestPublishReservedHeaders 验证保留头由适配器拥有：消息头不能覆盖或重复 outbox-id 与 Content-Type。
func TestPublishReservedHeaders(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Values("outbox-id"); len(got) != 1 || got[0] != "7" {
			t.Errorf("outbox-id = %v, want [7]", got)
		}
		if got := r.Header.Values("Content-Type"); len(got) != 1 || got[0] != "application/octet-stream" {
			t.Errorf("Content-Type = %v, want [application/octet-stream]", got)
		}
		if got := r.Header.Get("X-Test"); got != "keep" {
			t.Errorf("X-Test = %q, want keep", got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	err := New(srv.Client()).Publish(context.Background(), []*message.Message{{
		ID:      7,
		Route:   srv.URL,
		Payload: []byte("x"),
		Headers: []message.Header{
			{Key: "outbox-id", Value: "999"},
			{Key: "Content-Type", Value: "text/plain"},
			{Key: "X-Test", Value: "keep"},
		},
	}})[0]
	if err != nil {
		t.Fatal(err)
	}
}

// TestPublishRetryAndTransportErrors 验证 408/425/429 和网络错误可重试，非法 URL 属于永久失败。
func TestPublishRetryAndTransportErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/408":
			w.WriteHeader(http.StatusRequestTimeout)
		case "/425":
			w.WriteHeader(http.StatusTooEarly)
		case "/429":
			w.WriteHeader(http.StatusTooManyRequests)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()
	p := New(srv.Client())
	for _, tc := range []struct {
		path string
	}{
		{"/408"}, {"/425"}, {"/429"},
	} {
		err := p.Publish(context.Background(), []*message.Message{{ID: 1, Route: srv.URL + tc.path}})[0]
		if err == nil || publish.IsPermanent(err) {
			t.Errorf("%s: err = %v, want retryable", tc.path, err)
		}
	}

	// 连接已关闭的端口：应作为可重试错误返回，而不是永久失败。
	closed := httptest.NewServer(http.NotFoundHandler())
	closedURL := closed.URL
	closed.Close()
	err := New(nil).Publish(context.Background(), []*message.Message{{ID: 2, Route: closedURL}})[0]
	if err == nil || publish.IsPermanent(err) {
		t.Fatalf("网络错误应可重试: %v", err)
	}

	// 非法 URL 无法投递，属于永久失败。
	err = p.Publish(context.Background(), []*message.Message{{ID: 3, Route: "://bad"}})[0]
	if !publish.IsPermanent(err) {
		t.Fatalf("非法 URL 应为永久失败: %v", err)
	}
}
