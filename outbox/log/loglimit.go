package log

import (
	"sync"
	"time"
)

// Limiter 是时间窗限流器：同一类日志在 window 内最多放行一条。
type Limiter struct {
	mu     sync.Mutex
	last   time.Time
	window time.Duration
}

// NewLimiter 创建限流器。window 不大于 0 时每次都放行。
func NewLimiter(window time.Duration) *Limiter {
	return &Limiter{window: window}
}

// Allow 判断此刻是否放行本次日志；放行时推进窗口。now 由调用方传入，便于测试。
func (l *Limiter) Allow(now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.last.IsZero() && now.Sub(l.last) < l.window {
		return false
	}
	l.last = now
	return true
}
