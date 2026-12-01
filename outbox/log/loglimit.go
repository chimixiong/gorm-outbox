package log

import (
	"sync"
	"time"
)

// Limiter 是时间窗限流器：同一类日志在 window 内最多放行一条。
type Limiter struct {
	// mu 保护 last。
	mu sync.Mutex
	// last 是最近一次放行时间。
	last time.Time
	// window 是限流窗口。
	window time.Duration
}

// NewLimiter 创建限流器。window 不大于 0 时不限流（时钟回拨除外）。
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
