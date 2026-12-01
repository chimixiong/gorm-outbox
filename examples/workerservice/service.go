// Package workerservice 展示如何把 drain.Drainer 接到常见进程生命周期上。
package workerservice

import (
	"context"
	"time"

	"github.com/chimixiong/gorm-outbox/outbox/drain"
)

// Run 阻塞运行 Drainer，直到 ctx 取消或 Drainer 返回。
// 停机时用独立 ctx 等待在途轮次结束；未写回结果的行会在租约过期后被重投。
func Run(ctx context.Context, d *drain.Drainer, shutdownTimeout time.Duration) error {
	errCh := make(chan error, 1)
	go func() { errCh <- d.Run(ctx) }()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		closeCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		_ = d.Close(closeCtx)
		return nil
	}
}
