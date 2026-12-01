package write

import (
	"fmt"
	"time"

	"github.com/chimixiong/gorm-outbox/internal/store"
)

// Config 是写入侧的全部参数。零值字段由 Validate 补默认值。
type Config struct {
	// Table 是写入的目标表名，必须形如 <name>_outbox。
	Table string

	// MaxPayload 是单条 Payload 的字节上限。0 表示默认 65535 字节（MySQL BLOB 上限）；
	// 负数或超过 ModelLimit.Payload 会报错。
	MaxPayload int

	// NotifyLogInterval 是 Notify 失败日志的限流窗口。0 表示默认 10s，负数报错。
	NotifyLogInterval time.Duration
}

// Validate 补齐默认值并校验。默认值只在这里生效。
func (c *Config) Validate() error {
	if c.MaxPayload == 0 {
		c.MaxPayload = store.ModelLimit.Payload
	}
	if c.MaxPayload < 0 {
		return fmt.Errorf("outbox: Config.MaxPayload 必须 > 0, 实际 %d", c.MaxPayload)
	}
	if c.MaxPayload > store.ModelLimit.Payload {
		return fmt.Errorf("outbox: Config.MaxPayload 不能超过 %d 字节, 实际 %d", store.ModelLimit.Payload, c.MaxPayload)
	}
	if c.NotifyLogInterval == 0 {
		c.NotifyLogInterval = 10 * time.Second
	}
	if c.NotifyLogInterval < 0 {
		return fmt.Errorf("outbox: Config.NotifyLogInterval 必须 > 0, 实际 %s", c.NotifyLogInterval)
	}
	table := store.Config{Table: c.Table}
	return table.Validate()
}
