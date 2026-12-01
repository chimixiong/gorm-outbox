package store

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// tableNamePattern 只允许小写字母开头，后接字母、数字或下划线，长度上限见 ModelLimit.TableName。
// 白名单既挡注入，也统一风格。
var tableNamePattern = regexp.MustCompile(fmt.Sprintf(`^[a-z][a-z0-9_]{0,%d}$`, ModelLimit.TableName-1))

// Config 是单张 outbox 表的绑定配置。Writer 与 Drainer 各自持有一份。
type Config struct {
	// Table 必须是 `<name>_outbox`，小写字母开头，长度见 ModelLimit.TableName。
	Table string
}

// Validate 校验表名，不做默认值填充：表名没有安全默认值。
//
// 三条规则一次说清：不能为空、必须匹配白名单、必须以 _outbox 结尾（避免与业务表混淆）。
func (c *Config) Validate() error {
	if c.Table == "" {
		return errors.New("outbox: 表名不能为空")
	}
	if !tableNamePattern.MatchString(c.Table) {
		return fmt.Errorf("outbox: 表名非法 %q（要求 ^[a-z][a-z0-9_]{0,%d}$）", c.Table, ModelLimit.TableName-1)
	}
	if !strings.HasSuffix(c.Table, "_outbox") {
		return fmt.Errorf("outbox: 表名必须以 _outbox 结尾, 实际 %q", c.Table)
	}
	return nil
}
