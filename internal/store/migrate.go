package store

import (
	"fmt"
	"gorm.io/gorm"
)

// Migrate 创建本表或补齐缺失结构，可重复执行（AutoMigrate 幂等）。
//
// 并发提示：AutoMigrate 不是并发安全的，而本库不提供迁移锁。
// 调用方必须保证同一时间只有一个 Migrate 在跑（发布任务 / 迁移 job / 单实例启动）。
// 多实例同时执行可能撞上重复建索引（Duplicate key name）等 DDL 错误。
func (s *Store) Migrate(db *gorm.DB) error {
	if err := db.Table(s.table).AutoMigrate(&Model{}); err != nil {
		return fmt.Errorf("outbox: 建表 %s 失败: %w", s.table, err)
	}
	return nil
}
