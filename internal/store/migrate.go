package store

import (
	"context"
	"errors"
	"fmt"

	"gorm.io/gorm"
)

// Migrate 创建本表或补齐缺失结构，可重复执行（AutoMigrate 幂等）。
//
// AutoMigrate 不只是补缺失列：它还会按 Model 校正已有列的类型与长度（例如把旧的
// varchar(64) 改成 varchar(128)），大表上可能触发 ALTER TABLE 的锁或重建；升级前先在预发验证。
//
// AutoMigrate 不是并发安全的，本库不提供迁移锁；调用方必须保证同一时间只有一个
// Migrate 在跑（发布任务、迁移 job 或单实例启动），否则可能撞上重复索引等 DDL 错误。
func (s *Store) Migrate(ctx context.Context, db *gorm.DB) error {
	if db == nil {
		return errors.New("outbox: Migrate 的 db 不能为 nil")
	}

	if err := db.Table(s.table).WithContext(ctx).AutoMigrate(&Model{}); err != nil {
		return fmt.Errorf("outbox: 建表 %s 失败: %w", s.table, err)
	}
	return nil
}
