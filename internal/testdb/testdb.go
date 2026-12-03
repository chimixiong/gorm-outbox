// Package testdb 为集成测试提供测试库连接：读 OUTBOX_TEST_DSN，未设置则跳过测试。
package testdb

import (
	"os"
	"sync"
	"testing"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// 整进程复用一份连接池：once 保证只 Open 一次，err 记录那次的结果。
var (
	once sync.Once
	db   *gorm.DB
	err  error
)

// Open 打开测试数据库（每个测试进程复用一个连接池）。
func Open(tb testing.TB) *gorm.DB {
	tb.Helper()
	once.Do(func() {
		dsn := os.Getenv("OUTBOX_TEST_DSN")
		if dsn == "" {
			return
		}
		db, err = gorm.Open(mysql.Open(dsn), &gorm.Config{
			Logger: logger.Default.LogMode(logger.Silent),
		})
	})
	if err != nil {
		tb.Fatalf("打开测试数据库失败: %v", err)
	}
	if db == nil {
		tb.Skip("OUTBOX_TEST_DSN 未设置，跳过集成测试")
	}
	return db
}
