package store

import (
	"context"
	"strings"
	"testing"

	"github.com/chimixiong/gorm-outbox/internal/testdb"
)

// mustStore 按表名建一个 Store，表名非法时让测试直接失败。
func mustStore(t *testing.T, table string) *Store {
	t.Helper()
	s, err := NewStore(&Config{Table: table})
	if err != nil {
		t.Fatalf("NewStore(%q): %v", table, err)
	}
	return s
}

// TestNewStoreRejectsNilConfig 验证 NewStore 拒绝 nil 配置。
func TestNewStoreRejectsNilConfig(t *testing.T) {
	if _, err := NewStore(nil); err == nil {
		t.Fatal("nil cfg 应报错")
	}
}

// TestNewStoreRejectsInvalidTable 验证表名白名单。
func TestNewStoreRejectsInvalidTable(t *testing.T) {
	for _, table := range []string{"", "Orders_outbox", "orders", "_outbox", strings.Repeat("a", 65)} {
		if _, err := NewStore(&Config{Table: table}); err == nil {
			t.Errorf("表名 %q 应报错", table)
		}
	}
	if _, err := NewStore(&Config{Table: "orders_outbox"}); err != nil {
		t.Fatalf("合法表名应通过: %v", err)
	}
}

// TestMigrate 是集成测试：在真实 MySQL 上验证 DDL、索引、重复迁移与旧表演进。
func TestMigrate(t *testing.T) {
	db, table := setupTable(t)

	var ddl string
	if err := db.Raw("SHOW CREATE TABLE "+table).Row().Scan(new(string), &ddl); err != nil {
		t.Fatalf("show create: %v", err)
	}
	for _, want := range []string{"datetime(3)", "idx_outbox_claim"} {
		if !strings.Contains(ddl, want) {
			t.Errorf("DDL 缺少 %q:\n%s", want, ddl)
		}
	}
	if !strings.Contains(ddl, "scheduled_at` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)") {
		t.Errorf("scheduled_at 应有数据库默认 CURRENT_TIMESTAMP(3):\n%s", ddl)
	}
	compactDDL := strings.ReplaceAll(ddl, " ", "")
	if !strings.Contains(compactDDL, "KEY`idx_outbox_claim`(`route`,`dead_at`,`scheduled_at`)") {
		t.Errorf("DDL 缺少 Claim 索引:\n%s", ddl)
	}
	// ModelLimit 与 GORM tag 必须一致；否则写侧校验/截断会与列宽脱节。
	cols, err := db.Migrator().ColumnTypes(table)
	if err != nil {
		t.Fatal(err)
	}
	lengths := make(map[string]int64, len(cols))
	for _, c := range cols {
		if l, ok := c.Length(); ok {
			lengths[c.Name()] = l
		}
	}
	for col, want := range map[string]int64{
		ModelColumn.Route:     int64(ModelLimit.Route),
		ModelColumn.LastError: int64(ModelLimit.LastError),
	} {
		if got := lengths[col]; got != want {
			t.Errorf("列 %s 长度 = %d, want %d", col, got, want)
		}
	}
	if err := mustStore(t, table).Migrate(context.Background(), db); err != nil {
		t.Fatalf("重复 Migrate: %v", err)
	}

	// 旧表演进：补列、保留数据，并按 Model 校正已有列的类型/长度。
	old := strings.TrimSuffix(table, "_outbox") + "_old_outbox"
	_ = db.Migrator().DropTable(old)
	if err := db.Exec("CREATE TABLE " + old + ` (
		id bigint NOT NULL AUTO_INCREMENT,
		route varchar(64) NOT NULL,
		payload blob NOT NULL,
		scheduled_at datetime(3) NOT NULL,
		PRIMARY KEY (id)
	) ENGINE=InnoDB`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Migrator().DropTable(old) })
	if err := db.Exec("INSERT INTO " + old + " (route, payload, scheduled_at) VALUES ('r', 'x', NOW(3))").Error; err != nil {
		t.Fatal(err)
	}
	if err := mustStore(t, old).Migrate(context.Background(), db); err != nil {
		t.Fatalf("Migrate 旧表: %v", err)
	}
	if n := countRows(t, db, old, "1 = 1"); n != 1 {
		t.Fatalf("旧表迁移后数据丢失: %d", n)
	}
	// AutoMigrate 不只是补缺失列：它会把旧列按 Model 校正为 varchar(128)。
	oldCols, err := db.Migrator().ColumnTypes(old)
	if err != nil {
		t.Fatal(err)
	}
	var routeLen int64
	for _, c := range oldCols {
		if c.Name() == ModelColumn.Route {
			routeLen, _ = c.Length()
		}
	}
	if routeLen != int64(ModelLimit.Route) {
		t.Fatalf("旧表 route 长度 = %d, want %d（AutoMigrate 会校正已有列）", routeLen, ModelLimit.Route)
	}
}

// TestMigrateMultipleTables 是集成测试：多张表各自由自己的 Store 迁移，互不干扰。
func TestMigrateMultipleTables(t *testing.T) {
	db := testdb.Open(t)
	base := "t_multi_" + strings.TrimSuffix(testTable(t), "_outbox")
	a := base + "_a_outbox"
	b := base + "_b_outbox"
	for _, table := range []string{a, b} {
		_ = db.Migrator().DropTable(table)
		t.Cleanup(func() { _ = db.Migrator().DropTable(table) })
	}
	for _, table := range []string{a, b} {
		if err := mustStore(t, table).Migrate(context.Background(), db); err != nil {
			t.Fatalf("Migrate %s: %v", table, err)
		}
	}
}
