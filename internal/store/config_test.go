package store

import (
	"strings"
	"testing"
)

// TestConfigValidate 验证存储配置只做表名校验，不做默认值填充。
func TestConfigValidate(t *testing.T) {
	if err := (&Config{Table: "orders_outbox"}).Validate(); err != nil {
		t.Fatalf("合法表名应通过: %v", err)
	}
	for _, table := range []string{"", "Orders_outbox", "orders", "_outbox"} {
		if err := (&Config{Table: table}).Validate(); err == nil {
			t.Fatalf("非法表名 %q 应报错", table)
		}
	}
}

// TestConfigValidTableBoundaries 验证最短、最长和合法字符的表名可通过。
func TestConfigValidTableBoundaries(t *testing.T) {
	for _, table := range []string{
		"a_outbox",  // 最短合法
		"a1_outbox", // 字母后跟数字
		"a__outbox", // 允许连续下划线
		"orders_outbox",
		"a1_b2_outbox",
		strings.Repeat("a", ModelLimit.TableName-7) + "_outbox", // 长度上限
	} {
		if err := (&Config{Table: table}).Validate(); err != nil {
			t.Errorf("Config{Table:%q}.Validate() = %v, want nil", table, err)
		}
	}
}

// TestConfigInvalidTableCases 验证非法字符、后缀和长度都会被拒绝。
func TestConfigInvalidTableCases(t *testing.T) {
	cases := []string{
		"",
		"Orders_outbox",      // 大写
		"orders_Outbox",      // 后缀大写
		"1orders_outbox",     // 数字开头
		"_orders_outbox",     // 下划线开头
		"orders-outbox",      // 连字符
		"orders outbox",      // 空格
		"orders.outbox",      // 点
		"orders/outbox",      // 斜杠
		"orders_outbox;DROP", // 注入片段
		"orders_outbox`",     // 反引号
		"orders_outbox\n",    // 换行
		"订单_outbox",          // 非 ASCII
		"orders",             // 缺少后缀
		"outbox",             // 后缀不是 _outbox
		"_outbox",            // 以下划线开头
		strings.Repeat("a", ModelLimit.TableName-6) + "_outbox", // 超长
	}
	for _, table := range cases {
		if err := (&Config{Table: table}).Validate(); err == nil {
			t.Errorf("Config{Table:%q}.Validate() = nil, want error", table)
		}
	}
}

// TestConfigTableErrorKinds 验证不同非法原因返回对应错误信息。
func TestConfigTableErrorKinds(t *testing.T) {
	cases := []struct {
		table string
		want  string
	}{
		{"", "不能为空"},
		{"Bad_outbox", "表名非法"},
		{"orders", "必须以 _outbox 结尾"},
		{"orders_outbox ", "表名非法"},
	}
	for _, c := range cases {
		err := (&Config{Table: c.table}).Validate()
		if err == nil {
			t.Fatalf("Config{Table:%q}.Validate() = nil", c.table)
		}
		if !strings.Contains(err.Error(), c.want) {
			t.Errorf("Config{Table:%q}.Validate() error = %q, want contains %q", c.table, err, c.want)
		}
	}
}
