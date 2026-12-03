# gorm-outbox 本地开发命令。集成测试需要先设置 OUTBOX_TEST_DSN。
# govulncheck 扫描当前 Go 工具链及其标准库，请使用最新 patch 版本。

# Go 工具；可用 make GO=/path/to/go 覆盖。
GO ?= go
# golangci-lint 可执行文件；可用 make GOLANGCI_LINT=/path/to/golangci-lint 覆盖。
GOLANGCI_LINT ?= golangci-lint
# govulncheck 可执行文件；可用 make GOVULNCHECK=/path/to/govulncheck 覆盖。
GOVULNCHECK ?= govulncheck

.PHONY: all build fmt fmt-check vet lint vuln test test-integration bench tidy check

# 默认目标：执行 check。
all: check

# 编译所有包，确认代码可以构建。
build:
	$(GO) build ./...

# 用 gofmt 直接格式化所有 Go 文件。
fmt:
	gofmt -w .

# 只检查格式，不修改文件；有未格式化文件时失败。
fmt-check:
	@files="$$(gofmt -l .)"; \
	if [ -n "$$files" ]; then \
		echo "以下文件未通过 gofmt:"; \
		echo "$$files"; \
		exit 1; \
	fi

# 运行 go vet；lint 目标中的 golangci-lint 也会执行 govet。
vet:
	$(GO) vet ./...

# 按 .golangci.yml 运行 golangci-lint。
lint:
	$(GOLANGCI_LINT) run ./...

# 运行 govulncheck，检查依赖与当前 Go 标准库中的已知漏洞。
vuln:
	$(GOVULNCHECK) ./...

# 运行单元测试；集成测试在未设置 OUTBOX_TEST_DSN 时自动跳过。
test:
	$(GO) test ./...

# 运行带 race detector 的全量测试；必须先设置 OUTBOX_TEST_DSN。
test-integration:
	@test -n "$$OUTBOX_TEST_DSN" || { \
		echo "OUTBOX_TEST_DSN 未设置，无法运行集成测试"; \
		exit 1; \
	}
	$(GO) test -race ./...

# 运行基准测试；必须先设置 OUTBOX_TEST_DSN。
bench:
	@test -n "$$OUTBOX_TEST_DSN" || { \
		echo "OUTBOX_TEST_DSN 未设置，无法运行基准测试"; \
		exit 1; \
	}
	$(GO) test ./outbox/... ./internal/store/... -run '^$$' -bench . -benchmem

# 整理 go.mod 与 go.sum。
tidy:
	$(GO) mod tidy

# 汇总检查：构建、格式、lint（含 govet）、漏洞扫描和单元测试。
check: build fmt-check lint vuln test
