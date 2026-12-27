.PHONY: help build build-go build-rust test test-go test-rust test-carry test-funding-audit test-risex test-console build-console clean

PYTHON ?= python3
UDS_PATH ?= /tmp/fhft_arb5_md.sock

help:
	@echo "MonsoonQuant — Funding Arb 主线 (Lighter / Bulk / Entropy / Ondo) & RISEx 观察线"
	@echo ""
	@echo "  make build               编译 Go 行情网关 (arb5-gateway) 与 Rust 引擎 (funding-arb-5ex)"
	@echo "  make test                运行 Go / Rust / Python 全部核心单元测试"
	@echo "  make test-go             运行 Go 行情网关测试 (go-marketdata)"
	@echo "  make test-rust           运行 Rust Funding Arb 引擎测试 (funding-arb-5ex)"
	@echo "  make test-carry          运行 Python Funding Arb 回放套件测试 (carry-mm)"
	@echo "  make test-funding-audit  运行跨所资金费率离线审计测试"
	@echo "  make test-risex          运行 RISEx 观察线测试 (risex-arcus-open)"
	@echo "  make test-console        运行观测服务测试 (console-api)"
	@echo "  make build-console       构建 React + TypeScript 监控前端 (web-console)"

build: build-go build-rust

build-go:
	cd go-marketdata && go build -mod=vendor -o bin/arb5-gateway ./cmd/arb5-gateway

build-rust:
	cargo build --release --manifest-path funding-arb-5ex/Cargo.toml

test: test-go test-rust test-carry test-funding-audit test-risex test-console

test-go:
	cd go-marketdata && go test -mod=vendor ./...

test-rust:
	cargo test --manifest-path funding-arb-5ex/Cargo.toml

test-carry:
	cd carry-mm && $(PYTHON) -m unittest discover -p "test_*.py" -v

test-funding-audit:
	$(PYTHON) -m unittest discover -s scripts -p "test_funding_audit.py" -v

test-risex:
	cd risex-arcus-open && $(PYTHON) -m unittest discover -s tests -v

test-console:
	cd console-api && $(PYTHON) -m unittest discover -s tests -v

build-console:
	cd web-console && npm install && npm run build

clean:
	rm -f $(UDS_PATH)
	rm -rf go-marketdata/bin
