.PHONY: help build build-go build-rust test test-go test-rust test-py e2e-sim report clean

CONFIG ?= config/qfex_300u.toml
UDS_PATH ?= /tmp/fhft_qfex_md.sock
DATA_DIR ?= data/qfex
REPORT_DIR ?= reports/latest
ENV ?= mainnet
SIM_SECS ?= 15

help:
	@echo "fHFT QFEX 三语言架构 (Go 行情网关 + Rust 策略/风控/落库 + Python 复盘/报告)"
	@echo ""
	@echo "  make build       编译 Go 行情网关与 Rust 交易引擎"
	@echo "  make test        运行 Go / Rust / Python 全部单元测试"
	@echo "  make e2e-sim     一键启动 Go 仿真行情源 -> Rust Paper 策略引擎 -> Python 复盘报告"
	@echo "  make report      对 $(DATA_DIR) 下的 SQLite/JSONL 数据执行数据整理并生成 MD + HTML 报告"

build: build-go build-rust

build-go:
	cd go-marketdata && go build -mod=vendor -o bin/md-gateway ./cmd/md-gateway

build-rust:
	cargo build --release --manifest-path qfex-rwa-mm/Cargo.toml

test: test-go test-rust test-py

test-go:
	cd go-marketdata && go test -mod=vendor -v ./...

test-rust:
	cargo test --manifest-path qfex-rwa-mm/Cargo.toml

test-py:
	PYTHONPATH=py-analytics python3 -m unittest discover -s py-analytics/tests -v

e2e-sim: build-go build-rust
	./scripts/run_qfex_e2e_demo.sh $(SIM_SECS) $(CONFIG) $(UDS_PATH) $(DATA_DIR) $(REPORT_DIR)

report:
	PYTHONPATH=py-analytics python3 -m qfex_analytics.cli report \
		--db $(DATA_DIR)/qfex_trading_$(ENV).db \
		--network $(ENV) \
		--out-dir $(REPORT_DIR)

clean:
	rm -f $(UDS_PATH)
	rm -rf go-marketdata/bin
