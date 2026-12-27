#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
SIM_SECS="${1:-15}"
CONFIG="${2:-$ROOT_DIR/config/qfex_300u.toml}"
UDS_PATH="${3:-/tmp/fhft_qfex_md_demo.sock}"
OUT_DATA_DIR="${4:-$ROOT_DIR/data/qfex_demo}"
REPORT_DIR="${5:-$ROOT_DIR/reports/demo}"

mkdir -p "$OUT_DATA_DIR" "$REPORT_DIR"
rm -f "$UDS_PATH" \
  "$OUT_DATA_DIR/qfex_trading_paper.db" "$OUT_DATA_DIR/qfex_trading_paper.db-wal" "$OUT_DATA_DIR/qfex_trading_paper.db-shm" \
  "$OUT_DATA_DIR/ledger_paper.jsonl" "$OUT_DATA_DIR/stop_loss_paper.json"

# Write a demo config pointing log_dir to OUT_DATA_DIR and uds_path to UDS_PATH
DEMO_CFG="$OUT_DATA_DIR/demo_config.toml"
python3 - "$CONFIG" "$DEMO_CFG" "$UDS_PATH" "$OUT_DATA_DIR" <<'PY'
import pathlib, re, sys
src, dst, uds, log_dir = sys.argv[1:5]
txt = pathlib.Path(src).read_text(encoding="utf-8")
txt = re.sub(r'^uds_path\s*=.*$', f'uds_path = "{uds}"', txt, flags=re.M)
txt = re.sub(r'^log_dir\s*=.*$', f'log_dir = "{log_dir}"', txt, flags=re.M)
pathlib.Path(dst).write_text(txt, encoding="utf-8")
PY

GO_BIN="$ROOT_DIR/go-marketdata/bin/md-gateway"
RUST_BIN="$ROOT_DIR/qfex-rwa-mm/target/release/qfex-rwa-mm"
if [[ ! -x "$RUST_BIN" ]]; then
  RUST_BIN="$ROOT_DIR/qfex-rwa-mm/target/debug/qfex-rwa-mm"
fi

echo "==> [1/3] Starting Go marketdata gateway (sim mode, ${SIM_SECS}s + 4s buffer)..."
"$GO_BIN" \
  --config "$DEMO_CFG" \
  --mode sim \
  --uds "$UDS_PATH" \
  --sim-duration-secs $((SIM_SECS + 4)) \
  --tape "$OUT_DATA_DIR/market_tape.jsonl.gz" \
  >"$OUT_DATA_DIR/go_gateway.log" 2>&1 &
GO_PID=$!

cleanup() {
  if kill -0 "$GO_PID" 2>/dev/null; then
    kill "$GO_PID" 2>/dev/null || true
    wait "$GO_PID" 2>/dev/null || true
  fi
  rm -f "$UDS_PATH"
}
trap cleanup EXIT

for _ in $(seq 1 40); do
  [[ -S "$UDS_PATH" ]] && break
  sleep 0.1
done

echo "==> [2/3] Running Rust QFEX paper engine (${SIM_SECS}s, Go UDS -> Strategy/Risk -> SQLite + JSONL)..."
"$RUST_BIN" \
  --paper \
  --config "$DEMO_CFG" \
  --uds "$UDS_PATH" \
  --paper-duration-secs "$SIM_SECS" \
  --ignore-rth \
  >"$OUT_DATA_DIR/rust_engine.log" 2>&1

echo "==> [3/3] Running Python analytics (organize + review + Markdown/HTML report)..."
PYTHONPATH="$ROOT_DIR/py-analytics" python3 -m qfex_analytics.cli report \
  --db "$OUT_DATA_DIR/qfex_trading_paper.db" \
  --ledger "$OUT_DATA_DIR/ledger_paper.jsonl" \
  --network paper \
  --out-dir "$REPORT_DIR" \
  --title "QFEX 0 bps ALO 全链路仿真复盘报告"

echo "==> Done! Outputs:"
echo "    SQLite DB: $OUT_DATA_DIR/qfex_trading_paper.db"
echo "    Markdown:  $REPORT_DIR/report.md"
echo "    HTML:      $REPORT_DIR/report.html"
