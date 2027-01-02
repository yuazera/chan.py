#!/usr/bin/env bash
set -euo pipefail

# CNB.cool / cron wrapper for live C2+M3(0.06) V3_Clean + Reverse Repo signal engine.
# Usage:
#   bash scripts/cnb_live_run.sh intraday [extra args...]
#   bash scripts/cnb_live_run.sh eod      [extra args...]
#
# Environment variables (set via CNB secret repo / env, NEVER hardcode):
#   SERVERCHAN_SENDKEY / PUSHPLUS_TOKEN / WECOM_WEBHOOK / FEISHU_WEBHOOK (+ FEISHU_SECRET)
#   ETF_CAPITAL         (optional, e.g. 200000)
#   SIGNAL_DATE         (optional YYYY-MM-DD, defaults to today in Asia/Shanghai)
#   DRY_RUN             (optional true/false)
#   NOTIFY_ALWAYS       (optional true/false)
#   INIT_REPLAY         (optional true/false)
#   FORCE_RUN           (optional true/false)

MODE="${1:-intraday}"
shift || true

if [[ "$MODE" != "intraday" && "$MODE" != "eod" ]]; then
  echo "Usage: $0 <intraday|eod> [extra args...]" >&2
  exit 2
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

export TZ="Asia/Shanghai"
export OPENBLAS_NUM_THREADS="${OPENBLAS_NUM_THREADS:-1}"
export OMP_NUM_THREADS="${OMP_NUM_THREADS:-1}"

SIGNAL_DATE="${SIGNAL_DATE:-$(date +%Y-%m-%d)}"
CONFIG_PATH="${CONFIG_PATH:-config/c2m3_v3_clean_production.json}"
STATE_FILE="${STATE_FILE:-state/c2m3_live_state.json}"
CACHE_DIR="${CACHE_DIR:-data/live_c2m3_ohlcva}"
OUT_DIR="${OUT_DIR:-results/c2m3_live}"
CAL_CACHE="${CAL_CACHE:-state/trade_calendar.json}"
BOOTSTRAP_SNAPSHOT="${BOOTSTRAP_SNAPSHOT:-data/etf_main_snapshot.tar.gz}"

ARGS=(
  --config "$CONFIG_PATH"
  --mode "$MODE"
  --date "$SIGNAL_DATE"
  --cache-dir "$CACHE_DIR"
  --bootstrap-snapshot "$BOOTSTRAP_SNAPSHOT"
  --state-file "$STATE_FILE"
  --out-dir "$OUT_DIR"
  --cal-cache "$CAL_CACHE"
)

if [[ -n "${ETF_CAPITAL:-}" ]]; then
  ARGS+=(--capital "$ETF_CAPITAL")
fi

if [[ "${INIT_REPLAY:-false}" == "true" ]]; then
  ARGS+=(--init-state-from-replay)
fi

if [[ "${FORCE_RUN:-false}" == "true" ]]; then
  ARGS+=(--force)
fi

if [[ "${DRY_RUN:-false}" == "true" ]]; then
  ARGS+=(--dry-run-notify)
elif [[ "${NOTIFY_ALWAYS:-false}" == "true" ]]; then
  ARGS+=(--notify --notify-always)
elif [[ -n "${SERVERCHAN_SENDKEY:-}" || -n "${PUSHPLUS_TOKEN:-}" || -n "${WECOM_WEBHOOK:-}" || -n "${FEISHU_WEBHOOK:-}" ]]; then
  if [[ "$MODE" == "intraday" ]]; then
    ARGS+=(--notify)
  fi
fi

echo "[cnb_live_run] mode=$MODE date=$SIGNAL_DATE tz=$TZ dry_run=${DRY_RUN:-false} notify_always=${NOTIFY_ALWAYS:-false} init_replay=${INIT_REPLAY:-false} force=${FORCE_RUN:-false}"
exec python3 "$REPO_ROOT/scripts/live_c2m3_signal.py" "${ARGS[@]}" "$@"
