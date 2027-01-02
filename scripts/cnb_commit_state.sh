#!/usr/bin/env bash
set -euo pipefail

# Commit and push live signal state back to the current CNB.cool branch.
# Uses CNB built-in temporary credentials (CNB_TOKEN_USER_NAME / CNB_TOKEN / CNB_REPO_URL_HTTPS).
# NEVER prints tokens or secrets.
#
# Usage:
#   bash scripts/cnb_commit_state.sh <intraday|eod>

MODE="${1:-}"
if [[ "$MODE" != "intraday" && "$MODE" != "eod" ]]; then
  echo "Usage: $0 <intraday|eod>" >&2
  exit 2
fi

export TZ="Asia/Shanghai"
DATE_STR="${SIGNAL_DATE:-$(date +%Y-%m-%d)}"
TARGET_BRANCH="${CNB_BRANCH:-main}"

if [[ "$MODE" == "eod" ]]; then
  git add -f state/c2m3_live_state.json state/trade_calendar.json results/c2m3_live/ data/live_c2m3_ohlcva/ 2>/dev/null || true
else
  git add -f state/c2m3_live_state.json state/trade_calendar.json results/c2m3_live/ 2>/dev/null || true
fi

if git diff --cached --quiet; then
  echo "[cnb_commit_state] No changes to commit (mode=$MODE date=$DATE_STR)."
  exit 0
fi

git config user.name "cnb-etf-bot"
git config user.email "bot@cnb.cool"
git commit -m "chore(live): ${MODE} ${DATE_STR} [skip ci]"

if [[ -n "${CNB_TOKEN:-}" && -n "${CNB_REPO_URL_HTTPS:-}" ]]; then
  TOKEN_USER="${CNB_TOKEN_USER_NAME:-cnb}"
  REPO_NO_PROTO="${CNB_REPO_URL_HTTPS#https://}"
  AUTH_URL="https://${TOKEN_USER}:${CNB_TOKEN}@${REPO_NO_PROTO}"
  git pull --rebase "${AUTH_URL}" "${TARGET_BRANCH}" >/dev/null 2>&1 || true
  git push -o ci.skip "${AUTH_URL}" "HEAD:${TARGET_BRANCH}" >/dev/null 2>&1
  echo "[cnb_commit_state] Pushed ${MODE} state for ${DATE_STR} to branch ${TARGET_BRANCH}."
else
  echo "[cnb_commit_state] CNB_TOKEN/CNB_REPO_URL_HTTPS not set; commit kept locally only." >&2
fi
