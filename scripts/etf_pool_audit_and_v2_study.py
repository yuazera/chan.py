#!/usr/bin/env python3
"""Audit Removing Niche/Commodity Futures ETFs & Build/Backtest Upgraded V2 ETF Pool.

Strict zero-lookahead, pure Markdown/text + JSON outputs (NO HTML).
NEVER modifies `data/etf_main_snapshot.tar.gz` (read-only extraction to temp dir).
All `akshare` calls run strictly sequentially on the main thread (py_mini_racer is not thread-safe).

Outputs under `--out` (`reports/etf_chan_fusion`):
  - `etf_pool_v2_report.md`
  - `etf_pool_v2_data.json`
  - `etf_universe_v2_a.json`
  - `etf_universe_v2_ah.json`
"""

from __future__ import annotations

import argparse
import copy
import faulthandler
import json
import math
import multiprocessing as mp
import os
import re
import sys
import tarfile
import tempfile
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

faulthandler.enable()

os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
os.environ.setdefault("OMP_NUM_THREADS", "1")

import numpy as np
import pandas as pd

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from etf_chan_fusion_backtest import (  # noqa: E402
    START_DATE,
    FusionCfg,
    _backward_adjust,
    _chan_worker,
    _current_hist_rank,
    _lagged_hist_rank,
    _median,
    _sample_std,
    _select_portfolio,
    _tier_scale,
    _wavelet_worker,
    calc_metrics,
    compute_z_wavelet_grid,
    cost_of,
    ewm_span_adjusted,
    load_raw_snapshot,
    pct_rank,
    rolling_mean,
    run_simulation,
    slice_metrics,
)
from theme_universe import _apply_sina_multiplicative_adj, market_prefix  # noqa: E402

CST = timezone(timedelta(hours=8))

M3_W_CHAN = 0.06
JUNE_START = "2026-06-01"
SEP_START = "2026-09-01"
OOS_START = "2026-11-04"
GATE0_END = "2026-10-29"

COMMODITY_FUTURES = {"159985", "159981", "159980"}
FALLBACK_ILLIQUID_17 = {
    "159389", "159550", "159635", "159666", "159778", "159790",
    "159872", "159886", "512950", "515110", "515920", "516260",
    "516750", "516800", "517180", "562600", "562910",
}

CANDIDATES: List[Dict[str, Any]] = [
    # --- Rescue 综合/国企 (红利/高股息/央企红利) ---
    {
        "code": "510880", "name": "红利ETF华泰柏瑞", "industry": "其他", "broad_cat": "综合/国企",
        "action": "add_a", "replaces": None, "rationale": "填补红利高股息空白，替换综合/国企僵尸池",
    },
    {
        "code": "512890", "name": "红利低波ETF华泰柏瑞", "industry": "其他", "broad_cat": "综合/国企",
        "action": "add_a", "replaces": None, "rationale": "低波红利防御核心资产，与传统红利互补",
    },
    {
        "code": "515180", "name": "红利ETF易方达", "industry": "其他", "broad_cat": "综合/国企",
        "action": "add_a", "replaces": None, "rationale": "中证红利高流动性候选",
    },
    {
        "code": "560700", "name": "央企红利ETF广发", "industry": "其他", "broad_cat": "综合/国企",
        "action": "add_a", "replaces": None, "rationale": "央企主题高股息，替代512950/517180",
    },
    # --- Missing AI / Compute / Cloud / 5G ---
    {
        "code": "159819", "name": "人工智能ETF易方达", "industry": "科技", "broad_cat": "科技硬件/半导体",
        "action": "add_a", "replaces": None, "rationale": "A股AI综合流动性龙头，补齐科创AI之外空白",
    },
    {
        "code": "159363", "name": "创业板人工智能ETF华宝", "industry": "科技", "broad_cat": "科技硬件/半导体",
        "action": "add_a", "replaces": None, "rationale": "2024-2026光模块/CPO/AI算力弹性载体",
    },
    {
        "code": "516510", "name": "云计算ETF易方达", "industry": "科技", "broad_cat": "软件/互联网/传媒",
        "action": "add_a", "replaces": None, "rationale": "AI算力下游云计算核心载体",
    },
    {
        "code": "515050", "name": "5GETF华夏", "industry": "通信", "broad_cat": "科技硬件/半导体",
        "action": "add_a", "replaces": None, "rationale": "通信/光模块/5G设备核心高流动性ETF",
    },
    # --- Missing Healthcare / Liquor / Industrial Metals / Materials ---
    {
        "code": "512170", "name": "医疗ETF华宝", "industry": "医药", "broad_cat": "医药健康",
        "action": "add_a", "replaces": None, "rationale": "医疗器械/CXO龙头，填补死水562600空白",
    },
    {
        "code": "512690", "name": "酒ETF鹏华", "industry": "消费", "broad_cat": "消费",
        "action": "add_a", "replaces": None, "rationale": "白酒/酒类超高流动性细分龙头",
    },
    {
        "code": "560860", "name": "工业有色ETF万家", "industry": "有色", "broad_cat": "原材料/化工",
        "action": "add_a", "replaces": None, "rationale": "铜铝工业有色现货权益龙头，替代期货159980",
    },
    {
        "code": "159745", "name": "建材ETF国泰", "industry": "化工", "broad_cat": "原材料/化工",
        "action": "add_a", "replaces": None, "rationale": "填补死水516750建材空白",
    },
    # --- Rescue 交通/基建/地产 ---
    {
        "code": "516970", "name": "基建50ETF广发", "industry": "基建", "broad_cat": "交通/基建/地产",
        "action": "add_a", "replaces": None, "rationale": "填补死水159635基建空白",
    },
    {
        "code": "159662", "name": "交运ETF南方", "industry": "交通", "broad_cat": "交通/基建/地产",
        "action": "add_a", "replaces": None, "rationale": "尝试替代死水159666交通运输",
        "min_liq_wan": 2000.0,
    },
    {
        "code": "512200", "name": "房地产ETF南方", "industry": "房地产", "broad_cat": "交通/基建/地产",
        "action": "replace_a", "replaces": "515060", "rationale": "同指数地产流动性升级候选",
    },
    # --- Same-Index Liquidity / History Upgrades ---
    {
        "code": "515790", "name": "光伏ETF华泰柏瑞", "industry": "光伏", "broad_cat": "能源/电力/新能源",
        "action": "replace_a", "replaces": "515370", "rationale": "光伏龙头，上市更早(2020-12 vs 2025-11)且流动性更强",
    },
    {
        "code": "516160", "name": "新能源ETF南方", "industry": "能源", "broad_cat": "能源/电力/新能源",
        "action": "add_a", "replaces": None, "rationale": "综合新能源龙头",
    },
    {
        "code": "159870", "name": "化工ETF鹏华", "industry": "化工", "broad_cat": "原材料/化工",
        "action": "replace_a", "replaces": "516120", "rationale": "化工细分流动性升级候选",
    },
    {
        "code": "512880", "name": "证券ETF国泰", "industry": "证券", "broad_cat": "金融",
        "action": "replace_a", "replaces": "159841", "rationale": "券商流动性与历史深度龙头",
    },
    {
        "code": "512480", "name": "半导体ETF国联安", "industry": "半导体", "broad_cat": "科技硬件/半导体",
        "action": "replace_a", "replaces": "159801", "rationale": "半导体流动性龙头升级候选",
    },
    # --- HK-Listed China Core Themes (V2_AH only) ---
    {
        "code": "513180", "name": "恒生科技ETF华夏", "industry": "传媒", "broad_cat": "软件/互联网/传媒",
        "action": "replace_hk", "replaces": "159607", "rationale": "港股核心科技互联网龙头，替换流动性偏弱的159607",
    },
    {
        "code": "513120", "name": "港股创新药ETF广发", "industry": "医药", "broad_cat": "医药健康",
        "action": "add_hk", "replaces": None, "rationale": "2025-2026港股创新药核心主线",
    },
    {
        "code": "513090", "name": "香港证券ETF易方达", "industry": "证券", "broad_cat": "金融",
        "action": "add_hk", "replaces": None, "rationale": "港股非银高弹性核心标的",
    },
    {
        "code": "159792", "name": "港股通互联网ETF富国", "industry": "传媒", "broad_cat": "软件/互联网/传媒",
        "action": "add_hk", "replaces": None, "rationale": "港股通互联网龙头候选（与恒生科技做去重对比）",
    },
]

BOND_CASH_RE = re.compile(r"债|货币|添益|快线|日利|现金|理财|存单|国债|政金|城投|可转债")
BROAD_SIZE_RE = re.compile(
    r"沪深300|300ETF|中证500|500ETF|中证1000|1000ETF|中证2000|中证A500|A500|A50|上证50|50ETF|"
    r"上证180|创业板ETF|创业板50|创业板指|科创50|科创100|科创200|科创综指|双创50|科创创业|"
    r"深证100|深100|MSCI|富时|中证800|中证全指|上证指数|深证成指|创业板成长|科创板|A100|中证100"
)
NON_CHINA_QDII_RE = re.compile(
    r"纳斯达克|纳指|标普|道琼斯|日经|德国|法国|沙特|东南亚|印度|亚太|欧美|美国|海外科技|全球|原油|油气LOF|巴西|韩国|越南|日本"
)


# ---------------------------------------------------------------------------
# Module 1: Per-ETF Exact P&L Attribution (matches run_simulation close loop)
# ---------------------------------------------------------------------------

def trace_etf_attribution(
    world: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    fcfg: FusionCfg,
    start_date: str = START_DATE,
    end_date: str = "2026-12-31",
) -> Dict[str, Any]:
    """Run exact `close` loop and attribute exact NAV delta (in % of init NAV) per ETF."""
    dates = world["dates"]
    codes = world["codes"]
    names = world["names"]
    close = world["close"]
    low = world["low"]
    weekly = world["weekly"]
    states = world["states"]
    modes = world["dual_modes"]
    n = len(dates)

    s_idx = int(np.searchsorted(dates, start_date, side="left"))
    e_idx = int(np.searchsorted(dates, end_date, side="right")) - 1
    ci = {c: j for j, c in enumerate(codes)}
    name_map = {c: nm for c, nm in zip(codes, names)}

    nav = 1.0
    ever = False
    prev_w: Dict[str, float] = {}
    peaks: Dict[str, float] = {}
    bull_age = 0
    bull_stopped: Set[str] = set()
    prev_state = ""
    prev_mode = "prod"

    # Per-ETF attribution accumulators (full and since June)
    def _new_stats() -> Dict[str, Dict[str, Any]]:
        return defaultdict(lambda: {
            "pnl_init": 0.0,       # exact delta NAV (1.0 = 100% of initial capital)
            "gross_pnl_init": 0.0,
            "cost_init": 0.0,
            "add_ret": 0.0,        # sum of daily weighted net return contribution
            "hold_days": 0,
            "weight_days": 0.0,
            "buy_entries": 0,
            "stop_exits": 0,
            "first_date": "",
            "last_date": "",
        })

    st_full = _new_stats()
    st_june = _new_stats()
    weekly_holdings: Dict[str, List[str]] = {}
    daily_rets: List[float] = []
    sim_dates: List[str] = []

    for i in range(s_idx, e_idx + 1):
        d = dates[i]
        state = states[i]
        mode = modes[i]
        cash_on = (mode == "cash")
        prev_cash_on = (i > s_idx and prev_mode == "cash")
        due = bool(weekly[i]) or (i == s_idx) or (prev_cash_on and not cash_on)

        if state == "bull":
            bull_age = bull_age + 1 if prev_state == "bull" else 1
        else:
            bull_age = 0
            bull_stopped.clear()

        if due:
            raw_t = _select_portfolio(i, world, chan, state, mode, fcfg)
            target = {codes[j]: wt for j, wt in raw_t.items()}
            if state == "bull" and target and fcfg.use_b1_tiers:
                for c in list(target.keys()):
                    ext = (fcfg.stop_mode == "bull_adapt_ext") and bool(chan["bull_shield"][i, ci[c]])
                    sc = _tier_scale(bull_age, extended=ext)
                    if sc < 0.9999:
                        target[c] *= sc
            if state == "bull" and fcfg.bull_no_reentry and bull_stopped:
                for c in list(bull_stopped):
                    target.pop(c, None)
        else:
            target = dict(prev_w)

        if cash_on:
            target = {}

        if due:
            peaks = {c: v for c, v in peaks.items() if c in target}
            for c in target:
                cl = close[i, ci[c]]
                if np.isfinite(cl):
                    peaks[c] = max(peaks.get(c, cl), cl)

        stop_on = True
        if state == "bull":
            stop_on = (fcfg.bull_stop_pct is not None) and (bull_age > fcfg.bull_stop_min_age)

        stopped_today: Set[str] = set()
        if stop_on:
            exits = []
            for c in list(target):
                j = ci[c]
                cl = close[i, j]
                if np.isfinite(cl):
                    peaks[c] = max(peaks.get(c, cl), cl)
                pk = peaks.get(c)
                lo = low[i, j]
                base_thr = fcfg.bull_stop_pct if (state == "bull" and fcfg.bull_stop_pct is not None) else fcfg.stop_pct
                thr = base_thr
                if c in prev_w and pk is not None and np.isfinite(lo) and lo < pk * (1.0 - thr):
                    exits.append(c)
            for c in exits:
                target.pop(c, None)
                peaks.pop(c, None)
                stopped_today.add(c)
                if state == "bull":
                    bull_stopped.add(c)
        peaks = {c: v for c, v in peaks.items() if c in target}

        if d >= SEP_START and (due or stopped_today):
            weekly_holdings[d] = sorted(target.keys())

        pv = nav
        cost_by_c: Dict[str, float] = {}
        cost = 0.0
        if not ((not ever) and bool(target)):
            for c in set(prev_w) | set(target):
                dw = target.get(c, 0.0) - prev_w.get(c, 0.0)
                cc = cost_of(dw, nav)
                cost_by_c[c] = cc
                cost += cc
        nav_after_cost = max(nav - cost, 0.0)

        new_entries = {c for c in target if c not in prev_w}
        if target:
            ever = True

        g = 0.0
        r_by_c: Dict[str, float] = {}
        if target and i + 1 < n:
            for c, wt in target.items():
                j = ci[c]
                p0, p1 = close[i, j], close[i + 1, j]
                if np.isfinite(p0) and np.isfinite(p1) and p0 > 0:
                    rc = float(p1 / p0 - 1.0)
                    r_by_c[c] = rc
                    g += wt * rc

        nav = nav_after_cost * (1.0 + g)
        step_ret = (nav / pv - 1.0) if pv > 0 else 0.0
        daily_rets.append(step_ret)
        sim_dates.append(d)

        # Attribute exact P&L & costs
        in_june = (d >= JUNE_START)
        touched = set(prev_w) | set(target) | stopped_today
        for c in touched:
            cc = cost_by_c.get(c, 0.0)
            wt = target.get(c, 0.0)
            rc = r_by_c.get(c, 0.0)
            gross_pnl = nav_after_cost * wt * rc
            net_pnl = gross_pnl - cc
            add_r = (net_pnl / pv) if pv > 0 else 0.0

            for bucket in ((st_full, st_june) if in_june else (st_full,)):
                rec = bucket[c]
                rec["pnl_init"] += net_pnl
                rec["gross_pnl_init"] += gross_pnl
                rec["cost_init"] += cc
                rec["add_ret"] += add_r
                if wt > 0:
                    rec["hold_days"] += 1
                    rec["weight_days"] += wt
                    if not rec["first_date"]:
                        rec["first_date"] = d
                    rec["last_date"] = d
                if c in new_entries:
                    rec["buy_entries"] += 1
                if c in stopped_today:
                    rec["stop_exits"] += 1

        prev_w = dict(target)
        prev_state = state
        prev_mode = mode

    # Scale June pnl relative to NAV at June start
    june_start_idx = next((idx for idx, d in enumerate(sim_dates) if d >= JUNE_START), 0)
    nav_june_base = 1.0
    for idx in range(june_start_idx):
        nav_june_base *= (1.0 + daily_rets[idx])

    def _finalize(bucket: Dict[str, Dict[str, Any]], nav_base: float) -> List[Dict[str, Any]]:
        rows = []
        for c, v in bucket.items():
            if v["hold_days"] == 0 and abs(v["cost_init"]) < 1e-9:
                continue
            rows.append({
                "code": c,
                "name": name_map.get(c, c),
                "pnl_pct": round(v["pnl_init"] / max(nav_base, 1e-9) * 100.0, 2),
                "gross_pnl_pct": round(v["gross_pnl_init"] / max(nav_base, 1e-9) * 100.0, 2),
                "cost_pct": round(v["cost_init"] / max(nav_base, 1e-9) * 100.0, 2),
                "add_ret_pp": round(v["add_ret"] * 100.0, 2),
                "hold_days": int(v["hold_days"]),
                "avg_wt_pct": round((v["weight_days"] / v["hold_days"] * 100.0) if v["hold_days"] else 0.0, 1),
                "buy_entries": int(v["buy_entries"]),
                "stop_exits": int(v["stop_exits"]),
                "first_date": v["first_date"],
                "last_date": v["last_date"],
            })
        rows.sort(key=lambda x: x["pnl_pct"], reverse=True)
        return rows

    full_rows = _finalize(st_full, 1.0)
    june_rows = _finalize(st_june, nav_june_base)
    return {
        "total_return_pct": round((nav - 1.0) * 100.0, 2),
        "attrib_sum_pct": round(sum(r["pnl_pct"] for r in full_rows), 2),
        "full": full_rows,
        "since_june": june_rows,
        "weekly_holdings_sep_dec": weekly_holdings,
    }


def summarize_group_attrib(rows: List[Dict[str, Any]], codes: Set[str]) -> Dict[str, Any]:
    sub = [r for r in rows if r["code"] in codes]
    sub.sort(key=lambda x: x["pnl_pct"], reverse=True)
    return {
        "count_held": len(sub),
        "pnl_pct": round(sum(r["pnl_pct"] for r in sub), 2),
        "add_ret_pp": round(sum(r["add_ret_pp"] for r in sub), 2),
        "hold_days_sum": int(sum(r["hold_days"] for r in sub)),
        "buy_entries_sum": int(sum(r["buy_entries"] for r in sub)),
        "stop_exits_sum": int(sum(r["stop_exits"] for r in sub)),
        "items": sub,
    }


# ---------------------------------------------------------------------------
# Module 2: Live A-Share ETF Market Screener (sequential, main thread)
# ---------------------------------------------------------------------------

def _norm_code6(raw: Any) -> str:
    digits = re.sub(r"\D", "", str(raw or ""))
    return digits[-6:] if len(digits) >= 6 else digits.zfill(6)


def screen_missing_etfs(v0_codes: Set[str]) -> Dict[str, Any]:
    import akshare as ak  # type: ignore

    df = None
    src = "none"
    err_msgs: List[str] = []

    try:
        sraw = ak.fund_etf_category_sina(symbol="ETF基金")
        if sraw is not None and not sraw.empty:
            print(f"  [Screener] sina cols={list(sraw.columns)} rows={len(sraw)}", flush=True)
            code_col = next((c for c in ("代码", "symbol", "code") if c in sraw.columns), None)
            name_col = next((c for c in ("名称", "name") if c in sraw.columns), None)
            amt_col = next((c for c in ("成交额", "amount") if c in sraw.columns), None)
            px_col = next((c for c in ("最新价", "trade", "close") if c in sraw.columns), None)
            if code_col and name_col and amt_col:
                tmp = pd.DataFrame({
                    "code": sraw[code_col].map(_norm_code6),
                    "name": sraw[name_col].astype(str).str.strip(),
                    "amt_yuan": pd.to_numeric(sraw[amt_col], errors="coerce").fillna(0.0),
                    "price": pd.to_numeric(sraw[px_col], errors="coerce").fillna(0.0) if px_col else 0.0,
                })
                if (tmp["amt_yuan"] > 0).sum() >= 50:
                    df = tmp
                    src = "sina_spot"
    except Exception as exc:
        err_msgs.append(f"sina: {exc}")

    if df is None or df.empty:
        try:
            eraw = ak.fund_etf_spot_em()
            if eraw is not None and not eraw.empty:
                print(f"  [Screener] em cols={list(eraw.columns)} rows={len(eraw)}", flush=True)
                code_col = next((c for c in ("代码", "symbol") if c in eraw.columns), None)
                name_col = next((c for c in ("名称", "name") if c in eraw.columns), None)
                amt_col = next((c for c in ("成交额", "amount") if c in eraw.columns), None)
                px_col = next((c for c in ("最新价", "close") if c in eraw.columns), None)
                if code_col and name_col and amt_col:
                    df = pd.DataFrame({
                        "code": eraw[code_col].map(_norm_code6),
                        "name": eraw[name_col].astype(str).str.strip(),
                        "amt_yuan": pd.to_numeric(eraw[amt_col], errors="coerce").fillna(0.0),
                        "price": pd.to_numeric(eraw[px_col], errors="coerce").fillna(0.0) if px_col else 0.0,
                    })
                    src = "em_spot"
        except Exception as exc:
            err_msgs.append(f"em: {exc}")

    if df is None or df.empty:
        print(f"  [Screener] WARN spot APIs unavailable: {err_msgs}", flush=True)
        return {"source": "unavailable", "errors": err_msgs, "top30_missing": []}

    df = df.drop_duplicates(subset=["code"], keep="first")
    total_etfs = int(len(df))
    rows = []
    for r in df.itertuples(index=False):
        c = str(r.code)
        nm = str(r.name)
        amt_wan = float(r.amt_yuan) / 1e4
        if len(c) != 6 or c in v0_codes:
            continue
        if c.startswith("511") or c.startswith("15900") or BOND_CASH_RE.search(nm):
            continue
        if BROAD_SIZE_RE.search(nm):
            continue
        if NON_CHINA_QDII_RE.search(nm):
            continue
        if amt_wan <= 0:
            continue
        rows.append({
            "code": c,
            "name": nm,
            "spot_amt_wan": round(amt_wan, 1),
            "spot_amt_yi": round(amt_wan / 1e4, 2),
        })

    rows.sort(key=lambda x: x["spot_amt_wan"], reverse=True)
    top30 = rows[:30]
    print(f"  [Screener] OK via {src}: total={total_etfs} etfs, missing_sector_candidates={len(rows)}, top30[0]={top30[0] if top30 else None}", flush=True)
    return {
        "source": src,
        "total_etfs_scanned": total_etfs,
        "missing_filtered_count": len(rows),
        "errors": err_msgs,
        "top30_missing": top30,
    }


# ---------------------------------------------------------------------------
# Module 3: Sequential Full-History Fetch of Curated V2 Candidates
# ---------------------------------------------------------------------------

def _fetch_candidate_full(
    code: str,
    base_date_set: Set[str],
    end_date: str,
) -> Tuple[Optional[pd.DataFrame], str, Dict[str, Any]]:
    import akshare as ak  # type: ignore

    msym = market_prefix(code)
    end_c = end_date.replace("-", "")
    raw_df: Optional[pd.DataFrame] = None
    src = "none"

    # 1) Primary: Sina daily + multiplicative qfq adjustment
    for attempt in range(2):
        try:
            sraw = ak.fund_etf_hist_sina(symbol=msym)
            if sraw is not None and not sraw.empty:
                sdf = pd.DataFrame()
                sdf["dt"] = pd.to_datetime(sraw["date"], errors="coerce")
                for k in ("open", "high", "low", "close"):
                    sdf[k] = pd.to_numeric(sraw[k], errors="coerce")
                sdf["vol"] = pd.to_numeric(sraw["volume"], errors="coerce").fillna(0.0) if "volume" in sraw.columns else 0.0
                if "amount" in sraw.columns:
                    amt_s = pd.to_numeric(sraw["amount"], errors="coerce")
                    sdf["amount"] = amt_s.where(amt_s.notna() & (amt_s > 0), sdf["close"] * sdf["vol"])
                else:
                    sdf["amount"] = sdf["close"] * sdf["vol"]
                sdf = sdf.dropna(subset=["dt", "open", "high", "low", "close"])
                sdf = sdf[sdf["close"] > 0].sort_values("dt").drop_duplicates("dt", keep="last").reset_index(drop=True)

                if not sdf.empty:
                    adj_df, adj_mode = _apply_sina_multiplicative_adj(
                        sdf[["dt", "open", "high", "low", "close"]].assign(volume=sdf["vol"]),
                        msym,
                    )
                    out = pd.DataFrame({
                        "date": sdf["dt"].dt.strftime("%Y-%m-%d"),
                        "code": code,
                        "open": sdf["open"].astype(float),
                        "high": sdf["high"].astype(float),
                        "low": sdf["low"].astype(float),
                        "close": sdf["close"].astype(float),
                        "vol": sdf["vol"].astype(float),
                        "amount": sdf["amount"].astype(float),
                        "pct_chg": adj_df["close"].pct_change() * 100.0,
                    })
                    out = out[out["date"].isin(base_date_set)].reset_index(drop=True)
                    if not out.empty and str(out["date"].max()) >= "2026-12-25":
                        raw_df = out
                        src = f"sina({adj_mode})"
                        break
        except Exception:
            time.sleep(0.5 * (attempt + 1))

    # 2) Fallback: Eastmoney unadjusted (exchange amount + pct_chg)
    if raw_df is None or raw_df.empty or str(raw_df["date"].max()) < "2026-12-25":
        try:
            eraw = ak.fund_etf_hist_em(
                symbol=code, period="daily", start_date="20150101", end_date=end_c, adjust=""
            )
            if eraw is not None and not eraw.empty:
                out = pd.DataFrame({
                    "date": pd.to_datetime(eraw["日期"], errors="coerce").dt.strftime("%Y-%m-%d"),
                    "code": code,
                    "open": pd.to_numeric(eraw["开盘"], errors="coerce"),
                    "high": pd.to_numeric(eraw["最高"], errors="coerce"),
                    "low": pd.to_numeric(eraw["最低"], errors="coerce"),
                    "close": pd.to_numeric(eraw["收盘"], errors="coerce"),
                    "vol": pd.to_numeric(eraw["成交量"], errors="coerce").fillna(0.0) * 100.0,
                    "amount": pd.to_numeric(eraw["成交额"], errors="coerce").fillna(0.0),
                    "pct_chg": pd.to_numeric(eraw["涨跌幅"], errors="coerce"),
                })
                out = out.dropna(subset=["date", "open", "high", "low", "close"])
                out = out[out["close"] > 0].sort_values("date").drop_duplicates("date", keep="last")
                out = out[out["date"].isin(base_date_set)].reset_index(drop=True)
                if not out.empty and str(out["date"].max()) >= "2026-12-25":
                    raw_df = out
                    src = "eastmoney(raw)"
        except Exception:
            pass

    if raw_df is None or raw_df.empty:
        return None, "failed", {"first_date": "", "last_date": "", "n_bars": 0, "avg_amount_60_wan": 0.0}

    # Exact _backward_adjust matching load_raw_snapshot
    raw_df["date"] = pd.to_datetime(raw_df["date"])
    grp = raw_df.set_index("date").sort_index()
    adj_grp = _backward_adjust(grp)

    last60 = adj_grp.tail(60)
    amt_vals = pd.to_numeric(last60["amount"], errors="coerce").fillna(0.0)
    avg60_wan = float(amt_vals.mean()) / 1e4 if len(amt_vals) else 0.0
    # Guard against missing/zero amount column by computing close*vol fallback
    if avg60_wan <= 0.1:
        cv = (pd.to_numeric(last60["close"], errors="coerce").fillna(0.0)
              * pd.to_numeric(last60["vol"], errors="coerce").fillna(0.0))
        avg60_wan = float(cv.mean()) / 1e4

    # 60d vol & ret for universe metadata
    closes_all = adj_grp["close"].to_numpy(dtype=np.float64)
    if len(closes_all) >= 61 and closes_all[-61] > 0:
        ret60 = round((closes_all[-1] / closes_all[-61] - 1.0) * 100.0, 1)
        lr = np.diff(np.log(np.maximum(closes_all[-61:], 1e-8)))
        vol60 = round(float(np.std(lr, ddof=1) * math.sqrt(252.0)), 4)
    else:
        ret60, vol60 = 0.0, 0.0

    meta = {
        "first_date": adj_grp.index[0].strftime("%Y-%m-%d"),
        "last_date": adj_grp.index[-1].strftime("%Y-%m-%d"),
        "n_bars": int(len(adj_grp)),
        "avg_amount_60_wan": round(avg60_wan, 1),
        "vol_60": vol60,
        "ret_60d_pct": ret60,
        "source": src,
    }
    return adj_grp, src, meta


def fetch_all_candidates(
    candidates: List[Dict[str, Any]],
    base_date_set: Set[str],
    end_date: str,
) -> Tuple[Dict[str, pd.DataFrame], List[Dict[str, Any]]]:
    cand_prices: Dict[str, pd.DataFrame] = {}
    records: List[Dict[str, Any]] = []
    print(f"[3/6] Fetching full history sequentially for {len(candidates)} candidate ETFs...", flush=True)
    for idx, spec in enumerate(candidates, 1):
        code = spec["code"]
        df, src, meta = _fetch_candidate_full(code, base_date_set, end_date)
        rec = {**spec, **meta}
        if df is not None and not df.empty:
            cand_prices[code] = df
            print(
                f"  [{idx:2d}/{len(candidates)}] OK {code} {spec['name']:12s} | "
                f"{meta['first_date']}..{meta['last_date']} (n={meta['n_bars']:4d}) | "
                f"avg60={meta['avg_amount_60_wan']:9,.1f}万 | {src}",
                flush=True,
            )
        else:
            print(f"  [{idx:2d}/{len(candidates)}] FAIL {code} {spec['name']}", flush=True)
        records.append(rec)
        time.sleep(0.12)
    print(f"  Fetched {len(cand_prices)}/{len(candidates)} candidates cleanly.", flush=True)
    return cand_prices, records


# ---------------------------------------------------------------------------
# Module 4: Automated Candidate Admission & Anti-Duplication Audit
# ---------------------------------------------------------------------------

def _pair_corr(df_a: pd.DataFrame, df_b: pd.DataFrame) -> Tuple[Optional[float], int]:
    ra = df_a["close"].pct_change()
    rb = df_b["close"].pct_change()
    both = pd.concat([ra.rename("a"), rb.rename("b")], axis=1).dropna()
    both_21 = both[both.index >= pd.Timestamp("2021-01-01")]
    use = both_21 if len(both_21) >= 60 else both
    if len(use) < 30:
        return None, int(len(use))
    c = float(use["a"].corr(use["b"]))
    return (c if math.isfinite(c) else None), int(len(use))


def _max_corr_against_pool(
    cand_df: pd.DataFrame,
    pool_codes: List[str],
    all_prices: Dict[str, pd.DataFrame],
) -> Tuple[float, str, int]:
    best_r, best_c, best_n = -1.0, "", 0
    for oc in pool_codes:
        odf = all_prices.get(oc)
        if odf is None:
            continue
        r, nb = _pair_corr(cand_df, odf)
        if r is not None and r > best_r:
            best_r, best_c, best_n = r, oc, nb
    return best_r, best_c, best_n


def _make_entry(spec: Dict[str, Any], meta: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "code": spec["code"],
        "name": spec["name"],
        "track_target": spec.get("rationale", ""),
        "industry": spec["industry"],
        "vol_60": meta.get("vol_60", 0.0),
        "avg_amount_60": meta.get("avg_amount_60_wan", 0.0),
        "avg_amount_unit": "wan_cny (万元/日，近60交易日均值，口径已统一)",
        "ret_60d_pct": meta.get("ret_60d_pct", 0.0),
        "last_date": meta.get("last_date", ""),
    }


def _date_gap_days(d_old: str, d_new: str) -> int:
    try:
        return (pd.Timestamp(d_old) - pd.Timestamp(d_new)).days
    except Exception:
        return 0


def build_v2_universes(
    universe_v0: List[dict],
    cfg_v0: dict,
    prices_v0: Dict[str, pd.DataFrame],
    cand_prices: Dict[str, pd.DataFrame],
    cand_records: List[Dict[str, Any]],
    v0_stats: Dict[str, Dict[str, Any]],
    illiquid_codes: Set[str],
) -> Dict[str, Any]:
    all_prices = {**prices_v0, **cand_prices}
    v0_map = {str(u["code"]): u for u in universe_v0}
    rec_by_code = {r["code"]: r for r in cand_records}
    base_map = cfg_v0["sector_mapping"]["base"]
    ov_v0 = cfg_v0["sector_mapping"]["code_overrides"]
    sleeve_set = set(str(x) for x in cfg_v0["dual_mainline"]["sleeve"])

    dropped_codes = COMMODITY_FUTURES | illiquid_codes
    core_55 = [copy.deepcopy(u) for u in universe_v0 if str(u["code"]) not in dropped_codes]

    verdicts: Dict[str, Dict[str, Any]] = {}

    def _check_base_ok(r: Dict[str, Any]) -> Optional[str]:
        c = r["code"]
        if c not in cand_prices:
            return "REJECT_DATA(fetch_failed)"
        if r["last_date"] < "2026-12-25" or r["n_bars"] < 80:
            return f"REJECT_DATA(last={r['last_date']},n={r['n_bars']})"
        min_liq = float(r.get("min_liq_wan", 3000.0))
        if r["avg_amount_60_wan"] < min_liq:
            return f"REJECT_LIQ({r['avg_amount_60_wan']:.0f}万<{min_liq:.0f}万)"
        return None

    # --- Build V2_A ---
    u_v2_a: List[dict] = copy.deepcopy(core_55)
    cfg_v2_a = copy.deepcopy(cfg_v0)
    ov_a = cfg_v2_a["sector_mapping"]["code_overrides"]
    a_codes_map: Dict[str, int] = {str(u["code"]): idx for idx, u in enumerate(u_v2_a)}

    # 1) Process replace_a first
    for r in [x for x in cand_records if x["action"] == "replace_a"]:
        c = r["code"]
        old_c = r["replaces"]
        bad = _check_base_ok(r)
        if bad:
            verdicts[c] = {"verdict": bad, "pool": "V2_A", "detail": ""}
            continue
        if old_c not in a_codes_map:
            verdicts[c] = {"verdict": "REJECT_DATA(old_missing)", "pool": "V2_A", "detail": old_c}
            continue
        old_st = v0_stats[old_c]
        corr, nb = _pair_corr(cand_prices[c], prices_v0[old_c])
        hist_gain = _date_gap_days(old_st["first_date"], r["first_date"])
        liq_ok = r["avg_amount_60_wan"] > old_st["avg_amount_60_wan"] * 1.25
        hist_ok = hist_gain > 180
        if liq_ok or hist_ok:
            idx = a_codes_map.pop(old_c)
            u_v2_a[idx] = _make_entry(r, r)
            a_codes_map[c] = idx
            ov_a[c] = r["broad_cat"]
            reason = f"replace {old_c} ({old_st['avg_amount_60_wan']:.0f}万/{old_st['first_date']} -> {r['avg_amount_60_wan']:.0f}万/{r['first_date']}, corr={corr if corr is not None else 'na'})"
            verdicts[c] = {"verdict": "ADMIT_REPLACE", "pool": "V2_A", "detail": reason, "replaces": old_c}
        else:
            verdicts[c] = {
                "verdict": "REJECT_UPGRADE_BAR",
                "pool": "V2_A",
                "detail": f"vs {old_c}: {r['avg_amount_60_wan']:.0f}万 vs {old_st['avg_amount_60_wan']:.0f}万, hist_gain={hist_gain}d, corr={corr}",
            }

    # 2) Process add_a sorted descending by avg_amount_60_wan (highest-liquidity leader wins)
    add_a_list = sorted(
        [x for x in cand_records if x["action"] == "add_a"],
        key=lambda x: x["avg_amount_60_wan"],
        reverse=True,
    )
    for r in add_a_list:
        c = r["code"]
        bad = _check_base_ok(r)
        if bad:
            verdicts[c] = {"verdict": bad, "pool": "V2_A", "detail": ""}
            continue
        cur_codes = [str(u["code"]) for u in u_v2_a]
        max_r, match_c, nb = _max_corr_against_pool(cand_prices[c], cur_codes, all_prices)
        if max_r >= 0.95:
            match_nm = v0_map[match_c]["name"] if match_c in v0_map else rec_by_code.get(match_c, {}).get("name", match_c)
            verdicts[c] = {
                "verdict": f"REJECT_DUP(r={max_r:.3f},vs={match_c})",
                "pool": "V2_A",
                "detail": f"高度重合 {match_c}({match_nm}) n={nb}",
            }
            continue
        u_v2_a.append(_make_entry(r, r))
        a_codes_map[c] = len(u_v2_a) - 1
        ov_a[c] = r["broad_cat"]
        verdicts[c] = {
            "verdict": "ADMIT_NEW",
            "pool": "V2_A",
            "detail": f"max_corr={max_r:.3f} vs {match_c}",
        }

    # --- Build V2_AH (starts from V2_A, then applies replace_hk BEFORE add_hk!) ---
    u_v2_ah: List[dict] = copy.deepcopy(u_v2_a)
    cfg_v2_ah = copy.deepcopy(cfg_v2_a)
    ov_ah = cfg_v2_ah["sector_mapping"]["code_overrides"]
    ah_codes_map: Dict[str, int] = {str(u["code"]): idx for idx, u in enumerate(u_v2_ah)}

    # 3) replace_hk
    for r in [x for x in cand_records if x["action"] == "replace_hk"]:
        c = r["code"]
        old_c = r["replaces"]
        bad = _check_base_ok(r)
        if bad:
            verdicts[c] = {"verdict": bad, "pool": "V2_AH", "detail": ""}
            continue
        if old_c not in ah_codes_map:
            verdicts[c] = {"verdict": "REJECT_DATA(old_missing)", "pool": "V2_AH", "detail": old_c}
            continue
        old_st = v0_stats[old_c]
        corr, nb = _pair_corr(cand_prices[c], prices_v0[old_c])
        hist_gain = _date_gap_days(old_st["first_date"], r["first_date"])
        if r["avg_amount_60_wan"] > old_st["avg_amount_60_wan"] * 1.25 or hist_gain > 180:
            idx = ah_codes_map.pop(old_c)
            u_v2_ah[idx] = _make_entry(r, r)
            ah_codes_map[c] = idx
            ov_ah[c] = r["broad_cat"]
            verdicts[c] = {
                "verdict": "ADMIT_REPLACE",
                "pool": "V2_AH",
                "detail": f"replace {old_c} ({old_st['avg_amount_60_wan']:.0f}万/{old_st['first_date']} -> {r['avg_amount_60_wan']:.0f}万/{r['first_date']}, corr={corr if corr is not None else 'na'})",
                "replaces": old_c,
            }
        else:
            verdicts[c] = {
                "verdict": "REJECT_UPGRADE_BAR",
                "pool": "V2_AH",
                "detail": f"vs {old_c}: {r['avg_amount_60_wan']:.0f}万 vs {old_st['avg_amount_60_wan']:.0f}万, corr={corr}",
            }

    # 4) add_hk descending by avg_amount_60_wan
    add_hk_list = sorted(
        [x for x in cand_records if x["action"] == "add_hk"],
        key=lambda x: x["avg_amount_60_wan"],
        reverse=True,
    )
    for r in add_hk_list:
        c = r["code"]
        bad = _check_base_ok(r)
        if bad:
            verdicts[c] = {"verdict": bad, "pool": "V2_AH", "detail": ""}
            continue
        cur_codes = [str(u["code"]) for u in u_v2_ah]
        max_r, match_c, nb = _max_corr_against_pool(cand_prices[c], cur_codes, all_prices)
        if max_r >= 0.95:
            match_nm = v0_map[match_c]["name"] if match_c in v0_map else rec_by_code.get(match_c, {}).get("name", match_c)
            verdicts[c] = {
                "verdict": f"REJECT_DUP(r={max_r:.3f},vs={match_c})",
                "pool": "V2_AH",
                "detail": f"高度重合 {match_c}({match_nm}) n={nb}",
            }
            continue
        u_v2_ah.append(_make_entry(r, r))
        ah_codes_map[c] = len(u_v2_ah) - 1
        ov_ah[c] = r["broad_cat"]
        verdicts[c] = {
            "verdict": "ADMIT_NEW",
            "pool": "V2_AH",
            "detail": f"max_corr={max_r:.3f} vs {match_c}",
        }

    # Audit broad category counts
    def _cat_counts(univ: List[dict], cfg_u: dict) -> Dict[str, int]:
        bm = cfg_u["sector_mapping"]["base"]
        ov = cfg_u["sector_mapping"]["code_overrides"]
        cnt: Counter[str] = Counter()
        for u in univ:
            cnt[ov.get(str(u["code"]), bm[u["industry"]])] += 1
        return dict(sorted(cnt.items()))

    # Verify D6 sleeve intact
    a_set = {str(u["code"]) for u in u_v2_a}
    ah_set = {str(u["code"]) for u in u_v2_ah}
    assert sleeve_set.issubset(a_set), f"D6 sleeve broken in V2_A: {sleeve_set - a_set}"
    assert sleeve_set.issubset(ah_set), f"D6 sleeve broken in V2_AH: {sleeve_set - ah_set}"

    # Verify every code maps cleanly via sector_mapping
    for lbl, univ, cfg_u in (("V2_A", u_v2_a, cfg_v2_a), ("V2_AH", u_v2_ah, cfg_v2_ah)):
        bm = cfg_u["sector_mapping"]["base"]
        ov = cfg_u["sector_mapping"]["code_overrides"]
        for u in univ:
            _ = ov.get(str(u["code"]), bm[u["industry"]])

    return {
        "core_55": core_55,
        "universe_v2_a": u_v2_a,
        "cfg_v2_a": cfg_v2_a,
        "universe_v2_ah": u_v2_ah,
        "cfg_v2_ah": cfg_v2_ah,
        "verdicts": verdicts,
        "cat_counts_v2_a": _cat_counts(u_v2_a, cfg_v2_a),
        "cat_counts_v2_ah": _cat_counts(u_v2_ah, cfg_v2_ah),
    }


# ---------------------------------------------------------------------------
# Module 5: Superset Precomputation & Exact `build_subset_world`
# ---------------------------------------------------------------------------

def precompute_superset(
    prices_superset: Dict[str, pd.DataFrame],
    base_all_dates: List[str],
    workers: int,
) -> Dict[str, Any]:
    codes = sorted(prices_superset.keys())
    n, m = len(base_all_dates), len(codes)
    code_to_col = {c: j for j, c in enumerate(codes)}
    date_pos = {d: i for i, d in enumerate(base_all_dates)}

    close_m = np.full((n, m), np.nan, dtype=np.float64)
    open_m = np.full((n, m), np.nan, dtype=np.float64)
    high_m = np.full((n, m), np.nan, dtype=np.float64)
    low_m = np.full((n, m), np.nan, dtype=np.float64)
    first_valid = np.full(m, -1, dtype=np.int32)

    own_idx_list: List[Tuple[int, np.ndarray, np.ndarray]] = []
    for j, c in enumerate(codes):
        f = prices_superset[c]
        if f is None or f.empty:
            continue
        ds = [d.strftime("%Y-%m-%d") for d in f.index]
        pos = np.array([date_pos[d] for d in ds], dtype=np.int32)
        c_arr = f["close"].to_numpy(dtype=np.float64)
        close_m[pos, j] = c_arr
        open_m[pos, j] = f["open"].to_numpy(dtype=np.float64)
        high_m[pos, j] = f["high"].to_numpy(dtype=np.float64)
        low_m[pos, j] = f["low"].to_numpy(dtype=np.float64)
        fv = np.flatnonzero(np.isfinite(close_m[:, j]))
        if len(fv):
            first_valid[j] = int(fv[0])
        own_idx_list.append((j, pos, c_arr))

    t0 = time.time()
    a3_m = np.full((n, m), np.nan, dtype=np.float64)
    modwt_m = np.full((n, m), np.nan, dtype=np.float64)
    w_tasks = [(j, codes[j], c_arr) for j, _, c_arr in own_idx_list]
    pos_by_j = {j: pos for j, pos, _ in own_idx_list}
    with mp.Pool(processes=workers) as pool:
        for j, a3_own, mod_own in pool.map(_wavelet_worker, w_tasks, chunksize=1):
            pos = pos_by_j[j]
            a3_m[pos, j] = a3_own
            modwt_m[pos, j] = mod_own
    print(f"  [Superset] Wavelet A3+MODWT done for {m} ETFs in {time.time()-t0:.1f}s", flush=True)

    t1 = time.time()
    z_m = compute_z_wavelet_grid(close_m)
    print(f"  [Superset] z_wavelet done for {m} ETFs in {time.time()-t1:.1f}s", flush=True)

    # Incremental CChan(trigger_step=True) + ATR14
    t2 = time.time()
    atr14_pct = np.full((n, m), np.nan, dtype=np.float64)
    zs_pos = np.full((n, m), 2, dtype=np.int8)
    bi_dir = np.zeros((n, m), dtype=np.int8)
    seg_dir = np.zeros((n, m), dtype=np.int8)
    div_bear = np.zeros((n, m), dtype=bool)
    div_bull = np.zeros((n, m), dtype=bool)
    bsp_side = np.zeros((n, m), dtype=np.int8)
    bsp_age = np.full((n, m), 999, dtype=np.int16)
    chan_score = np.zeros((n, m), dtype=np.float64)

    c_tasks = []
    pos_map_c: Dict[int, np.ndarray] = {}
    for j, c in enumerate(codes):
        f = prices_superset[c]
        if f is None or f.empty:
            continue
        f_sub = f[f.index >= pd.Timestamp("2020-01-01")]
        if f_sub.empty:
            continue
        ds = [d.strftime("%Y-%m-%d") for d in f_sub.index]
        pos = np.array([date_pos[d] for d in ds], dtype=np.int32)
        pos_map_c[j] = pos
        c_tasks.append((
            j, c, ds,
            f_sub["open"].to_numpy(dtype=np.float64),
            f_sub["high"].to_numpy(dtype=np.float64),
            f_sub["low"].to_numpy(dtype=np.float64),
            f_sub["close"].to_numpy(dtype=np.float64),
            f_sub["vol"].to_numpy(dtype=np.float64),
        ))

    with mp.Pool(processes=workers) as pool:
        for res in pool.map(_chan_worker, c_tasks, chunksize=1):
            j, a14, zp, bd, sd_, dbr, dbl, bs, ba, sc = res
            p = pos_map_c[j]
            atr14_pct[p, j] = a14
            zs_pos[p, j] = zp
            bi_dir[p, j] = bd
            seg_dir[p, j] = sd_
            div_bear[p, j] = dbr
            div_bull[p, j] = dbl
            bsp_side[p, j] = bs
            bsp_age[p, j] = ba
            chan_score[p, j] = sc
    print(f"  [Superset] Incremental CChan done for {len(c_tasks)} ETFs in {time.time()-t2:.1f}s", flush=True)

    bull_shield = (zs_pos == 1) & (~div_bear) & ~((bsp_side == -1) & (bsp_age <= 8))
    bear_warn = ((bsp_side == -1) & (bsp_age <= 5)) | div_bear | ((zs_pos == -1) & (bi_dir == -1))
    broken_down = (zs_pos == -1) & (seg_dir == -1) & ~((bsp_side == 1) & (bsp_age <= 10)) & (~div_bull)

    return {
        "dates": base_all_dates,
        "codes": codes,
        "code_to_col": code_to_col,
        "close": close_m,
        "open": open_m,
        "high": high_m,
        "low": low_m,
        "first_valid": first_valid,
        "a3": a3_m,
        "modwt": modwt_m,
        "z": z_m,
        "chan": {
            "atr14_pct": atr14_pct,
            "zs_pos": zs_pos,
            "bi_dir": bi_dir,
            "seg_dir": seg_dir,
            "div_bear": div_bear,
            "div_bull": div_bull,
            "bsp_side": bsp_side,
            "bsp_age": bsp_age,
            "chan_score": chan_score,
            "bull_shield": bull_shield,
            "bear_warn": bear_warn,
            "broken_down": broken_down,
        },
    }


def build_subset_world(
    subset_universe: List[dict],
    cfg: dict,
    superset: Dict[str, Any],
    calendar: List[str],
) -> Tuple[Dict[str, Any], Dict[str, np.ndarray]]:
    """Exact mirror of `build_etf_main_world` post-wavelet steps on any ETF subset."""
    all_dates = superset["dates"]
    c2c = superset["code_to_col"]
    codes = [str(x["code"]) for x in subset_universe]
    names = [str(x["name"]) for x in subset_universe]
    idx = np.array([c2c[c] for c in codes], dtype=np.int32)
    n, m = len(all_dates), len(codes)

    close_m = superset["close"][:, idx]
    open_m = superset["open"][:, idx]
    high_m = superset["high"][:, idx]
    low_m = superset["low"][:, idx]
    first_valid = superset["first_valid"][idx].copy()
    a3_m = superset["a3"][:, idx]
    modwt_m = superset["modwt"][:, idx]
    z_m = superset["z"][:, idx]

    sub_chan = {k: v[:, idx] for k, v in superset["chan"].items()}

    # Weekly rebalance calendar mask
    cal_pos = {d: i for i, d in enumerate(calendar)}
    weekly = np.zeros(n, dtype=bool)
    for i, d in enumerate(all_dates):
        k = cal_pos.get(d)
        if k is None or k + 1 >= len(calendar):
            raise RuntimeError(f"Trading calendar missing next day after {d}")
        weekly[i] = pd.Timestamp(d).isocalendar()[:2] != pd.Timestamp(calendar[k + 1]).isocalendar()[:2]

    # Factor ranks (exact mirror)
    k_z = float(cfg["z_confirm"]["k"])
    ewm_raw = np.full((n, m), np.nan, dtype=np.float64)
    mom_raw = np.full((n, m), np.nan, dtype=np.float64)
    vol_raw = np.full((n, m), np.nan, dtype=np.float64)
    for j in range(m):
        valid = np.flatnonzero(np.isfinite(close_m[:, j]))
        if len(valid) == 0:
            continue
        c = close_m[valid, j]
        mom = np.full(len(c), np.nan, dtype=np.float64)
        if len(c) > 20:
            mom[20:] = c[20:] / c[:-20] - 1.0
        ewm = ewm_span_adjusted(mom, 10)
        zz = z_m[valid, j]
        ewm = ewm + np.where(np.isfinite(zz) & (zz >= 0.0), k_z * np.nan_to_num(zz), 0.0)
        ewm_raw[valid, j] = ewm
        mom_raw[valid, j] = rolling_mean(mom, 8, 1)
        vol_raw[valid, j] = rolling_mean(-modwt_m[valid, j], 20, 10)

    ewm_rank = np.full((n, m), np.nan, dtype=np.float64)
    def_rank = np.full((n, m), np.nan, dtype=np.float64)
    for i in range(n):
        ewm_rank[i] = pct_rank(ewm_raw[i])
        r1 = pct_rank(mom_raw[i])
        r2 = pct_rank(vol_raw[i])
        raw = np.where(np.isfinite(r1) & np.isfinite(r2), 0.5 * r1 + 0.5 * r2, np.nan)
        def_rank[i] = pct_rank(raw)

    # Sector mapping
    base_map = cfg["sector_mapping"]["base"]
    overrides = cfg["sector_mapping"]["code_overrides"]
    categories = [overrides.get(u["code"], base_map[u["industry"]]) for u in subset_universe]

    # Regime state machine (exact mirror)
    feat = cfg["features"]
    reg = cfg["regime"]
    sd, vw = int(feat["slope_days"]), int(feat["vol_window"])
    pw, pmin = int(feat["persistence_window"]), int(feat["persistence_min_periods"])

    slope = np.full((n, m), np.nan, dtype=np.float64)
    norm_slope = np.full((n, m), np.nan, dtype=np.float64)
    vol = np.full((n, m), np.nan, dtype=np.float64)
    persist = np.full((n, m), np.nan, dtype=np.float64)
    for j in range(m):
        positive = np.zeros(n, dtype=np.float64)
        delta = np.full(n, np.nan, dtype=np.float64)
        col = a3_m[:, j]
        for i in range(n):
            if i >= sd and np.isfinite(col[i]) and np.isfinite(col[i - sd]):
                slope[i, j] = col[i] - col[i - sd]
            if i >= 1 and np.isfinite(col[i]) and np.isfinite(col[i - 1]):
                delta[i] = col[i] - col[i - 1]
            if np.isfinite(slope[i, j]) and slope[i, j] > 0.0:
                positive[i] = 1.0
            samp = delta[max(i + 1 - vw, 0) : i + 1]
            if int(np.isfinite(samp).sum()) >= 10:
                vol[i, j] = _sample_std(samp)
            ps = max(i + 1 - pw, 0)
            if i + 1 - ps >= pmin:
                persist[i, j] = float(positive[ps : i + 1].sum()) / (i + 1 - ps)
            if np.isfinite(slope[i, j]) and np.isfinite(vol[i, j]):
                norm_slope[i, j] = slope[i, j] / max(vol[i, j], 1e-8)

    groups: Dict[str, List[int]] = {}
    for j, cat in enumerate(categories):
        groups.setdefault(cat, []).append(j)

    breadth = np.full(n, np.nan, dtype=np.float64)
    trend = np.full(n, np.nan, dtype=np.float64)
    gvol = np.full(n, np.nan, dtype=np.float64)
    gpersist = np.full(n, np.nan, dtype=np.float64)
    disp = np.zeros(n, dtype=np.float64)
    for i in range(n):
        bs, ts, vs, ps, ans = [], [], [], [], []
        for js in groups.values():
            valid = [j for j in js if np.isfinite(slope[i, j]) and np.isfinite(norm_slope[i, j])]
            if len(valid) < 2:
                continue
            ss = np.array([slope[i, j] for j in valid])
            ns = np.array([norm_slope[i, j] for j in valid])
            vv = np.array([vol[i, j] for j in valid])
            pp = np.array([persist[i, j] for j in valid])
            bs.append(2.0 * float(np.sum(ss > 0.0)) / len(ss) - 1.0)
            ts.append(_median(ns))
            if np.isfinite(vv).any():
                vs.append(_median(vv))
            if np.isfinite(pp).any():
                ps.append(_median(pp))
            ans.append(_median(ns))
        if bs:
            breadth[i] = float(np.mean(bs))
        if ts:
            trend[i] = float(np.mean(ts))
        if vs:
            gvol[i] = _median(vs)
        if ps:
            gpersist[i] = float(np.mean(ps))
        if len(ans) >= 2:
            disp[i] = _sample_std(ans)

    rw, mp_ = int(reg["rolling_window"]), int(reg["min_periods"])
    breadth_rank = np.full(n, np.nan, dtype=np.float64)
    vol_rank = np.full(n, np.nan, dtype=np.float64)
    disp_rank = np.full(n, np.nan, dtype=np.float64)
    score = np.full(n, np.nan, dtype=np.float64)
    for i in range(n):
        b = _lagged_hist_rank(breadth, i, rw, mp_)
        t = _lagged_hist_rank(trend, i, rw, mp_)
        p = _lagged_hist_rank(gpersist, i, rw, mp_)
        v = _lagged_hist_rank(gvol, i, rw, mp_)
        d = _lagged_hist_rank(disp, i, rw, mp_)
        breadth_rank[i] = b
        vol_rank[i] = 1.0 - v if np.isfinite(v) else np.nan
        disp_rank[i] = 1.0 - d if np.isfinite(d) else np.nan
        parts = [b, t, p, vol_rank[i], disp_rank[i]]
        if all(np.isfinite(x) for x in parts):
            score[i] = float(np.mean(parts))
    score_pct = np.array([_current_hist_rank(score, i, rw, mp_) for i in range(n)])
    stress = np.where(np.isfinite(vol_rank) & np.isfinite(disp_rank), 0.5 * (vol_rank + disp_rank), np.nan)

    states: List[str] = []
    cur_state, up, down = "transition", 0, 0
    for i in range(n):
        flag = 0
        if np.isfinite(score_pct[i]) and np.isfinite(breadth_rank[i]) and np.isfinite(stress[i]):
            if (
                score_pct[i] >= float(reg["score_bull_pct"])
                and breadth_rank[i] >= float(reg["breadth_weak_pct"])
                and stress[i] <= float(reg["stress_high_pct"])
            ):
                flag = 1
            elif score_pct[i] <= float(reg["score_bear_pct"]) or (
                breadth_rank[i] <= float(reg["breadth_weak_pct"]) and stress[i] >= float(reg["stress_high_pct"])
            ):
                flag = -1
        if flag > 0:
            up += 1
            down = 0
            if up >= int(reg["confirm_days"]):
                cur_state = "bull"
        elif flag < 0:
            down += 1
            up = 0
            if down >= int(reg["confirm_days"]):
                cur_state = "bear"
        else:
            up = down = 0
            cur_state = "transition"
        states.append(cur_state)

    # M9a2 mainline crash latch
    mom20_g = np.full((n, m), np.nan, dtype=np.float64)
    ret5_g = np.full((n, m), np.nan, dtype=np.float64)
    for i in range(n):
        ok_i = np.isfinite(close_m[i]) & (close_m[i] > 0.0)
        if i >= 5:
            ok5 = ok_i & np.isfinite(close_m[i - 5]) & (close_m[i - 5] > 0.0)
            ret5_g[i, ok5] = close_m[i, ok5] / close_m[i - 5, ok5] - 1.0
        if i >= 20:
            ok20 = ok_i & np.isfinite(close_m[i - 20]) & (close_m[i - 20] > 0.0)
            mom20_g[i, ok20] = close_m[i, ok20] / close_m[i - 20, ok20] - 1.0

    mc = cfg["mainline_crash"]
    sma_w = max(int(mc["sma_window"]), 1)
    moms5_g = np.full((n, m), np.nan, dtype=np.float64)
    for j in range(m):
        moms5_g[:, j] = rolling_mean(mom20_g[:, j], sma_w, 1)

    all_cats = sorted(set(categories))
    cat_members_all = [[j for j in range(m) if categories[j] == cat] for cat in all_cats]
    ncat = len(all_cats)
    med20 = np.full((ncat, n), np.nan, dtype=np.float64)
    med_main = np.full((ncat, n), np.nan, dtype=np.float64)
    for i in range(n):
        for k, js in enumerate(cat_members_all):
            v20 = mom20_g[i, js]
            v20 = v20[np.isfinite(v20)]
            if len(v20) >= 2:
                med20[k, i] = _median(v20)
            vm = moms5_g[i, js]
            vm = vm[np.isfinite(vm)]
            if len(vm) >= 2:
                med_main[k, i] = _median(vm)

    identity = np.full(n, -1, dtype=np.int32)
    for i in range(n):
        best_k, best_v = -1, -np.inf
        for k in range(ncat):
            v = med_main[k, i]
            if np.isfinite(v) and v > best_v:
                best_k, best_v = k, float(v)
        identity[i] = best_k

    incr = np.zeros((ncat, n), dtype=np.float64)
    inc_w = max(int(mc["inc_window"]), 1)
    for k in range(ncat):
        col = np.where(identity == k, 1.0, 0.0)
        incr[k] = rolling_mean(col, inc_w, 1)

    prod_latch = np.zeros(n, dtype=bool)
    latch_start = str(mc["latch_start"])
    start_i = int(np.searchsorted(all_dates, latch_start, side="left"))
    sstar: Optional[int] = None
    cur_thr = float(mc["cur_thr"])
    drop_thr = float(mc["drop_thr"])
    inc_thr = float(mc["inc_thr"])
    rec_thr = float(mc["recover"])
    peak_w = int(mc["peak_window"])
    for i in range(start_i, n):
        if sstar is not None:
            v = med20[sstar, i]
            if np.isfinite(v) and v >= rec_thr:
                sstar = None
        else:
            best_k, best_inc = None, -np.inf
            for k in range(ncat):
                v = med20[k, i]
                if not (np.isfinite(v) and v < cur_thr):
                    continue
                seg = med20[k, max(0, i - peak_w) : i]
                seg = seg[np.isfinite(seg)]
                if not (len(seg) and float(np.max(seg)) - v > drop_thr):
                    continue
                if not (np.isfinite(incr[k, i]) and incr[k, i] >= inc_thr):
                    continue
                if incr[k, i] > best_inc:
                    best_k, best_inc = k, float(incr[k, i])
            if best_k is not None:
                sstar = best_k
        prod_latch[i] = sstar is not None

    # DME-2 dual mainline
    dm = cfg["dual_mainline"]
    sleeve_set = set(str(x) for x in dm["sleeve"])
    sleeve_idx = np.array([j for j, c in enumerate(codes) if c in sleeve_set], dtype=np.int32)
    cat_clean = [
        [j for j in range(m) if categories[j] == cat and codes[j] not in sleeve_set]
        for cat in all_cats
    ]
    cat_clean = [js for js in cat_clean if js]

    g_slow = np.full(n, np.nan, dtype=np.float64)
    g_fast = np.full(n, np.nan, dtype=np.float64)
    d_slow = np.full(n, np.nan, dtype=np.float64)
    d_fast = np.full(n, np.nan, dtype=np.float64)
    d20 = np.full(n, np.nan, dtype=np.float64)
    for i in range(n):
        bs, bf = -np.inf, -np.inf
        for js in cat_clean:
            vs = moms5_g[i, js]
            vs = vs[np.isfinite(vs)]
            if len(vs) >= 2:
                med = _median(vs)
                if med > bs:
                    bs = med
            vf = ret5_g[i, js]
            vf = vf[np.isfinite(vf)]
            if len(vf) >= 2:
                med = _median(vf)
                if med > bf:
                    bf = med
        if np.isfinite(bs):
            g_slow[i] = bs
        if np.isfinite(bf):
            g_fast[i] = bf

        ds = moms5_g[i, sleeve_idx]
        ds = ds[np.isfinite(ds)]
        if len(ds) >= 2:
            d_slow[i] = _median(ds)
        df_ = ret5_g[i, sleeve_idx]
        df_ = df_[np.isfinite(df_)]
        if len(df_) >= 2:
            d_fast[i] = _median(df_)
        d2 = mom20_g[i, sleeve_idx]
        d2 = d2[np.isfinite(d2)]
        if len(d2) >= 2:
            d20[i] = _median(d2)

    x_slow = np.where(np.isfinite(g_slow) & np.isfinite(d_slow), g_slow - d_slow, np.nan)
    override_ok = (
        np.isfinite(d_fast) & np.isfinite(g_fast) & (d_fast > g_fast) & (d_fast > 0.0) & np.isfinite(d_slow) & (d_slow <= 0.05)
    )

    d_crash = np.zeros(n, dtype=bool)
    in_d = False
    for i in range(n):
        if in_d:
            if np.isfinite(d20[i]) and d20[i] >= -0.02:
                in_d = False
        elif np.isfinite(d20[i]) and d20[i] < -0.05:
            seg = d20[max(0, i - 10) : i]
            seg = seg[np.isfinite(seg)]
            if len(seg) and float(np.max(seg)) - d20[i] > 0.15:
                in_d = True
        d_crash[i] = in_d

    theta_hi = float(dm["theta_hi"])
    theta_lo = float(dm["theta_lo"])
    dm_confirm = int(dm["confirm"])
    daily_def = bool(dm["daily_defense"])

    dual_modes: List[str] = []
    sticky: Optional[str] = None
    run_cnt = 0
    last_sig = "none"
    last_mode = "prod"
    for i in range(n):
        if d_crash[i]:
            mode = "cash"
            sticky = None
            run_cnt = 0
            last_sig = "none"
            last_mode = "prod"
        elif prod_latch[i]:
            if sticky is None:
                sticky = "defense" if bool(override_ok[i]) else "cash"
            mode = sticky
        else:
            sticky = None
            if states[i] == "transition":
                x = x_slow[i]
                if np.isfinite(x) and x > theta_hi:
                    sig = "growth"
                elif daily_def and np.isfinite(x) and x < -theta_lo and np.isfinite(d_slow[i]) and d_slow[i] <= 0.05:
                    sig = "defense"
                else:
                    sig = "prod"
                if sig == "prod":
                    mode = "prod"
                    run_cnt = 0
                    last_sig = "none"
                elif sig != last_sig:
                    last_sig = sig
                    run_cnt = 1
                    mode = last_mode
                else:
                    run_cnt += 1
                    mode = sig if run_cnt >= dm_confirm else last_mode
                last_mode = mode
            else:
                mode = "prod"
                run_cnt = 0
                last_sig = "none"
                last_mode = "prod"
        dual_modes.append(mode)

    pit = int(dm["pit_min_listing_days"])
    world = {
        "codes": codes,
        "names": names,
        "categories": categories,
        "dates": all_dates,
        "close": close_m,
        "open": open_m,
        "high": high_m,
        "low": low_m,
        "first_valid": first_valid,
        "weekly": weekly,
        "ewm_rank": ewm_rank,
        "def_rank": def_rank,
        "states": states,
        "dual_modes": dual_modes,
        "sleeve_idx": sleeve_idx,
        "sleeve_mask": np.isin(np.arange(m), sleeve_idx),
        "pit": pit,
        "cfg": cfg,
    }
    return world, sub_chan


def _masked_world(world: Dict[str, Any], exclude_codes: Set[str]) -> Dict[str, Any]:
    w2 = dict(world)
    fv = world["first_valid"].copy()
    for j, c in enumerate(world["codes"]):
        if c in exclude_codes:
            fv[j] = -1
    w2["first_valid"] = fv
    return w2


def _state_counts(states: List[str], dates: List[str], s: str = START_DATE, e: str = "2026-12-31") -> Dict[str, int]:
    cnt: Counter[str] = Counter()
    for d, st in zip(dates, states):
        if s <= d <= e:
            cnt[st] += 1
    return {"bull": int(cnt["bull"]), "transition": int(cnt["transition"]), "bear": int(cnt["bear"])}


def _strip_dd(m: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(m)
    out.pop("dd_series", None)
    return out


# ---------------------------------------------------------------------------
# Module 6: Markdown Report Renderer (Pure Text, NO HTML)
# ---------------------------------------------------------------------------

def _fmt_row(lbl: str, m: Dict[str, Any], mj: Dict[str, Any], mo: Dict[str, Any]) -> str:
    return (
        f"| {lbl} | `{m['total_return_pct']:+.2f}%` | `{m['cagr_pct']:+.2f}%` | "
        f"`{m['max_drawdown_pct']:.2f}%` | `{m['sharpe']:.3f}` | `{m['calmar']:.2f}` | "
        f"`{m['ann_turnover_x']:.1f}×` | `{mj['total_return_pct']:+.2f}%` | `{mo['total_return_pct']:+.2f}%` |"
    )


def render_markdown_report(data: Dict[str, Any]) -> str:
    lines: List[str] = [
        "# ETF 池冷门/商品期货剔除检验 & V2 池扩容审计报告",
        "",
        f"- **生成时间（CST）**：`{data['generated_at_cst']}`",
        f"- **回测区间**：`2022-01-04 ~ {data['end_date']}`（`{data['trading_days']}` 交易日；盲测 `2026-11-04 ~ {data['end_date']}`）",
        f"- **校验门槛（V0 `build_subset_world` Parity）**：Gate 0 (`22-01~26-10`) `B1 Close={data['parity']['b1_oct29']:+.2f}%`（ref `+335.34%`），"
        f"全期 `B1 Close={data['parity']['b1_full']:+.2f}%`（ref `+325.35%`），`M3 Close={data['parity']['m3_full']:+.2f}%`（ref `+327.34%`），**PASS**。",
        f"- **核心前提**：原快照 `data/etf_main_snapshot.tar.gz` **未被覆盖**；本报告纯文字输出（无 HTML）；所有新增 ETF 严格遵守上市满 `60` 个交易日 PIT 规则与因果小波/`CChan` 特征。",
        "",
        "---",
        "",
        "## 一、原 75 只池（V0）归因审计：豆粕/商品期货与 17 只低流动性 ETF 到底贡献了多少？",
        "",
        "口径说明：`pnl_pct` 为占初始本金（1.0）的**精确收益贡献（含手续费/滑点，全部 ETF 之和 = 策略总收益）**；"
        "`add_ret_pp` 为逐日加权净收益率代数和。",
        "",
        "### 1.1 非黄金商品期货 ETF（`159985` 豆粕 / `159981` 能化 / `159980` 有色大成）",
        "",
        "| 分组 / 代码 | 60日均额 | B1 5Y 贡献 | B1 5Y 持有日(买/止) | B1 06~12 贡献 | M3 5Y 贡献 | M3 5Y 持有日(买/止) | M3 06~12 贡献 |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    a_b1 = data["v0_attribution"]["B1"]
    a_m3 = data["v0_attribution"]["M3"]
    v0_st = data["v0_etf_stats"]

    def _find_row(rows: List[Dict[str, Any]], code: str) -> Dict[str, Any]:
        for r in rows:
            if r["code"] == code:
                return r
        return {"pnl_pct": 0.0, "hold_days": 0, "buy_entries": 0, "stop_exits": 0}

    for c, nm in [("159985", "豆粕ETF华夏"), ("159981", "能源化工ETF建信"), ("159980", "有色ETF大成")]:
        b_f = _find_row(a_b1["full"], c)
        b_j = _find_row(a_b1["since_june"], c)
        m_f = _find_row(a_m3["full"], c)
        m_j = _find_row(a_m3["since_june"], c)
        amt = v0_st.get(c, {}).get("avg_amount_60_wan", 0.0)
        lines.append(
            f"| `{c}` {nm} | `{amt:,.0f}万` | `{b_f['pnl_pct']:+.2f}%` | `{b_f['hold_days']}d ({b_f['buy_entries']}/{b_f['stop_exits']})` | "
            f"`{b_j['pnl_pct']:+.2f}%` | `{m_f['pnl_pct']:+.2f}%` | `{m_f['hold_days']}d ({m_f['buy_entries']}/{m_f['stop_exits']})` | `{m_j['pnl_pct']:+.2f}%` |"
        )
    cb1, cb1j = a_b1["commodity_summary_full"], a_b1["commodity_summary_june"]
    cm3, cm3j = a_m3["commodity_summary_full"], a_m3["commodity_summary_june"]
    lines.append(
        f"| **3只期货合计** | — | **`{cb1['pnl_pct']:+.2f}%`** | `{cb1['hold_days_sum']}d ({cb1['buy_entries_sum']}/{cb1['stop_exits_sum']})` | "
        f"**`{cb1j['pnl_pct']:+.2f}%`** | **`{cm3['pnl_pct']:+.2f}%`** | `{cm3['hold_days_sum']}d ({cm3['buy_entries_sum']}/{cm3['stop_exits_sum']})` | **`{cm3j['pnl_pct']:+.2f}%`** |"
    )

    ib1, ib1j = a_b1["illiquid_summary_full"], a_b1["illiquid_summary_june"]
    im3, im3j = a_m3["illiquid_summary_full"], a_m3["illiquid_summary_june"]
    lines += [
        "",
        "### 1.2 17 只低流动性僵尸 ETF（`avg60 < 2000万/日`，不含 D6 防御袖套）",
        "",
        f"- **合计（17 只）**：B1 5Y **`{ib1['pnl_pct']:+.2f}%`**（`{ib1['hold_days_sum']}` 持有日，06~12 `{ib1j['pnl_pct']:+.2f}%`）；"
        f"M3 5Y **`{im3['pnl_pct']:+.2f}%`**（`{im3['hold_days_sum']}` 持有日，06~12 `{im3j['pnl_pct']:+.2f}%`）。",
        "",
        "| 低流动性 Top5 (按 B1 5Y 贡献) | 60日均额 | B1 5Y 贡献 | B1 持有日 | M3 5Y 贡献 | M3 持有日 |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for r in ib1["items"][:5]:
        mr = _find_row(a_m3["full"], r["code"])
        amt = v0_st.get(r["code"], {}).get("avg_amount_60_wan", 0.0)
        lines.append(
            f"| `{r['code']}` {r['name']} | `{amt:,.0f}万` | `{r['pnl_pct']:+.2f}%` | `{r['hold_days']}d` | `{mr['pnl_pct']:+.2f}%` | `{mr['hold_days']}d` |"
        )

    lines += [
        "",
        "### 1.3 V0 全池 Top 10 盈利贡献 & Bottom 5 拖累（B1 5Y，附 M3 对比）",
        "",
        "| 排名 | 代码名称 | B1 5Y `pnl_pct` | B1 持有日 | M3 5Y `pnl_pct` | M3 持有日 |",
        "| --- | --- | ---: | ---: | ---: | ---: |",
    ]
    for k, r in enumerate(a_b1["full"][:10], 1):
        mr = _find_row(a_m3["full"], r["code"])
        lines.append(f"| Top {k} | `{r['code']}` {r['name']} | `{r['pnl_pct']:+.2f}%` | `{r['hold_days']}d` | `{mr['pnl_pct']:+.2f}%` | `{mr['hold_days']}d` |")
    for k, r in enumerate(a_b1["full"][-5:], 1):
        mr = _find_row(a_m3["full"], r["code"])
        lines.append(f"| Bot {k} | `{r['code']}` {r['name']} | `{r['pnl_pct']:+.2f}%` | `{r['hold_days']}d` | `{mr['pnl_pct']:+.2f}%` | `{mr['hold_days']}d` |")

    # Section 2: Removal + V2 Pool Experiment Matrix
    lines += [
        "",
        "---",
        "",
        "## 二、全池消融对比：去豆粕 / 去商品期货 / 去僵尸 / V2 扩容（`V0` → `V1` → `V2`）",
        "",
        "注：`*_mask` 仅从选股池屏蔽（保留原 V0 因子分位与择时）；`*_full` 与 `V2_*` **全量重算**截面排名、11大类择时投票、`M9a2` 与 `DME-2`。",
        "",
        "### 2.1 `14:57 Close` 主口径（B1 vs B1+M3）",
        "",
        "| 池子 | 策略 | 5Y总收益 | CAGR | MaxDD | Sharpe | Calmar | 年换手 | 26-06~12 | 11-04~12-31盲测 |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    exps = data["experiments"]
    order = ["V0", "V1a_mask", "V1a_full", "V1b_mask", "V1b_full", "V1c_mask", "V1c_full", "V2_A", "V2_AH"]
    pool_labels = {
        "V0": "V0 (原75只)",
        "V1a_mask": "V1a_mask (去豆粕)",
        "V1a_full": "V1a_full (去豆粕·重算)",
        "V1b_mask": "V1b_mask (去3期货)",
        "V1b_full": "V1b_full (去3期货·重算)",
        "V1c_mask": "V1c_mask (去期货+17死水)",
        "V1c_full": "V1c_full (55只·重算)",
        "V2_A": "V2_A (纯A股升级)",
        "V2_AH": "V2_AH (A+港股核心)",
    }
    for pk in order:
        ev = exps[pk]
        for sk in ("B1", "M3"):
            d_c = ev["close"][sk]
            lines.append(_fmt_row(f"{pool_labels[pk]} ({ev['size']}只) | **{sk}**", d_c["full"], d_c["since_june"], d_c["blind_oos"]))

    lines += [
        "",
        "### 2.2 `T+1 Open` 压力口径（B1 vs B1+M3）",
        "",
        "| 池子 | 策略 | 5Y总收益 | CAGR | MaxDD | Sharpe | Calmar | 年换手 | 26-06~12 | 11-04~12-31盲测 |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for pk in order:
        ev = exps[pk]
        for sk in ("B1", "M3"):
            d_o = ev["next_open"][sk]
            lines.append(_fmt_row(f"{pool_labels[pk]} ({ev['size']}只) | **{sk}**", d_o["full"], d_o["since_june"], d_o["blind_oos"]))

    lines += [
        "",
        "### 2.3 分年度收益（`14:57 Close`）",
        "",
        "| 池子 / 策略 | 2022 | 2023 | 2024 | 2025 | 2026 |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for pk in ["V0", "V1a_full", "V1b_full", "V1c_mask", "V1c_full", "V2_A", "V2_AH"]:
        for sk in ("B1", "M3"):
            yr = exps[pk]["close"][sk]["full"]["yearly_returns_pct"]
            lines.append(
                f"| {pool_labels[pk]} · `{sk}` | `{yr.get('2022',0):+.2f}%` | `{yr.get('2023',0):+.2f}%` | "
                f"`{yr.get('2024',0):+.2f}%` | `{yr.get('2025',0):+.2f}%` | `{yr.get('2026',0):+.2f}%` |"
            )

    # Section 3: Broad Category Counts & Regime Day Shifts
    lines += [
        "",
        "---",
        "",
        "## 三、11 大类覆盖度与择时状态漂移（为何纯剔除 17 只会损伤择时投票？）",
        "",
        "| 大类名称 | V0 (75) | V1c_full (55) | V2_A | V2_AH |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    all_cats = sorted(set(data["cat_counts"]["V0"]) | set(data["cat_counts"]["V2_AH"]))
    for cat in all_cats:
        c0 = data["cat_counts"]["V0"].get(cat, 0)
        c1 = data["cat_counts"]["V1c_full"].get(cat, 0)
        ca = data["cat_counts"]["V2_A"].get(cat, 0)
        ch = data["cat_counts"]["V2_AH"].get(cat, 0)
        warn = " ⚠️(`<2` 失效)" if c1 < 2 else ""
        lines.append(f"| {cat} | `{c0}` | `{c1}`{warn} | `{ca}` | `{ch}` |")

    lines += [
        "",
        "| 池子 | `bull` 天数 | `transition` 天数 | `bear` 天数 |",
        "| --- | ---: | ---: | ---: |",
    ]
    for pk in ["V0", "V1a_full", "V1b_full", "V1c_full", "V2_A", "V2_AH"]:
        sc = exps[pk]["state_counts"]
        lines.append(f"| {pool_labels[pk]} | `{sc['bull']}` | `{sc['transition']}` | `{sc['bear']}` |")

    # Section 4: Live Market Screener Top 30
    scr = data["screener"]
    lines += [
        "",
        "---",
        "",
        f"## 四、实时 A 股 ETF 市场扫描 Top 30 缺失行业/主题（源：`{scr['source']}`，扫描 `{scr.get('total_etfs_scanned', 0)}` 只）",
        "",
    ]
    if scr["top30_missing"]:
        lines += [
            "| # | 代码 | 名称 | 当日成交额(万) | 当日成交额(亿) |",
            "| --- | --- | --- | ---: | ---: |",
        ]
        for idx, row in enumerate(scr["top30_missing"], 1):
            lines.append(f"| {idx} | `{row['code']}` | {row['name']} | `{row['spot_amt_wan']:,.0f}` | `{row['spot_amt_yi']:.2f}` |")
    else:
        lines.append(f"- 扫描接口未返回数据：`{scr.get('errors')}`")

    # Section 5: Curated Candidate Admission & Anti-Dup Audit
    lines += [
        "",
        "---",
        "",
        "## 五、24 只候选扩容/换壳 ETF 准入审计（流动性 + 去重 `corr < 0.95`）",
        "",
        "| 代码 | 名称 | 动作 | 目标大类 | 上市首日 | 60日均额 | 裁决结果 | 详情 |",
        "| --- | --- | --- | --- | --- | ---: | --- | --- |",
    ]
    verdicts = data["v2_audit"]["verdicts"]
    for r in data["candidate_records"]:
        v = verdicts.get(r["code"], {})
        lines.append(
            f"| `{r['code']}` | {r['name']} | `{r['action']}` | {r['broad_cat']} | "
            f"`{r['first_date'] or '—'}` | `{r['avg_amount_60_wan']:,.0f}万` | **`{v.get('verdict','—')}`** | {v.get('detail','')} |"
        )

    # Section 6: V2 Top Contributors & Sep-Dec Commodity Replacement Log
    lines += [
        "",
        "---",
        "",
        "## 六、V2 池 Top 8 盈利贡献 & `2026-09 ~ 2026-12` 豆粕/能化替代持仓",
        "",
    ]
    for pk in ("V2_A", "V2_AH"):
        lines.append(f"### {pk} · B1 5Y Top 8 盈利贡献（附 06~12）")
        lines += ["| 代码名称 | 5Y `pnl_pct` | 持有日 | 06~12 `pnl_pct` |", "| --- | ---: | ---: | ---: |"]
        va_f = data["v2_attribution"][pk]["B1"]["full"][:8]
        va_j = data["v2_attribution"][pk]["B1"]["since_june"]
        for r in va_f:
            jr = _find_row(va_j, r["code"])
            lines.append(f"| `{r['code']}` {r['name']} | `{r['pnl_pct']:+.2f}%` | `{r['hold_days']}d` | `{jr['pnl_pct']:+.2f}%` |")
        lines.append("")

    # Show dates where V0 B1 held commodity futures in Sep-Dec 2026 and what others held
    lines += [
        "### `2026-09 ~ 2026-12` 原 V0 持有商品期货时的替代持仓（B1 周调仓/止损日）",
        "",
        "| 日期 | V0 (`B1`) | V1b_full (`B1`) | V2_A (`B1`) | V2_AH (`B1`) |",
        "| --- | --- | --- | --- | --- |",
    ]
    h_v0 = data["sep_dec_holdings"]["V0"]
    h_1b = data["sep_dec_holdings"]["V1b_full"]
    h_2a = data["sep_dec_holdings"]["V2_A"]
    h_2h = data["sep_dec_holdings"]["V2_AH"]
    nm_all = data["all_names"]

    def _fmt_h(lst: Optional[List[str]]) -> str:
        if not lst:
            return "—"
        return ", ".join(f"`{c}`({nm_all.get(c, c)[:6].replace('ETF','')})" for c in lst)

    comm_dates = [d for d in sorted(h_v0.keys()) if any(c in COMMODITY_FUTURES for c in h_v0[d])]
    for d in comm_dates:
        lines.append(f"| `{d}` | {_fmt_h(h_v0.get(d))} | {_fmt_h(h_1b.get(d))} | {_fmt_h(h_2a.get(d))} | {_fmt_h(h_2h.get(d))} |")
    if not comm_dates:
        lines.append("| — | 2026-09~12 V0 未在调仓日持有商品期货 | — | — | — |")

    lines += [
        "",
        "---",
        "",
        "## 七、客观警示（样本外 & 前视偏误提醒）",
        "",
        "1. 尽管 V2 所有单只 ETF 严格执行上市后满 `60` 个交易日才允许买入且特征完全因果，但 **2026 年底站在事后视角挑选当前高流动性热门主题（如人工智能/创业板AI/港股创新药/红利）存在一定『事后题材认知偏误（survivorship/theme-awareness bias）』**，不能简单将回测超额等同于未来样本外保证。",
        "2. `V1c_full` 仅剔除冷门不补充会导致 `综合/国企` 等大类有效成员 `< 2`，直接破坏 `dyn_pct_env` 11 大类择时投票结构；升级池 `V2_A` / `V2_AH` 通过红利/基建/医疗等主流流动性标的恢复了大类投票完整性。",
        "3. `V2_AH` 引入了更多港股资产（恒生科技、港股创新药、香港证券），增加了汇率/隔夜美股/港股节假日休市带来的跳空敞口，请结合 `T+1 Open` 口径一并审视。",
        "",
    ]
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Main CLI
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="ETF Pool Niche Removal Ablation & V2 Upgrade Audit")
    parser.add_argument("--snapshot", default="data/etf_main_snapshot.tar.gz")
    parser.add_argument("--out", default="reports/etf_chan_fusion")
    parser.add_argument("--workers", type=int, default=max(1, min(os.cpu_count() or 2, 4)))
    args = parser.parse_args()

    t_start = time.time()
    snap_path = Path(args.snapshot)
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    # 1. Read-only extraction of snapshot
    print("[1/6] Loading V0 snapshot (read-only)...", flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        root_dir = Path(tmp)
        with tarfile.open(snap_path, "r:gz") as tf:
            tf.extractall(root_dir, filter="data")
        universe_v0, cfg_v0, prices_v0, calendar = load_raw_snapshot(root_dir)

    base_all_dates = sorted({d.strftime("%Y-%m-%d") for f in prices_v0.values() for d in f.index})
    base_date_set = set(base_all_dates)
    end_date = base_all_dates[-1]
    sleeve_set = set(str(x) for x in cfg_v0["dual_mainline"]["sleeve"])
    v0_codes = {str(u["code"]) for u in universe_v0}

    # Compute exact V0 per-ETF stats from prices_v0
    v0_stats: Dict[str, Dict[str, Any]] = {}
    illiquid_codes: Set[str] = set()
    for u in universe_v0:
        c = str(u["code"])
        f = prices_v0.get(c)
        if f is None or f.empty:
            continue
        last60 = f.tail(60)
        amt60_wan = float(pd.to_numeric(last60["amount"], errors="coerce").fillna(0.0).mean()) / 1e4
        v0_stats[c] = {
            "name": u["name"],
            "first_date": f.index[0].strftime("%Y-%m-%d"),
            "last_date": f.index[-1].strftime("%Y-%m-%d"),
            "n_bars": int(len(f)),
            "avg_amount_60_wan": round(amt60_wan, 1),
        }
        if amt60_wan < 2000.0 and c not in sleeve_set:
            illiquid_codes.add(c)

    print(
        f"  V0 loaded: {len(universe_v0)} ETFs, {base_all_dates[0]}..{end_date} ({len(base_all_dates)} dates) | "
        f"illiquid<2000w (non-D6)={len(illiquid_codes)} (matches known 17: {illiquid_codes == FALLBACK_ILLIQUID_17})",
        flush=True,
    )
    if illiquid_codes != FALLBACK_ILLIQUID_17:
        print(
            f"  NOTE diff vs known 17: added={sorted(illiquid_codes - FALLBACK_ILLIQUID_17)}, "
            f"missing={sorted(FALLBACK_ILLIQUID_17 - illiquid_codes)}",
            flush=True,
        )

    # 2. Live A-share ETF market screener (sequential main thread)
    print("[2/6] Screening live A-share ETF market for missing mainstream sectors...", flush=True)
    screener = screen_missing_etfs(v0_codes)

    # 3. Sequential full-history fetch of ~24 curated candidates
    cand_prices, cand_records = fetch_all_candidates(CANDIDATES, base_date_set, end_date)
    if len(cand_prices) < 15:
        raise RuntimeError(f"Only {len(cand_prices)}/{len(CANDIDATES)} candidates fetched cleanly (<15 threshold)")

    # 4. Automated admission & anti-duplication audit -> V2_A & V2_AH universes
    print("[4/6] Running V2 admission & anti-duplication audit (corr < 0.95)...", flush=True)
    v2_audit = build_v2_universes(
        universe_v0, cfg_v0, prices_v0, cand_prices, cand_records, v0_stats, illiquid_codes
    )
    print(f"  V2_A size={len(v2_audit['universe_v2_a'])} | cats={v2_audit['cat_counts_v2_a']}", flush=True)
    print(f"  V2_AH size={len(v2_audit['universe_v2_ah'])} | cats={v2_audit['cat_counts_v2_ah']}", flush=True)
    for r in cand_records:
        vv = v2_audit["verdicts"].get(r["code"], {})
        print(f"    {r['code']} {r['name']:12s} ({r['action']:10s}) -> {vv.get('verdict')} {vv.get('detail','')}", flush=True)

    # 5. Precompute superset wavelet + z + CChan ONCE
    print("[5/6] Precomputing superset Wavelet + z + CChan features...", flush=True)
    prices_superset = {**prices_v0, **cand_prices}
    superset = precompute_superset(prices_superset, base_all_dates, workers=args.workers)

    b1_cfg = FusionCfg(name="B1", w_chan=0.0)
    m3_cfg = FusionCfg(name="M3", w_chan=M3_W_CHAN)

    # Build worlds for all full-rebuild pool variants
    w_v0, c_v0 = build_subset_world(universe_v0, cfg_v0, superset, calendar)

    # Mandatory Parity Gate against V0 official benchmarks
    s_g0 = run_simulation(w_v0, c_v0, b1_cfg, exec_mode="close", start_date=START_DATE, end_date=GATE0_END)
    m_g0 = calc_metrics(s_g0["daily_rets"], s_g0["dates"])
    s_b1_f = run_simulation(w_v0, c_v0, b1_cfg, exec_mode="close", start_date=START_DATE, end_date=end_date)
    m_b1_f = calc_metrics(s_b1_f["daily_rets"], s_b1_f["dates"])
    s_m3_f = run_simulation(w_v0, c_v0, m3_cfg, exec_mode="close", start_date=START_DATE, end_date=end_date)
    m_m3_f = calc_metrics(s_m3_f["daily_rets"], s_m3_f["dates"])

    print(
        f"  PARITY CHECK: Gate0={m_g0['total_return_pct']:+.2f}% (ref +335.34%) | "
        f"B1_full={m_b1_f['total_return_pct']:+.2f}% (ref +325.35%) | "
        f"M3_full={m_m3_f['total_return_pct']:+.2f}% (ref +327.34%)",
        flush=True,
    )
    if abs(m_g0["total_return_pct"] - 335.34) > 0.05:
        raise AssertionError(f"Gate 0 parity failed: {m_g0['total_return_pct']} vs 335.34")
    if abs(m_b1_f["total_return_pct"] - 325.35) > 0.05:
        raise AssertionError(f"B1 full parity failed: {m_b1_f['total_return_pct']} vs 325.35")
    if abs(m_m3_f["total_return_pct"] - 327.34) > 0.05:
        raise AssertionError(f"M3 full parity failed: {m_m3_f['total_return_pct']} vs 327.34")

    # V0 exact per-ETF attribution
    v0_attr_b1 = trace_etf_attribution(w_v0, c_v0, b1_cfg, START_DATE, end_date)
    v0_attr_m3 = trace_etf_attribution(w_v0, c_v0, m3_cfg, START_DATE, end_date)
    for tag, att in (("B1", v0_attr_b1), ("M3", v0_attr_m3)):
        att["commodity_summary_full"] = summarize_group_attrib(att["full"], COMMODITY_FUTURES)
        att["commodity_summary_june"] = summarize_group_attrib(att["since_june"], COMMODITY_FUTURES)
        att["illiquid_summary_full"] = summarize_group_attrib(att["full"], illiquid_codes)
        att["illiquid_summary_june"] = summarize_group_attrib(att["since_june"], illiquid_codes)
    print(
        f"  V0 attrib sum check: B1={v0_attr_b1['attrib_sum_pct']:+.2f}% (sim {v0_attr_b1['total_return_pct']:+.2f}%), "
        f"M3={v0_attr_m3['attrib_sum_pct']:+.2f}% (sim {v0_attr_m3['total_return_pct']:+.2f}%)",
        flush=True,
    )

    # 6. Run full 9-pool experiment matrix
    print("[6/6] Running 9-pool × 2-strategy × 2-exec_mode experiment matrix...", flush=True)
    u_v1a = [u for u in universe_v0 if str(u["code"]) != "159985"]
    u_v1b = [u for u in universe_v0 if str(u["code"]) not in COMMODITY_FUTURES]
    u_v1c = v2_audit["core_55"]

    w_v1a, c_v1a = build_subset_world(u_v1a, cfg_v0, superset, calendar)
    w_v1b, c_v1b = build_subset_world(u_v1b, cfg_v0, superset, calendar)
    w_v1c, c_v1c = build_subset_world(u_v1c, cfg_v0, superset, calendar)
    w_v2a, c_v2a = build_subset_world(v2_audit["universe_v2_a"], v2_audit["cfg_v2_a"], superset, calendar)
    w_v2ah, c_v2ah = build_subset_world(v2_audit["universe_v2_ah"], v2_audit["cfg_v2_ah"], superset, calendar)

    pools = [
        ("V0", len(universe_v0), w_v0, c_v0),
        ("V1a_mask", len(universe_v0) - 1, _masked_world(w_v0, {"159985"}), c_v0),
        ("V1a_full", len(u_v1a), w_v1a, c_v1a),
        ("V1b_mask", len(universe_v0) - len(COMMODITY_FUTURES), _masked_world(w_v0, COMMODITY_FUTURES), c_v0),
        ("V1b_full", len(u_v1b), w_v1b, c_v1b),
        ("V1c_mask", len(universe_v0) - len(COMMODITY_FUTURES | illiquid_codes), _masked_world(w_v0, COMMODITY_FUTURES | illiquid_codes), c_v0),
        ("V1c_full", len(u_v1c), w_v1c, c_v1c),
        ("V2_A", len(v2_audit["universe_v2_a"]), w_v2a, c_v2a),
        ("V2_AH", len(v2_audit["universe_v2_ah"]), w_v2ah, c_v2ah),
    ]

    experiments: Dict[str, Any] = {}
    for pk, sz, wp, cp in pools:
        entry: Dict[str, Any] = {
            "size": sz,
            "state_counts": _state_counts(wp["states"], wp["dates"], START_DATE, end_date),
            "close": {},
            "next_open": {},
        }
        for em in ("close", "next_open"):
            for sk, fcfg in (("B1", b1_cfg), ("M3", m3_cfg)):
                sim = run_simulation(wp, cp, fcfg, exec_mode=em, start_date=START_DATE, end_date=end_date)
                mf = _strip_dd(calc_metrics(sim["daily_rets"], sim["dates"], sim["cost_sum"], sim["turnover_sum"]))
                mj = _strip_dd(slice_metrics(sim["daily_rets"], sim["dates"], JUNE_START, end_date))
                mo = _strip_dd(slice_metrics(sim["daily_rets"], sim["dates"], OOS_START, end_date))
                entry[em][sk] = {"full": mf, "since_june": mj, "blind_oos": mo}
        experiments[pk] = entry
        print(
            f"  {pk:9s} ({sz:2d}) | Close B1={entry['close']['B1']['full']['total_return_pct']:+7.2f}% "
            f"M3={entry['close']['M3']['full']['total_return_pct']:+7.2f}% | "
            f"Open B1={entry['next_open']['B1']['full']['total_return_pct']:+7.2f}% "
            f"M3={entry['next_open']['M3']['full']['total_return_pct']:+7.2f}% | "
            f"states={entry['state_counts']}",
            flush=True,
        )

    # V2 attributions & Sep-Dec holdings comparison
    v1b_attr_b1 = trace_etf_attribution(w_v1b, c_v1b, b1_cfg, START_DATE, end_date)
    v2a_attr_b1 = trace_etf_attribution(w_v2a, c_v2a, b1_cfg, START_DATE, end_date)
    v2a_attr_m3 = trace_etf_attribution(w_v2a, c_v2a, m3_cfg, START_DATE, end_date)
    v2ah_attr_b1 = trace_etf_attribution(w_v2ah, c_v2ah, b1_cfg, START_DATE, end_date)
    v2ah_attr_m3 = trace_etf_attribution(w_v2ah, c_v2ah, m3_cfg, START_DATE, end_date)

    def _cat_cnt(univ: List[dict], cfg_u: dict) -> Dict[str, int]:
        bm = cfg_u["sector_mapping"]["base"]
        ov = cfg_u["sector_mapping"]["code_overrides"]
        cnt: Counter[str] = Counter()
        for u in univ:
            cnt[ov.get(str(u["code"]), bm[u["industry"]])] += 1
        return dict(sorted(cnt.items()))

    all_names = {str(u["code"]): str(u["name"]) for u in universe_v0}
    for r in cand_records:
        all_names[r["code"]] = r["name"]

    payload = {
        "generated_at_cst": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
        "end_date": end_date,
        "trading_days": len(s_b1_f["dates"]),
        "parity": {
            "b1_oct29": m_g0["total_return_pct"],
            "b1_full": m_b1_f["total_return_pct"],
            "m3_full": m_m3_f["total_return_pct"],
        },
        "illiquid_codes": sorted(illiquid_codes),
        "commodity_futures": sorted(COMMODITY_FUTURES),
        "v0_etf_stats": v0_stats,
        "v0_attribution": {
            "B1": {k: v for k, v in v0_attr_b1.items() if k != "weekly_holdings_sep_dec"},
            "M3": {k: v for k, v in v0_attr_m3.items() if k != "weekly_holdings_sep_dec"},
        },
        "v2_attribution": {
            "V2_A": {
                "B1": {"full": v2a_attr_b1["full"][:15], "since_june": v2a_attr_b1["since_june"][:15]},
                "M3": {"full": v2a_attr_m3["full"][:15], "since_june": v2a_attr_m3["since_june"][:15]},
            },
            "V2_AH": {
                "B1": {"full": v2ah_attr_b1["full"][:15], "since_june": v2ah_attr_b1["since_june"][:15]},
                "M3": {"full": v2ah_attr_m3["full"][:15], "since_june": v2ah_attr_m3["since_june"][:15]},
            },
        },
        "sep_dec_holdings": {
            "V0": v0_attr_b1["weekly_holdings_sep_dec"],
            "V1b_full": v1b_attr_b1["weekly_holdings_sep_dec"],
            "V2_A": v2a_attr_b1["weekly_holdings_sep_dec"],
            "V2_AH": v2ah_attr_b1["weekly_holdings_sep_dec"],
        },
        "all_names": all_names,
        "screener": screener,
        "candidate_records": cand_records,
        "v2_audit": {
            "verdicts": v2_audit["verdicts"],
            "v2_a_size": len(v2_audit["universe_v2_a"]),
            "v2_ah_size": len(v2_audit["universe_v2_ah"]),
        },
        "cat_counts": {
            "V0": _cat_cnt(universe_v0, cfg_v0),
            "V1c_full": _cat_cnt(u_v1c, cfg_v0),
            "V2_A": v2_audit["cat_counts_v2_a"],
            "V2_AH": v2_audit["cat_counts_v2_ah"],
        },
        "experiments": experiments,
    }

    (out_dir / "etf_pool_v2_data.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    (out_dir / "etf_pool_v2_report.md").write_text(render_markdown_report(payload), encoding="utf-8")
    (out_dir / "etf_universe_v2_a.json").write_text(
        json.dumps(
            {
                "version": "V2_A",
                "generated_at_cst": payload["generated_at_cst"],
                "size": len(v2_audit["universe_v2_a"]),
                "universe": v2_audit["universe_v2_a"],
                "sector_mapping_overrides": v2_audit["cfg_v2_a"]["sector_mapping"]["code_overrides"],
                "dropped_codes": sorted(COMMODITY_FUTURES | illiquid_codes),
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    (out_dir / "etf_universe_v2_ah.json").write_text(
        json.dumps(
            {
                "version": "V2_AH",
                "generated_at_cst": payload["generated_at_cst"],
                "size": len(v2_audit["universe_v2_ah"]),
                "universe": v2_audit["universe_v2_ah"],
                "sector_mapping_overrides": v2_audit["cfg_v2_ah"]["sector_mapping"]["code_overrides"],
                "dropped_codes": sorted(COMMODITY_FUTURES | illiquid_codes),
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    print(f"DONE in {time.time()-t_start:.1f}s -> {out_dir}/etf_pool_v2_report.md", flush=True)


if __name__ == "__main__":
    main()
