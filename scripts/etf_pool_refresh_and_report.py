#!/usr/bin/env python3
"""Refresh 75-ETF Pool to 2026-12-31, Render Refined PNG Charts & Full Ops/Since-2026-06 Report.

Outputs (NO HTML):
  - Updated `data/etf_main_snapshot.tar.gz` (only if >= 72/75 ETFs refresh cleanly)
  - `reports/etf_chan_fusion/charts/etf_prod_vs_m3_full.png`
  - `reports/etf_chan_fusion/charts/etf_prod_vs_m3_202606_12.png`
  - `reports/etf_chan_fusion/etf_prod_vs_m3_ops_report.md`
  - `reports/etf_chan_fusion/etf_prod_vs_m3_ops_data.json`
"""

from __future__ import annotations

import argparse
import faulthandler
import json
import math
import os
import shutil
import sys
import tarfile
import tempfile
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

faulthandler.enable()

os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
os.environ.setdefault("OMP_NUM_THREADS", "1")

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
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
    _select_portfolio,
    _tier_scale,
    build_etf_main_world,
    calc_metrics,
    compute_all_chan_features,
    cost_of,
    load_raw_snapshot,
    run_simulation,
    slice_metrics,
)
from m3_chan_validation import run_simulation_next_mid  # noqa: E402
from theme_universe import _apply_sina_multiplicative_adj, market_prefix  # noqa: E402

CST = timezone(timedelta(hours=8))

OLD_CUTOFF = "2026-11-03"
FETCH_START = "2026-10-15"
NEW_END = "2026-12-31"
JUNE_START = "2026-06-01"
OOS_START = "2026-11-04"
M3_W_CHAN = 0.06

ETF_COLUMNS = [
    "date", "code", "open", "high", "low", "close",
    "vol", "amount", "pre_close", "change", "pct_chg", "adj_factor",
]


# ---------------------------------------------------------------------------
# Module A: Resilient 75-ETF Refresh (Sina qfq-mult + Eastmoney optional amount)
# ---------------------------------------------------------------------------

def _fetch_one_etf_tail(code: str, existing_tail: pd.DataFrame) -> Tuple[str, Optional[pd.DataFrame], str, Dict[str, Any]]:
    """Fetch 2026-10-15..2026-12-31 for one ETF. Returns (code, new_rows_df, source, audit)."""
    import akshare as ak  # type: ignore

    msym = market_prefix(code)
    start_c = FETCH_START.replace("-", "")
    end_c = NEW_END.replace("-", "")
    raw_df: Optional[pd.DataFrame] = None
    src = "none"

    # 1. Try Sina first (fastest & most reliable on overseas GitHub runners)
    for attempt in range(2):
        try:
            sraw = ak.fund_etf_hist_sina(symbol=msym)
            if sraw is not None and not sraw.empty:
                sdf = pd.DataFrame()
                sdf["dt"] = pd.to_datetime(sraw["date"], errors="coerce")
                for k in ("open", "high", "low", "close"):
                    sdf[k] = pd.to_numeric(sraw[k], errors="coerce")
                sdf["volume"] = pd.to_numeric(sraw["volume"], errors="coerce") if "volume" in sraw.columns else 0.0
                has_amt = "amount" in sraw.columns
                if has_amt:
                    amt_s = pd.to_numeric(sraw["amount"], errors="coerce")
                    sdf["amount"] = amt_s.where(amt_s.notna() & (amt_s > 0), sdf["close"] * sdf["volume"])
                else:
                    sdf["amount"] = sdf["close"] * sdf["volume"]
                sdf = sdf.dropna(subset=["dt", "open", "high", "low", "close"])
                sdf = sdf[sdf["close"] > 0].sort_values("dt").drop_duplicates("dt", keep="last").reset_index(drop=True)

                # Save raw prices for output schema, compute qfq-adjusted pct_chg for split/dividend purity
                raw_keep = sdf[["dt", "open", "high", "low", "close", "volume", "amount"]].copy()
                adj_df, adj_mode = _apply_sina_multiplicative_adj(
                    sdf[["dt", "open", "high", "low", "close", "volume"]].copy(), msym
                )
                raw_keep["pct_chg"] = adj_df["close"].pct_change() * 100.0
                raw_keep["date"] = raw_keep["dt"].dt.strftime("%Y-%m-%d")
                raw_keep = raw_keep[(raw_keep["date"] >= FETCH_START) & (raw_keep["date"] <= NEW_END)].reset_index(drop=True)
                if not raw_keep.empty and raw_keep["date"].max() >= "2026-12-25":
                    raw_df = raw_keep
                    src = f"sina({adj_mode})"
                    break
        except Exception:
            time.sleep(0.5 * (attempt + 1))

    # 2. Fallback to Eastmoney unadjusted (gets exchange amount & pct_chg) if Sina failed/stale
    if raw_df is None or raw_df.empty or raw_df["date"].max() < "2026-12-25":
        try:
            eraw = ak.fund_etf_hist_em(
                symbol=code, period="daily", start_date=start_c, end_date=end_c, adjust=""
            )
            if eraw is not None and not eraw.empty:
                edf = pd.DataFrame()
                edf["date"] = pd.to_datetime(eraw["日期"], errors="coerce").dt.strftime("%Y-%m-%d")
                edf["open"] = pd.to_numeric(eraw["开盘"], errors="coerce")
                edf["high"] = pd.to_numeric(eraw["最高"], errors="coerce")
                edf["low"] = pd.to_numeric(eraw["最低"], errors="coerce")
                edf["close"] = pd.to_numeric(eraw["收盘"], errors="coerce")
                edf["volume"] = pd.to_numeric(eraw["成交量"], errors="coerce") * 100.0
                edf["amount"] = pd.to_numeric(eraw["成交额"], errors="coerce")
                edf["pct_chg"] = pd.to_numeric(eraw["涨跌幅"], errors="coerce")
                edf = edf.dropna(subset=["date", "open", "high", "low", "close"]).sort_values("date").reset_index(drop=True)
                if not edf.empty and edf["date"].max() >= "2026-12-25":
                    raw_df = edf
                    src = "eastmoney(raw)"
        except Exception:
            pass

    if raw_df is None or raw_df.empty:
        return code, None, "failed", {"max_date": "", "new_rows": 0, "overlap_max_diff": None}

    # Check overlap parity on existing dates (2026-10-15..2026-11-03)
    overlap_diffs = []
    if not existing_tail.empty:
        ex_map = dict(zip(existing_tail["date"].astype(str), pd.to_numeric(existing_tail["pct_chg"], errors="coerce")))
        for d_s, pc in zip(raw_df["date"], raw_df["pct_chg"]):
            if d_s in ex_map and np.isfinite(ex_map[d_s]) and np.isfinite(pc):
                overlap_diffs.append(abs(float(pc) - float(ex_map[d_s])))

    ov_med = float(np.median(overlap_diffs)) if overlap_diffs else None
    ov_max = float(np.max(overlap_diffs)) if overlap_diffs else None

    new_sub = raw_df[raw_df["date"] > OLD_CUTOFF].copy().reset_index(drop=True)
    if new_sub.empty:
        return code, None, src, {"max_date": raw_df["date"].max(), "new_rows": 0, "overlap_med_diff": ov_med, "overlap_max_diff": ov_max}

    # Build exact 12-column schema matching etf_2026_ohlcva.csv
    prev_c = float(existing_tail["close"].iloc[-1]) if not existing_tail.empty else float(new_sub["open"].iloc[0])
    out = pd.DataFrame()
    out["date"] = new_sub["date"].astype(str)
    out["code"] = code
    out["open"] = new_sub["open"].astype(float).round(6)
    out["high"] = new_sub["high"].astype(float).round(6)
    out["low"] = new_sub["low"].astype(float).round(6)
    out["close"] = new_sub["close"].astype(float).round(6)
    out["vol"] = new_sub["volume"].astype(float).round(1)
    out["amount"] = new_sub["amount"].astype(float).round(3)

    pre_cs = []
    chgs = []
    cur_prev = prev_c
    for c_val in out["close"].to_numpy(float):
        pre_cs.append(round(cur_prev, 6))
        chgs.append(round(c_val - cur_prev, 6))
        cur_prev = c_val
    out["pre_close"] = pre_cs
    out["change"] = chgs
    out["pct_chg"] = pd.to_numeric(new_sub["pct_chg"], errors="coerce").fillna(0.0).round(4)
    out["adj_factor"] = 1.0
    out = out[ETF_COLUMNS]

    return code, out, src, {
        "max_date": str(out["date"].max()),
        "new_rows": int(len(out)),
        "overlap_med_diff": round(ov_med, 4) if ov_med is not None else None,
        "overlap_max_diff": round(ov_max, 4) if ov_max is not None else None,
    }


def refresh_snapshot(root_dir: Path) -> Dict[str, Any]:
    univ_path = root_dir / "config/etf_rotation_universe.json"
    csv_2026 = root_dir / "data/processed/etf/etf_2026_ohlcva.csv"
    cal_path = root_dir / "data/processed/exchange_trading_calendar.csv"

    universe = json.loads(univ_path.read_text(encoding="utf-8"))
    codes = [str(x["code"]) for x in universe]
    df_2026 = pd.read_csv(csv_2026, dtype={"code": str})
    df_2026["date"] = df_2026["date"].astype(str)
    # Keep strictly <= OLD_CUTOFF untouched
    df_base = df_2026[df_2026["date"] <= OLD_CUTOFF].copy()

    tails = {
        c: df_base[(df_base["code"] == c) & (df_base["date"] >= FETCH_START)].sort_values("date")
        for c in codes
    }

    print(f"[1/6] Refreshing {len(codes)} ETFs sequentially from {OLD_CUTOFF} -> {NEW_END}...", flush=True)
    appended_frames: List[pd.DataFrame] = []
    src_counter: Counter[str] = Counter()
    failed: List[str] = []
    ov_meds: List[float] = []
    ov_maxs: List[float] = []
    max_dates: List[str] = []

    for idx, c in enumerate(codes, 1):
        code, new_df, src, aud = _fetch_one_etf_tail(c, tails[c])
        if new_df is None or new_df.empty:
            failed.append(code)
            print(f"  [{idx:2d}/{len(codes)}] WARN {code} failed/no new rows (src={src}, max_date={aud.get('max_date')})", flush=True)
        else:
            appended_frames.append(new_df)
            src_counter[src] += 1
            max_dates.append(aud["max_date"])
            if aud.get("overlap_med_diff") is not None:
                ov_meds.append(aud["overlap_med_diff"])
            if aud.get("overlap_max_diff") is not None:
                ov_maxs.append(aud["overlap_max_diff"])
            if idx % 10 == 0 or idx == len(codes) or idx <= 3:
                print(
                    f"  [{idx:2d}/{len(codes)}] OK {code} (+{aud['new_rows']} rows -> {aud['max_date']}) via {src}",
                    flush=True,
                )
        time.sleep(0.08)

    ok_count = len(appended_frames)
    print(f"  Refreshed {ok_count}/{len(codes)} ETFs | sources={dict(src_counter)} | failed={failed}", flush=True)
    if ov_meds:
        print(f"  Overlap pct_chg diff: median={np.median(ov_meds):.4f}% | max={np.max(ov_maxs):.4f}%", flush=True)
    if ok_count < 72:
        raise RuntimeError(f"Only {ok_count}/{len(codes)} ETFs refreshed; aborting snapshot overwrite! Failed: {failed}")

    combined = pd.concat([df_base] + appended_frames, ignore_index=True)
    combined = combined.drop_duplicates(subset=["date", "code"], keep="last").sort_values(["date", "code"]).reset_index(drop=True)
    combined[ETF_COLUMNS].to_csv(csv_2026, index=False)

    # Extend calendar through 2027-01-04 so 2026-12-31 is cleanly marked as W-FRI last day
    cal_df = pd.read_csv(cal_path)
    cal_dates = set(cal_df["calendar_date"].astype(str))
    extra_cal = [
        ("2027-01-01", 0), ("2027-01-02", 0), ("2027-01-03", 0), ("2027-01-04", 1),
        ("2027-01-05", 1), ("2027-01-06", 1),
    ]
    new_cal = [{"calendar_date": d, "is_trading_day": f} for d, f in extra_cal if d not in cal_dates]
    if new_cal:
        cal_df = pd.concat([cal_df, pd.DataFrame(new_cal)], ignore_index=True)
        cal_df.to_csv(cal_path, index=False)

    # Refresh unified metadata in etf_rotation_universe.json (avg_amount_60 in 万元)
    df_2026_new = pd.read_csv(csv_2026, dtype={"code": str})
    df_2026_new["date"] = df_2026_new["date"].astype(str)
    illiquid_20m: List[Dict[str, Any]] = []
    illiquid_10m: List[Dict[str, Any]] = []
    amount_unit_note = "wan_cny (万元/日，近60交易日均值，口径已统一)"
    for item in universe:
        c = str(item["code"])
        sub = df_2026_new[df_2026_new["code"] == c].sort_values("date")
        if len(sub) >= 10:
            tail60 = sub.tail(60)
            amt_col = pd.to_numeric(tail60["amount"], errors="coerce")
            avg_wan = float(amt_col.mean() / 1e4) if amt_col.notna().any() else 0.0
            rets = pd.to_numeric(tail60["pct_chg"], errors="coerce").dropna().to_numpy(float) / 100.0
            vol60 = float(np.std(rets, ddof=1) * math.sqrt(252.0)) if len(rets) >= 5 else 0.0
            ret60 = float((np.prod(1.0 + rets) - 1.0) * 100.0) if len(rets) >= 1 else 0.0
            item["avg_amount_60"] = round(avg_wan, 1)
            item["avg_amount_unit"] = amount_unit_note
            item["vol_60"] = round(vol60, 4)
            item["ret_60d_pct"] = round(ret60, 2)
            item["last_date"] = str(sub["date"].iloc[-1])
            if avg_wan < 2000.0:
                illiquid_20m.append({"code": c, "name": item["name"], "industry": item["industry"], "avg_wan": round(avg_wan, 1)})
            if avg_wan < 1000.0:
                illiquid_10m.append({"code": c, "name": item["name"], "industry": item["industry"], "avg_wan": round(avg_wan, 1)})
    univ_path.write_text(json.dumps(universe, ensure_ascii=False, indent=2), encoding="utf-8")

    return {
        "refreshed_count": ok_count,
        "total_count": len(codes),
        "failed_codes": failed,
        "sources": dict(src_counter),
        "new_max_date": max(max_dates) if max_dates else "",
        "overlap_med_diff_pct": round(float(np.median(ov_meds)), 4) if ov_meds else None,
        "overlap_max_diff_pct": round(float(np.max(ov_maxs)), 4) if ov_maxs else None,
        "appended_rows_total": int(sum(len(f) for f in appended_frames)),
        "illiquid_lt_2000w": sorted(illiquid_20m, key=lambda x: x["avg_wan"]),
        "illiquid_lt_1000w": sorted(illiquid_10m, key=lambda x: x["avg_wan"]),
    }


def repack_snapshot(root_dir: Path, dst_path: Path) -> None:
    tmp_tar = dst_path.with_suffix(".tmp.tar.gz")
    with tarfile.open(tmp_tar, "w:gz") as tf:
        for rel in (
            "data/processed/etf",
            "data/processed/exchange_trading_calendar.csv",
            "config/dyn_pct_env_production.json",
            "config/etf_rotation_universe.json",
        ):
            tf.add(root_dir / rel, arcname=rel)
    shutil.move(str(tmp_tar), str(dst_path))


# ---------------------------------------------------------------------------
# Module C: Trade Ledger, Frequency, Holding Period & Since-2026-06 Diff
# ---------------------------------------------------------------------------

def trace_operations(
    world: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    fcfg: FusionCfg,
    start_date: str = START_DATE,
    end_date: str = NEW_END,
) -> Dict[str, Any]:
    dates = world["dates"]
    codes = world["codes"]
    close = world["close"]
    low = world["low"]
    weekly = world["weekly"]
    states = world["states"]
    modes = world["dual_modes"]
    n = len(dates)

    s_idx = int(np.searchsorted(dates, start_date, side="left"))
    e_idx = int(np.searchsorted(dates, end_date, side="right")) - 1
    ci = {c: j for j, c in enumerate(codes)}

    nav = 1.0
    ever = False
    prev_w: Dict[str, float] = {}
    peaks: Dict[str, float] = {}
    bull_age = 0
    bull_stopped: set[str] = set()
    prev_state = ""
    prev_mode = "prod"

    ledger: List[Dict[str, Any]] = []
    entry_idx: Dict[str, int] = {}
    hold_days_list: List[int] = []
    weekly_churn_hist: Counter[int] = Counter()

    for i in range(s_idx, e_idx + 1):
        d = dates[i]
        state = states[i]
        mode = modes[i]
        cash_on = (mode == "cash")
        prev_cash_on = (i > s_idx and prev_mode == "cash")
        is_weekly = bool(weekly[i])
        is_recover = bool(prev_cash_on and not cash_on)
        due = is_weekly or (i == s_idx) or is_recover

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
                    target[c] *= _tier_scale(bull_age, extended=False)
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

        stop_exits: List[str] = []
        stop_on = (state != "bull") or ((fcfg.bull_stop_pct is not None) and (bull_age > fcfg.bull_stop_min_age))
        if stop_on:
            for c in list(target):
                j = ci[c]
                cl = close[i, j]
                if np.isfinite(cl):
                    peaks[c] = max(peaks.get(c, cl), cl)
                pk = peaks.get(c)
                lo = low[i, j]
                thr = fcfg.bull_stop_pct if (state == "bull" and fcfg.bull_stop_pct is not None) else fcfg.stop_pct
                if c in prev_w and pk is not None and np.isfinite(lo) and lo < pk * (1.0 - thr):
                    stop_exits.append(c)
            for c in stop_exits:
                target.pop(c, None)
                peaks.pop(c, None)
                if state == "bull":
                    bull_stopped.add(c)
        peaks = {c: v for c, v in peaks.items() if c in target}

        prev_set = set(prev_w.keys())
        new_set = set(target.keys())
        buys = sorted(new_set - prev_set)
        sells = sorted(prev_set - new_set)

        if is_weekly and not cash_on:
            swapped = max(len(buys), len(sells))
            weekly_churn_hist[min(swapped, 3)] += 1

        # Track holding periods (completed round trips)
        for c in sells:
            if c in entry_idx:
                hold_days_list.append(max(1, i - entry_idx.pop(c)))
        for c in buys:
            entry_idx[c] = i

        turnover_1w = 0.5 * sum(abs(target.get(c, 0.0) - prev_w.get(c, 0.0)) for c in (prev_set | new_set))
        cost = 0.0
        if not ((not ever) and bool(target)):
            for c in (prev_set | new_set):
                cost += cost_of(target.get(c, 0.0) - prev_w.get(c, 0.0), nav)
        pv = nav
        nav = max(nav - cost, 0.0)
        if target:
            ever = True
        prev_w = dict(target)

        g = 0.0
        if target and i + 1 < n:
            for c, wt in target.items():
                j = ci[c]
                p0, p1 = close[i, j], close[i + 1, j]
                if np.isfinite(p0) and np.isfinite(p1) and p0 > 0:
                    g += wt * (p1 / p0 - 1.0)
        nav *= (1.0 + g)

        ledger.append({
            "i": i,
            "date": d,
            "state": state,
            "dual_mode": mode,
            "bull_age": bull_age,
            "due": due,
            "is_weekly": is_weekly,
            "is_recover": is_recover,
            "stop_exits": stop_exits,
            "buys": buys,
            "sells": sells,
            "holdings": sorted(new_set),
            "weights": {k: round(v, 4) for k, v in target.items()},
            "turnover_1w": turnover_1w,
            "cost": cost,
            "nav": nav,
            "ret": (nav / pv - 1.0) if pv > 0 else 0.0,
        })
        prev_state = state
        prev_mode = mode

    # Summarize frequency & holding periods
    n_days = len(ledger)
    years = n_days / 252.0
    active_days = [r for r in ledger if r["turnover_1w"] > 1e-6]
    reg_weekly_trades = [r for r in active_days if r["is_weekly"]]
    recover_trades = [r for r in active_days if (not r["is_weekly"]) and r["is_recover"]]
    midweek_stops = [r for r in active_days if (not r["due"]) and len(r["stop_exits"]) > 0]
    other_weight_chg = [r for r in active_days if (not r["due"]) and len(r["stop_exits"]) == 0]
    total_stop_exits = sum(len(r["stop_exits"]) for r in ledger)
    total_buy_orders = sum(len(r["buys"]) for r in ledger)
    total_sell_orders = sum(len(r["sells"]) for r in ledger)

    hd = np.asarray(hold_days_list, dtype=np.float64) if hold_days_list else np.array([0.0])
    stats = {
        "trading_days": n_days,
        "active_trade_days": len(active_days),
        "active_days_per_year": round(len(active_days) / years, 1),
        "active_days_per_month": round(len(active_days) / (years * 12.0), 2),
        "regular_weekly_trade_days": len(reg_weekly_trades),
        "total_weekly_days": sum(1 for r in ledger if r["is_weekly"]),
        "cash_recover_days": len(recover_trades),
        "midweek_stop_days": len(midweek_stops),
        "other_non_due_days": len(other_weight_chg),
        "total_stop_exits": int(total_stop_exits),
        "buy_orders": int(total_buy_orders),
        "sell_orders": int(total_sell_orders),
        "orders_per_week": round((total_buy_orders + total_sell_orders) / (n_days / 5.0), 2),
        "weekly_churn_hist": {str(k): int(weekly_churn_hist.get(k, 0)) for k in (0, 1, 2, 3)},
        "hold_days_mean": round(float(np.mean(hd)), 1),
        "hold_days_median": round(float(np.median(hd)), 1),
        "hold_days_p25": round(float(np.percentile(hd, 25)), 1),
        "hold_days_p75": round(float(np.percentile(hd, 75)), 1),
        "pct_hold_le5": round(float(np.mean(hd <= 5) * 100.0), 1),
        "pct_hold_6_15": round(float(np.mean((hd >= 6) & (hd <= 15)) * 100.0), 1),
        "pct_hold_gt15": round(float(np.mean(hd > 15) * 100.0), 1),
        "ann_turnover_x": round(float(sum(r["turnover_1w"] for r in ledger) / years), 1),
        "total_cost_pct": round(float(sum(r["cost"] for r in ledger) * 100.0), 2),
        "final_ret_pct": round((nav - 1.0) * 100.0, 2),
    }
    return {"ledger": ledger, "stats": stats}


def build_since_june_diff(
    world: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    b1_trace: Dict[str, Any],
    m3_trace: Dict[str, Any],
    start_date: str = JUNE_START,
) -> Dict[str, Any]:
    codes = world["codes"]
    names = world["names"]
    close = world["close"]
    n = close.shape[0]
    name_map = {c: nm[:8].replace("ETF", "") for c, nm in zip(codes, names)}
    ci = {c: j for j, c in enumerate(codes)}
    zs_lbl = {1: "above_ZG", 0: "inside", -1: "below_ZD", 2: "none"}

    def _fmt_code(c: str) -> str:
        return f"{c}({name_map.get(c, '')})"

    def _fwd5(c: str, i: int) -> str:
        j = ci[c]
        if i + 5 < n and np.isfinite(close[i, j]) and np.isfinite(close[i + 5, j]) and close[i, j] > 0:
            return f"{(close[i + 5, j] / close[i, j] - 1.0) * 100.0:+.1f}%"
        return "—"

    diff_rows = []
    june_b1_active = 0
    june_m3_active = 0
    june_diff_rebs = 0
    june_total_rebs = 0

    for rb, rm in zip(b1_trace["ledger"], m3_trace["ledger"]):
        d = rb["date"]
        if d < start_date:
            continue
        if rb["turnover_1w"] > 1e-6:
            june_b1_active += 1
        if rm["turnover_1w"] > 1e-6:
            june_m3_active += 1
        is_event = rb["due"] or rm["due"] or bool(rb["stop_exits"]) or bool(rm["stop_exits"])
        if rb["due"]:
            june_total_rebs += 1
        if not is_event:
            continue
        hb, hm = set(rb["holdings"]), set(rm["holdings"])
        if hb == hm and set(rb["stop_exits"]) == set(rm["stop_exits"]):
            continue
        if rb["due"]:
            june_diff_rebs += 1
        i = rb["i"]
        evt = "周调仓" if rb["is_weekly"] else ("空仓恢复" if rb["is_recover"] else "止损")
        if rb["stop_exits"] or rm["stop_exits"]:
            if not rb["due"]:
                evt = f"盘中止损(B1:{len(rb['stop_exits'])}/M3:{len(rm['stop_exits'])})"
        sw_out = sorted(hb - hm)
        sw_in = sorted(hm - hb)
        out_desc = ", ".join(
            f"{_fmt_code(c)}[cs={chan['chan_score'][i, ci[c]]:+.2f},{zs_lbl[int(chan['zs_pos'][i, ci[c]])]},5d={_fwd5(c, i)}]"
            for c in sw_out
        ) or "—"
        in_desc = ", ".join(
            f"{_fmt_code(c)}[cs={chan['chan_score'][i, ci[c]]:+.2f},{zs_lbl[int(chan['zs_pos'][i, ci[c]])]},5d={_fwd5(c, i)}]"
            for c in sw_in
        ) or "—"

        diff_rows.append({
            "date": d,
            "state_mode": f"{rb['state']}/{rb['dual_mode']}",
            "event": evt,
            "b1_holdings": ", ".join(_fmt_code(c) for c in rb["holdings"]) or "空仓",
            "m3_holdings": ", ".join(_fmt_code(c) for c in rm["holdings"]) or "空仓",
            "b1_only": out_desc,
            "m3_only": in_desc,
            "swapped_in_codes": sw_in,
            "swapped_out_codes": sw_out,
        })

    # Monthly returns 2026-06..2026-12
    months = {}
    for rb, rm in zip(b1_trace["ledger"], m3_trace["ledger"]):
        d = rb["date"]
        if d < start_date:
            continue
        ym = d[:7]
        if ym not in months:
            months[ym] = {"b1": 1.0, "m3": 1.0}
        months[ym]["b1"] *= (1.0 + rb["ret"])
        months[ym]["m3"] *= (1.0 + rm["ret"])
    monthly_tbl = [
        {
            "month": ym,
            "b1_close_pct": round((v["b1"] - 1.0) * 100.0, 2),
            "m3_close_pct": round((v["m3"] - 1.0) * 100.0, 2),
            "diff_pp": round((v["m3"] - v["b1"]) * 100.0, 2),
        }
        for ym, v in sorted(months.items())
    ]

    return {
        "june_total_rebs": june_total_rebs,
        "june_diff_rebs": june_diff_rebs,
        "june_b1_active_days": june_b1_active,
        "june_m3_active_days": june_m3_active,
        "diff_rows": diff_rows,
        "monthly_close": monthly_tbl,
    }


# ---------------------------------------------------------------------------
# Module D: Publication-Grade matplotlib PNG Charts (Crisp CJK)
# ---------------------------------------------------------------------------

def _setup_mpl_cjk() -> str:
    chosen = "DejaVu Sans"
    for cand in ("Noto Sans CJK SC", "Noto Sans CJK JP", "Microsoft YaHei", "SimHei", "WenQuanYi Zen Hei"):
        if any(cand.lower() in f.name.lower() for f in matplotlib.font_manager.fontManager.ttflist):
            chosen = cand
            break
    plt.rcParams.update({
        "font.sans-serif": [chosen, "DejaVu Sans"],
        "axes.unicode_minus": False,
        "figure.dpi": 200,
        "savefig.dpi": 200,
        "axes.edgecolor": "#cbd5e1",
        "axes.linewidth": 0.8,
        "axes.facecolor": "#fcfdff",
        "figure.facecolor": "#ffffff",
        "grid.color": "#e2e8f0",
        "grid.linewidth": 0.65,
    })
    return chosen


def _shade_regimes(ax, dt_idx: pd.DatetimeIndex, states: List[str], modes: Optional[List[str]] = None) -> None:
    colors = {"bull": ("#16a34a", 0.11), "bear": ("#dc2626", 0.08)}
    n = len(states)
    i = 0
    while i < n:
        st = states[i]
        if modes is not None and modes[i] == "cash":
            j = i
            while j + 1 < n and modes[j + 1] == "cash":
                j += 1
            ax.axvspan(dt_idx[i], dt_idx[j], color="#94a3b8", alpha=0.14, lw=0, zorder=0)
            i = j + 1
            continue
        if st in colors:
            j = i
            while j + 1 < n and states[j + 1] == st and (modes is None or modes[j + 1] != "cash"):
                j += 1
            col, alp = colors[st]
            ax.axvspan(dt_idx[i], dt_idx[j], color=col, alpha=alp, lw=0, zorder=0)
            i = j + 1
        else:
            i += 1


def _add_end_labels(ax, x_last, items: List[Tuple[float, str, str]], log_scale: bool = False) -> None:
    """Place non-overlapping end-of-line callout pills on right margin."""
    # Sort by value descending and nudge minimally so labels never collide
    ymin, ymax = ax.get_ylim()
    if log_scale:
        span = math.log(max(ymax, 1e-6)) - math.log(max(ymin, 1e-6))
        pos = [[math.log(max(v, 1e-6)), v, lbl, col] for v, lbl, col in items]
        min_gap = span * 0.068
    else:
        span = ymax - ymin
        pos = [[v, v, lbl, col] for v, lbl, col in items]
        min_gap = span * 0.072

    pos.sort(key=lambda x: x[0], reverse=True)
    for k in range(1, len(pos)):
        if pos[k - 1][0] - pos[k][0] < min_gap:
            pos[k][0] = pos[k - 1][0] - min_gap

    for y_adj_t, y_orig, lbl, col in pos:
        y_txt = math.exp(y_adj_t) if log_scale else y_adj_t
        ax.annotate(
            lbl,
            xy=(x_last, y_orig),
            xytext=(x_last + pd.Timedelta(days=14 if log_scale else 3), y_txt),
            fontsize=8.0,
            fontweight="bold",
            color=col,
            va="center",
            ha="left",
            bbox=dict(boxstyle="round,pad=0.22", fc="white", ec=col, lw=0.9, alpha=0.94),
            arrowprops=dict(arrowstyle="-", color=col, lw=0.7, alpha=0.6),
            clip_on=False,
        )


def render_charts(
    out_dir: Path,
    sims: Dict[str, Dict[str, Any]],
    states_full: List[str],
    modes_full: List[str],
    diff_rows_june: List[Dict[str, Any]],
) -> List[str]:
    font_name = _setup_mpl_cjk()
    print(f"  Using matplotlib CJK font: {font_name}", flush=True)
    charts_dir = out_dir / "charts"
    charts_dir.mkdir(parents=True, exist_ok=True)

    dates_s = sims["B1_Close"]["dates"]
    dt_idx = pd.to_datetime(dates_s)
    cut_dt = pd.Timestamp(OLD_CUTOFF)

    # Full period curves & metrics
    m_b1c = calc_metrics(sims["B1_Close"]["daily_rets"], dates_s, sims["B1_Close"]["cost_sum"], sims["B1_Close"]["turnover_sum"])
    m_m3c = calc_metrics(sims["M3_Close"]["daily_rets"], dates_s, sims["M3_Close"]["cost_sum"], sims["M3_Close"]["turnover_sum"])
    m_b1o = calc_metrics(sims["B1_Open"]["daily_rets"], dates_s, sims["B1_Open"]["cost_sum"], sims["B1_Open"]["turnover_sum"])
    m_m3o = calc_metrics(sims["M3_Open"]["daily_rets"], dates_s, sims["M3_Open"]["cost_sum"], sims["M3_Open"]["turnover_sum"])

    nav_b1c = np.asarray(sims["B1_Close"]["nav_series"], dtype=np.float64)
    nav_m3c = np.asarray(sims["M3_Close"]["nav_series"], dtype=np.float64)
    nav_b1o = np.asarray(sims["B1_Open"]["nav_series"], dtype=np.float64)
    nav_m3o = np.asarray(sims["M3_Open"]["nav_series"], dtype=np.float64)

    # ================= CHART 1: Full 5 Years (2022-01-04 ~ 2026-12-31) =================
    fig, (ax1, ax2, ax3) = plt.subplots(
        3, 1, figsize=(14.6, 9.8), sharex=True,
        gridspec_kw={"height_ratios": [3.2, 1.15, 1.15], "hspace": 0.10},
    )
    for ax in (ax1, ax2, ax3):
        _shade_regimes(ax, dt_idx, states_full)
        ax.axvline(cut_dt, color="#475569", lw=1.1, ls=":", alpha=0.85, zorder=2)
        ax.grid(True, which="major", alpha=0.75)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)

    ax1.plot(dt_idx, nav_m3c, color="#2563eb", lw=2.3, zorder=5,
             label=f"新策略 B1+M3 (14:57 Close)  {m_m3c['total_return_pct']:+.1f}% | DD {m_m3c['max_drawdown_pct']:.1f}% | Sh {m_m3c['sharpe']:.2f} | Cal {m_m3c['calmar']:.1f}")
    ax1.plot(dt_idx, nav_b1c, color="#64748b", lw=1.6, ls="--", zorder=4,
             label=f"生产策略 B1 (14:57 Close)     {m_b1c['total_return_pct']:+.1f}% | DD {m_b1c['max_drawdown_pct']:.1f}% | Sh {m_b1c['sharpe']:.2f} | Cal {m_b1c['calmar']:.1f}")
    ax1.plot(dt_idx, nav_m3o, color="#059669", lw=2.1, zorder=5,
             label=f"新策略 B1+M3 (T+1 Open)     {m_m3o['total_return_pct']:+.1f}% | DD {m_m3o['max_drawdown_pct']:.1f}% | Sh {m_m3o['sharpe']:.2f} | Cal {m_m3o['calmar']:.1f}")
    ax1.plot(dt_idx, nav_b1o, color="#d97706", lw=1.55, ls="-.", zorder=4,
             label=f"生产策略 B1 (T+1 Open)        {m_b1o['total_return_pct']:+.1f}% | DD {m_b1o['max_drawdown_pct']:.1f}% | Sh {m_b1o['sharpe']:.2f} | Cal {m_b1o['calmar']:.1f}")
    ax1.set_yscale("log")
    ax1.set_ylabel("累计净值（对数轴，初始=1.0）", fontsize=10, fontweight="bold", color="#1e293b")
    ax1.set_ylim(0.86, max(nav_m3c.max(), nav_m3o.max(), nav_b1c.max()) * 1.24)
    ax1.set_title(
        "ETF 生产策略（dyn_pct_env + B1） vs 新策略（B1 + M3 缠论加分 w=0.06）  |  2022-01-04 ~ 2026-12-31（75只ETF）",
        fontsize=13, fontweight="bold", color="#0f172a", pad=12,
    )
    ax1.text(cut_dt - pd.Timedelta(days=12), ax1.get_ylim()[1] * 0.90, "盲测 OOS →\n(11–12月)",
             ha="right", va="top", fontsize=8.0, color="#334155",
             bbox=dict(boxstyle="round,pad=0.25", fc="#f1f5f9", ec="#94a3b8", lw=0.7, alpha=0.92))

    # Add legend with bull/bear patches
    h1, l1 = ax1.get_legend_handles_labels()
    h1 += [Patch(facecolor="#16a34a", alpha=0.22, label="bull 状态"), Patch(facecolor="#dc2626", alpha=0.18, label="bear 状态")]
    l1 += ["bull 状态", "bear 状态"]
    ax1.legend(h1, l1, loc="upper left", fontsize=8.5, frameon=True, facecolor="#ffffff", edgecolor="#cbd5e1", framealpha=0.95)

    _add_end_labels(ax1, dt_idx[-1], [
        (float(nav_m3c[-1]), f"M3·C {nav_m3c[-1]:.2f}", "#2563eb"),
        (float(nav_b1c[-1]), f"B1·C {nav_b1c[-1]:.2f}", "#475569"),
        (float(nav_m3o[-1]), f"M3·O {nav_m3o[-1]:.2f}", "#059669"),
        (float(nav_b1o[-1]), f"B1·O {nav_b1o[-1]:.2f}", "#b45309"),
    ], log_scale=True)

    # Panel 2: Underwater Drawdown
    ax2.fill_between(dt_idx, m_b1c["dd_series"], 0, color="#94a3b8", alpha=0.22, lw=0)
    ax2.plot(dt_idx, m_b1c["dd_series"], color="#64748b", lw=1.0, ls="--", label=f"B1 Close ({m_b1c['max_drawdown_pct']:.1f}%)")
    ax2.plot(dt_idx, m_m3c["dd_series"], color="#2563eb", lw=1.35, label=f"M3 Close ({m_m3c['max_drawdown_pct']:.1f}%)")
    ax2.plot(dt_idx, m_b1o["dd_series"], color="#d97706", lw=1.0, ls="-.", label=f"B1 Open ({m_b1o['max_drawdown_pct']:.1f}%)")
    ax2.plot(dt_idx, m_m3o["dd_series"], color="#059669", lw=1.35, label=f"M3 Open ({m_m3o['max_drawdown_pct']:.1f}%)")
    ax2.set_ylabel("水下回撤 (%)", fontsize=9.5, fontweight="bold", color="#1e293b")
    ax2.legend(loc="lower left", ncol=4, fontsize=8.0, frameon=True, facecolor="white", framealpha=0.92, edgecolor="#cbd5e1")

    # Panel 3: Relative Strength Ratio M3 / B1
    rs_c = nav_m3c / np.maximum(nav_b1c, 1e-6)
    rs_o = nav_m3o / np.maximum(nav_b1o, 1e-6)
    ax3.axhline(1.0, color="#475569", lw=0.9, ls="--", alpha=0.7)
    ax3.plot(dt_idx, rs_c, color="#2563eb", lw=1.6, label=f"M3 / B1 (Close) 期末 {rs_c[-1]:.3f}×")
    ax3.plot(dt_idx, rs_o, color="#059669", lw=1.6, label=f"M3 / B1 (Open) 期末 {rs_o[-1]:.3f}×")
    ax3.fill_between(dt_idx, rs_o, 1.0, where=(rs_o >= 1.0), color="#059669", alpha=0.10, interpolate=True)
    ax3.fill_between(dt_idx, rs_o, 1.0, where=(rs_o < 1.0), color="#dc2626", alpha=0.08, interpolate=True)
    ax3.set_ylabel("相对强弱\nM3 ÷ B1", fontsize=9.5, fontweight="bold", color="#1e293b")
    ax3.legend(loc="upper left", ncol=2, fontsize=8.2, frameon=True, facecolor="white", framealpha=0.92, edgecolor="#cbd5e1")
    ax3.xaxis.set_major_locator(mdates.YearLocator())
    ax3.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
    ax3.set_xlim(dt_idx[0], dt_idx[-1] + pd.Timedelta(days=195))

    p_full = charts_dir / "etf_prod_vs_m3_full.png"
    fig.savefig(p_full, bbox_inches="tight", pad_inches=0.22, facecolor="white")
    plt.close(fig)

    # ================= CHART 2: Since June 2026 Zoom (2026-06-01 ~ 2026-12-31) =================
    mask = np.array([d >= JUNE_START for d in dates_s], dtype=bool)
    dt_j = dt_idx[mask]
    st_j = [s for s, m in zip(states_full, mask) if m]
    md_j = [mo for mo, m in zip(modes_full, mask) if m]
    ds_j = [d for d, m in zip(dates_s, mask) if m]

    def _norm(arr: np.ndarray) -> np.ndarray:
        sub = arr[mask]
        return sub / sub[0]

    nb1c_j, nm3c_j = _norm(nav_b1c), _norm(nav_m3c)
    nb1o_j, nm3o_j = _norm(nav_b1o), _norm(nav_m3o)

    def _dd_pct(n_arr: np.ndarray) -> np.ndarray:
        return (n_arr / np.maximum.accumulate(n_arr) - 1.0) * 100.0

    fig, (ax1, ax2) = plt.subplots(
        2, 1, figsize=(14.2, 8.2), sharex=True,
        gridspec_kw={"height_ratios": [2.85, 1.25], "hspace": 0.11},
    )
    for ax in (ax1, ax2):
        _shade_regimes(ax, dt_j, st_j, modes=md_j)
        ax.axvline(cut_dt, color="#334155", lw=1.2, ls=":", alpha=0.9, zorder=2)
        ax.grid(True, alpha=0.75)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)

    ax1.axhline(1.0, color="#64748b", lw=0.8, alpha=0.55)
    ax1.plot(dt_j, nm3c_j, color="#2563eb", lw=2.4, zorder=5,
             label=f"新策略 B1+M3 (14:57 Close)  {(nm3c_j[-1]-1)*100:+.2f}% | 区间DD {_dd_pct(nm3c_j).min():.2f}%")
    ax1.plot(dt_j, nb1c_j, color="#64748b", lw=1.7, ls="--", zorder=4,
             label=f"生产策略 B1 (14:57 Close)     {(nb1c_j[-1]-1)*100:+.2f}% | 区间DD {_dd_pct(nb1c_j).min():.2f}%")
    ax1.plot(dt_j, nm3o_j, color="#059669", lw=2.2, zorder=5,
             label=f"新策略 B1+M3 (T+1 Open)     {(nm3o_j[-1]-1)*100:+.2f}% | 区间DD {_dd_pct(nm3o_j).min():.2f}%")
    ax1.plot(dt_j, nb1o_j, color="#d97706", lw=1.65, ls="-.", zorder=4,
             label=f"生产策略 B1 (T+1 Open)        {(nb1o_j[-1]-1)*100:+.2f}% | 区间DD {_dd_pct(nb1o_j).min():.2f}%")

    # Mark divergence rebalance dates lightly on the M3 close curve
    d_pos_j = {d: k for k, d in enumerate(ds_j)}
    div_dates = [r["date"] for r in diff_rows_june if r["event"] in ("周调仓", "空仓恢复")]
    if div_dates:
        xs = [dt_j[d_pos_j[d]] for d in div_dates if d in d_pos_j]
        ys = [nm3c_j[d_pos_j[d]] for d in div_dates if d in d_pos_j]
        ax1.scatter(xs, ys, s=26, color="#2563eb", edgecolor="white", lw=0.7, zorder=6, label="持仓分歧调仓日")

    ax1.set_ylabel("区间归一净值（2026-06-01 = 1.00）", fontsize=10, fontweight="bold", color="#1e293b")
    ymin_j = min(nb1c_j.min(), nm3c_j.min(), nb1o_j.min(), nm3o_j.min())
    ymax_j = max(nb1c_j.max(), nm3c_j.max(), nb1o_j.max(), nm3o_j.max())
    ax1.set_ylim(ymin_j - 0.03, ymax_j + 0.055)
    ax1.set_title(
        "2026 年 6 月以来放大对比（2026-06-01 ~ 2026-12-31）· 含 11–12 月新增盲测 OOS",
        fontsize=13, fontweight="bold", color="#0f172a", pad=12,
    )
    ax1.text(cut_dt - pd.Timedelta(days=1), ymax_j + 0.042, "原数据截止 (11-03)\n右侧为新增盲测 →",
             ha="right", va="top", fontsize=8.0, color="#334155",
             bbox=dict(boxstyle="round,pad=0.22", fc="#f1f5f9", ec="#94a3b8", lw=0.7, alpha=0.92))

    hj, lj = ax1.get_legend_handles_labels()
    hj += [
        Patch(facecolor="#16a34a", alpha=0.22, label="bull"),
        Patch(facecolor="#dc2626", alpha=0.18, label="bear"),
        Patch(facecolor="#94a3b8", alpha=0.25, label="cash 锁仓"),
    ]
    lj += ["bull", "bear", "cash 锁仓"]
    ax1.legend(hj, lj, loc="upper left", fontsize=8.2, ncol=1, frameon=True, facecolor="white", edgecolor="#cbd5e1", framealpha=0.95)

    _add_end_labels(ax1, dt_j[-1], [
        (float(nm3c_j[-1]), f"M3·C {(nm3c_j[-1]-1)*100:+.1f}%", "#2563eb"),
        (float(nb1c_j[-1]), f"B1·C {(nb1c_j[-1]-1)*100:+.1f}%", "#475569"),
        (float(nm3o_j[-1]), f"M3·O {(nm3o_j[-1]-1)*100:+.1f}%", "#059669"),
        (float(nb1o_j[-1]), f"B1·O {(nb1o_j[-1]-1)*100:+.1f}%", "#b45309"),
    ], log_scale=False)

    ax2.plot(dt_j, _dd_pct(nb1c_j), color="#64748b", lw=1.1, ls="--", label="B1 Close DD")
    ax2.fill_between(dt_j, _dd_pct(nb1c_j), 0, color="#94a3b8", alpha=0.20, lw=0)
    ax2.plot(dt_j, _dd_pct(nm3c_j), color="#2563eb", lw=1.5, label="M3 Close DD")
    ax2.plot(dt_j, _dd_pct(nb1o_j), color="#d97706", lw=1.1, ls="-.", label="B1 Open DD")
    ax2.plot(dt_j, _dd_pct(nm3o_j), color="#059669", lw=1.5, label="M3 Open DD")
    ax2.set_ylabel("区间回撤 (%)", fontsize=9.5, fontweight="bold", color="#1e293b")
    ax2.legend(loc="lower left", ncol=4, fontsize=8.0, frameon=True, facecolor="white", framealpha=0.92, edgecolor="#cbd5e1")
    ax2.xaxis.set_major_locator(mdates.MonthLocator())
    ax2.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m"))
    ax2.set_xlim(dt_j[0], dt_j[-1] + pd.Timedelta(days=26))

    p_zoom = charts_dir / "etf_prod_vs_m3_202606_12.png"
    fig.savefig(p_zoom, bbox_inches="tight", pad_inches=0.22, facecolor="white")
    plt.close(fig)

    return [str(p_full), str(p_zoom)]


# ---------------------------------------------------------------------------
# Module E: Markdown Report Generator
# ---------------------------------------------------------------------------

def render_ops_report(payload: Dict[str, Any]) -> str:
    rf = payload["refresh_audit"]
    g0 = payload["gate0"]
    full = payload["metrics_full"]
    oos = payload["metrics_blind_oos"]
    june = payload["metrics_since_june"]
    mid = payload["metrics_mid"]
    pur = payload["purified_pool"]
    ops_b1 = payload["ops_stats"]["B1"]
    ops_m3 = payload["ops_stats"]["M3"]
    jd = payload["since_june_diff"]

    lines = [
        "# ETF 池更新（至 2026-12-31）· 生产策略 B1 vs 新策略 B1+M3(w=0.06) 实证与运维报告",
        "",
        f"- **生成时间（CST）**：{payload['generated_at_cst']} · **更新后区间**：`{START_DATE} ~ {payload['end_date']}`（共 **{payload['trading_days']}** 交易日）",
        f"- **图表**：[`charts/etf_prod_vs_m3_full.png`](charts/etf_prod_vs_m3_full.png)（5 年全景） · [`charts/etf_prod_vs_m3_202606_12.png`](charts/etf_prod_vs_m3_202606_12.png)（2026-06 以来放大）",
        "",
        "---",
        "",
        "## 一、75 只 ETF 池数据更新与流动性体检",
        "",
        f"- **更新结果**：成功更新 **{rf['refreshed_count']}/{rf['total_count']}** 只 ETF 至 `{rf['new_max_date']}`（新增 **{rf['appended_rows_total']}** 行，源分布：`{rf['sources']}`，失败：`{rf['failed_codes']}`）",
        f"- **新旧衔接校验（`2026-10-15 ~ 2026-11-03`）**：`pct_chg` 中位绝对差 **`{rf['overlap_med_diff_pct']}%`** / 最大绝对差 `{rf['overlap_max_diff_pct']}%`",
        f"- **Gate 0 历史无损校验（`2022-01-04 ~ 2026-10-29`）**：`B1 Close` = **`{g0['b1_close_oct29']:+.2f}%`**（更新前 `+335.34%`，差 `{g0['diff_pp']:+.2f}pp`）",
        f"- **流动性体检（已统一为近 60 日日均成交额 `万元/日`）**：`< 2000 万/日` 共 **{len(rf['illiquid_lt_2000w'])}** 只，`< 1000 万/日` 共 **{len(rf['illiquid_lt_1000w'])}** 只。",
        "",
    ]
    if rf["illiquid_lt_2000w"]:
        lines.append("| 低流动性 ETF（< 2000 万元/日） | 名称 | 行业 | 近60日日均成交额(万元) |")
        lines.append("| --- | --- | --- | ---: |")
        for x in rf["illiquid_lt_2000w"][:20]:
            lines.append(f"| `{x['code']}` | {x['name']} | {x['industry']} | `{x['avg_wan']:.1f}` |")
        lines.append("")

    lines += [
        "---",
        "",
        "## 二、更新后全期表现 + 新增 11–12 月纯盲测 OOS + 净化池对照",
        "",
        "| 策略 / 口径 | 5年全期 (`22-01~26-12`) | 回撤 / Sharpe / Calmar | `2026` 全年 | `2026-06~12` | **新增盲测 `11-04~12-31`** |",
        "| --- | ---: | --- | ---: | ---: | ---: |",
    ]
    for key, lbl in [
        ("B1_Close", "生产策略 B1 (14:57 Close)"),
        ("M3_Close", "**新策略 B1+M3 (14:57 Close)**"),
        ("B1_Open", "生产策略 B1 (T+1 Open)"),
        ("M3_Open", "**新策略 B1+M3 (T+1 Open)**"),
    ]:
        fm, jm, om = full[key], june[key], oos[key]
        lines.append(
            f"| {lbl} | `{fm['total_return_pct']:+.2f}%` | `{fm['max_drawdown_pct']:.2f}%` / `{fm['sharpe']:.3f}` / `{fm['calmar']:.2f}` | "
            f"`{fm['yearly_returns_pct'].get('2026',0):+.2f}%` | `{jm['total_return_pct']:+.2f}%` (DD `{jm['max_drawdown_pct']:.2f}%`) | "
            f"**`{om['total_return_pct']:+.2f}%`** (DD `{om['max_drawdown_pct']:.2f}%`) |"
        )

    lines += [
        "",
        f"### 净化流动性池敏感性（剔除 `< 2000 万元/日` 非 D6 标的，共剔除 **{pur['excluded_count']}** 只）",
        "| 口径 | 原 75 只池 B1 / M3 | 净化池 B1 / M3 | M3 净超额（净化后） |",
        "| --- | --- | --- | ---: |",
        f"| `14:57 Close` | `{full['B1_Close']['total_return_pct']:+.2f}%` / `{full['M3_Close']['total_return_pct']:+.2f}%` | `{pur['close']['B1']['total_return_pct']:+.2f}%` / `{pur['close']['M3']['total_return_pct']:+.2f}%` | `{pur['close']['M3']['total_return_pct']-pur['close']['B1']['total_return_pct']:+.2f}pp` |",
        f"| `T+1 Open` | `{full['B1_Open']['total_return_pct']:+.2f}%` / `{full['M3_Open']['total_return_pct']:+.2f}%` | `{pur['next_open']['B1']['total_return_pct']:+.2f}%` / `{pur['next_open']['M3']['total_return_pct']:+.2f}%` | `{pur['next_open']['M3']['total_return_pct']-pur['next_open']['B1']['total_return_pct']:+.2f}pp` |",
        "",
        "### 执行延迟光谱（即时性敏感度 · `2022-01 ~ 2026-12`）",
        "| 策略 | `14:57 Close` (T日尾盘) | `T+1 Open` (次日开盘) | `T+1 Mid` (`0.5*(O+C)`) | `Open - Close` 损耗 | `Mid - Close` 损耗 |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
        f"| 生产策略 B1 | `{full['B1_Close']['total_return_pct']:+.2f}%` (Sh `{full['B1_Close']['sharpe']:.3f}`) | `{full['B1_Open']['total_return_pct']:+.2f}%` (Sh `{full['B1_Open']['sharpe']:.3f}`) | `{mid['B1_Mid']['total_return_pct']:+.2f}%` (Sh `{mid['B1_Mid']['sharpe']:.3f}`) | `{full['B1_Open']['total_return_pct']-full['B1_Close']['total_return_pct']:+.2f}pp` | `{mid['B1_Mid']['total_return_pct']-full['B1_Close']['total_return_pct']:+.2f}pp` |",
        f"| **新策略 B1+M3** | `{full['M3_Close']['total_return_pct']:+.2f}%` (Sh `{full['M3_Close']['sharpe']:.3f}`) | `{full['M3_Open']['total_return_pct']:+.2f}%` (Sh `{full['M3_Open']['sharpe']:.3f}`) | `{mid['M3_Mid']['total_return_pct']:+.2f}%` (Sh `{mid['M3_Mid']['sharpe']:.3f}`) | `{full['M3_Open']['total_return_pct']-full['M3_Close']['total_return_pct']:+.2f}pp` | `{mid['M3_Mid']['total_return_pct']-full['M3_Close']['total_return_pct']:+.2f}pp` |",
        "",
        "---",
        "",
        "## 三、交易频率、持仓周期与调仓结构（5 年统计）",
        "",
        "| 运维指标 | 生产策略 B1 | 新策略 B1+M3 (`w=0.06`) |",
        "| --- | ---: | ---: |",
        f"| 总交易日 / 实际动仓日数 | `{ops_b1['trading_days']}` / **`{ops_b1['active_trade_days']}`** 天 | `{ops_m3['trading_days']}` / **`{ops_m3['active_trade_days']}`** 天 |",
        f"| 年均 / 月均动仓次数 | `{ops_b1['active_days_per_year']}` 次/年 · **`{ops_b1['active_days_per_month']}`** 次/月 | `{ops_m3['active_days_per_year']}` 次/年 · **`{ops_m3['active_days_per_month']}`** 次/月 |",
        f"| 其中：常规周调仓 / 空仓恢复 / 盘中止损日 | `{ops_b1['regular_weekly_trade_days']}` / `{ops_b1['cash_recover_days']}` / `{ops_b1['midweek_stop_days']}` | `{ops_m3['regular_weekly_trade_days']}` / `{ops_m3['cash_recover_days']}` / `{ops_m3['midweek_stop_days']}` |",
        f"| 5 年总买 / 卖单笔数（周均笔数） | `{ops_b1['buy_orders']}` / `{ops_b1['sell_orders']}` (**`{ops_b1['orders_per_week']}`** 笔/周) | `{ops_m3['buy_orders']}` / `{ops_m3['sell_orders']}` (**`{ops_m3['orders_per_week']}`** 笔/周) |",
        f"| 5 年止损触发总笔数 | `{ops_b1['total_stop_exits']}` 笔 | `{ops_m3['total_stop_exits']}` 笔 |",
        f"| 周调仓换股数分布 (`0/1/2/3` 只) | `{ops_b1['weekly_churn_hist']['0']} / {ops_b1['weekly_churn_hist']['1']} / {ops_b1['weekly_churn_hist']['2']} / {ops_b1['weekly_churn_hist']['3']}` | `{ops_m3['weekly_churn_hist']['0']} / {ops_m3['weekly_churn_hist']['1']} / {ops_m3['weekly_churn_hist']['2']} / {ops_m3['weekly_churn_hist']['3']}` |",
        f"| 单笔持仓天数（均值 / 中位 / P25–P75） | `{ops_b1['hold_days_mean']}` / **`{ops_b1['hold_days_median']}`** / `{ops_b1['hold_days_p25']}–{ops_b1['hold_days_p75']}` 天 | `{ops_m3['hold_days_mean']}` / **`{ops_m3['hold_days_median']}`** / `{ops_m3['hold_days_p25']}–{ops_m3['hold_days_p75']}` 天 |",
        f"| 持仓占比 (`≤5日 / 6–15日 / >15日`) | `{ops_b1['pct_hold_le5']}% / {ops_b1['pct_hold_6_15']}% / {ops_b1['pct_hold_gt15']}%` | `{ops_m3['pct_hold_le5']}% / {ops_m3['pct_hold_6_15']}% / {ops_m3['pct_hold_gt15']}%` |",
        f"| 年化单边换手 / 5 年总成本损耗 | `{ops_b1['ann_turnover_x']}×` / `-{ops_b1['total_cost_pct']}%` | `{ops_m3['ann_turnover_x']}×` / `-{ops_m3['total_cost_pct']}%` |",
        "",
        "---",
        "",
        "## 四、2026 年 6 月以来月度对比与逐笔分歧台账",
        "",
        f"- **调仓分歧频率**：`2026-06-01 ~ 2026-12-31` 共 **{jd['june_total_rebs']}** 个调仓日，其中 **{jd['june_diff_rebs']}** 个出现持仓分歧；实际动仓日数 `B1={jd['june_b1_active_days']}` vs `M3={jd['june_m3_active_days']}`。",
        "",
        "| 月份 | B1 (`Close`) | M3 (`Close`) | 差值 |",
        "| --- | ---: | ---: | ---: |",
    ]
    for mr in jd["monthly_close"]:
        lines.append(f"| `{mr['month']}` | `{mr['b1_close_pct']:+.2f}%` | `{mr['m3_close_pct']:+.2f}%` | `{mr['diff_pp']:+.2f}pp` |")

    lines += [
        "",
        "### 2026-06 以来全部操作分歧明细（仅列出 B1 与 M3 持仓/止损不同的日期）",
        "",
        "| 日期 | 状态/模式 | 事件 | B1 持仓 | M3 持仓 | B1 独有（被换出） | M3 独有（新换入） |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]
    for r in jd["diff_rows"]:
        lines.append(
            f"| `{r['date']}` | `{r['state_mode']}` | {r['event']} | {r['b1_holdings']} | {r['m3_holdings']} | {r['b1_only']} | {r['m3_only']} |"
        )
    if not jd["diff_rows"]:
        lines.append("| — | — | 2026-06 以来无持仓分歧 | — | — | — | — |")

    lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# CLI Entrypoint
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="Refresh 75-ETF pool, plot PNG charts & generate ops/since-2026-06 report")
    parser.add_argument("--snapshot", default="data/etf_main_snapshot.tar.gz")
    parser.add_argument("--out", default="reports/etf_chan_fusion")
    parser.add_argument("--workers", type=int, default=max(1, min(os.cpu_count() or 2, 4)))
    args = parser.parse_args()

    t0 = time.time()
    snap_path = Path(args.snapshot)
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory() as tmp:
        root_dir = Path(tmp)
        with tarfile.open(snap_path, "r:gz") as tf:
            tf.extractall(root_dir, filter="data")

        refresh_audit = refresh_snapshot(root_dir)
        new_end = refresh_audit["new_max_date"]
        print(f"  Repacking updated snapshot -> {snap_path} (end={new_end})", flush=True)
        repack_snapshot(root_dir, snap_path)

        print(f"[2/6] Rebuilding world & causal CChan features through {new_end}...", flush=True)
        universe, cfg, prices, calendar = load_raw_snapshot(root_dir)
        world = build_etf_main_world(universe, cfg, prices, calendar, workers=args.workers)
        chan = compute_all_chan_features(world, prices, workers=args.workers)

    # Gate 0 integrity check on historical 2022-01-04..2026-10-29
    print("[3/6] Verifying Gate 0 historical integrity & running 5Y + blind Nov-Dec OOS...", flush=True)
    b1_cfg = FusionCfg(name="B1", w_chan=0.0)
    m3_cfg = FusionCfg(name="M3", w_chan=M3_W_CHAN)

    g0_sim = run_simulation(world, chan, b1_cfg, exec_mode="close", start_date=START_DATE, end_date="2026-10-29")
    g0_m = calc_metrics(g0_sim["daily_rets"], g0_sim["dates"])
    g0_diff = round(g0_m["total_return_pct"] - 335.34, 2)
    print(f"  Gate 0 (22-01~26-10): B1={g0_m['total_return_pct']:+.2f}% (ref +335.34%, diff={g0_diff:+.2f}pp)", flush=True)

    sims = {
        "B1_Close": run_simulation(world, chan, b1_cfg, exec_mode="close", start_date=START_DATE, end_date=new_end),
        "M3_Close": run_simulation(world, chan, m3_cfg, exec_mode="close", start_date=START_DATE, end_date=new_end),
        "B1_Open": run_simulation(world, chan, b1_cfg, exec_mode="next_open", start_date=START_DATE, end_date=new_end),
        "M3_Open": run_simulation(world, chan, m3_cfg, exec_mode="next_open", start_date=START_DATE, end_date=new_end),
    }
    mid_sims = {
        "B1_Mid": run_simulation_next_mid(world, chan, b1_cfg, start_date=START_DATE, end_date=new_end),
        "M3_Mid": run_simulation_next_mid(world, chan, m3_cfg, start_date=START_DATE, end_date=new_end),
    }

    metrics_full = {}
    metrics_blind_oos = {}
    metrics_since_june = {}
    for k, s in sims.items():
        mf = calc_metrics(s["daily_rets"], s["dates"], s["cost_sum"], s["turnover_sum"])
        mf.pop("dd_series", None)
        metrics_full[k] = mf
        mo = slice_metrics(s["daily_rets"], s["dates"], OOS_START, new_end)
        mo.pop("dd_series", None)
        metrics_blind_oos[k] = mo
        mj = slice_metrics(s["daily_rets"], s["dates"], JUNE_START, new_end)
        mj.pop("dd_series", None)
        metrics_since_june[k] = mj
        print(
            f"  {k:10s} | 5Y={mf['total_return_pct']:+7.2f}% (DD {mf['max_drawdown_pct']:.2f}%, Sh {mf['sharpe']:.3f}) "
            f"| 06~12={mj['total_return_pct']:+6.2f}% | BlindOOS(11~12)={mo['total_return_pct']:+6.2f}%",
            flush=True,
        )

    metrics_mid = {}
    for k, s in mid_sims.items():
        mm = calc_metrics(s["daily_rets"], s["dates"], s["cost_sum"], s["turnover_sum"])
        mm.pop("dd_series", None)
        metrics_mid[k] = mm

    # Purified pool check (exclude non-D6 ETFs with avg_amount_60 < 2000 wan)
    sleeve_set = set(str(x) for x in world["cfg"]["dual_mainline"]["sleeve"])
    excl_codes = {x["code"] for x in refresh_audit["illiquid_lt_2000w"] if x["code"] not in sleeve_set}
    pur_world = dict(world)
    fv_pur = world["first_valid"].copy()
    for j, c in enumerate(world["codes"]):
        if c in excl_codes:
            fv_pur[j] = -1
    pur_world["first_valid"] = fv_pur
    purified_pool: Dict[str, Any] = {"excluded_count": len(excl_codes), "excluded_codes": sorted(excl_codes)}
    for em in ("close", "next_open"):
        sb = run_simulation(pur_world, chan, b1_cfg, exec_mode=em, start_date=START_DATE, end_date=new_end)
        sm = run_simulation(pur_world, chan, m3_cfg, exec_mode=em, start_date=START_DATE, end_date=new_end)
        mb = calc_metrics(sb["daily_rets"], sb["dates"])
        mm = calc_metrics(sm["daily_rets"], sm["dates"])
        mb.pop("dd_series", None)
        mm.pop("dd_series", None)
        purified_pool[em] = {"B1": mb, "M3": mm}

    # Module C: Operations ledger & since-2026-06 diff
    print("[4/6] Tracing 5Y trade frequency, holding periods & 2026-06..12 diff...", flush=True)
    b1_trace = trace_operations(world, chan, b1_cfg, start_date=START_DATE, end_date=new_end)
    m3_trace = trace_operations(world, chan, m3_cfg, start_date=START_DATE, end_date=new_end)
    since_june_diff = build_since_june_diff(world, chan, b1_trace, m3_trace, start_date=JUNE_START)
    print(f"  B1 active={b1_trace['stats']['active_trade_days']}d ({b1_trace['stats']['active_days_per_month']}/mo) | "
          f"M3 active={m3_trace['stats']['active_trade_days']}d ({m3_trace['stats']['active_days_per_month']}/mo) | "
          f"June-Dec diff events={len(since_june_diff['diff_rows'])}", flush=True)

    # Module D: Render two refined PNG charts
    print("[5/6] Rendering publication-grade PNG charts...", flush=True)
    states_slice = [r["state"] for r in b1_trace["ledger"]]
    modes_slice = [r["dual_mode"] for r in b1_trace["ledger"]]
    chart_paths = render_charts(out_dir, sims, states_slice, modes_slice, since_june_diff["diff_rows"])
    print(f"  Saved charts: {chart_paths}", flush=True)

    # Module E: Save report & compact JSON
    print("[6/6] Writing report & compact JSON...", flush=True)
    payload = {
        "generated_at_cst": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
        "end_date": new_end,
        "trading_days": len(sims["B1_Close"]["dates"]),
        "m3_w_chan": M3_W_CHAN,
        "refresh_audit": refresh_audit,
        "gate0": {"b1_close_oct29": g0_m["total_return_pct"], "diff_pp": g0_diff},
        "metrics_full": metrics_full,
        "metrics_blind_oos": metrics_blind_oos,
        "metrics_since_june": metrics_since_june,
        "metrics_mid": metrics_mid,
        "purified_pool": purified_pool,
        "ops_stats": {"B1": b1_trace["stats"], "M3": m3_trace["stats"]},
        "since_june_diff": since_june_diff,
        "charts": chart_paths,
    }
    (out_dir / "etf_prod_vs_m3_ops_data.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    (out_dir / "etf_prod_vs_m3_ops_report.md").write_text(render_ops_report(payload), encoding="utf-8")
    print(f"DONE in {time.time()-t0:.1f}s!", flush=True)


if __name__ == "__main__":
    main()
