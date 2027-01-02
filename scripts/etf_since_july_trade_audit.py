#!/usr/bin/env python3
"""Since-July (2026-07-01..2026-12-31) Trade Audit, Reverse-Repo Comparison & Live Parity Self-Test.

Evaluates frozen production strategy C2 + M3 (w_chan=0.06) on V3_Clean (64 ETFs) & V0 (75 ETFs):
  - V3_Clean: P0, C2+M3 (0% Cash), C2+M3 + 逆回购(1.80%年化), C2+M3 + 511260国债
  - V0:       P0, C2+M3 (0% Cash), C2+M3 + 逆回购(1.80%年化)
Across 5Y (2022-01-04..2026-12-31) and Since-July (2026-07-01..2026-12-31), Close (primary) + Open check.

Then performs a complete trade-by-trade audit of V3_Clean C2+M3 + 逆回购 (2026-07-01..2026-12-31),
and executes an end-to-end parity self-test of `scripts/live_c2m3_signal.py` on 2026-12-31.

Pure Markdown/text + JSON outputs (NO HTML). NEVER modifies data/etf_main_snapshot.tar.gz.
All akshare calls run strictly sequentially on the main thread before any mp.Pool usage.
"""

from __future__ import annotations

import argparse
import copy
import faulthandler
import json
import math
import os
import subprocess
import sys
import tarfile
import tempfile
import time
from collections import defaultdict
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

from etf_c1c2_acceptance_and_v3_pool import compute_cont_sig_p  # noqa: E402
from etf_chan_fusion_backtest import (  # noqa: E402
    START_DATE,
    _backward_adjust,
    _tier_scale,
    calc_metrics,
    cost_of,
    load_raw_snapshot,
    slice_metrics,
)
from etf_continuous_env_study import STOP_COOLDOWN_DAYS, build_comp_with_latch_mats  # noqa: E402
from etf_overfit_forensics import assemble_world, extend_superset  # noqa: E402
from etf_pool_audit_and_v2_study import precompute_superset  # noqa: E402
from etf_scoring_upgrade_study import (  # noqa: E402
    BOND_CODE,
    BOND_SENTINEL,
    M3_W_CHAN,
    align_bond_arrays,
)
from live_c2m3_signal import CSV_COLS, ZS_LABEL, _fetch_one_sina_full  # noqa: E402

CST = timezone(timedelta(hours=8))

JULY_START = "2026-07-01"
END_DATE = "2026-12-31"
REPO_ANNUAL_YIELD = 0.018
REPO_FEE_RATE = 1e-5
MIN_IDLE_WEIGHT = 0.02


def _sanitize_json(obj: Any) -> Any:
    if isinstance(obj, float):
        return None if (math.isnan(obj) or math.isinf(obj)) else obj
    if isinstance(obj, (np.floating,)):
        v = float(obj)
        return None if (math.isnan(v) or math.isinf(v)) else v
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (np.bool_,)):
        return bool(obj)
    if isinstance(obj, dict):
        return {str(k): _sanitize_json(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_sanitize_json(v) for v in obj]
    return obj


def _select_target(
    i: int,
    world: Dict[str, Any],
    cs: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    is_p0: bool,
    w_chan: float,
    state: str,
    mode: str,
    top_n: int = 3,
) -> Dict[str, float]:
    if mode == "cash":
        return {}
    codes = world["codes"]
    fv = world["first_valid"]
    pit = world["pit"]
    sleeve_mask = world["sleeve_mask"]
    e = world["ewm_rank"][i]
    d = world["def_rank"][i]
    cscore = chan["chan_score"][i]
    eligible = (fv >= 0) & (i >= fv + pit)

    if mode == "growth":
        score = e.copy()
        eligible = eligible & (~sleeve_mask) & np.isfinite(e)
        k_lim = top_n
    elif mode == "defense":
        score = d.copy()
        eligible = eligible & sleeve_mask & np.isfinite(d)
        k_lim = 3
    else:
        blend = {"bull": 1.0, "transition": 0.5, "bear": 0.0}[state] if is_p0 else float(cs["exp_c"][i])
        score = blend * e + (1.0 - blend) * d
        eligible = eligible & np.isfinite(e) & np.isfinite(d)
        k_lim = top_n

    if w_chan > 0.0 and mode in ("prod", "growth"):
        score = score + w_chan * cscore

    cand = np.flatnonzero(eligible & np.isfinite(score))
    if len(cand) == 0:
        return {}
    order = cand[np.argsort(-score[cand], kind="mergesort")][:k_lim]
    w_each = 1.0 / len(order)
    return {codes[int(j)]: w_each for j in order}


def run_audit_sim(
    world: Dict[str, Any],
    cs: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    bond_arrs: Dict[str, np.ndarray],
    *,
    is_p0: bool,
    w_chan: float,
    park_mode: str,        # "none" | "repo" | "bond"
    exec_mode: str = "close",
    start_date: str = START_DATE,
    end_date: str = END_DATE,
    record_audit: bool = False,
    name_map: Optional[Dict[str, str]] = None,
    annual_yield: float = REPO_ANNUAL_YIELD,
    fee_rate: float = REPO_FEE_RATE,
    min_idle_w: float = MIN_IDLE_WEIGHT,
    stop_pct: float = 0.05,
    cd_days: int = STOP_COOLDOWN_DAYS,
) -> Dict[str, Any]:
    dates = world["dates"]
    codes = world["codes"]
    close = world["close"]
    open_ = world["open"]
    low = world["low"]
    b_close = bond_arrs["close"]
    b_open = bond_arrs["open"]
    weekly = world["weekly"]
    states = world["states"]
    modes = world["dual_modes"] if is_p0 else cs["modes_wide"]
    n = len(dates)
    ci = {c: j for j, c in enumerate(codes)}
    nm = name_map or {c: c for c in codes}

    s_idx = int(np.searchsorted(dates, start_date, side="left"))
    e_idx = int(np.searchsorted(dates, end_date, side="right")) - 1

    def _px_close(c: str, idx_i: int) -> float:
        return float(b_close[idx_i]) if c == BOND_SENTINEL else float(close[idx_i, ci[c]])

    def _px_open(c: str, idx_i: int) -> float:
        return float(b_open[idx_i]) if c == BOND_SENTINEL else float(open_[idx_i, ci[c]])

    def _apply_bond(eq_t: Dict[str, float], idx_i: int) -> Dict[str, float]:
        t = dict(eq_t)
        if park_mode == "bond" and np.isfinite(b_close[idx_i]) and b_close[idx_i] > 0.0:
            idle = max(0.0, 1.0 - sum(t.values()))
            if idle > 1e-6:
                t[BOND_SENTINEL] = idle
        return t

    nav = 1.0
    ever = False
    prev_w: Dict[str, float] = {}
    peaks: Dict[str, float] = {}
    bull_age = 0
    bull_stopped: Set[str] = set()
    cooldown_until: Dict[str, int] = {}
    prev_state = ""
    prev_mode = "prod"

    sim_dates: List[str] = []
    daily_rets: List[float] = []
    daily_navs: List[float] = []
    daily_eq_w: List[float] = []
    daily_idle_w: List[float] = []
    daily_repo_carry: List[float] = []
    daily_cost: List[float] = []

    cost_sum = 0.0
    turnover_sum = 0.0
    repo_fee_sum = 0.0
    repo_simple_sum = 0.0
    repo_active_days = 0
    pending_target: Optional[Dict[str, float]] = None

    # Audit structures (only active when record_audit=True and exec_mode=="close")
    events: List[Dict[str, Any]] = []
    closed_trades: List[Dict[str, Any]] = []
    open_lots: Dict[str, Dict[str, Any]] = {}
    final_snapshot: Dict[str, Any] = {}
    win_nav_start: Optional[float] = None
    win_repo_pnl = 0.0
    win_cost_pnl = 0.0
    win_eq_pnl = 0.0

    for i in range(s_idx, e_idx + 1):
        d = dates[i]
        state = states[i]
        mode = modes[i]
        cash_on = (mode == "cash")
        prev_cash_on = (i > s_idx and prev_mode == "cash")
        cash_switch = (i > s_idx and (not prev_cash_on) and cash_on)
        cash_recover = (i > s_idx and prev_cash_on and (not cash_on))
        due = bool(weekly[i]) or (i == s_idx) or cash_recover

        if state == "bull":
            bull_age = bull_age + 1 if prev_state == "bull" else 1
        else:
            bull_age = 0
            bull_stopped.clear()

        if exec_mode == "next_open":
            pv_nav = nav
            r_carry_d = 0.0
            if i == s_idx:
                step_nav = nav
                step_ret = 0.0
                eq_w = 0.0
                idle_w = 1.0
            else:
                tgt_exec = pending_target if pending_target is not None else prev_w
                ov_ret = 0.0
                w_open: Dict[str, float] = {}
                if prev_w:
                    drifted = {}
                    for c, wt in prev_w.items():
                        p0, p1 = _px_close(c, i - 1), _px_open(c, i)
                        r_ov = (p1 / p0 - 1.0) if (np.isfinite(p0) and np.isfinite(p1) and p0 > 0 and p1 > 0) else 0.0
                        ov_ret += wt * r_ov
                        drifted[c] = wt * (1.0 + r_ov)
                    mult = 1.0 + ov_ret
                    if mult > 0:
                        w_open = {c: v / mult for c, v in drifted.items()}
                nav_open = nav * (1.0 + ov_ret)

                cost = 0.0
                if pending_target is not None:
                    keys = set(w_open) | set(tgt_exec)
                    if not ((not ever) and bool(tgt_exec)):
                        for c in keys:
                            dw = tgt_exec.get(c, 0.0) - w_open.get(c, 0.0)
                            cost += cost_of(dw, nav_open)
                            turnover_sum += abs(dw) * 0.5
                    if tgt_exec:
                        ever = True
                    w_after = dict(tgt_exec)
                else:
                    w_after = w_open

                cost_sum += cost
                nav_after = max(nav_open - cost, 0.0)

                intra_ret = 0.0
                w_close: Dict[str, float] = {}
                if w_after:
                    drifted_c = {}
                    for c, wt in w_after.items():
                        p0, p1 = _px_open(c, i), _px_close(c, i)
                        r_in = (p1 / p0 - 1.0) if (np.isfinite(p0) and np.isfinite(p1) and p0 > 0 and p1 > 0) else 0.0
                        intra_ret += wt * r_in
                        drifted_c[c] = wt * (1.0 + r_in)
                    mult_c = 1.0 + intra_ret
                    if mult_c > 0:
                        w_close = {c: v / mult_c for c, v in drifted_c.items()}
                eq_w = sum(wt for c, wt in w_after.items() if c != BOND_SENTINEL)
                idle_w = max(0.0, 1.0 - eq_w) if park_mode == "repo" else w_after.get(BOND_SENTINEL, max(0.0, 1.0 - eq_w))
                if park_mode == "repo" and idle_w >= min_idle_w:
                    cal_days = max(1, int((pd.Timestamp(d) - pd.Timestamp(dates[i - 1])).days))
                    r_net = annual_yield * (cal_days / 365.0) - fee_rate
                    r_carry_d = idle_w * r_net
                    repo_fee_sum += nav_after * idle_w * fee_rate
                    repo_simple_sum += r_carry_d
                    repo_active_days += 1
                step_nav = nav_after * (1.0 + intra_ret + r_carry_d)
                step_ret = (step_nav / pv_nav - 1.0) if pv_nav > 0 else 0.0
                prev_w = w_close

            nav = step_nav
            sim_dates.append(d)
            daily_rets.append(step_ret)
            daily_navs.append(nav)
            daily_eq_w.append(eq_w)
            daily_idle_w.append(idle_w)
            daily_repo_carry.append(r_carry_d)
            daily_cost.append(0.0)

            if due:
                eq_t = _select_target(i, world, cs, chan, is_p0, w_chan, state, mode)
                if is_p0:
                    if state == "bull" and eq_t:
                        sc = _tier_scale(bull_age, extended=False)
                        if sc < 0.9999:
                            eq_t = {c: wt * sc for c, wt in eq_t.items()}
                    if state == "bull" and bull_stopped:
                        eq_t = {c: wt for c, wt in eq_t.items() if c not in bull_stopped}
                else:
                    hs = float(cs["heat_scale"][i])
                    if mode != "defense" and eq_t:
                        eq_t = {c: wt * hs for c, wt in eq_t.items()}
                    eq_t = {c: wt for c, wt in eq_t.items() if i >= cooldown_until.get(c, -1)}
                changed = True
            else:
                eq_t = {c: wt for c, wt in prev_w.items() if c != BOND_SENTINEL}
                changed = False

            if cash_on:
                if eq_t:
                    changed = True
                eq_t = {}

            if due:
                peaks = {c: v for c, v in peaks.items() if c in eq_t}
                for c in eq_t:
                    cl = close[i, ci[c]]
                    if np.isfinite(cl):
                        peaks[c] = max(peaks.get(c, cl), cl)

            stop_on = True if not is_p0 else (True if state != "bull" else (bull_age > 3))
            if stop_on:
                exits = []
                for c in list(eq_t):
                    j = ci[c]
                    cl = close[i, j]
                    if np.isfinite(cl):
                        peaks[c] = max(peaks.get(c, cl), cl)
                    pk = peaks.get(c)
                    lo = low[i, j]
                    if c in prev_w and pk is not None and np.isfinite(lo) and lo < pk * (1.0 - stop_pct):
                        exits.append(c)
                for c in exits:
                    eq_t.pop(c, None)
                    peaks.pop(c, None)
                    if is_p0:
                        if state == "bull":
                            bull_stopped.add(c)
                    else:
                        cooldown_until[c] = i + cd_days
                    changed = True
            peaks = {c: v for c, v in peaks.items() if c in eq_t}

            pending_target = _apply_bond(eq_t, i) if changed else None
            prev_state = state
            prev_mode = mode
            continue

        # === 14:57 Close execution mode ===
        prev_eq = {c: wt for c, wt in prev_w.items() if c != BOND_SENTINEL}
        if due:
            eq_t = _select_target(i, world, cs, chan, is_p0, w_chan, state, mode)
            if is_p0:
                if state == "bull" and eq_t:
                    sc = _tier_scale(bull_age, extended=False)
                    if sc < 0.9999:
                        eq_t = {c: wt * sc for c, wt in eq_t.items()}
                if state == "bull" and bull_stopped:
                    eq_t = {c: wt for c, wt in eq_t.items() if c not in bull_stopped}
            else:
                hs = float(cs["heat_scale"][i])
                if mode != "defense" and eq_t:
                    eq_t = {c: wt * hs for c, wt in eq_t.items()}
                eq_t = {c: wt for c, wt in eq_t.items() if i >= cooldown_until.get(c, -1)}
            rebal_bond = True
        else:
            eq_t = dict(prev_eq)
            rebal_bond = False

        if cash_on:
            if eq_t:
                rebal_bond = True
            eq_t = {}

        if due:
            peaks = {c: v for c, v in peaks.items() if c in eq_t}
            for c in eq_t:
                cl = close[i, ci[c]]
                if np.isfinite(cl):
                    peaks[c] = max(peaks.get(c, cl), cl)

        stop_exits: List[str] = []
        stop_on = True if not is_p0 else (True if state != "bull" else (bull_age > 3))
        if stop_on:
            for c in list(eq_t):
                j = ci[c]
                cl = close[i, j]
                if np.isfinite(cl):
                    peaks[c] = max(peaks.get(c, cl), cl)
                pk = peaks.get(c)
                lo = low[i, j]
                if c in prev_w and pk is not None and np.isfinite(lo) and lo < pk * (1.0 - stop_pct):
                    stop_exits.append(c)
            for c in stop_exits:
                eq_t.pop(c, None)
                peaks.pop(c, None)
                if is_p0:
                    if state == "bull":
                        bull_stopped.add(c)
                else:
                    cooldown_until[c] = i + cd_days
                rebal_bond = True
        peaks = {c: v for c, v in peaks.items() if c in eq_t}

        if park_mode == "bond" and (rebal_bond or (BOND_SENTINEL not in prev_w and sum(eq_t.values()) < 0.999)):
            target = _apply_bond(eq_t, i)
        elif park_mode == "bond":
            target = dict(eq_t)
            if BOND_SENTINEL in prev_w:
                target[BOND_SENTINEL] = prev_w[BOND_SENTINEL]
        else:
            target = dict(eq_t)

        cost = 0.0
        if not ((not ever) and bool(target)):
            for c in set(prev_w) | set(target):
                dw = target.get(c, 0.0) - prev_w.get(c, 0.0)
                cost += cost_of(dw, nav)
                turnover_sum += abs(dw) * 0.5
        cost_sum += cost
        pv = nav
        nav_after = max(nav - cost, 0.0)
        if target:
            ever = True
        prev_w = dict(target)

        eq_w = sum(wt for c, wt in target.items() if c != BOND_SENTINEL)
        idle_w = max(0.0, 1.0 - eq_w) if park_mode != "bond" else target.get(BOND_SENTINEL, max(0.0, 1.0 - eq_w))
        repo_on = (park_mode == "repo") and (idle_w >= min_idle_w)

        # Record audit events & round trips
        if record_audit and d == JULY_START:
            win_nav_start = pv
        elif record_audit and win_nav_start is None and d > JULY_START:
            win_nav_start = pv

        if record_audit:
            sells = [c for c in sorted(prev_eq) if c not in eq_t]
            buys = [c for c in sorted(eq_t) if c not in prev_eq]
            adjusts = [c for c in sorted(set(prev_eq) & set(eq_t)) if abs(eq_t[c] - prev_eq[c]) >= 0.005]

            # Close exited lots
            for c in sells:
                lot = open_lots.pop(c, None)
                if lot is not None and d >= JULY_START:
                    j = ci[c]
                    ex_px = float(close[i, j])
                    ent_px = lot["entry_px"]
                    tret = (ex_px / ent_px - 1.0) * 100.0 if (np.isfinite(ex_px) and ent_px > 0) else 0.0
                    reason = "5%追踪止损" if c in stop_exits else ("M9a2空仓" if cash_on else "周度轮出")
                    fwd5 = None
                    if reason == "5%追踪止损" and i + 5 < n:
                        p5 = float(close[i + 5, j])
                        if np.isfinite(ex_px) and np.isfinite(p5) and ex_px > 0:
                            fwd5 = round((p5 / ex_px - 1.0) * 100.0, 2)
                    closed_trades.append({
                        "code": c,
                        "name": nm.get(c, c),
                        "entry_date": lot["entry_date"],
                        "exit_date": d,
                        "carry_in": bool(lot["entry_date"] < JULY_START),
                        "exit_reason": reason,
                        "hold_days": int(i - lot["entry_idx"]),
                        "entry_px": round(ent_px, 4),
                        "exit_px": round(ex_px, 4),
                        "trade_ret_pct": round(tret, 2),
                        "win_pnl_pct": round(lot["win_pnl"] * 100.0, 2),
                        "entry_mode": lot["entry_mode"],
                        "entry_chan_score": round(lot["entry_chan_score"], 3),
                        "entry_zs_label": ZS_LABEL.get(lot["entry_zs_pos"], ""),
                        "entry_weight": round(lot["entry_weight"], 4),
                        "fwd_5d_after_stop_pct": fwd5,
                    })

            # Open new lots
            for c in buys:
                j = ci[c]
                ent_px = float(close[i, j])
                zp = int(chan["zs_pos"][i, j])
                open_lots[c] = {
                    "entry_date": d,
                    "entry_idx": i,
                    "entry_px": ent_px,
                    "entry_weight": float(eq_t[c]),
                    "entry_mode": mode,
                    "entry_chan_score": float(chan["chan_score"][i, j]),
                    "entry_zs_pos": zp,
                    "win_pnl": 0.0,
                }

            if d >= JULY_START and (due or cash_switch or cash_recover or stop_exits or sells or buys or adjusts):
                tags = []
                if cash_switch:
                    tags.append("M9a2空仓")
                elif cash_recover:
                    tags.append("空仓恢复")
                elif due:
                    tags.append("周度调仓")
                if stop_exits:
                    tags.append("追踪止损")
                if not tags:
                    tags.append("权重调整")
                holdings = []
                for c, wt in sorted(eq_t.items(), key=lambda x: -x[1]):
                    j = ci[c]
                    zp = int(chan["zs_pos"][i, j])
                    holdings.append({
                        "code": c,
                        "name": nm.get(c, c),
                        "weight": round(wt, 4),
                        "close": round(float(close[i, j]), 4),
                        "chan_score": round(float(chan["chan_score"][i, j]), 3),
                        "zs_label": ZS_LABEL.get(zp, ""),
                        "ewm_rank": round(float(world["ewm_rank"][i, j]), 3) if np.isfinite(world["ewm_rank"][i, j]) else None,
                        "def_rank": round(float(world["def_rank"][i, j]), 3) if np.isfinite(world["def_rank"][i, j]) else None,
                    })
                events.append({
                    "date": d,
                    "event_type": "+".join(tags),
                    "state": state,
                    "mode": mode,
                    "exp_c": round(float(cs["exp_c"][i]), 4) if not is_p0 else None,
                    "heat_scale": round(float(cs["heat_scale"][i]), 4) if not is_p0 else None,
                    "score_pct": round(float(cs["s_ema"][i]), 4) if not is_p0 else None,
                    "sells": [f"{c}({nm.get(c, c)})" for c in sells],
                    "buys": [f"{c}({nm.get(c, c)})" for c in buys],
                    "adjusts": [f"{c}:{prev_eq[c]:.1%}->{eq_t[c]:.1%}" for c in adjusts],
                    "stops": [f"{c}({nm.get(c, c)})" for c in stop_exits],
                    "holdings": holdings,
                    "eq_weight": round(eq_w, 4),
                    "idle_weight": round(idle_w, 4),
                    "repo_on": repo_on,
                    "nav_at_event": nav_after,
                    "cost_pct": round((cost / pv) * 100.0 if pv > 0 else 0.0, 4),
                })

            if d == end_date or i == e_idx:
                final_snapshot = {
                    "date": d,
                    "target_weights": {k: round(v, 6) for k, v in eq_t.items()},
                    "idle_weight": round(idle_w, 6),
                    "dual_mode": mode,
                    "exp_c": round(float(cs["exp_c"][i]), 6) if not is_p0 else None,
                    "heat_scale": round(float(cs["heat_scale"][i]), 6) if not is_p0 else None,
                    "stop_exits": list(stop_exits),
                    "rebalance_due": bool(due),
                }

        # Overnight accrual i -> i+1
        g_eq = 0.0
        g_repo = 0.0
        if i + 1 < n:
            for c, wt in target.items():
                p0, p1 = _px_close(c, i), _px_close(c, i + 1)
                if np.isfinite(p0) and np.isfinite(p1) and p0 > 0:
                    rc = wt * (p1 / p0 - 1.0)
                    g_eq += rc
                    if record_audit and d >= JULY_START and c in open_lots:
                        open_lots[c]["win_pnl"] += rc
            if repo_on:
                cal_days = max(1, int((pd.Timestamp(dates[i + 1]) - pd.Timestamp(dates[i])).days))
                r_net = annual_yield * (cal_days / 365.0) - fee_rate
                g_repo = idle_w * r_net
                repo_fee_sum += nav_after * idle_w * fee_rate
                repo_simple_sum += g_repo
                repo_active_days += 1

        if record_audit and d >= JULY_START:
            win_cost_pnl += (cost / pv) if pv > 0 else 0.0
            win_eq_pnl += g_eq
            win_repo_pnl += g_repo

        nav = nav_after * (1.0 + g_eq + g_repo)
        prev_state = state
        prev_mode = mode
        sim_dates.append(d)
        daily_rets.append((nav / pv - 1.0) if pv > 0 else 0.0)
        daily_navs.append(nav)
        daily_eq_w.append(eq_w)
        daily_idle_w.append(idle_w)
        daily_repo_carry.append(g_repo)
        daily_cost.append((cost / pv) if pv > 0 else 0.0)

    # Finalize event period returns & open positions for audit
    open_positions: List[Dict[str, Any]] = []
    if record_audit:
        for k, ev in enumerate(events):
            nav_now = ev["nav_at_event"]
            nav_nxt = events[k + 1]["nav_at_event"] if k + 1 < len(events) else nav
            ev["period_ret_pct"] = round((nav_nxt / nav_now - 1.0) * 100.0, 2) if nav_now > 0 else 0.0
            ev["nav_at_event"] = round(nav_now, 4)

        for c, lot in sorted(open_lots.items()):
            j = ci[c]
            ex_px = float(close[e_idx, j])
            ent_px = lot["entry_px"]
            tret = (ex_px / ent_px - 1.0) * 100.0 if (np.isfinite(ex_px) and ent_px > 0) else 0.0
            open_positions.append({
                "code": c,
                "name": nm.get(c, c),
                "entry_date": lot["entry_date"],
                "carry_in": bool(lot["entry_date"] < JULY_START),
                "hold_days": int(e_idx - lot["entry_idx"]),
                "entry_px": round(ent_px, 4),
                "last_px": round(ex_px, 4),
                "mtm_ret_pct": round(tret, 2),
                "win_pnl_pct": round(lot["win_pnl"] * 100.0, 2),
                "entry_mode": lot["entry_mode"],
                "entry_chan_score": round(lot["entry_chan_score"], 3),
                "entry_zs_label": ZS_LABEL.get(lot["entry_zs_pos"], ""),
                "cur_weight": round(prev_w.get(c, 0.0), 4),
            })

    nd = max(len(sim_dates), 1)
    full_m = calc_metrics(daily_rets, sim_dates, cost_sum=cost_sum, turnover_sum=turnover_sum)
    july_m = slice_metrics(daily_rets, sim_dates, JULY_START, end_date)

    # Monthly breakdown for 2026-07..12
    monthly: Dict[str, float] = {}
    ym_rets: Dict[str, List[float]] = defaultdict(list)
    for d, r in zip(sim_dates, daily_rets):
        if d >= JULY_START:
            ym_rets[d[:7]].append(r)
    for ym in sorted(ym_rets):
        prod = 1.0
        for r in ym_rets[ym]:
            prod *= (1.0 + r)
        monthly[ym] = round((prod - 1.0) * 100.0, 2)

    # July-window specific KPIs
    j_idx = [k for k, d in enumerate(sim_dates) if d >= JULY_START]
    j_eq_avg = float(np.mean([daily_eq_w[k] for k in j_idx])) * 100.0 if j_idx else 0.0
    j_idle_avg = float(np.mean([daily_idle_w[k] for k in j_idx])) * 100.0 if j_idx else 0.0
    j_repo_sum = float(np.sum([daily_repo_carry[k] for k in j_idx])) * 100.0 if j_idx else 0.0
    j_active = sum(1 for k in j_idx if daily_eq_w[k] > 1e-6)
    j_cost_pct = float(np.sum([daily_cost[k] for k in j_idx])) * 100.0 if j_idx else 0.0

    # Stage breakdown inside 2026-07..12
    stages = {}
    for s_lbl, d0, d1 in [
        ("2026-07", "2026-07-01", "2026-07-31"),
        ("2026-08~09", "2026-08-01", "2026-09-30"),
        ("2026-10", "2026-10-01", "2026-10-31"),
        ("2026-11~12", "2026-11-01", "2026-12-31"),
    ]:
        stages[s_lbl] = slice_metrics(daily_rets, sim_dates, d0, d1)

    return {
        "full": full_m,
        "july": july_m,
        "monthly_july_dec": monthly,
        "stages": stages,
        "ops": {
            "turnover_5y_x": round(turnover_sum, 2),
            "avg_eq_5y_pct": round(float(np.mean(daily_eq_w)) * 100.0, 1),
            "avg_idle_5y_pct": round(float(np.mean(daily_idle_w)) * 100.0, 1),
            "repo_simple_5y_pct": round(repo_simple_sum * 100.0, 2),
            "repo_active_days_5y": repo_active_days,
            "avg_eq_july_pct": round(j_eq_avg, 1),
            "avg_idle_july_pct": round(j_idle_avg, 1),
            "active_days_july": j_active,
            "total_days_july": len(j_idx),
            "repo_simple_july_pct": round(j_repo_sum, 3),
            "cost_july_pct": round(j_cost_pct, 3),
            "cost_5y": round(cost_sum, 4),
            "repo_fee_5y": round(repo_fee_sum, 4),
            "nd": nd,
        },
        "events": events,
        "closed_trades": closed_trades,
        "open_positions": open_positions,
        "win_attrib": {
            "win_eq_simple_pct": round(win_eq_pnl * 100.0, 2),
            "win_repo_simple_pct": round(win_repo_pnl * 100.0, 3),
            "win_cost_simple_pct": round(win_cost_pnl * 100.0, 3),
        },
        "final_snapshot": final_snapshot,
    }


def build_markdown(data: Dict[str, Any]) -> str:
    v3c = data["comparison"]["V3_Clean"]
    v0 = data["comparison"]["V0"]
    audit = data["july_audit_v3c_repo"]
    par = data["parity_test"]
    repo_meta = data["repo_spec"]

    lines: List[str] = [
        "# `C2 + M3(0.06)` 逆回购停泊验证、`2026-07~12` 逐笔交易拆解与实盘脚本一致性报告",
        "",
        f"> 生成时间：`{data['generated_at_cst']}`（CST） | 冻结版本：`{data['strategy_version']}`",
        f"> 实盘执行口径：**`14:55–14:57` 连续竞价尾盘先卖后买 → `14:57–15:25` 闲置现金做 1 天期国债逆回购（`204001` / `131810`）**",
        f"> 逆回购回测假设：年化 **`{repo_meta['annual_yield']*100:.2f}%`**、单次手续费 **`{repo_meta['fee_rate']*100:.4f}%`**、闲置阈值 **`>= {repo_meta['min_idle_weight']*100:.0f}%`**、按自然日计息（`365` 天/年；注：实盘周四借出计 3 天、周五计 1 天，全年总计息天数一致）",
        "> **无 HTML 输出**；本报告为纯 Markdown + JSON。",
        "",
        "---",
        "",
        "## 一、5 年全周期 & `2026-07~12` 逆回购 vs `0%` 现金 vs `511260` 国债 vs `P0`",
        "",
        "### 1.1 `14:57 Close` 主口径（实盘目标）",
        "",
        "| 股票池 | 策略版本 | 5Y 收益 | 5Y MaxDD | 5Y Sharpe | 5Y 换手 | 5Y 逆回购/国债收益(单利) | `2026-07~12` 收益 | `07~12` MaxDD | `07~12` Sharpe | `07~12` 逆回购增厚 |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for pool_lbl, grp in [("V3_Clean(64)", v3c), ("V0(75)", v0)]:
        for key, lbl in [
            ("P0", "`P0` (离散基准)"),
            ("C2M3_Cash", "`C2+M3` (0%现金)"),
            ("C2M3_Repo", "**`C2+M3` + 逆回购(1.8%)**"),
            ("C2M3_Bond", "`C2+M3` + `511260`国债"),
        ]:
            if key not in grp:
                continue
            c = grp[key]["close"]
            lines.append(
                f"| `{pool_lbl}` | {lbl} | `{c['full']['total_return_pct']:+.1f}%` | `{c['full']['max_drawdown_pct']:.1f}%` | "
                f"`{c['full']['sharpe']:.2f}` | `{c['ops']['turnover_5y_x']:.1f}×` | `{c['ops']['repo_simple_5y_pct']:+.2f}%` | "
                f"**`{c['july']['total_return_pct']:+.2f}%`** | `{c['july']['max_drawdown_pct']:.1f}%` | "
                f"`{c['july']['sharpe']:.2f}` | `{c['ops']['repo_simple_july_pct']:+.3f}%` |"
            )

    lines += [
        "",
        "### 1.2 `T+1 Open` 交叉检验（核心项）",
        "",
        "| 股票池 | 策略版本 | 5Y `Open` 收益 | 5Y MaxDD | 5Y Sharpe | `2026-07~12` `Open` 收益 | `07~12` MaxDD |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for pool_lbl, grp in [("V3_Clean(64)", v3c), ("V0(75)", v0)]:
        for key, lbl in [("P0", "`P0`"), ("C2M3_Cash", "`C2+M3`(0%现金)"), ("C2M3_Repo", "`C2+M3`+逆回购")]:
            if key not in grp:
                continue
            o = grp[key]["next_open"]
            lines.append(
                f"| `{pool_lbl}` | {lbl} | `{o['full']['total_return_pct']:+.1f}%` | `{o['full']['max_drawdown_pct']:.1f}%` | "
                f"`{o['full']['sharpe']:.2f}` | `{o['july']['total_return_pct']:+.2f}%` | `{o['july']['max_drawdown_pct']:.1f}%` |"
            )

    # Monthly table
    lines += [
        "",
        "### 1.3 `2026-07 ~ 2026-12` 逐月对比（`14:57 Close`）",
        "",
        "| 策略 | `2026-07` | `2026-08` | `2026-09` | `2026-10` | `2026-11` | `2026-12` | 半年累计 |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for lbl, r in [
        ("**`V3_Clean C2+M3+逆回购`**", v3c["C2M3_Repo"]["close"]),
        ("`V3_Clean C2+M3(0%现金)`", v3c["C2M3_Cash"]["close"]),
        ("`V3_Clean C2+M3+511260`", v3c["C2M3_Bond"]["close"]),
        ("`V3_Clean P0`", v3c["P0"]["close"]),
        ("`V0 C2+M3+逆回购`", v0["C2M3_Repo"]["close"]),
        ("`V0 P0`", v0["P0"]["close"]),
    ]:
        ms = r["monthly_july_dec"]
        row_vals = [f"`{ms.get(ym, 0.0):+.2f}%`" for ym in ("2026-07", "2026-08", "2026-09", "2026-10", "2026-11", "2026-12")]
        lines.append(f"| {lbl} | " + " | ".join(row_vals) + f" | **`{r['july']['total_return_pct']:+.2f}%`** |")

    # Section 2: Trade-by-Trade Audit
    kpis = audit["kpis"]
    wa = audit["win_attrib"]
    lines += [
        "",
        "---",
        "",
        "## 二、`V3_Clean C2+M3 + 逆回购` `2026-07-01 ~ 2026-12-31` 深度交易拆解",
        "",
        "### 2.1 半年运营 KPI 总览",
        "",
        f"- **总收益 / 最大回撤 / Sharpe**：**`{kpis['ret_pct']:+.2f}%`** / `{kpis['max_dd_pct']:.2f}%` / `{kpis['sharpe']:.2f}`",
        f"- **收益来源拆解（单利近似）**：权益端 `{wa['win_eq_simple_pct']:+.2f}%` + 逆回购增厚 **`{wa['win_repo_simple_pct']:+.3f}%`** - 交易摩擦 `{wa['win_cost_simple_pct']:.3f}%`",
        f"- **仓位结构**：活跃持仓天数 `{kpis['active_days']}/{kpis['total_days']}` 天；日均权益仓位 **`{kpis['avg_eq_pct']:.1f}%`**，日均闲置/逆回购 **`{kpis['avg_idle_pct']:.1f}%`**",
        f"- **动作计数**：事件日 `{kpis['event_count']}` 次 | 完整买入 `{kpis['buy_count']}` 笔 | 完整卖出 `{kpis['sell_count']}` 笔 | **5% 追踪止损 `{kpis['stop_count']}` 次** | `M9a2` 空仓切换 `{kpis['cash_switch_count']}` 次",
        f"- **平仓交易统计（`{kpis['closed_count']}` 笔已平仓）**：胜率 **`{kpis['win_rate_pct']:.1f}%`** | 平均单笔 `{kpis['avg_trade_ret_pct']:+.2f}%` | 平均持有 `{kpis['avg_hold_days']:.1f}` 交易日",
        "",
        "### 2.2 阶段表现拆解（`2026-07 ~ 12`）",
        "",
        "| 阶段 | `V3_Clean C2+M3+逆回购` | MaxDD | `V0 C2+M3+逆回购` | `V0 P0` |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    for sl in ("2026-07", "2026-08~09", "2026-10", "2026-11~12"):
        a_s = v3c["C2M3_Repo"]["close"]["stages"][sl]
        b_s = v0["C2M3_Repo"]["close"]["stages"][sl]
        p_s = v0["P0"]["close"]["stages"][sl]
        lines.append(
            f"| `{sl}` | **`{a_s['total_return_pct']:+.2f}%`** | `{a_s['max_drawdown_pct']:.2f}%` | "
            f"`{b_s['total_return_pct']:+.2f}%` | `{p_s['total_return_pct']:+.2f}%` |"
        )

    # Full Chronological Action Ledger
    lines += [
        "",
        "### 2.3 完整时间序列调仓/风控流水账（`2026-07-01 ~ 2026-12-31`）",
        "",
        "| 日期 | 事件 | 模式 | `exp_c` / `heat` | 卖出 | 买入 / 止损 | 目标持仓（权重 / 缠论 / 中枢） | 逆回购 | 至下次事件收益 |",
        "| --- | --- | --- | --- | --- | --- | --- | ---: | ---: |",
    ]
    for ev in audit["events"]:
        ec_s = f"`{ev['exp_c']:.0%}`/`{ev['heat_scale']:.0%}`" if ev["exp_c"] is not None else "—"
        s_txt = ", ".join(ev["sells"]) if ev["sells"] else "—"
        b_parts = list(ev["buys"])
        if ev["stops"]:
            b_parts.append("⚠️止损:" + ",".join(ev["stops"]))
        b_txt = ", ".join(b_parts) if b_parts else ("权重微调" if ev["adjusts"] else "—")
        h_txt = "; ".join(
            f"`{h['code']}`{h['name']}`{h['weight']:.1%}`({h['chan_score']:+.2f}/{h['zs_label']})"
            for h in ev["holdings"]
        ) or "空仓(100%逆回购)"
        lines.append(
            f"| `{ev['date']}` | {ev['event_type']} | `{ev['mode']}` | {ec_s} | {s_txt} | {b_txt} | {h_txt} | "
            f"`{ev['idle_weight']:.1%}` | `{ev['period_ret_pct']:+.2f}%` |"
        )

    # Closed-round trade attribution
    lines += [
        "",
        "### 2.4 已平仓交易逐笔归因（含 5% 止损后 5 日表现验证）",
        "",
        "| ETF | 建仓日 | 平仓日 | 持有(日) | 退出原因 | 交易涨跌 | 半年组合PnL贡献 | 建仓缠论分(中枢) | 止损后5日走势 |",
        "| --- | --- | --- | ---: | --- | ---: | ---: | --- | ---: |",
    ]
    for t in audit["closed_trades"]:
        cin = "*" if t["carry_in"] else ""
        f5 = f"`{t['fwd_5d_after_stop_pct']:+.2f}%`" if t["fwd_5d_after_stop_pct"] is not None else "—"
        lines.append(
            f"| `{t['code']}` {t['name']} | `{t['entry_date']}{cin}` | `{t['exit_date']}` | `{t['hold_days']}` | "
            f"{t['exit_reason']} | `{t['trade_ret_pct']:+.2f}%` | `{t['win_pnl_pct']:+.2f}%` | "
            f"`{t['entry_chan_score']:+.2f}`({t['entry_zs_label']}) | {f5} |"
        )
    lines.append("")
    lines.append("> 注：带 `*` 的建仓日表示 `2026-07-01` 前已建仓结转；“半年组合PnL贡献”仅统计 `2026-07-01 ~ 2026-12-31` 期间产生的加权损益。")

    if audit["open_positions"]:
        lines += [
            "",
            "### 2.5 截至 `2026-12-31` 在持仓位（按收盘价浮盈）",
            "",
            "| ETF | 建仓日 | 持有(日) | 当前权重 | 建仓以来浮盈 | 半年组合PnL贡献 | 建仓缠论分(中枢) |",
            "| --- | --- | ---: | ---: | ---: | ---: | --- |",
        ]
        for op in audit["open_positions"]:
            cin = "*" if op["carry_in"] else ""
            lines.append(
                f"| `{op['code']}` {op['name']} | `{op['entry_date']}{cin}` | `{op['hold_days']}` | "
                f"`{op['cur_weight']:.1%}` | `{op['mtm_ret_pct']:+.2f}%` | `{op['win_pnl_pct']:+.2f}%` | "
                f"`{op['entry_chan_score']:+.2f}`({op['entry_zs_label']}) |"
            )

    # Stop-loss post-mortem summary
    stops = [t for t in audit["closed_trades"] if t["exit_reason"] == "5%追踪止损" and t["fwd_5d_after_stop_pct"] is not None]
    if stops:
        avg_f5 = float(np.mean([t["fwd_5d_after_stop_pct"] for t in stops]))
        n_saved = sum(1 for t in stops if t["fwd_5d_after_stop_pct"] < 0)
        lines += [
            "",
            f"> **止损有效性检验**：共 `{len(stops)}` 次可追踪 5% 止损，止损后 5 个交易日平均涨跌 **`{avg_f5:+.2f}%`**，"
            f"其中 `{n_saved}/{len(stops)}` 次止损后继续下跌（有效保护）。",
        ]

    # Section 3: Live Script Parity Self-Test & WeChat Preview
    lines += [
        "",
        "---",
        "",
        "## 三、实盘脚本 [`scripts/live_c2m3_signal.py`](../../scripts/live_c2m3_signal.py) 端到端一致性自测",
        "",
        f"- **测试日期**：`{par['date']}`（`--mode eod --init-state-from-replay --skip-fetch --dry-run-notify --capital 200000`）",
        f"- **一致性断言**：**`{'PASS ✅' if par['passed'] else 'FAIL ❌'}`**（容差 `< 1e-4`）",
        f"  - `dual_mode`：回测 `{par['bt_dual_mode']}` vs 实盘 `{par['live_dual_mode']}`",
        f"  - `exp_c`：回测 `{par['bt_exp_c']}` vs 实盘 `{par['live_exp_c']}`（diff `{par['diff_exp_c']:.6f}`）",
        f"  - `heat_scale`：回测 `{par['bt_heat_scale']}` vs 实盘 `{par['live_heat_scale']}`（diff `{par['diff_heat_scale']:.6f}`）",
        f"  - `idle_weight`：回测 `{par['bt_idle_weight']}` vs 实盘 `{par['live_idle_weight']}`（diff `{par['diff_idle_weight']:.6f}`）",
        f"  - `max_weight_diff`：**`{par['max_weight_diff']:.6f}`**",
        f"  - `next_trading_day` / 逆回购计息天数：`{par['next_trading_day']}` / **`{par['interest_days']}` 天**",
        "",
        "### 3.1 `2026-12-31` 微信推送预览原文（示例本金 `¥200,000`）",
        "",
        "```markdown",
        par["wechat_markdown"],
        "```",
        "",
        "---",
        "",
        "> **免责声明**：本报告基于历史回测与公开行情模拟生成，不构成任何投资建议。实盘逆回购利率以成交时刻盘口为准。",
        "",
    ]
    return "\n".join(lines)


def main() -> None:
    ap = argparse.ArgumentParser(description="Since-July Trade Audit + Reverse Repo + Live Script Parity Self-Test")
    ap.add_argument("--snapshot", default="data/etf_main_snapshot.tar.gz")
    ap.add_argument("--config", default="config/c2m3_v3_clean_production.json")
    ap.add_argument("--out", default="reports/etf_chan_fusion")
    ap.add_argument("--workers", type=int, default=max(1, min(os.cpu_count() or 2, 4)))
    args = ap.parse_args()

    t0 = time.time()
    snap_path = Path(args.snapshot)
    cfg_path = Path(args.config)
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    prod_cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    u_v3c = prod_cfg["universe"]
    v3c_codes = [str(u["code"]) for u in u_v3c]
    name_map = {str(u["code"]): str(u["name"]) for u in u_v3c}

    # 1. Read-only snapshot extraction + raw CSVs for V3_Clean overlap
    print("[1/5] Loading V0 snapshot (read-only) & extracting raw CSVs for parity self-test...", flush=True)
    raw_v3c_csv: Dict[str, pd.DataFrame] = {}
    with tempfile.TemporaryDirectory() as tmp:
        root_dir = Path(tmp)
        with tarfile.open(snap_path, "r:gz") as tf:
            tf.extractall(root_dir, filter="data")
        universe_v0, cfg_v0, prices_v0, calendar = load_raw_snapshot(root_dir)
        # Preserve raw unadjusted CSV rows for V0 ∩ V3_Clean ETFs so live script parity is bit-exact
        overlap_set = set(v3c_codes) & set(prices_v0.keys())
        raw_frames: List[pd.DataFrame] = []
        for yr in range(2015, 2027):
            p = root_dir / f"data/processed/etf/etf_{yr}_ohlcva.csv"
            if not p.exists():
                continue
            df = pd.read_csv(p, dtype={"code": str})
            sub = df[df["code"].isin(overlap_set)].copy()
            if not sub.empty:
                if "pct_chg" not in sub.columns:
                    sub["pct_chg"] = np.nan
                raw_frames.append(sub[CSV_COLS])
        if raw_frames:
            comb = pd.concat(raw_frames, ignore_index=True).sort_values(["code", "date"]).drop_duplicates(["code", "date"], keep="last")
            for c, grp in comb.groupby("code"):
                raw_v3c_csv[str(c)] = grp[CSV_COLS].reset_index(drop=True)

    # Ensure trading calendar extends well past 2026-12-31 for Sina/next-week accuracy
    cal_src = "snapshot_calendar"
    try:
        import akshare as ak  # type: ignore

        cal_fn = getattr(ak, "calendar_trade_date_hist_sina", None) or getattr(ak, "tool_trade_date_hist_sina")
        craw = cal_fn()
        if craw is not None and not craw.empty:
            col = "trade_date" if "trade_date" in craw.columns else craw.columns[0]
            ds = sorted({pd.to_datetime(x).strftime("%Y-%m-%d") for x in craw[col].dropna()})
            if len(ds) >= 500 and ds[-1] >= "2027-01-10":
                calendar = ds
                cal_src = "sina_calendar"
    except Exception as exc:
        print(f"WARN  Sina calendar refresh failed ({exc}); using snapshot calendar.", file=sys.stderr, flush=True)
    print(f"  Calendar: {cal_src} ({len(calendar)} days, {calendar[0]}..{calendar[-1]})", flush=True)

    base_all_dates = sorted({d.strftime("%Y-%m-%d") for f in prices_v0.values() for d in f.index})
    base_date_set = set(base_all_dates)

    # 2. Sequential fetch of 10 non-V0 V3_Clean ETFs + 511260 (strictly main thread!)
    non_v0 = sorted(set(v3c_codes) - set(prices_v0.keys()))
    print(f"[2/5] Sequentially fetching {len(non_v0)} non-V0 V3_Clean ETFs + {BOND_CODE}...", flush=True)
    prices_superset: Dict[str, pd.DataFrame] = dict(prices_v0)
    for c in non_v0:
        df_raw, src = _fetch_one_sina_full(c, END_DATE)
        if df_raw is None or df_raw.empty:
            raise RuntimeError(f"Failed to fetch required V3_Clean ETF {c}")
        df_raw = df_raw[df_raw["date"].isin(base_date_set)].reset_index(drop=True)
        raw_v3c_csv[c] = df_raw[CSV_COLS].copy()
        df_adj = df_raw.copy()
        df_adj["date"] = pd.to_datetime(df_adj["date"])
        prices_superset[c] = _backward_adjust(df_adj.set_index("date").sort_index())
        print(f"  OK {c} ({name_map.get(c, c)}): {len(df_raw)} bars via {src}", flush=True)
        time.sleep(0.12)

    df_bond_raw, b_src = _fetch_one_sina_full(BOND_CODE, END_DATE)
    if df_bond_raw is None or df_bond_raw.empty:
        raise RuntimeError(f"Failed to fetch Treasury bond benchmark {BOND_CODE}")
    df_bond_raw = df_bond_raw[df_bond_raw["date"].isin(base_date_set)].reset_index(drop=True)
    df_bond_adj = df_bond_raw.copy()
    df_bond_adj["date"] = pd.to_datetime(df_bond_adj["date"])
    bond_df = _backward_adjust(df_bond_adj.set_index("date").sort_index())
    print(f"  OK {BOND_CODE} (bond benchmark, outside equity superset): {len(df_bond_raw)} bars via {b_src}", flush=True)

    # 3. Precompute causal features & worlds
    print("[3/5] Precomputing causal wavelet + z + CChan superset...", flush=True)
    superset = precompute_superset(prices_superset, base_all_dates, workers=args.workers)
    sup_ext = extend_superset(superset, cfg_v0, calendar)
    bond_arrs = align_bond_arrays(bond_df, base_all_dates)

    c2_cfg = prod_cfg["c2_m3"]
    rr_cfg = prod_cfg["reverse_repo"]
    annual_y = float(rr_cfg["backtest_annual_yield"])
    fee_r = float(rr_cfg["fee_rate"])
    min_iw = float(rr_cfg["min_idle_weight"])
    w_chan = float(c2_cfg["w_chan"])
    stop_p = float(c2_cfg["stop_pct"])
    cd_d = int(c2_cfg["stop_cooldown_days"])

    cfg_v3c = copy.deepcopy(cfg_v0)
    cfg_v3c["sector_mapping"]["code_overrides"] = prod_cfg["sector_mapping"]["code_overrides"]
    comp_v3c, med_v3c, inc_v3c = build_comp_with_latch_mats(u_v3c, cfg_v3c, sup_ext)
    world_v3c = assemble_world(comp_v3c)
    cs_v3c = compute_cont_sig_p(
        comp_v3c, med_v3c, inc_v3c,
        ramp_lo=float(c2_cfg["ramp_lo"]), ramp_hi=float(c2_cfg["ramp_hi"]),
        ema_span=int(c2_cfg["ema_span"]), heat_decay=float(c2_cfg["heat_decay"]),
        heat_floor=float(c2_cfg["heat_floor"]),
    )

    comp_v0, med_v0, inc_v0 = build_comp_with_latch_mats(universe_v0, cfg_v0, sup_ext)
    world_v0 = assemble_world(comp_v0)
    cs_v0 = compute_cont_sig_p(
        comp_v0, med_v0, inc_v0,
        ramp_lo=float(c2_cfg["ramp_lo"]), ramp_hi=float(c2_cfg["ramp_hi"]),
        ema_span=int(c2_cfg["ema_span"]), heat_decay=float(c2_cfg["heat_decay"]),
        heat_floor=float(c2_cfg["heat_floor"]),
    )

    # 4. Run comparisons & detailed July audit
    print("[4/5] Running 5Y & Since-July comparisons + trade-by-trade audit...", flush=True)
    name_map_v0 = {str(u["code"]): str(u["name"]) for u in universe_v0}

    def _pair(w, comp, cs, nm, is_p0, wc, park, audit_close=False):
        rc = run_audit_sim(
            w, cs, comp["chan"], bond_arrs, is_p0=is_p0, w_chan=wc, park_mode=park,
            exec_mode="close", record_audit=audit_close, name_map=nm,
            annual_yield=annual_y, fee_rate=fee_r, min_idle_w=min_iw, stop_pct=stop_p, cd_days=cd_d,
        )
        ro = run_audit_sim(
            w, cs, comp["chan"], bond_arrs, is_p0=is_p0, w_chan=wc, park_mode=park,
            exec_mode="next_open", record_audit=False, name_map=nm,
            annual_yield=annual_y, fee_rate=fee_r, min_idle_w=min_iw, stop_pct=stop_p, cd_days=cd_d,
        )
        return {"close": rc, "next_open": ro}

    v3c_res = {
        "P0": _pair(world_v3c, comp_v3c, cs_v3c, name_map, True, 0.0, "none"),
        "C2M3_Cash": _pair(world_v3c, comp_v3c, cs_v3c, name_map, False, w_chan, "none"),
        "C2M3_Repo": _pair(world_v3c, comp_v3c, cs_v3c, name_map, False, w_chan, "repo", audit_close=True),
        "C2M3_Bond": _pair(world_v3c, comp_v3c, cs_v3c, name_map, False, w_chan, "bond"),
    }
    v0_res = {
        "P0": _pair(world_v0, comp_v0, cs_v0, name_map_v0, True, 0.0, "none"),
        "C2M3_Cash": _pair(world_v0, comp_v0, cs_v0, name_map_v0, False, w_chan, "none"),
        "C2M3_Repo": _pair(world_v0, comp_v0, cs_v0, name_map_v0, False, w_chan, "repo"),
    }

    main_run = v3c_res["C2M3_Repo"]["close"]
    ct = main_run["closed_trades"]
    wins = sum(1 for t in ct if t["trade_ret_pct"] > 0)
    kpis = {
        "ret_pct": main_run["july"]["total_return_pct"],
        "max_dd_pct": main_run["july"]["max_drawdown_pct"],
        "sharpe": main_run["july"]["sharpe"],
        "active_days": main_run["ops"]["active_days_july"],
        "total_days": main_run["ops"]["total_days_july"],
        "avg_eq_pct": main_run["ops"]["avg_eq_july_pct"],
        "avg_idle_pct": main_run["ops"]["avg_idle_july_pct"],
        "event_count": len(main_run["events"]),
        "buy_count": sum(len(e["buys"]) for e in main_run["events"]),
        "sell_count": sum(len(e["sells"]) for e in main_run["events"]),
        "stop_count": sum(len(e["stops"]) for e in main_run["events"]),
        "cash_switch_count": sum(1 for e in main_run["events"] if "M9a2空仓" in e["event_type"]),
        "closed_count": len(ct),
        "win_rate_pct": round((wins / len(ct) * 100.0) if ct else 0.0, 1),
        "avg_trade_ret_pct": round(float(np.mean([t["trade_ret_pct"] for t in ct])) if ct else 0.0, 2),
        "avg_hold_days": round(float(np.mean([t["hold_days"] for t in ct])) if ct else 0.0, 1),
    }

    # 5. End-to-End Parity Self-Test of scripts/live_c2m3_signal.py on 2026-12-31
    print("[5/5] Running end-to-end parity self-test of scripts/live_c2m3_signal.py...", flush=True)
    with tempfile.TemporaryDirectory() as ptmp:
        pt = Path(ptmp)
        t_cache = pt / "cache"
        t_cache.mkdir(parents=True, exist_ok=True)
        for c in v3c_codes:
            raw_v3c_csv[c][CSV_COLS].to_csv(t_cache / f"{c}.csv", index=False)
        t_cal = pt / "trade_calendar.json"
        t_cal.write_text(json.dumps({"source": cal_src, "dates": calendar}, ensure_ascii=False), encoding="utf-8")
        t_state = pt / "state.json"
        t_out = pt / "out"

        cmd = [
            sys.executable, str(SCRIPT_DIR / "live_c2m3_signal.py"),
            "--config", str(cfg_path),
            "--mode", "eod",
            "--date", END_DATE,
            "--cache-dir", str(t_cache),
            "--bootstrap-snapshot", "",
            "--state-file", str(t_state),
            "--out-dir", str(t_out),
            "--cal-cache", str(t_cal),
            "--capital", "200000",
            "--workers", str(args.workers),
            "--init-state-from-replay",
            "--skip-fetch",
            "--dry-run-notify",
        ]
        proc = subprocess.run(cmd, cwd=str(REPO_ROOT), capture_output=True, text=True, check=True)
        print(proc.stdout, flush=True)
        if proc.stderr:
            print(proc.stderr, file=sys.stderr, flush=True)

        live_file = t_out / f"portfolio_c2m3_{END_DATE}.json"
        live_payload = json.loads(live_file.read_text(encoding="utf-8"))

    # Copy sample live JSON into out_dir
    sample_out = out_dir / f"sample_live_signal_{END_DATE}.json"
    sample_out.write_text(json.dumps(_sanitize_json(live_payload), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    # Compare live payload vs backtest final_snapshot
    bt_snap = main_run["final_snapshot"]
    all_keys = set(bt_snap["target_weights"]) | set(live_payload["target_weights"])
    max_w_diff = max((abs(bt_snap["target_weights"].get(k, 0.0) - live_payload["target_weights"].get(k, 0.0)) for k in all_keys), default=0.0)
    d_ec = abs(float(bt_snap["exp_c"]) - float(live_payload["regime"]["exp_c"]))
    d_hs = abs(float(bt_snap["heat_scale"]) - float(live_payload["regime"]["heat_scale"]))
    d_iw = abs(float(bt_snap["idle_weight"]) - float(live_payload["reverse_repo_plan"]["idle_weight"]))
    mode_ok = (bt_snap["dual_mode"] == live_payload["regime"]["dual_mode"])
    passed = mode_ok and max_w_diff < 1e-4 and d_ec < 1e-4 and d_hs < 1e-4 and d_iw < 1e-4

    parity_res = {
        "date": END_DATE,
        "passed": passed,
        "bt_dual_mode": bt_snap["dual_mode"],
        "live_dual_mode": live_payload["regime"]["dual_mode"],
        "bt_exp_c": bt_snap["exp_c"],
        "live_exp_c": live_payload["regime"]["exp_c"],
        "diff_exp_c": d_ec,
        "bt_heat_scale": bt_snap["heat_scale"],
        "live_heat_scale": live_payload["regime"]["heat_scale"],
        "diff_heat_scale": d_hs,
        "bt_idle_weight": bt_snap["idle_weight"],
        "live_idle_weight": live_payload["reverse_repo_plan"]["idle_weight"],
        "diff_idle_weight": d_iw,
        "max_weight_diff": max_w_diff,
        "next_trading_day": live_payload["reverse_repo_plan"]["next_trading_day"],
        "interest_days": live_payload["reverse_repo_plan"]["interest_days"],
        "wechat_markdown": live_payload["wechat_markdown"],
    }
    print(f"Parity self-test: {'PASS' if passed else 'FAIL'} (max_w_diff={max_w_diff:.6f}, d_ec={d_ec:.6f}, d_hs={d_hs:.6f}, d_iw={d_iw:.6f})", flush=True)
    if not passed:
        raise AssertionError(f"Live script parity mismatch: {parity_res}")

    # Compact summary tables for JSON (avoid bloating with full event lists on baselines)
    def _compact_cmp(grp):
        out_g = {}
        for k, pair in grp.items():
            out_g[k] = {
                em: {
                    "full": pair[em]["full"],
                    "july": pair[em]["july"],
                    "monthly_july_dec": pair[em]["monthly_july_dec"],
                    "stages": pair[em]["stages"],
                    "ops": pair[em]["ops"],
                }
                for em in ("close", "next_open")
            }
        return out_g

    result = _sanitize_json({
        "generated_at_cst": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
        "strategy_version": prod_cfg["version"],
        "calendar_source": cal_src,
        "repo_spec": {
            "annual_yield": annual_y,
            "fee_rate": fee_r,
            "min_idle_weight": min_iw,
            "sh_code": rr_cfg["sh_code"],
            "sz_code": rr_cfg["sz_code"],
        },
        "comparison": {
            "V3_Clean": _compact_cmp(v3c_res),
            "V0": _compact_cmp(v0_res),
        },
        "july_audit_v3c_repo": {
            "kpis": kpis,
            "win_attrib": main_run["win_attrib"],
            "events": main_run["events"],
            "closed_trades": main_run["closed_trades"],
            "open_positions": main_run["open_positions"],
        },
        "parity_test": parity_res,
        "elapsed_sec": round(time.time() - t0, 1),
    })

    data_p = out_dir / "etf_since_july_trade_data.json"
    rep_p = out_dir / "etf_since_july_trade_report.md"
    data_p.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    rep_p.write_text(build_markdown(result) + "\n", encoding="utf-8")
    print(f"DONE in {time.time() - t0:.1f}s -> {rep_p}, {data_p}, {sample_out}", flush=True)


if __name__ == "__main__":
    main()
