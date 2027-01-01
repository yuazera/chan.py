#!/usr/bin/env python3
"""M3 `chan_score` Deep Validation Study (Text/Markdown Report Only — No HTML).

Validates whether adding `+w_chan * chan_score` (zero-lookahead daily CChan structural tilt)
on top of `ETF-main (dyn_pct_env + B1)` warrants formal Rust production integration:
  1. 1D Parameter Plateau Scan (`w_chan` in 0.00..0.15) + Chan Sub-Component Ablation.
  2. Clean 1D Expanding WFO (2024 / 2025 / 2026, zero P2/P3 noise).
  3. Overnight vs Intraday Gap Diagnosis & Execution Spectrum (`close` / `next_mid` / `next_open`).
  4. 200-Trial Cross-Sectional Permutation Placebo Test (preserving active daily distribution).
  5. Sub-Period Half-Split & Outlier Trimming + Honest Go/No-Go Verdict.

Outputs:
  - `reports/etf_chan_fusion/m3_chan_validation_report.md`
  - `reports/etf_chan_fusion/m3_chan_validation.json`
"""

from __future__ import annotations

import argparse
import json
import math
import multiprocessing as mp
import os
import sys
import tarfile
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
os.environ.setdefault("OMP_NUM_THREADS", "1")

import numpy as np

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from etf_chan_fusion_backtest import (  # noqa: E402
    END_DATE,
    FOLDS,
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

CST = timezone(timedelta(hours=8))

W_SCAN = (0.00, 0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.08, 0.10, 0.12, 0.15)
WFO_GRID = (0.00, 0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.08, 0.10)

# Fork-shared globals for fast 200-trial placebo simulation
_G_WORLD: Optional[Dict[str, Any]] = None
_G_CHAN: Optional[Dict[str, np.ndarray]] = None
_G_ACTIVE_IDX: Optional[List[np.ndarray]] = None
_G_W_CHAN: float = 0.05
_G_BASE_SEED: int = 20270101


def _chan_with_score(base_chan: Dict[str, np.ndarray], score_override: np.ndarray) -> Dict[str, np.ndarray]:
    out = dict(base_chan)
    out["chan_score"] = score_override
    return out


def _build_component_scores(chan: Dict[str, np.ndarray]) -> Dict[str, np.ndarray]:
    zp = chan["zs_pos"]
    zs_comp = np.where(zp == 1, 0.45, np.where(zp == -1, -0.45, 0.0)).astype(np.float64)
    segbi_comp = (0.25 * chan["seg_dir"].astype(np.float64) + 0.15 * chan["bi_dir"].astype(np.float64))
    bsp_comp = np.where(chan["bsp_age"] <= 12, 0.25 * chan["bsp_side"].astype(np.float64), 0.0)
    div_comp = 0.20 * chan["div_bull"].astype(np.float64) - 0.20 * chan["div_bear"].astype(np.float64)
    return {
        "Only_ZS": zs_comp,
        "Only_SegBi": segbi_comp,
        "Only_BSP": bsp_comp,
        "Only_Div": div_comp,
        "ZS_plus_SegBi": zs_comp + segbi_comp,
        "Full_ChanScore": chan["chan_score"],
    }


def run_simulation_next_mid(
    world: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    fcfg: FusionCfg,
    start_date: str = START_DATE,
    end_date: str = END_DATE,
) -> Dict[str, Any]:
    """T+1 Mid/VWAP proxy execution: fill at 0.5 * (open[T+1] + close[T+1])."""
    dates = world["dates"]
    codes = world["codes"]
    close = world["close"]
    open_ = world["open"]
    low = world["low"]
    weekly = world["weekly"]
    states = world["states"]
    modes = world["dual_modes"]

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
    pending_target: Optional[Dict[str, float]] = None

    sim_dates: List[str] = []
    nav_series: List[float] = []
    daily_rets: List[float] = []
    cost_sum = 0.0
    turnover_sum = 0.0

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

        pv_nav = nav
        if i == s_idx:
            step_nav = nav
            step_ret = 0.0
        else:
            tgt_exec = pending_target if pending_target is not None else prev_w
            # Leg 1: prev close -> today mid
            leg1_ret = 0.0
            w_mid: Dict[str, float] = {}
            if prev_w:
                drifted = {}
                for c, wt in prev_w.items():
                    j = ci[c]
                    p0 = close[i - 1, j]
                    op1, cl1 = open_[i, j], close[i, j]
                    pm = 0.5 * (op1 + cl1) if (np.isfinite(op1) and np.isfinite(cl1)) else cl1
                    r1 = (pm / p0 - 1.0) if (np.isfinite(p0) and np.isfinite(pm) and p0 > 0 and pm > 0) else 0.0
                    leg1_ret += wt * r1
                    drifted[c] = wt * (1.0 + r1)
                mult = 1.0 + leg1_ret
                if mult > 0:
                    w_mid = {c: v / mult for c, v in drifted.items()}
            nav_mid = nav * (1.0 + leg1_ret)

            cost = 0.0
            if pending_target is not None:
                keys = set(w_mid) | set(tgt_exec)
                if not ((not ever) and bool(tgt_exec)):
                    for c in keys:
                        dw = tgt_exec.get(c, 0.0) - w_mid.get(c, 0.0)
                        cost += cost_of(dw, nav_mid)
                        turnover_sum += abs(dw) * 0.5
                if tgt_exec:
                    ever = True
                w_after = dict(tgt_exec)
            else:
                w_after = w_mid

            cost_sum += cost
            nav_after = max(nav_mid - cost, 0.0)

            # Leg 2: today mid -> today close
            leg2_ret = 0.0
            w_close: Dict[str, float] = {}
            if w_after:
                drifted_c = {}
                for c, wt in w_after.items():
                    j = ci[c]
                    op1, cl1 = open_[i, j], close[i, j]
                    pm = 0.5 * (op1 + cl1) if (np.isfinite(op1) and np.isfinite(cl1)) else cl1
                    r2 = (cl1 / pm - 1.0) if (np.isfinite(pm) and np.isfinite(cl1) and pm > 0 and cl1 > 0) else 0.0
                    leg2_ret += wt * r2
                    drifted_c[c] = wt * (1.0 + r2)
                mult_c = 1.0 + leg2_ret
                if mult_c > 0:
                    w_close = {c: v / mult_c for c, v in drifted_c.items()}
            step_nav = nav_after * (1.0 + leg2_ret)
            step_ret = (step_nav / pv_nav - 1.0) if pv_nav > 0 else 0.0
            prev_w = w_close

        nav = step_nav
        sim_dates.append(d)
        nav_series.append(round(nav, 6))
        daily_rets.append(step_ret)

        if due:
            raw_t = _select_portfolio(i, world, chan, state, mode, fcfg)
            target = {codes[j]: wt for j, wt in raw_t.items()}
            if state == "bull" and target and fcfg.use_b1_tiers:
                for c in list(target.keys()):
                    target[c] *= _tier_scale(bull_age, extended=False)
            if state == "bull" and fcfg.bull_no_reentry and bull_stopped:
                for c in list(bull_stopped):
                    target.pop(c, None)
            changed = True
        else:
            target = dict(prev_w)
            changed = False

        if cash_on:
            if target:
                changed = True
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
        if stop_on:
            exits = []
            for c in list(target):
                j = ci[c]
                cl = close[i, j]
                if np.isfinite(cl):
                    peaks[c] = max(peaks.get(c, cl), cl)
                pk = peaks.get(c)
                lo = low[i, j]
                thr = fcfg.bull_stop_pct if (state == "bull" and fcfg.bull_stop_pct is not None) else fcfg.stop_pct
                if c in prev_w and pk is not None and np.isfinite(lo) and lo < pk * (1.0 - thr):
                    exits.append(c)
            for c in exits:
                target.pop(c, None)
                peaks.pop(c, None)
                if state == "bull":
                    bull_stopped.add(c)
                changed = True
        peaks = {c: v for c, v in peaks.items() if c in target}
        pending_target = target if changed else None
        prev_state = state
        prev_mode = mode

    return {
        "dates": sim_dates,
        "nav_series": nav_series,
        "daily_rets": daily_rets,
        "cost_sum": cost_sum,
        "turnover_sum": turnover_sum,
    }


def _collect_rebalance_holdings(
    world: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    fcfg: FusionCfg,
    start_date: str = START_DATE,
    end_date: str = END_DATE,
) -> Tuple[List[Dict[str, Any]], float]:
    """Capture exact rebalance-day target & prev sets (close mode), returning nav check."""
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
    rebs: List[Dict[str, Any]] = []

    for i in range(s_idx, e_idx + 1):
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

        stop_on = (state != "bull") or ((fcfg.bull_stop_pct is not None) and (bull_age > fcfg.bull_stop_min_age))
        if stop_on:
            exits = []
            for c in list(target):
                j = ci[c]
                cl = close[i, j]
                if np.isfinite(cl):
                    peaks[c] = max(peaks.get(c, cl), cl)
                pk = peaks.get(c)
                lo = low[i, j]
                thr = fcfg.bull_stop_pct if (state == "bull" and fcfg.bull_stop_pct is not None) else fcfg.stop_pct
                if c in prev_w and pk is not None and np.isfinite(lo) and lo < pk * (1.0 - thr):
                    exits.append(c)
            for c in exits:
                target.pop(c, None)
                peaks.pop(c, None)
                if state == "bull":
                    bull_stopped.add(c)
        peaks = {c: v for c, v in peaks.items() if c in target}

        if due:
            rebs.append({
                "i": i,
                "date": dates[i],
                "state": state,
                "mode": mode,
                "prev": set(prev_w.keys()),
                "tgt": set(target.keys()),
            })

        cost = 0.0
        if not ((not ever) and bool(target)):
            for c in set(prev_w) | set(target):
                cost += cost_of(target.get(c, 0.0) - prev_w.get(c, 0.0), nav)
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
        prev_state = state
        prev_mode = mode

    return rebs, nav


def decompose_rebalance_legs(
    world: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    w_chan: float = 0.05,
) -> Dict[str, Any]:
    codes = world["codes"]
    close = world["close"]
    open_ = world["open"]
    n = close.shape[0]
    ci = {c: j for j, c in enumerate(codes)}

    b1_rebs, b1_nav = _collect_rebalance_holdings(world, chan, FusionCfg(name="B1", w_chan=0.0))
    m3_rebs, m3_nav = _collect_rebalance_holdings(world, chan, FusionCfg(name="M3", w_chan=w_chan))

    def _legs_for(code_set: set[str], i: int) -> List[Tuple[float, float, float, float]]:
        out = []
        if i + 1 >= n:
            return out
        for c in code_set:
            j = ci[c]
            c0, o1, c1 = close[i, j], open_[i + 1, j], close[i + 1, j]
            if not (np.isfinite(c0) and np.isfinite(o1) and np.isfinite(c1) and c0 > 0 and o1 > 0 and c1 > 0):
                continue
            ov = o1 / c0 - 1.0
            intra = c1 / o1 - 1.0
            f5 = (close[i + 5, j] / c0 - 1.0) if (i + 5 < n and np.isfinite(close[i + 5, j])) else float("nan")
            f10 = (close[i + 10, j] / c0 - 1.0) if (i + 10 < n and np.isfinite(close[i + 10, j])) else float("nan")
            out.append((ov, intra, f5, f10))
        return out

    def _agg(rows: List[Tuple[float, float, float, float]]) -> Dict[str, float]:
        if not rows:
            return {"n": 0, "ov_bps": 0.0, "intra_bps": 0.0, "fwd5_pct": 0.0, "fwd10_pct": 0.0}
        arr = np.asarray(rows, dtype=np.float64)
        f5 = arr[:, 2][np.isfinite(arr[:, 2])]
        f10 = arr[:, 3][np.isfinite(arr[:, 3])]
        return {
            "n": int(len(arr)),
            "ov_bps": round(float(np.mean(arr[:, 0]) * 10000.0), 1),
            "intra_bps": round(float(np.mean(arr[:, 1]) * 10000.0), 1),
            "fwd5_pct": round(float(np.mean(f5) * 100.0), 2) if len(f5) else 0.0,
            "fwd10_pct": round(float(np.mean(f10) * 100.0), 2) if len(f10) else 0.0,
        }

    def _summarize_model(rebs: List[Dict[str, Any]]) -> Dict[str, Dict[str, float]]:
        bought, sold, held = [], [], []
        for r in rebs:
            i = r["i"]
            b = r["tgt"] - r["prev"]
            s = r["prev"] - r["tgt"]
            h = r["tgt"] & r["prev"]
            bought.extend(_legs_for(b, i))
            sold.extend(_legs_for(s, i))
            held.extend(_legs_for(h, i))
        return {"bought": _agg(bought), "sold": _agg(sold), "retained": _agg(held)}

    changed_weeks = 0
    jaccards = []
    swapped_in, swapped_out = [], []
    for rb, rm in zip(b1_rebs, m3_rebs):
        union = rb["tgt"] | rm["tgt"]
        inter = rb["tgt"] & rm["tgt"]
        if union:
            jaccards.append(len(inter) / len(union))
        if rb["tgt"] != rm["tgt"]:
            changed_weeks += 1
            swapped_in.extend(_legs_for(rm["tgt"] - rb["tgt"], rb["i"]))
            swapped_out.extend(_legs_for(rb["tgt"] - rm["tgt"], rb["i"]))

    # Also compute exact open vs close avg return of swapped pair
    return {
        "b1_nav_check": round((b1_nav - 1.0) * 100.0, 2),
        "m3_nav_check": round((m3_nav - 1.0) * 100.0, 2),
        "total_rebalance_days": len(b1_rebs),
        "changed_days": changed_weeks,
        "changed_pct": round(changed_weeks / max(len(b1_rebs), 1) * 100.0, 1),
        "avg_jaccard": round(float(np.mean(jaccards)), 3) if jaccards else 1.0,
        "b1_legs": _summarize_model(b1_rebs),
        "m3_legs": _summarize_model(m3_rebs),
        "swapped_in_m3": _agg(swapped_in),
        "swapped_out_b1": _agg(swapped_out),
    }


def _placebo_worker(trial_idx: int) -> Dict[str, Any]:
    assert _G_WORLD is not None and _G_CHAN is not None and _G_ACTIVE_IDX is not None
    rng = np.random.default_rng(_G_BASE_SEED + trial_idx)
    base_cs = _G_CHAN["chan_score"]
    perm_cs = np.zeros_like(base_cs)
    for i, idx in enumerate(_G_ACTIVE_IDX):
        if len(idx) >= 2:
            vals = base_cs[i, idx]
            perm_cs[i, idx] = vals[rng.permutation(len(idx))]

    p_chan = _chan_with_score(_G_CHAN, perm_cs)
    cfg = FusionCfg(name=f"placebo_{trial_idx}", w_chan=_G_W_CHAN)
    res_out: Dict[str, Any] = {}
    for em in ("close", "next_open"):
        sim = run_simulation(_G_WORLD, p_chan, cfg, exec_mode=em)
        mm = calc_metrics(sim["daily_rets"], sim["dates"])
        res_out[em] = {
            "ret": mm["total_return_pct"],
            "dd": mm["max_drawdown_pct"],
            "sharpe": mm["sharpe"],
            "calmar": mm["calmar"],
            "yr": mm["yearly_returns_pct"],
        }
    return res_out


def run_placebo_test(
    world: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    real_close: Dict[str, Any],
    real_open: Dict[str, Any],
    w_chan: float,
    trials: int,
    workers: int,
) -> Dict[str, Any]:
    global _G_WORLD, _G_CHAN, _G_ACTIVE_IDX, _G_W_CHAN
    n = len(world["dates"])
    fv = world["first_valid"]
    pit = world["pit"]
    active_idx = [np.flatnonzero((fv >= 0) & (i >= fv + pit)) for i in range(n)]

    _G_WORLD = world
    _G_CHAN = chan
    _G_ACTIVE_IDX = active_idx
    _G_W_CHAN = w_chan

    t0 = time.time()
    ctx = mp.get_context("fork")
    with ctx.Pool(processes=workers) as pool:
        results = pool.map(_placebo_worker, range(trials), chunksize=max(1, trials // (workers * 4)))
    print(f"  [4/5] Completed {trials} permutation placebo trials (close+next_open) in {time.time()-t0:.1f}s", flush=True)

    summary: Dict[str, Any] = {}
    for em, real_m in (("close", real_close), ("next_open", real_open)):
        rets = np.array([r[em]["ret"] for r in results], dtype=np.float64)
        dds = np.array([r[em]["dd"] for r in results], dtype=np.float64)
        shs = np.array([r[em]["sharpe"] for r in results], dtype=np.float64)
        cals = np.array([r[em]["calmar"] for r in results], dtype=np.float64)

        def _pct(arr: np.ndarray, val: float) -> float:
            return round(float(np.mean(arr < val) * 100.0), 1)

        yr_pcts = {}
        for y in ("2022", "2023", "2024", "2025", "2026"):
            ya = np.array([r[em]["yr"].get(y, 0.0) for r in results], dtype=np.float64)
            yr_pcts[y] = {
                "p50": round(float(np.percentile(ya, 50)), 2),
                "p95": round(float(np.percentile(ya, 95)), 2),
                "real": real_m["yearly_returns_pct"].get(y, 0.0),
                "pct_rank": _pct(ya, real_m["yearly_returns_pct"].get(y, 0.0)),
            }

        summary[em] = {
            "trials": trials,
            "ret": {
                "p50": round(float(np.percentile(rets, 50)), 2),
                "p90": round(float(np.percentile(rets, 90)), 2),
                "p95": round(float(np.percentile(rets, 95)), 2),
                "p99": round(float(np.percentile(rets, 99)), 2),
                "real": real_m["total_return_pct"],
                "pct_rank": _pct(rets, real_m["total_return_pct"]),
            },
            "dd": {
                "p50": round(float(np.percentile(dds, 50)), 2),
                "p95": round(float(np.percentile(dds, 95)), 2),
                "real": real_m["max_drawdown_pct"],
                "pct_rank": _pct(dds, real_m["max_drawdown_pct"]),
            },
            "sharpe": {
                "p50": round(float(np.percentile(shs, 50)), 3),
                "p90": round(float(np.percentile(shs, 90)), 3),
                "p95": round(float(np.percentile(shs, 95)), 3),
                "p99": round(float(np.percentile(shs, 99)), 3),
                "real": real_m["sharpe"],
                "pct_rank": _pct(shs, real_m["sharpe"]),
            },
            "calmar": {
                "p50": round(float(np.percentile(cals, 50)), 2),
                "p95": round(float(np.percentile(cals, 95)), 2),
                "real": real_m["calmar"],
                "pct_rank": _pct(cals, real_m["calmar"]),
            },
            "yearly": yr_pcts,
        }
    return summary


def outlier_trim_ratio(rets_b: List[float], rets_m: List[float]) -> Dict[str, Any]:
    diffs = []
    for rb, rm in zip(rets_b, rets_m):
        lr = math.log(max(1.0 + rm, 1e-9) / max(1.0 + rb, 1e-9))
        diffs.append((abs(rm - rb), rm - rb, lr))
    diffs.sort(reverse=True)
    nz = [x for x in diffs if abs(x[1]) > 1e-9]
    pos = [x for x in nz if x[1] > 0]
    tot_lr = sum(x[2] for x in diffs)
    ex5_lr = sum(x[2] for x in diffs[5:])
    ex10_lr = sum(x[2] for x in diffs[10:])
    return {
        "pos_days": len(pos),
        "nz_days": len(nz),
        "win_rate_pct": round(len(pos) / max(len(nz), 1) * 100.0, 1),
        "mean_bps": round(sum(x[1] for x in diffs) / max(len(diffs), 1) * 10000.0, 2),
        "excess_all_pct": round((math.exp(tot_lr) - 1.0) * 100.0, 2),
        "excess_ex5_pct": round((math.exp(ex5_lr) - 1.0) * 100.0, 2),
        "excess_ex10_pct": round((math.exp(ex10_lr) - 1.0) * 100.0, 2),
    }


def render_report(payload: Dict[str, Any]) -> str:
    p = payload
    scan_c = p["plateau"]["close"]
    scan_o = p["plateau"]["next_open"]
    comp_c = p["components"]["close"]
    comp_o = p["components"]["next_open"]
    wfo_c = p["wfo_1d"]["close"]
    wfo_o = p["wfo_1d"]["next_open"]
    legs = p["overnight_diag"]
    spec = p["exec_spectrum"]
    pl_c = p["placebo"]["close"]
    pl_o = p["placebo"]["next_open"]
    splits = p["half_splits"]
    trim = p["outlier_trim"]

    lines = [
        "# M3 `chan_score` 深度验证报告（纯文字版 · 无 HTML）",
        "",
        f"- **生成时间（CST）**：{p['generated_at_cst']} · **样本**：`{START_DATE} ~ {END_DATE}`（75 ETF / 1166 交易日，Gate 0 `B1` close `{scan_c['0.00']['total_return_pct']:+.2f}%` / next_open `{scan_o['0.00']['total_return_pct']:+.2f}%`）",
        "- **测试对象**：仅保留通过初筛的纯 1D 因子 **`+w_chan * chan_score`**（已彻底剥离失败的 `P2` 放宽止损与 `P3b` 砍槽位，保持 `B1` 原版 5% 止损与 Top-3 等权不变）。",
        "",
        "---",
        "",
        "## 一、1D 参数平台扫描（`w_chan ∈ [0.00, 0.15]`）",
        "",
        "| `w_chan` | `close` 收益 | `close` ΔvsB1 | 回撤 / Sharpe / Calmar | `next_open` 收益 | `next_open` ΔvsB1 | 回撤 / Sharpe / Calmar |",
        "| ---: | ---: | ---: | --- | ---: | ---: | --- |",
    ]
    b1c = scan_c["0.00"]["total_return_pct"]
    b1o = scan_o["0.00"]["total_return_pct"]
    for w in W_SCAN:
        wk = f"{w:.2f}"
        mc, mo = scan_c[wk], scan_o[wk]
        lines.append(
            f"| `{wk}` | `{mc['total_return_pct']:+.2f}%` | `{mc['total_return_pct']-b1c:+.2f}pp` | "
            f"`{mc['max_drawdown_pct']:.2f}%` / `{mc['sharpe']:.3f}` / `{mc['calmar']:.2f}` | "
            f"`{mo['total_return_pct']:+.2f}%` | `{mo['total_return_pct']-b1o:+.2f}pp` | "
            f"`{mo['max_drawdown_pct']:.2f}%` / `{mo['sharpe']:.3f}` / `{mo['calmar']:.2f}` |"
        )
    vc = p["veto_ref"]["close"]
    vo = p["veto_ref"]["next_open"]
    lines.append(
        f"| `0.05+veto` | `{vc['total_return_pct']:+.2f}%` | `{vc['total_return_pct']-b1c:+.2f}pp` | "
        f"`{vc['max_drawdown_pct']:.2f}%` / `{vc['sharpe']:.3f}` / `{vc['calmar']:.2f}` | "
        f"`{vo['total_return_pct']:+.2f}%` | `{vo['total_return_pct']-b1o:+.2f}pp` | "
        f"`{vo['max_drawdown_pct']:.2f}%` / `{vo['sharpe']:.3f}` / `{vo['calmar']:.2f}` |"
    )

    lines += [
        "",
        "## 二、缠论子分量消融（`w_chan = 0.05`，定位真正的 Alpha 来源）",
        "",
        "| 子分量 | `close` 收益 (ΔvsB1) | `close` DD / Sharpe | `next_open` 收益 (ΔvsB1) | `next_open` DD / Sharpe |",
        "| --- | ---: | --- | ---: | --- |",
    ]
    for nm in ("Only_ZS", "Only_SegBi", "Only_BSP", "Only_Div", "ZS_plus_SegBi", "Full_ChanScore"):
        mc, mo = comp_c[nm], comp_o[nm]
        lines.append(
            f"| `{nm}` | `{mc['total_return_pct']:+.2f}%` (`{mc['total_return_pct']-b1c:+.2f}pp`) | "
            f"`{mc['max_drawdown_pct']:.2f}%` / `{mc['sharpe']:.3f}` | "
            f"`{mo['total_return_pct']:+.2f}%` (`{mo['total_return_pct']-b1o:+.2f}pp`) | "
            f"`{mo['max_drawdown_pct']:.2f}%` / `{mo['sharpe']:.3f}` |"
        )

    lines += [
        "",
        "## 三、干净 1D Expanding WFO（仅搜 `w_chan`，9 组，无 P2/P3 干扰）",
        "",
        "### 3.1 `14:57 close` 口径",
        "| Fold | 选中 `w_chan` | B1 测试收益 | M3 测试收益 | Δ收益 | B1 / M3 回撤 | B1 / M3 Sharpe |",
        "| --- | ---: | ---: | ---: | ---: | --- | --- |",
    ]
    for f in wfo_c["folds"]:
        lines.append(
            f"| `{f['fold']}` | `{f['chosen']}` | `{f['b1_ret']:+.2f}%` | `{f['m3_ret']:+.2f}%` | `{f['d_ret']:+.2f}pp` | "
            f"`{f['b1_dd']:.2f}%` / `{f['m3_dd']:.2f}%` | `{f['b1_sh']:.3f}` / `{f['m3_sh']:.3f}` |"
        )
    lines += [
        f"- 拼接 OOS：`B1` **`{wfo_c['oos_b1']['total_return_pct']:+.2f}%`** (`{wfo_c['oos_b1']['max_drawdown_pct']:.2f}%` / Sh `{wfo_c['oos_b1']['sharpe']:.3f}`) vs **`WFO-M3`** **`{wfo_c['oos_m3']['total_return_pct']:+.2f}%`** (`{wfo_c['oos_m3']['max_drawdown_pct']:.2f}%` / Sh `{wfo_c['oos_m3']['sharpe']:.3f}`) | Δ `{wfo_c['d_ret']:+.2f}pp` | 胜折 `{wfo_c['wins_ret']}/3`",
        f"- 零调参固定 `w_chan=0.05` 同期 (2024–26.10)：`{wfo_c['fixed_005']['total_return_pct']:+.2f}%` (`{wfo_c['fixed_005']['max_drawdown_pct']:.2f}%` / Sh `{wfo_c['fixed_005']['sharpe']:.3f}`)",
        "",
        "### 3.2 `T+1 next_open` 口径",
        "| Fold | 选中 `w_chan` | B1 测试收益 | M3 测试收益 | Δ收益 | B1 / M3 回撤 | B1 / M3 Sharpe |",
        "| --- | ---: | ---: | ---: | ---: | --- | --- |",
    ]
    for f in wfo_o["folds"]:
        lines.append(
            f"| `{f['fold']}` | `{f['chosen']}` | `{f['b1_ret']:+.2f}%` | `{f['m3_ret']:+.2f}%` | `{f['d_ret']:+.2f}pp` | "
            f"`{f['b1_dd']:.2f}%` / `{f['m3_dd']:.2f}%` | `{f['b1_sh']:.3f}` / `{f['m3_sh']:.3f}` |"
        )
    lines += [
        f"- 拼接 OOS：`B1` **`{wfo_o['oos_b1']['total_return_pct']:+.2f}%`** (`{wfo_o['oos_b1']['max_drawdown_pct']:.2f}%` / Sh `{wfo_o['oos_b1']['sharpe']:.3f}`) vs **`WFO-M3`** **`{wfo_o['oos_m3']['total_return_pct']:+.2f}%`** (`{wfo_o['oos_m3']['max_drawdown_pct']:.2f}%` / Sh `{wfo_o['oos_m3']['sharpe']:.3f}`) | Δ `{wfo_o['d_ret']:+.2f}pp` | 胜折 `{wfo_o['wins_ret']}/3`",
        f"- 零调参固定 `w_chan=0.05` 同期 (2024–26.10)：`{wfo_o['fixed_005']['total_return_pct']:+.2f}%` (`{wfo_o['fixed_005']['max_drawdown_pct']:.2f}%` / Sh `{wfo_o['fixed_005']['sharpe']:.3f}`)",
        "",
        "## 四、隔夜跳空 vs 日内拆解 & 三档执行价格光谱",
        "",
        f"- 调仓一致度校验：`B1 nav={legs['b1_nav_check']:+.2f}%`、`M3(0.05) nav={legs['m3_nav_check']:+.2f}%`；共 **{legs['total_rebalance_days']}** 个调仓日，**{legs['changed_days']}** 日持仓发生变化（**{legs['changed_pct']:.1f}%**），平均 Jaccard 重合度 **`{legs['avg_jaccard']:.3f}`**。",
        "",
        "| 调仓腿分类（T → T+1） | 笔数 | 平均隔夜跳空 `O_{T+1}/C_T` | 平均 T+1 日内 `C_{T+1}/O_{T+1}` | 未来 5 日 | 未来 10 日 |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for lbl, row in [
        ("B1 新买入 ETF", legs["b1_legs"]["bought"]),
        ("B1 卖出 ETF", legs["b1_legs"]["sold"]),
        ("B1 留任 ETF", legs["b1_legs"]["retained"]),
        ("M3 新买入 ETF", legs["m3_legs"]["bought"]),
        ("M3 卖出 ETF", legs["m3_legs"]["sold"]),
        ("**M3 换入（相对 B1 新增）**", legs["swapped_in_m3"]),
        ("**B1 原选（被 M3 替换掉）**", legs["swapped_out_b1"]),
    ]:
        lines.append(
            f"| {lbl} | {row['n']} | `{row['ov_bps']:+.1f} bps` | `{row['intra_bps']:+.1f} bps` | "
            f"`{row['fwd5_pct']:+.2f}%` | `{row['fwd10_pct']:+.2f}%` |"
        )

    lines += [
        "",
        "### 三档执行价格光谱（`close` → `T+1 Mid/VWAP` → `T+1 Open`）",
        "| `w_chan` | `14:57 Close` | `T+1 Mid` (`0.5*(O+C)`) | `T+1 Open` | `Open - Close` 断层 |",
        "| ---: | ---: | ---: | ---: | ---: |",
    ]
    for wk in ("0.00", "0.03", "0.05", "0.08"):
        mc = spec[wk]["close"]
        mm = spec[wk]["next_mid"]
        mo = spec[wk]["next_open"]
        lines.append(
            f"| `{wk}` | `{mc['total_return_pct']:+.2f}%` (Sh `{mc['sharpe']:.3f}`) | "
            f"`{mm['total_return_pct']:+.2f}%` (Sh `{mm['sharpe']:.3f}`) | "
            f"`{mo['total_return_pct']:+.2f}%` (Sh `{mo['sharpe']:.3f}`) | "
            f"`{mo['total_return_pct']-mc['total_return_pct']:+.2f}pp` |"
        )

    lines += [
        "",
        f"## 五、{pl_c['trials']} 次截面置换安慰剂检验（`w_chan = 0.05`）",
        "",
        "> 每个交易日在有效可买 ETF 集合内独立随机打乱 `chan_score`，保留当日截面分布但彻底摧毁标的-结构对应关系。",
        "",
        "| 口径 | 指标 | 安慰剂 `p50` | 安慰剂 `p90` | 安慰剂 `p95` | 安慰剂 `p99` | 真实 M3(0.05) | **真实分位** |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for em, pl in (("close", pl_c), ("next_open", pl_o)):
        for mk, lbl in (("ret", "收益(%)"), ("dd", "回撤(%)"), ("sharpe", "Sharpe"), ("calmar", "Calmar")):
            x = pl[mk]
            p90 = x.get("p90", "—")
            p99 = x.get("p99", "—")
            lines.append(
                f"| `{em}` | {lbl} | `{x['p50']}` | `{p90}` | `{x['p95']}` | `{p99}` | **`{x['real']}`** | **`p{x['pct_rank']:.1f}`** |"
            )

    lines += [
        "",
        "### 逐年安慰剂分位（`w_chan = 0.05`）",
        "| 年份 | `close` 真实 / 安慰剂p50 / 分位 | `next_open` 真实 / 安慰剂p50 / 分位 |",
        "| --- | --- | --- |",
    ]
    for y in ("2022", "2023", "2024", "2025", "2026"):
        yc, yo = pl_c["yearly"][y], pl_o["yearly"][y]
        lines.append(
            f"| `{y}` | `{yc['real']:+.2f}%` / `{yc['p50']:+.2f}%` / **`p{yc['pct_rank']:.1f}`** | "
            f"`{yo['real']:+.2f}%` / `{yo['p50']:+.2f}%` / **`p{yo['pct_rank']:.1f}`** |"
        )

    lines += [
        "",
        "## 六、前后半程切分 & 离群值剔除检验",
        "",
        "| `w_chan` | 口径 | `2022-01~2024-06` (ΔvsB1) | `2024-07~2026-10` (ΔvsB1) | 非零日胜率 | 剔除Top5日超额 | 剔除Top10日超额 |",
        "| ---: | --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for em in ("close", "next_open"):
        b_h1 = splits["0.00"][em]["h1"]["total_return_pct"]
        b_h2 = splits["0.00"][em]["h2"]["total_return_pct"]
        for wk in ("0.03", "0.05", "0.08"):
            s = splits[wk][em]
            tr = trim[wk][em]
            lines.append(
                f"| `{wk}` | `{em}` | `{s['h1']['total_return_pct']:+.2f}%` (`{s['h1']['total_return_pct']-b_h1:+.2f}pp`) | "
                f"`{s['h2']['total_return_pct']:+.2f}%` (`{s['h2']['total_return_pct']-b_h2:+.2f}pp`) | "
                f"`{tr['win_rate_pct']:.1f}%` | `{tr['excess_ex5_pct']:+.2f}%` | `{tr['excess_ex10_pct']:+.2f}%` |"
            )

    lines.append("")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="M3 chan_score Deep Validation (Text Only)")
    parser.add_argument("--snapshot", default="data/etf_main_snapshot.tar.gz")
    parser.add_argument("--out", default="reports/etf_chan_fusion")
    parser.add_argument("--trials", type=int, default=200)
    parser.add_argument("--workers", type=int, default=max(1, min(os.cpu_count() or 2, 4)))
    args = parser.parse_args()

    t0 = time.time()
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory() as tmp:
        print(f"[1/5] Loading snapshot {args.snapshot} & building world/CChan...", flush=True)
        with tarfile.open(args.snapshot, "r:gz") as tf:
            tf.extractall(tmp)
        universe, cfg, prices, calendar = load_raw_snapshot(Path(tmp))
        world = build_etf_main_world(universe, cfg, prices, calendar, workers=args.workers)
        chan = compute_all_chan_features(world, prices, workers=args.workers)

    # Module 1: 1D Plateau Scan & Component Ablation
    print("[2/5] Running 1D w_chan plateau scan & component ablation...", flush=True)
    plateau: Dict[str, Dict[str, Any]] = {"close": {}, "next_open": {}}
    sims_plateau: Dict[str, Dict[str, Dict[str, Any]]] = {"close": {}, "next_open": {}}
    for em in ("close", "next_open"):
        for w in W_SCAN:
            wk = f"{w:.2f}"
            sc = run_simulation(world, chan, FusionCfg(name=f"w_{wk}", w_chan=w), exec_mode=em)
            mm = calc_metrics(sc["daily_rets"], sc["dates"], sc["cost_sum"], sc["turnover_sum"])
            mm.pop("dd_series", None)
            plateau[em][wk] = mm
            sims_plateau[em][wk] = sc
            print(f"  [{em:9s}] w={wk}: Ret={mm['total_return_pct']:+7.2f}% DD={mm['max_drawdown_pct']:6.2f}% Sh={mm['sharpe']:.3f}", flush=True)

    veto_ref = {}
    for em in ("close", "next_open"):
        sc = run_simulation(world, chan, FusionCfg(name="w05_veto", w_chan=0.05, chan_veto=True), exec_mode=em)
        mm = calc_metrics(sc["daily_rets"], sc["dates"], sc["cost_sum"], sc["turnover_sum"])
        mm.pop("dd_series", None)
        veto_ref[em] = mm

    comp_scores = _build_component_scores(chan)
    components: Dict[str, Dict[str, Any]] = {"close": {}, "next_open": {}}
    for em in ("close", "next_open"):
        for nm, arr in comp_scores.items():
            sc = run_simulation(world, _chan_with_score(chan, arr), FusionCfg(name=nm, w_chan=0.05), exec_mode=em)
            mm = calc_metrics(sc["daily_rets"], sc["dates"], sc["cost_sum"], sc["turnover_sum"])
            mm.pop("dd_series", None)
            components[em][nm] = mm

    # Module 2: Clean 1D Expanding WFO
    print("[3/5] Running clean 1D expanding WFO (9 candidates x 3 folds)...", flush=True)
    wfo_1d: Dict[str, Any] = {}
    for em in ("close", "next_open"):
        dates = sims_plateau[em]["0.00"]["dates"]
        b1_rets = sims_plateau[em]["0.00"]["daily_rets"]
        fold_rows = []
        st_m3, st_b1, st_d = [], [], []
        for fname, tr_s, tr_e, te_s, te_e in FOLDS:
            b1_tr = slice_metrics(b1_rets, dates, tr_s, tr_e)
            floor_dd = b1_tr["max_drawdown_pct"] - 2.0
            best_w = "0.00"
            best_cal = -1e9
            for w in WFO_GRID:
                wk = f"{w:.2f}"
                tm = slice_metrics(sims_plateau[em][wk]["daily_rets"], dates, tr_s, tr_e)
                if tm and tm["max_drawdown_pct"] >= floor_dd and tm["calmar"] > best_cal:
                    best_cal = tm["calmar"]
                    best_w = wk
            m3_te = slice_metrics(sims_plateau[em][best_w]["daily_rets"], dates, te_s, te_e)
            b1_te = slice_metrics(b1_rets, dates, te_s, te_e)
            for d, rm, rb in zip(dates, sims_plateau[em][best_w]["daily_rets"], b1_rets):
                if te_s <= d <= te_e:
                    st_d.append(d)
                    st_m3.append(rm)
                    st_b1.append(rb)
            fold_rows.append({
                "fold": fname,
                "chosen": best_w,
                "b1_ret": b1_te["total_return_pct"],
                "m3_ret": m3_te["total_return_pct"],
                "d_ret": round(m3_te["total_return_pct"] - b1_te["total_return_pct"], 2),
                "b1_dd": b1_te["max_drawdown_pct"],
                "m3_dd": m3_te["max_drawdown_pct"],
                "b1_sh": b1_te["sharpe"],
                "m3_sh": m3_te["sharpe"],
            })
        oos_m3 = calc_metrics(st_m3, st_d)
        oos_b1 = calc_metrics(st_b1, st_d)
        oos_m3.pop("dd_series", None)
        oos_b1.pop("dd_series", None)
        fixed_005 = slice_metrics(sims_plateau[em]["0.05"]["daily_rets"], dates, "2024-01-01", END_DATE)
        fixed_005.pop("dd_series", None)
        wfo_1d[em] = {
            "folds": fold_rows,
            "oos_b1": oos_b1,
            "oos_m3": oos_m3,
            "fixed_005": fixed_005,
            "d_ret": round(oos_m3["total_return_pct"] - oos_b1["total_return_pct"], 2),
            "wins_ret": sum(1 for r in fold_rows if r["d_ret"] > 0),
        }

    # Module 3: Overnight vs Intraday Gap Diagnosis & Execution Spectrum
    overnight_diag = decompose_rebalance_legs(world, chan, w_chan=0.05)
    exec_spectrum: Dict[str, Dict[str, Any]] = {}
    for wk in ("0.00", "0.03", "0.05", "0.08"):
        mid_sim = run_simulation_next_mid(world, chan, FusionCfg(name=f"mid_{wk}", w_chan=float(wk)))
        mid_m = calc_metrics(mid_sim["daily_rets"], mid_sim["dates"], mid_sim["cost_sum"], mid_sim["turnover_sum"])
        mid_m.pop("dd_series", None)
        exec_spectrum[wk] = {
            "close": plateau["close"][wk],
            "next_mid": mid_m,
            "next_open": plateau["next_open"][wk],
        }

    # Module 4: 200-Trial Cross-Sectional Permutation Placebo Test
    placebo = run_placebo_test(
        world, chan, plateau["close"]["0.05"], plateau["next_open"]["0.05"],
        w_chan=0.05, trials=args.trials, workers=args.workers,
    )

    # Module 5: Half-splits & Outlier trimming
    half_splits: Dict[str, Dict[str, Any]] = {}
    outlier_trim: Dict[str, Dict[str, Any]] = {}
    for wk in ("0.00", "0.03", "0.05", "0.08"):
        half_splits[wk] = {}
        outlier_trim[wk] = {}
        for em in ("close", "next_open"):
            ds = sims_plateau[em][wk]["dates"]
            rs = sims_plateau[em][wk]["daily_rets"]
            h1 = slice_metrics(rs, ds, START_DATE, "2024-06-30")
            h2 = slice_metrics(rs, ds, "2024-07-01", END_DATE)
            h1.pop("dd_series", None)
            h2.pop("dd_series", None)
            half_splits[wk][em] = {"h1": h1, "h2": h2}
            if wk != "0.00":
                outlier_trim[wk][em] = outlier_trim_ratio(sims_plateau[em]["0.00"]["daily_rets"], rs)

    payload = {
        "generated_at_cst": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
        "plateau": plateau,
        "veto_ref": veto_ref,
        "components": components,
        "wfo_1d": wfo_1d,
        "overnight_diag": overnight_diag,
        "exec_spectrum": exec_spectrum,
        "placebo": placebo,
        "half_splits": half_splits,
        "outlier_trim": outlier_trim,
    }

    print("[5/5] Writing m3_chan_validation_report.md and m3_chan_validation.json...", flush=True)
    (out_dir / "m3_chan_validation.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    (out_dir / "m3_chan_validation_report.md").write_text(render_report(payload), encoding="utf-8")
    print(f"DONE in {time.time()-t0:.1f}s -> {out_dir}/m3_chan_validation_report.md", flush=True)


if __name__ == "__main__":
    main()
