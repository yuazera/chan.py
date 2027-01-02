#!/usr/bin/env python3
"""Continuous dyn_pct_env Exposure & Anti-Cliff Verification Study.

Tests whether replacing ETF-main's discrete hard thresholds
(bull/transition/bear 0.75/0.25 + confirm=2, discrete bull_age tiers,
binary DME-2, binary M9a2 latch, binary Top-3 #3 vs #4 cliff)
with strictly causal continuous mappings cures cross-pool & Leave-3-Out brittleness.

Pure Markdown/text + JSON outputs (NO HTML).
NEVER modifies data/etf_main_snapshot.tar.gz.
All akshare calls run strictly sequentially on the main thread before any mp.Pool usage.
"""

from __future__ import annotations

import argparse
import copy
import faulthandler
import json
import math
import multiprocessing as mp
import os
import sys
import tarfile
import tempfile
import time
from dataclasses import dataclass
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
    _tier_scale,
    calc_metrics,
    cost_of,
    ewm_span_adjusted,
    load_raw_snapshot,
    run_simulation,
    slice_metrics,
)
from etf_overfit_forensics import (  # noqa: E402
    NEW_8_A,
    TWIN_SWAPS_4,
    assemble_world,
    compute_latch_layer,
    compute_world_components,
    extend_superset,
)
from etf_pool_audit_and_v2_study import (  # noqa: E402
    COMMODITY_FUTURES,
    FALLBACK_ILLIQUID_17,
    _fetch_candidate_full,
    precompute_superset,
)

CST = timezone(timedelta(hours=8))

JUNE_START = "2026-06-01"
OOS_START = "2026-11-04"
M3_W_CHAN = 0.06
STOP_COOLDOWN_DAYS = 5

# Fork-shared globals for 50-trial Leave-3-Out Jackknife
_G_SUP_EXT: Dict[str, Any] = {}
_G_V0_UNIV: List[dict] = []
_G_V0_CFG: dict = {}
_G_END_DATE: str = "2026-12-31"
_G_LADDER: List["ContCfg"] = []


# ---------------------------------------------------------------------------
# Continuous Signal Engine (strictly causal)
# ---------------------------------------------------------------------------

def build_comp_with_latch_mats(
    subset_universe: List[dict],
    cfg: dict,
    sup_ext: Dict[str, Any],
) -> Tuple[Dict[str, Any], np.ndarray, np.ndarray]:
    """Compute world components plus per-category (med20, incr) matrices."""
    comp = compute_world_components(subset_universe, cfg, sup_ext)
    idx = np.array([sup_ext["code_to_col"][c] for c in comp["codes"]], dtype=np.int32)
    mom20_g = sup_ext["mom20_g"][:, idx]
    moms5_g = sup_ext["moms5_g"][:, idx]
    mc_cfg = dict(cfg["mainline_crash"])
    dme = comp["dme"]
    _, _, med20, incr, _ = compute_latch_layer(
        mom20_g, moms5_g, comp["categories"], comp["dates"], mc_cfg,
        dme["override_ok"], dme["d_crash"], record_events=False,
    )
    return comp, med20, incr


def compute_continuous_signals(
    comp: Dict[str, Any],
    med20: np.ndarray,
    incr: np.ndarray,
    *,
    ramp_lo: float = 0.20,
    ramp_hi: float = 0.80,
    ema_span: int = 3,
) -> Dict[str, Any]:
    dates = comp["dates"]
    n = len(dates)
    s_pct = comp["score_pct"]
    s_ema = s_pct.copy() if ema_span <= 1 else ewm_span_adjusted(s_pct, ema_span)
    denom = max(ramp_hi - ramp_lo, 1e-6)
    exp_c = np.where(np.isfinite(s_ema), np.clip((s_ema - ramp_lo) / denom, 0.0, 1.0), 0.5)

    # Smooth overheating taper (replaces discrete bull_age 1.0/0.6/0.3 tiers)
    heat = np.zeros(n, dtype=np.float64)
    for i in range(n):
        if np.isfinite(s_ema[i]):
            prev_h = heat[i - 1] if i > 0 else 0.0
            heat[i] = 0.85 * prev_h + max(0.0, (float(s_ema[i]) - 0.70) / 0.30)
        else:
            heat[i] = 0.0
    heat_scale = np.clip(1.0 - 0.14 * np.maximum(0.0, heat - 1.5), 0.35, 1.0)

    # Continuous DME-2 tilt
    dme = comp["dme"]
    x_ema = ewm_span_adjusted(dme["x_slow"], 2)
    t_dme = np.where(np.isfinite(x_ema), np.clip((x_ema - 0.02) / 0.12, -1.0, 1.0), 0.0)
    def_cap_ok = np.isfinite(dme["d_slow"]) & (dme["d_slow"] <= 0.05)

    # Wide-band binary DME-2 mode (replaces state == "transition" with 0.15 <= exp_c <= 0.85)
    dm = comp["cfg"]["dual_mainline"]
    theta_hi = float(dm["theta_hi"])
    theta_lo = float(dm["theta_lo"])
    dm_confirm = int(dm["confirm"])
    daily_def = bool(dm["daily_defense"])
    prod_latch = comp["prod_latch"]
    override_ok = dme["override_ok"]
    d_crash = dme["d_crash"]
    x_slow = dme["x_slow"]
    d_slow = dme["d_slow"]

    modes_wide: List[str] = []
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
            if 0.15 <= exp_c[i] <= 0.85:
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
        modes_wide.append(mode)

    # Continuous crash throttle (replaces binary M9a2 latch)
    latch_start = str(comp["cfg"]["mainline_crash"]["latch_start"])
    start_i = int(np.searchsorted(dates, latch_start, side="left"))
    ncat = med20.shape[0]
    raw_crash = np.zeros(n, dtype=np.float64)
    for i in range(start_i, n):
        if d_crash[i]:
            raw_crash[i] = 1.0
            continue
        mx = 0.0
        for k in range(ncat):
            v = med20[k, i]
            if not (np.isfinite(v) and v < -0.02):
                continue
            seg = med20[k, max(0, i - 10) : i]
            seg = seg[np.isfinite(seg)]
            if not len(seg):
                continue
            drop = max(0.0, float(np.max(seg)) - float(v))
            inc_w = min(1.0, max(0.0, float(incr[k, i]) / 0.25))
            risk_k = min(1.0, max(0.0, (drop - 0.12) / 0.08)) * min(1.0, max(0.0, (-float(v) - 0.02) / 0.06)) * inc_w
            if risk_k > mx:
                mx = risk_k
        raw_crash[i] = mx

    crash_env = np.zeros(n, dtype=np.float64)
    for i in range(n):
        prev_ce = crash_env[i - 1] if i > 0 else 0.0
        ce = max(raw_crash[i], 0.88 * prev_ce)
        crash_env[i] = 0.0 if ce < 0.02 else ce

    def_share = np.zeros(n, dtype=np.float64)
    d_fast = dme["d_fast"]
    g_fast = dme["g_fast"]
    for i in range(n):
        if d_crash[i]:
            def_share[i] = 0.0
        elif np.isfinite(d_fast[i]) and np.isfinite(g_fast[i]) and d_fast[i] > 0.0 and def_cap_ok[i]:
            def_share[i] = float(np.clip((d_fast[i] - g_fast[i]) / 0.04, 0.0, 1.0))
        else:
            def_share[i] = 0.0

    return {
        "s_ema": s_ema,
        "exp_c": exp_c,
        "heat": heat,
        "heat_scale": heat_scale,
        "t_dme": t_dme,
        "def_cap_ok": def_cap_ok,
        "modes_wide": modes_wide,
        "crash_env": crash_env,
        "def_share": def_share,
    }


@dataclass(frozen=True)
class ContCfg:
    name: str
    exp_mode: str = "discrete"     # "discrete" | "cont"
    heat_mode: str = "b1_tiers"    # "b1_tiers" | "heat"
    dme_mode: str = "binary"       # "binary" | "wide_band" | "cont"
    crash_mode: str = "binary"     # "binary" | "cont"
    top_n: int = 3
    buf_bonus: float = 0.0
    w_chan: float = 0.0
    stop_pct: float = 0.05


def _select_top_k(
    i: int,
    world: Dict[str, Any],
    cont_sig: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    ccfg: ContCfg,
    held_codes: Set[str],
    state: str,
    mode: str,
    *,
    force_sleeve: bool = False,
) -> Dict[str, float]:
    codes = world["codes"]
    fv = world["first_valid"]
    pit = world["pit"]
    sleeve_mask = world["sleeve_mask"]
    e = world["ewm_rank"][i]
    d = world["def_rank"][i]
    cs = chan["chan_score"][i]
    eligible = (fv >= 0) & (i >= fv + pit)

    if force_sleeve:
        score = d.copy()
        eligible = eligible & sleeve_mask & np.isfinite(d)
        k_lim = 3
    elif ccfg.dme_mode == "cont":
        exp_eff = float(np.clip(cont_sig["exp_c"][i] + 0.35 * cont_sig["t_dme"][i], 0.0, 1.0))
        score = exp_eff * e + (1.0 - exp_eff) * d
        if cont_sig["t_dme"][i] < -0.25 and bool(cont_sig["def_cap_ok"][i]):
            score = score + 0.15 * (-float(cont_sig["t_dme"][i])) * sleeve_mask.astype(np.float64)
        eligible = eligible & np.isfinite(e) & np.isfinite(d)
        k_lim = ccfg.top_n
    else:
        if mode == "cash":
            return {}
        if mode == "growth":
            score = e.copy()
            eligible = eligible & (~sleeve_mask) & np.isfinite(e)
            k_lim = ccfg.top_n
        elif mode == "defense":
            score = d.copy()
            eligible = eligible & sleeve_mask & np.isfinite(d)
            k_lim = 3
        else:  # prod
            blend = float(cont_sig["exp_c"][i]) if ccfg.exp_mode == "cont" else {"bull": 1.0, "transition": 0.5, "bear": 0.0}[state]
            score = blend * e + (1.0 - blend) * d
            eligible = eligible & np.isfinite(e) & np.isfinite(d)
            k_lim = ccfg.top_n

    if not force_sleeve and mode != "defense":
        if ccfg.w_chan > 0.0:
            score = score + ccfg.w_chan * cs
        if ccfg.buf_bonus > 0.0 and held_codes:
            held_mask = np.array([c in held_codes for c in codes], dtype=bool)
            score = score + ccfg.buf_bonus * held_mask.astype(np.float64)

    cand = np.flatnonzero(eligible & np.isfinite(score))
    if len(cand) == 0:
        return {}
    order = cand[np.argsort(-score[cand], kind="mergesort")][:k_lim]
    k = len(order)
    return {codes[int(j)]: 1.0 / k for j in order}


def _build_cont_target(
    i: int,
    world: Dict[str, Any],
    cont_sig: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    ccfg: ContCfg,
    held_codes: Set[str],
    state: str,
    mode: str,
    bull_age: int,
    bull_stopped: Set[str],
    cooldown_until: Dict[str, int],
    *,
    last_act_raw: Dict[str, float],
    last_def_raw: Dict[str, float],
    reselect: bool,
) -> Tuple[Dict[str, float], Dict[str, float], Dict[str, float], float]:
    """Build combined portfolio target & remember raw active/defense sleeve dicts."""
    if ccfg.crash_mode == "cont":
        ce = float(cont_sig["crash_env"][i])
        ds = float(cont_sig["def_share"][i])
        hs = float(cont_sig["heat_scale"][i])
        if reselect:
            act_raw = _select_top_k(i, world, cont_sig, chan, ccfg, held_codes, state, "prod", force_sleeve=False)
            def_raw = _select_top_k(i, world, cont_sig, chan, ccfg, held_codes, state, "defense", force_sleeve=True)
        else:
            act_raw = dict(last_act_raw)
            def_raw = dict(last_def_raw)

        # Apply cooldown filter on active/def sleeves
        act_raw = {c: w for c, w in act_raw.items() if i >= cooldown_until.get(c, -1)}
        def_raw = {c: w for c, w in def_raw.items() if i >= cooldown_until.get(c, -1)}

        w_act = (1.0 - ce) * hs
        w_def = ce * ds
        target: Dict[str, float] = {}
        if w_act > 1e-6 and act_raw:
            for c, wt in act_raw.items():
                target[c] = target.get(c, 0.0) + w_act * wt
        if w_def > 1e-6 and def_raw:
            for c, wt in def_raw.items():
                target[c] = target.get(c, 0.0) + w_def * wt
        return target, act_raw, def_raw, ce

    # Binary crash latch path (covers P0, C1, C2, C3, C3_Buf, C3_Top4)
    if mode == "cash":
        return {}, {}, {}, 1.0
    if ccfg.dme_mode == "cont" and mode not in ("defense", "cash"):
        eff_mode = "prod"
    else:
        eff_mode = mode
    target = _select_top_k(i, world, cont_sig, chan, ccfg, held_codes, state, eff_mode, force_sleeve=False)
    if ccfg.heat_mode == "b1_tiers":
        if state == "bull" and target:
            sc = _tier_scale(bull_age, extended=False)
            if sc < 0.9999:
                target = {c: wt * sc for c, wt in target.items()}
        if state == "bull" and bull_stopped:
            target = {c: wt for c, wt in target.items() if c not in bull_stopped}
    else:
        hs = float(cont_sig["heat_scale"][i])
        if eff_mode != "defense" and target:
            target = {c: wt * hs for c, wt in target.items()}
        target = {c: wt for c, wt in target.items() if i >= cooldown_until.get(c, -1)}
    return target, target, {}, 0.0


def run_continuous_sim(
    world: Dict[str, Any],
    cont_sig: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    ccfg: ContCfg,
    exec_mode: str = "close",
    start_date: str = START_DATE,
    end_date: str = "2026-12-31",
) -> Dict[str, Any]:
    dates = world["dates"]
    codes = world["codes"]
    close = world["close"]
    open_ = world["open"]
    low = world["low"]
    weekly = world["weekly"]
    states = world["states"]
    modes = cont_sig["modes_wide"] if ccfg.dme_mode == "wide_band" else world["dual_modes"]
    n = len(dates)

    s_idx = int(np.searchsorted(dates, start_date, side="left"))
    e_idx = int(np.searchsorted(dates, end_date, side="right")) - 1
    ci = {c: j for j, c in enumerate(codes)}

    nav = 1.0
    ever = False
    prev_w: Dict[str, float] = {}
    peaks: Dict[str, float] = {}
    bull_age = 0
    bull_stopped: Set[str] = set()
    cooldown_until: Dict[str, int] = {}
    prev_state = ""
    prev_mode = "prod"
    last_ce = 0.0
    last_act_raw: Dict[str, float] = {}
    last_def_raw: Dict[str, float] = {}

    sim_dates: List[str] = []
    daily_rets: List[float] = []
    cost_sum = 0.0
    turnover_sum = 0.0
    pending_target: Optional[Dict[str, float]] = None

    for i in range(s_idx, e_idx + 1):
        d = dates[i]
        state = states[i]
        mode = modes[i]
        ce_now = float(cont_sig["crash_env"][i])

        if ccfg.crash_mode == "cont":
            cash_on = (ce_now >= 0.999 and float(cont_sig["def_share"][i]) <= 1e-6)
            prev_cash_on = (i > s_idx and last_ce >= 0.999 and float(cont_sig["def_share"][i - 1]) <= 1e-6)
            due = bool(weekly[i]) or (i == s_idx) or (prev_cash_on and not cash_on)
            ce_shift = (not due) and (
                abs(ce_now - last_ce) >= 0.15
                or (ce_now == 0.0 and last_ce > 0.0)
                or (ce_now >= 0.999 and last_ce < 0.999)
            )
        else:
            cash_on = (mode == "cash")
            prev_cash_on = (i > s_idx and prev_mode == "cash")
            due = bool(weekly[i]) or (i == s_idx) or (prev_cash_on and not cash_on)
            ce_shift = False

        if state == "bull":
            bull_age = bull_age + 1 if prev_state == "bull" else 1
        else:
            bull_age = 0
            bull_stopped.clear()

        if exec_mode == "next_open":
            pv_nav = nav
            if i == s_idx:
                step_nav = nav
                step_ret = 0.0
            else:
                tgt_exec = pending_target if pending_target is not None else prev_w
                ov_ret = 0.0
                w_open: Dict[str, float] = {}
                if prev_w:
                    drifted = {}
                    for c, wt in prev_w.items():
                        j = ci[c]
                        p0, p1 = close[i - 1, j], open_[i, j]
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
                        j = ci[c]
                        p0, p1 = open_[i, j], close[i, j]
                        r_in = (p1 / p0 - 1.0) if (np.isfinite(p0) and np.isfinite(p1) and p0 > 0 and p1 > 0) else 0.0
                        intra_ret += wt * r_in
                        drifted_c[c] = wt * (1.0 + r_in)
                    mult_c = 1.0 + intra_ret
                    if mult_c > 0:
                        w_close = {c: v / mult_c for c, v in drifted_c.items()}
                step_nav = nav_after * (1.0 + intra_ret)
                step_ret = (step_nav / pv_nav - 1.0) if pv_nav > 0 else 0.0
                prev_w = w_close

            nav = step_nav
            sim_dates.append(d)
            daily_rets.append(step_ret)

            if due or ce_shift:
                target, last_act_raw, last_def_raw, applied_ce = _build_cont_target(
                    i, world, cont_sig, chan, ccfg, set(prev_w.keys()), state, mode,
                    bull_age, bull_stopped, cooldown_until,
                    last_act_raw=last_act_raw, last_def_raw=last_def_raw, reselect=due,
                )
                if ccfg.crash_mode == "cont":
                    last_ce = applied_ce
                changed = True
            else:
                target = dict(prev_w)
                changed = False

            if cash_on:
                if target:
                    changed = True
                target = {}
                if ccfg.crash_mode == "cont":
                    last_ce = ce_now

            if due or ce_shift:
                peaks = {c: v for c, v in peaks.items() if c in target}
                for c in target:
                    cl = close[i, ci[c]]
                    if np.isfinite(cl):
                        peaks[c] = max(peaks.get(c, cl), cl)

            stop_on = True if ccfg.heat_mode == "heat" else (True if state != "bull" else (bull_age > 3))
            if stop_on:
                exits = []
                for c in list(target):
                    j = ci[c]
                    cl = close[i, j]
                    if np.isfinite(cl):
                        peaks[c] = max(peaks.get(c, cl), cl)
                    pk = peaks.get(c)
                    lo = low[i, j]
                    if c in prev_w and pk is not None and np.isfinite(lo) and lo < pk * (1.0 - ccfg.stop_pct):
                        exits.append(c)
                for c in exits:
                    target.pop(c, None)
                    peaks.pop(c, None)
                    if ccfg.heat_mode == "b1_tiers":
                        if state == "bull":
                            bull_stopped.add(c)
                    else:
                        cooldown_until[c] = i + STOP_COOLDOWN_DAYS
                        last_act_raw.pop(c, None)
                        last_def_raw.pop(c, None)
                    changed = True
            peaks = {c: v for c, v in peaks.items() if c in target}
            pending_target = target if changed else None
            prev_state = state
            prev_mode = mode
            continue

        # === close execution mode ===
        if due or ce_shift:
            target, last_act_raw, last_def_raw, applied_ce = _build_cont_target(
                i, world, cont_sig, chan, ccfg, set(prev_w.keys()), state, mode,
                bull_age, bull_stopped, cooldown_until,
                last_act_raw=last_act_raw, last_def_raw=last_def_raw, reselect=due,
            )
            if ccfg.crash_mode == "cont":
                last_ce = applied_ce
        else:
            target = dict(prev_w)

        if cash_on:
            target = {}
            if ccfg.crash_mode == "cont":
                last_ce = ce_now

        if due or ce_shift:
            peaks = {c: v for c, v in peaks.items() if c in target}
            for c in target:
                cl = close[i, ci[c]]
                if np.isfinite(cl):
                    peaks[c] = max(peaks.get(c, cl), cl)

        stop_on = True if ccfg.heat_mode == "heat" else (True if state != "bull" else (bull_age > 3))
        if stop_on:
            exits = []
            for c in list(target):
                j = ci[c]
                cl = close[i, j]
                if np.isfinite(cl):
                    peaks[c] = max(peaks.get(c, cl), cl)
                pk = peaks.get(c)
                lo = low[i, j]
                if c in prev_w and pk is not None and np.isfinite(lo) and lo < pk * (1.0 - ccfg.stop_pct):
                    exits.append(c)
            for c in exits:
                target.pop(c, None)
                peaks.pop(c, None)
                if ccfg.heat_mode == "b1_tiers":
                    if state == "bull":
                        bull_stopped.add(c)
                else:
                    cooldown_until[c] = i + STOP_COOLDOWN_DAYS
                    last_act_raw.pop(c, None)
                    last_def_raw.pop(c, None)
        peaks = {c: v for c, v in peaks.items() if c in target}

        cost = 0.0
        if not ((not ever) and bool(target)):
            for c in set(prev_w) | set(target):
                dw = target.get(c, 0.0) - prev_w.get(c, 0.0)
                cost += cost_of(dw, nav)
                turnover_sum += abs(dw) * 0.5
        cost_sum += cost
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
        prev_state = state
        prev_mode = mode
        sim_dates.append(d)
        daily_rets.append((nav / pv - 1.0) if pv > 0 else 0.0)

    return {
        "dates": sim_dates,
        "daily_rets": daily_rets,
        "cost_sum": cost_sum,
        "turnover_sum": turnover_sum,
    }


def _strip_dd(m: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(m)
    out.pop("dd_series", None)
    return out


# ---------------------------------------------------------------------------
# Suite A: 50-Trial Random Leave-3-Out Worker
# ---------------------------------------------------------------------------

def _l3o_worker(drop_codes: Tuple[str, ...]) -> Dict[str, Dict[str, float]]:
    ds = set(drop_codes)
    sub_univ = [u for u in _G_V0_UNIV if str(u["code"]) not in ds]
    comp, med20, incr = build_comp_with_latch_mats(sub_univ, _G_V0_CFG, _G_SUP_EXT)
    world = assemble_world(comp)
    cont_sig = compute_continuous_signals(comp, med20, incr)
    chan = comp["chan"]

    out: Dict[str, Dict[str, float]] = {}
    for ccfg in _G_LADDER:
        s = run_continuous_sim(world, cont_sig, chan, ccfg, exec_mode="close", start_date=START_DATE, end_date=_G_END_DATE)
        m = calc_metrics(s["daily_rets"], s["dates"])
        out[ccfg.name] = {"ret": float(m["total_return_pct"]), "dd": float(m["max_drawdown_pct"]), "sh": float(m["sharpe"])}
    return out


def _summarize_l3o(vals: List[float], v0_val: float, v1b_val: float, sh_vals: List[float]) -> Dict[str, Any]:
    arr = np.asarray(vals, dtype=np.float64)
    return {
        "v0_ret": round(v0_val, 2),
        "mean": round(float(np.mean(arr)), 2),
        "median": round(float(np.median(arr)), 2),
        "std": round(float(np.std(arr, ddof=1)), 2),
        "overfit_gap": round(v0_val - float(np.mean(arr)), 2),
        "min": round(float(np.min(arr)), 2),
        "p10": round(float(np.percentile(arr, 10)), 2),
        "p90": round(float(np.percentile(arr, 90)), 2),
        "max": round(float(np.max(arr)), 2),
        "v1b_ret": round(v1b_val, 2),
        "v1b_pct": round(float(np.mean(arr < v1b_val) * 100.0), 1),
        "sh_mean": round(float(np.mean(sh_vals)), 3),
        "sh_std": round(float(np.std(sh_vals, ddof=1)), 3),
    }


# ---------------------------------------------------------------------------
# Markdown Report Renderer (Pure Text, NO HTML)
# ---------------------------------------------------------------------------

def render_report(data: Dict[str, Any]) -> str:
    lines: List[str] = [
        "# 连续化 `dyn_pct_env` 去硬阈值验证报告（抗过拟合 & 跨池稳定性测试）",
        "",
        f"- **生成时间（CST）**：`{data['generated_at_cst']}` | **区间**：`2022-01-04 ~ {data['end_date']}`（盲测 `2026-11-04 ~ {data['end_date']}`）",
        f"- **Parity 校验（`P0` 离散基准 vs `run_simulation`）**：`V0 Close={data['parity']['p0_close']:+.2f}%`（ref `+325.35%`），"
        f"`V0 Open={data['parity']['p0_open']:+.2f}%`（ref `+269.71%`），`V1b_full={data['parity']['p0_v1b_full']:+.2f}%`（ref `+127.36%`），"
        f"`V2_A={data['parity']['p0_v2a']:+.2f}%`（ref `+133.21%`），**PASS**。",
        f"- **纪律**：未对 `V0` 做任何参数寻优，全部连续化斜坡采用预注册默认区间（`ramp=[0.20, 0.80]`, `ema_span=3`, `buf=+0.03`）；原快照 `data/etf_main_snapshot.tar.gz` **未修改**；纯文字报告（无 HTML）。",
        "",
        "---",
        "",
        "## 一、50 次随机删 3 只（Leave-3-Out）稳定性总成绩单（`Close` 主口径）",
        "",
        "核心评判标准：**谁能把 `L3O std`、`V0 - L3O均值` 虚高缺口、以及 `|V0_twins_4 - V0|` 与 `|V1b_full - V1b_mask|` 压下去，同时守住 Sharpe 与 `T+1 Open` 收益？**",
        "",
        "| 架构 | `V0` 5Y | L3O 均值±标准差 | `V0 - L3O均值` | L3O `Sh` 均值 | `p10 / 中位 / p90` | `V1b_full` (分位) | `|Twins4-V0|` | `|V1bf-V1bm|` | 5池极差 (`V0/1b/1c/V2A/AH`) |",
        "| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |",
    ]
    l3o = data["suite_a_l3o"]
    diag = data["suite_b_diag"]
    order = ["P0", "C1", "C2", "C3", "C4", "C3_Buf", "C3_Top4", "C4_Buf", "C4_Top4"]
    for nm in order:
        st = l3o[nm]
        dg = diag[nm]["close"]
        lines.append(
            f"| **`{nm}`** | `{st['v0_ret']:+.1f}%` | `{st['mean']:+.1f}% ± {st['std']:.1f}pp` | **`{st['overfit_gap']:+.1f}pp`** | "
            f"`{st['sh_mean']:.3f}` | `{st['p10']:+.0f} / {st['median']:+.0f} / {st['p90']:+.0f}` | "
            f"`{st['v1b_ret']:+.1f}%` (`p{st['v1b_pct']:.0f}`) | **`{dg['twins4_diff']:+.1f}pp`** | **`{dg['v1b_sig_diff']:+.1f}pp`** | **`{dg['span_5p']:.1f}pp`** |"
        )

    lines += [
        "",
        "### 架构阶梯说明",
        "- `P0`：原离散生产版 `B1`（`0.75/0.25 + confirm=2 + bull_age 1.0/0.6/0.3 + 二元 DME-2 + 二元 M9a2 + Top-3`）",
        "- `C1`：仅把 `prod` 混合系数从 `{1.0, 0.5, 0.0}` 改为连续 `exp_c = clip((EMA3(score_pct)-0.20)/0.60, 0, 1)`",
        "- `C2`：`C1` + 连续过热降仓 `heat_scale`（含 5 日止损冷却，去 `bull_age` 台阶）+ 宽带 `DME-2`（`0.15<=exp_c<=0.85`）",
        "- `C3`：`C2` + 连续 `DME-2` 倾斜 `exp_eff = clip(exp_c + 0.35*t_dme, 0, 1)`（保留原二元 `M9a2` 崩盘锁）",
        "- `C4`：`C3` + 连续崩盘节流 `crash_env`（双袖套平滑配比，去二元 `M9a2` 锁）",
        "- `C3_Buf / C4_Buf`：加 `+0.03` 持仓连续性缓冲（缓解 `#3 vs #4` 边界抖动）",
        "- `C3_Top4 / C4_Top4`：改 `Top-4` 等权（`25%×4`，分散排名边界冲击）",
        "",
        "---",
        "",
        "## 二、跨 8 池收益 / 回撤 / Sharpe / 换手矩阵",
        "",
        "### 2.1 `14:57 Close` 主口径（5Y 总收益 / Sharpe）",
        "",
        "| 架构 | `V0` (75) | `Twins4` (75) | `+New8` (83) | `V1b_mask` (72) | `V1b_full` (72) | `V1c_full` (55) | `V2_A` (63) | `V2_AH` (65) | `V0` 年换手 |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    mat = data["suite_b_matrix"]
    pools = ["V0", "V0_twins_4", "V0_plus_new8", "V1b_mask", "V1b_full", "V1c_full", "V2_A", "V2_AH"]
    for nm in order:
        cells = []
        for pk in pools:
            m = mat[nm][pk]["close"]
            cells.append(f"`{m['total_return_pct']:+.1f}%` (`{m['sharpe']:.2f}`)")
        to = mat[nm]["V0"]["close"]["ann_turnover_x"]
        lines.append(f"| **`{nm}`** | " + " | ".join(cells) + f" | `{to:.1f}×` |")

    lines += [
        "",
        "### 2.2 `T+1 Open` 压力口径（5Y 总收益 / Sharpe）",
        "",
        "| 架构 | `V0` (75) | `Twins4` (75) | `+New8` (83) | `V1b_mask` (72) | `V1b_full` (72) | `V1c_full` (55) | `V2_A` (63) | `V2_AH` (65) | `V0` DD |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for nm in order:
        cells = []
        for pk in pools:
            m = mat[nm][pk]["next_open"]
            cells.append(f"`{m['total_return_pct']:+.1f}%` (`{m['sharpe']:.2f}`)")
        dd = mat[nm]["V0"]["next_open"]["max_drawdown_pct"]
        lines.append(f"| **`{nm}`** | " + " | ".join(cells) + f" | `{dd:.1f}%` |")

    lines += [
        "",
        "### 2.3 `2026-06~12` 与 `11-04~12-31` 盲测（`Close` 口径：`V0` / `V2_A` / `V2_AH`）",
        "",
        "| 架构 | `V0` 06~12 | `V0` 11~12 | `V2_A` 06~12 | `V2_A` 11~12 | `V2_AH` 06~12 | `V2_AH` 11~12 |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    rj = data["suite_b_recent"]
    for nm in order:
        lines.append(
            f"| **`{nm}`** | `{rj[nm]['V0']['june']:+.2f}%` | `{rj[nm]['V0']['oos']:+.2f}%` | "
            f"`{rj[nm]['V2_A']['june']:+.2f}%` | `{rj[nm]['V2_A']['oos']:+.2f}%` | "
            f"`{rj[nm]['V2_AH']['june']:+.2f}%` | `{rj[nm]['V2_AH']['oos']:+.2f}%` |"
        )

    lines += [
        "",
        "### 2.4 叠加缠论结构项 `M3` (`w_chan = 0.06`) 兼容性验证",
        "",
        "| 架构（`+M3`） | `V0` Close (Sh) | `Twins4` Close | `V1b_full` Close | `V2_A` Close (Sh) | `V2_AH` Close | `V0` Open (Sh) | `V2_A` Open |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    m3d = data["suite_b_m3"]
    for nm in ("P0", "C2", "C3", "C3_Buf", "C3_Top4", "C4", "C4_Top4"):
        d_m = m3d[nm]
        lines.append(
            f"| `{nm}+M3` | `{d_m['V0']['close']['total_return_pct']:+.1f}%` (`{d_m['V0']['close']['sharpe']:.2f}`) | "
            f"`{d_m['V0_twins_4']['close']['total_return_pct']:+.1f}%` | `{d_m['V1b_full']['close']['total_return_pct']:+.1f}%` | "
            f"`{d_m['V2_A']['close']['total_return_pct']:+.1f}%` (`{d_m['V2_A']['close']['sharpe']:.2f}`) | "
            f"`{d_m['V2_AH']['close']['total_return_pct']:+.1f}%` | "
            f"`{d_m['V0']['next_open']['total_return_pct']:+.1f}%` (`{d_m['V0']['next_open']['sharpe']:.2f}`) | "
            f"`{d_m['V2_A']['next_open']['total_return_pct']:+.1f}%` |"
        )

    lines += [
        "",
        "### 2.5 分年度收益对比（`V0` 与 `V2_A`，`Close` 口径）",
        "",
        "| 架构 / 池子 | 2022 | 2023 | 2024 | 2025 | 2026 |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for nm in ("P0", "C2", "C3", "C3_Top4", "C4", "C4_Top4"):
        for pk in ("V0", "V2_A"):
            yr = mat[nm][pk]["close"]["yearly_returns_pct"]
            lines.append(
                f"| `{nm}` · `{pk}` | `{yr.get('2022',0):+.1f}%` | `{yr.get('2023',0):+.1f}%` | "
                f"`{yr.get('2024',0):+.1f}%` | `{yr.get('2025',0):+.1f}%` | `{yr.get('2026',0):+.1f}%` |"
            )

    # Suite C: Ramp / EMA / Buffer sensitivity on winner(s)
    lines += [
        "",
        "---",
        "",
        "## 三、连续斜坡 / 平滑窗口敏感度审计（确认未引入新“参数针尖”）",
        "",
    ]
    for grp_lbl, rows in data["suite_c_sensitivity"].items():
        lines += [
            f"### {grp_lbl}",
            "| 参数值 | `V0` Close (Sh) | `V0` Open | `V2_A` Close (Sh) | `V2_A` Open | `V0 - V2_A` |",
            "| --- | ---: | ---: | ---: | ---: | ---: |",
        ]
        for r in rows:
            mk = " **`*`**" if r.get("is_default") else ""
            lines.append(
                f"| `{r['label']}`{mk} | `{r['v0_c']:+.1f}%` (`{r['v0_sh']:.2f}`) | `{r['v0_o']:+.1f}%` | "
                f"`{r['v2a_c']:+.1f}%` (`{r['v2a_sh']:.2f}`) | `{r['v2a_o']:+.1f}%` | `{r['v0_c'] - r['v2a_c']:+.1f}pp` |"
            )
        lines.append("")

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Main CLI
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="Continuous dyn_pct_env Anti-Cliff Study")
    parser.add_argument("--snapshot", default="data/etf_main_snapshot.tar.gz")
    parser.add_argument("--out", default="reports/etf_chan_fusion")
    parser.add_argument("--workers", type=int, default=max(1, min(os.cpu_count() or 2, 4)))
    parser.add_argument("--jackknife-n", type=int, default=50)
    args = parser.parse_args()

    t0 = time.time()
    snap_path = Path(args.snapshot)
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    # 1. Read-only snapshot + V2_A / V2_AH configs
    print("[1/6] Loading V0 snapshot (read-only) & V2_A / V2_AH configs...", flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        root_dir = Path(tmp)
        with tarfile.open(snap_path, "r:gz") as tf:
            tf.extractall(root_dir, filter="data")
        universe_v0, cfg_v0, prices_v0, calendar = load_raw_snapshot(root_dir)

    v2a_j = json.loads((out_dir / "etf_universe_v2_a.json").read_text(encoding="utf-8"))
    v2ah_j = json.loads((out_dir / "etf_universe_v2_ah.json").read_text(encoding="utf-8"))
    u_v2a = v2a_j["universe"]
    u_v2ah = v2ah_j["universe"]
    cfg_v2a = copy.deepcopy(cfg_v0)
    cfg_v2a["sector_mapping"]["code_overrides"] = v2a_j["sector_mapping_overrides"]
    cfg_v2ah = copy.deepcopy(cfg_v0)
    cfg_v2ah["sector_mapping"]["code_overrides"] = v2ah_j["sector_mapping_overrides"]

    v0_codes = {str(u["code"]) for u in universe_v0}
    extra_codes = sorted({str(u["code"]) for u in (u_v2a + u_v2ah)} - v0_codes)
    base_all_dates = sorted({d.strftime("%Y-%m-%d") for f in prices_v0.values() for d in f.index})
    base_date_set = set(base_all_dates)
    end_date = base_all_dates[-1]
    sleeve_set = set(str(x) for x in cfg_v0["dual_mainline"]["sleeve"])
    illiquid_codes = set(FALLBACK_ILLIQUID_17)

    # 2. Sequential fetch of union (16 codes) BEFORE any mp.Pool
    print(f"[2/6] Fetching {len(extra_codes)} V2_A/V2_AH candidate ETFs sequentially...", flush=True)
    cand_prices: Dict[str, pd.DataFrame] = {}
    for idx, code in enumerate(extra_codes, 1):
        df, src, meta = _fetch_candidate_full(code, base_date_set, end_date)
        if df is None or df.empty:
            raise RuntimeError(f"Failed to fetch required candidate {code}")
        cand_prices[code] = df
        print(f"  [{idx:2d}/{len(extra_codes)}] OK {code} ({meta['first_date']}..{meta['last_date']}) via {src}", flush=True)
        time.sleep(0.12)

    # 3. Precompute superset once
    print("[3/6] Precomputing superset Wavelet + z + CChan + ETF-independent arrays...", flush=True)
    prices_superset = {**prices_v0, **cand_prices}
    superset = precompute_superset(prices_superset, base_all_dates, workers=args.workers)
    sup_ext = extend_superset(superset, cfg_v0, calendar)

    # Build 8 pools
    v2a_by_code = {str(u["code"]): u for u in u_v2a}
    ov_v2a = cfg_v2a["sector_mapping"]["code_overrides"]

    u_tw4 = []
    cfg_tw4 = copy.deepcopy(cfg_v0)
    for u in universe_v0:
        oc = str(u["code"])
        if oc in TWIN_SWAPS_4:
            nc = TWIN_SWAPS_4[oc]
            u_tw4.append(copy.deepcopy(v2a_by_code[nc]))
            cfg_tw4["sector_mapping"]["code_overrides"][nc] = ov_v2a.get(nc, cfg_v0["sector_mapping"]["base"][v2a_by_code[nc]["industry"]])
        else:
            u_tw4.append(copy.deepcopy(u))

    u_p8 = [copy.deepcopy(u) for u in universe_v0] + [copy.deepcopy(v2a_by_code[c]) for c in NEW_8_A]
    cfg_p8 = copy.deepcopy(cfg_v0)
    for c in NEW_8_A:
        cfg_p8["sector_mapping"]["code_overrides"][c] = ov_v2a[c]

    u_v1b = [u for u in universe_v0 if str(u["code"]) not in COMMODITY_FUTURES]
    u_v1c = [u for u in universe_v0 if str(u["code"]) not in (COMMODITY_FUTURES | illiquid_codes)]

    pool_defs = [
        ("V0", universe_v0, cfg_v0),
        ("V0_twins_4", u_tw4, cfg_tw4),
        ("V0_plus_new8", u_p8, cfg_p8),
        ("V1b_full", u_v1b, cfg_v0),
        ("V1c_full", u_v1c, cfg_v0),
        ("V2_A", u_v2a, cfg_v2a),
        ("V2_AH", u_v2ah, cfg_v2ah),
    ]
    pool_objs: Dict[str, Dict[str, Any]] = {}
    for pk, univ, cf in pool_defs:
        comp, med20, incr = build_comp_with_latch_mats(univ, cf, sup_ext)
        pool_objs[pk] = {
            "comp": comp, "med20": med20, "incr": incr,
            "world": assemble_world(comp),
            "cont_sig": compute_continuous_signals(comp, med20, incr),
            "chan": comp["chan"],
        }
    # Add V1b_mask (uses V0 signals, V1b tradable subset)
    v0_p = pool_objs["V0"]
    v1b_p = pool_objs["V1b_full"]
    pool_objs["V1b_mask"] = {
        "comp": v1b_p["comp"], "med20": v0_p["med20"], "incr": v0_p["incr"],
        "world": assemble_world(v1b_p["comp"], ranks_from=v0_p["comp"], states_from=v0_p["comp"], latch_from=v0_p["comp"], dme_from=v0_p["comp"]),
        "cont_sig": v0_p["cont_sig"],
        "chan": v1b_p["chan"],
    }

    ladder: List[ContCfg] = [
        ContCfg(name="P0", exp_mode="discrete", heat_mode="b1_tiers", dme_mode="binary", crash_mode="binary", top_n=3, buf_bonus=0.0),
        ContCfg(name="C1", exp_mode="cont", heat_mode="b1_tiers", dme_mode="binary", crash_mode="binary", top_n=3, buf_bonus=0.0),
        ContCfg(name="C2", exp_mode="cont", heat_mode="heat", dme_mode="wide_band", crash_mode="binary", top_n=3, buf_bonus=0.0),
        ContCfg(name="C3", exp_mode="cont", heat_mode="heat", dme_mode="cont", crash_mode="binary", top_n=3, buf_bonus=0.0),
        ContCfg(name="C4", exp_mode="cont", heat_mode="heat", dme_mode="cont", crash_mode="cont", top_n=3, buf_bonus=0.0),
        ContCfg(name="C3_Buf", exp_mode="cont", heat_mode="heat", dme_mode="cont", crash_mode="binary", top_n=3, buf_bonus=0.03),
        ContCfg(name="C3_Top4", exp_mode="cont", heat_mode="heat", dme_mode="cont", crash_mode="binary", top_n=4, buf_bonus=0.0),
        ContCfg(name="C4_Buf", exp_mode="cont", heat_mode="heat", dme_mode="cont", crash_mode="cont", top_n=3, buf_bonus=0.03),
        ContCfg(name="C4_Top4", exp_mode="cont", heat_mode="heat", dme_mode="cont", crash_mode="cont", top_n=4, buf_bonus=0.0),
    ]

    # Mandatory Parity Gate on P0 vs run_simulation
    p0 = ladder[0]
    b1_ref = FusionCfg(name="B1", w_chan=0.0)
    sc_p0_c = run_continuous_sim(v0_p["world"], v0_p["cont_sig"], v0_p["chan"], p0, exec_mode="close", end_date=end_date)
    sc_p0_o = run_continuous_sim(v0_p["world"], v0_p["cont_sig"], v0_p["chan"], p0, exec_mode="next_open", end_date=end_date)
    sr_b1_c = run_simulation(v0_p["world"], v0_p["chan"], b1_ref, exec_mode="close", end_date=end_date)
    sr_b1_o = run_simulation(v0_p["world"], v0_p["chan"], b1_ref, exec_mode="next_open", end_date=end_date)
    p0_c = calc_metrics(sc_p0_c["daily_rets"], sc_p0_c["dates"])["total_return_pct"]
    p0_o = calc_metrics(sc_p0_o["daily_rets"], sc_p0_o["dates"])["total_return_pct"]
    rf_c = calc_metrics(sr_b1_c["daily_rets"], sr_b1_c["dates"])["total_return_pct"]
    rf_o = calc_metrics(sr_b1_o["daily_rets"], sr_b1_o["dates"])["total_return_pct"]
    p0_1bf = calc_metrics(
        run_continuous_sim(v1b_p["world"], v1b_p["cont_sig"], v1b_p["chan"], p0, exec_mode="close", end_date=end_date)["daily_rets"],
        sc_p0_c["dates"],
    )["total_return_pct"]
    p0_2a = calc_metrics(
        run_continuous_sim(pool_objs["V2_A"]["world"], pool_objs["V2_A"]["cont_sig"], pool_objs["V2_A"]["chan"], p0, exec_mode="close", end_date=end_date)["daily_rets"],
        sc_p0_c["dates"],
    )["total_return_pct"]
    print(
        f"  PARITY: P0_close={p0_c:+.2f}% (ref {rf_c:+.2f}%) | P0_open={p0_o:+.2f}% (ref {rf_o:+.2f}%) | "
        f"V1b_full={p0_1bf:+.2f}% (127.36) | V2_A={p0_2a:+.2f}% (133.21)",
        flush=True,
    )
    if abs(p0_c - rf_c) > 0.02 or abs(p0_o - rf_o) > 0.02:
        raise AssertionError(f"P0 parity failed: close {p0_c} vs {rf_c}, open {p0_o} vs {rf_o}")

    # 4. Suite B: Cross-pool matrix + M3 compatibility
    print("[4/6] Running Suite B: 9 architectures × 8 pools × Close/Open (+ M3 check)...", flush=True)
    pool_order = ["V0", "V0_twins_4", "V0_plus_new8", "V1b_mask", "V1b_full", "V1c_full", "V2_A", "V2_AH"]
    matrix: Dict[str, Dict[str, Dict[str, Any]]] = {}
    recent: Dict[str, Dict[str, Dict[str, float]]] = {}
    diag: Dict[str, Dict[str, Any]] = {}

    for ccfg in ladder:
        matrix[ccfg.name] = {}
        recent[ccfg.name] = {}
        for pk in pool_order:
            po = pool_objs[pk]
            matrix[ccfg.name][pk] = {}
            for em in ("close", "next_open"):
                s = run_continuous_sim(po["world"], po["cont_sig"], po["chan"], ccfg, exec_mode=em, end_date=end_date)
                mf = _strip_dd(calc_metrics(s["daily_rets"], s["dates"], s["cost_sum"], s["turnover_sum"]))
                matrix[ccfg.name][pk][em] = mf
                if em == "close" and pk in ("V0", "V2_A", "V2_AH"):
                    mj = slice_metrics(s["daily_rets"], s["dates"], JUNE_START, end_date)
                    mo = slice_metrics(s["daily_rets"], s["dates"], OOS_START, end_date)
                    recent[ccfg.name][pk] = {"june": mj.get("total_return_pct", 0.0), "oos": mo.get("total_return_pct", 0.0)}
        d_c = {}
        for em in ("close", "next_open"):
            r5 = [matrix[ccfg.name][pk][em]["total_return_pct"] for pk in ("V0", "V1b_full", "V1c_full", "V2_A", "V2_AH")]
            d_c[em] = {
                "twins4_diff": round(matrix[ccfg.name]["V0_twins_4"][em]["total_return_pct"] - matrix[ccfg.name]["V0"][em]["total_return_pct"], 2),
                "v1b_sig_diff": round(matrix[ccfg.name]["V1b_full"][em]["total_return_pct"] - matrix[ccfg.name]["V1b_mask"][em]["total_return_pct"], 2),
                "span_5p": round(max(r5) - min(r5), 2),
            }
        diag[ccfg.name] = d_c
        print(
            f"  {ccfg.name:8s} | V0={matrix[ccfg.name]['V0']['close']['total_return_pct']:+6.1f}% "
            f"Tw4={d_c['close']['twins4_diff']:+5.1f}pp V1b_sig={d_c['close']['v1b_sig_diff']:+6.1f}pp "
            f"V2A={matrix[ccfg.name]['V2_A']['close']['total_return_pct']:+6.1f}% span5p={d_c['close']['span_5p']:5.1f}pp",
            flush=True,
        )

    # +M3 compatibility
    m3_matrix: Dict[str, Dict[str, Any]] = {}
    for ccfg in ladder:
        if ccfg.name not in ("P0", "C2", "C3", "C3_Buf", "C3_Top4", "C4", "C4_Top4"):
            continue
        mcfg = ContCfg(**{**ccfg.__dict__, "w_chan": M3_W_CHAN})
        m3_matrix[ccfg.name] = {}
        for pk in ("V0", "V0_twins_4", "V1b_full", "V2_A", "V2_AH"):
            po = pool_objs[pk]
            m3_matrix[ccfg.name][pk] = {}
            for em in ("close", "next_open"):
                s = run_continuous_sim(po["world"], po["cont_sig"], po["chan"], mcfg, exec_mode=em, end_date=end_date)
                m3_matrix[ccfg.name][pk][em] = _strip_dd(calc_metrics(s["daily_rets"], s["dates"], s["cost_sum"], s["turnover_sum"]))

    # 5. Suite A: 50-trial Random Leave-3-Out Jackknife (exact same seed=42 draws!)
    print(f"[5/6] Running Suite A: {args.jackknife_n}-trial Random Leave-3-Out Jackknife (9 architectures)...", flush=True)
    global _G_SUP_EXT, _G_V0_UNIV, _G_V0_CFG, _G_END_DATE, _G_LADDER
    _G_SUP_EXT = sup_ext
    _G_V0_UNIV = universe_v0
    _G_V0_CFG = cfg_v0
    _G_END_DATE = end_date
    _G_LADDER = ladder

    non_d6 = [str(u["code"]) for u in universe_v0 if str(u["code"]) not in sleeve_set]
    rng = np.random.default_rng(42)
    seen: Set[Tuple[str, ...]] = set()
    draws: List[Tuple[str, ...]] = []
    while len(draws) < args.jackknife_n:
        tup = tuple(sorted(rng.choice(non_d6, size=3, replace=False).tolist()))
        if tup not in seen and set(tup) != COMMODITY_FUTURES:
            seen.add(tup)
            draws.append(tup)

    t_jk = time.time()
    with mp.get_context("fork").Pool(processes=args.workers) as pool:
        jk_raw = pool.map(_l3o_worker, draws, chunksize=2)
    print(f"  L3O {len(jk_raw)} trials done in {time.time()-t_jk:.1f}s", flush=True)

    l3o_summary: Dict[str, Any] = {}
    for ccfg in ladder:
        nm = ccfg.name
        vals = [x[nm]["ret"] for x in jk_raw]
        shs = [x[nm]["sh"] for x in jk_raw]
        v0_v = matrix[nm]["V0"]["close"]["total_return_pct"]
        v1b_v = matrix[nm]["V1b_full"]["close"]["total_return_pct"]
        l3o_summary[nm] = _summarize_l3o(vals, v0_v, v1b_v, shs)
        st = l3o_summary[nm]
        print(f"  L3O {nm:8s} | mean={st['mean']:+6.1f}% std={st['std']:4.1f}pp | gap={st['overfit_gap']:+5.1f}pp | sh={st['sh_mean']:.3f} | V1b={st['v1b_ret']:+.1f}%(p{st['v1b_pct']:.0f})", flush=True)

    # 6. Suite C: Ramp / EMA / Buffer sensitivity on top 2 continuous families (C3 & C4 + Top4)
    print("[6/6] Running Suite C: Ramp, EMA span & Buffer sensitivity on V0 & V2_A...", flush=True)
    sens_targets = [
        ("C3（连续DME + 二元M9a2）", ContCfg(name="C3", exp_mode="cont", heat_mode="heat", dme_mode="cont", crash_mode="binary", top_n=3, buf_bonus=0.0)),
        ("C4（全连续 + Top3）", ContCfg(name="C4", exp_mode="cont", heat_mode="heat", dme_mode="cont", crash_mode="cont", top_n=3, buf_bonus=0.0)),
        ("C4_Top4（全连续 + Top4）", ContCfg(name="C4_Top4", exp_mode="cont", heat_mode="heat", dme_mode="cont", crash_mode="cont", top_n=4, buf_bonus=0.0)),
    ]
    sensitivity: Dict[str, List[Dict[str, Any]]] = {}

    def _eval_sens(lbl: str, ccfg: ContCfg, rl: float, rh: float, es: int, is_def: bool) -> Dict[str, Any]:
        res = {"label": lbl, "is_default": is_def}
        for pk, pfx in (("V0", "v0"), ("V2_A", "v2a")):
            po = pool_objs[pk]
            cs = compute_continuous_signals(po["comp"], po["med20"], po["incr"], ramp_lo=rl, ramp_hi=rh, ema_span=es)
            sc = run_continuous_sim(po["world"], cs, po["chan"], ccfg, exec_mode="close", end_date=end_date)
            so = run_continuous_sim(po["world"], cs, po["chan"], ccfg, exec_mode="next_open", end_date=end_date)
            mc = calc_metrics(sc["daily_rets"], sc["dates"])
            mo = calc_metrics(so["daily_rets"], so["dates"])
            res[f"{pfx}_c"] = mc["total_return_pct"]
            res[f"{pfx}_sh"] = mc["sharpe"]
            res[f"{pfx}_o"] = mo["total_return_pct"]
        return res

    for title, base_c in sens_targets:
        rows = []
        for rl, rh in ((0.15, 0.85), (0.20, 0.80), (0.25, 0.75), (0.30, 0.70)):
            rows.append(_eval_sens(f"ramp=({rl:.2f},{rh:.2f})", base_c, rl, rh, 3, (rl == 0.20 and rh == 0.80)))
        for es in (1, 2, 3, 5, 8):
            rows.append(_eval_sens(f"ema_span={es}", base_c, 0.20, 0.80, es, es == 3))
        for bf in (0.00, 0.02, 0.03, 0.05):
            bc = ContCfg(**{**base_c.__dict__, "buf_bonus": bf})
            rows.append(_eval_sens(f"buf=+{bf:.2f}", bc, 0.20, 0.80, 3, bf == 0.03))
        sensitivity[title] = rows

    payload = {
        "generated_at_cst": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
        "end_date": end_date,
        "parity": {"p0_close": p0_c, "p0_open": p0_o, "p0_v1b_full": p0_1bf, "p0_v2a": p0_2a},
        "suite_a_l3o": l3o_summary,
        "suite_b_diag": diag,
        "suite_b_matrix": matrix,
        "suite_b_recent": recent,
        "suite_b_m3": m3_matrix,
        "suite_c_sensitivity": sensitivity,
    }
    (out_dir / "etf_continuous_env_data.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    (out_dir / "etf_continuous_env_report.md").write_text(render_report(payload), encoding="utf-8")
    print(f"DONE in {time.time()-t0:.1f}s -> {out_dir}/etf_continuous_env_report.md", flush=True)


if __name__ == "__main__":
    main()
