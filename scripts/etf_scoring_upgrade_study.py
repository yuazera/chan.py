#!/usr/bin/env python3
"""Surgical Scoring Upgrade Study vs Frozen Benchmark S0 = C2 + M3 (w_chan=0.06).

Tests 3 orthogonal, zero-fluff upgrades (strictly causal, 14:57 Close primary + T+1 Open check):
  - A (Replace pct_rank & drop fragile z_confirm):
      A1_ZScore (robust MAD z-score), A2_RiskAdj (ewm/vol20), A3_DualHor (20d/60d blend / vol20)
  - B (De-duplicate same-sector crowding):
      B1_CatCap1 (max 1 ETF per broad_cat), B2_Corr85 (trailing 60d corr < 0.85)
  - C (Absolute trend floor & Treasury cash-park):
      C_AbsSoft (mom20>0 or chan>0), C_AbsStrict (mom20>0), C_BondOnly (park idle cash in 511260)

Evaluated across V0 (75), V3_Clean (64), V3_Style (70) + 50-trial L3O (V0 & V3_Clean) + 3-fold WFO.
Pure Markdown/text + JSON outputs (NO HTML). NEVER modifies data/etf_main_snapshot.tar.gz.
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

from etf_c1c2_acceptance_and_v3_pool import WFO_FOLDS, compute_cont_sig_p  # noqa: E402
from etf_chan_fusion_backtest import (  # noqa: E402
    START_DATE,
    _tier_scale,
    calc_metrics,
    cost_of,
    ewm_span_adjusted,
    load_raw_snapshot,
    rolling_mean,
    slice_metrics,
)
from etf_continuous_env_study import STOP_COOLDOWN_DAYS, build_comp_with_latch_mats  # noqa: E402
from etf_overfit_forensics import assemble_world, extend_superset  # noqa: E402
from etf_pool_audit_and_v2_study import _fetch_candidate_full, precompute_superset  # noqa: E402

CST = timezone(timedelta(hours=8))

JUNE_START = "2026-06-01"
OOS_START = "2026-11-04"
M3_W_CHAN = 0.06
BOND_CODE = "511260"
BOND_SENTINEL = "__BOND__"

# Fork-shared globals for L3O workers
_G_SUP_EXT: Dict[str, Any] = {}
_G_SUP_SC: Dict[str, Any] = {}
_G_BOND_ARRS: Dict[str, np.ndarray] = {}
_G_POOL_UNIV: List[dict] = []
_G_POOL_CFG: dict = {}
_G_END_DATE: str = "2026-12-31"
_G_SCORECFG_LIST: List["ScoreCfg"] = []


# ---------------------------------------------------------------------------
# Module 2: Causal Scoring Feature Builder (A1/A2/A3 + mom20 + corr ret)
# ---------------------------------------------------------------------------

def build_scoring_superset(sup_ext: Dict[str, Any]) -> Dict[str, Any]:
    """Precompute ETF-independent causal arrays for A1/A2/A3, abs_gate, and B2_Corr85."""
    close_m = sup_ext["close"]
    n, m = close_m.shape

    mom20 = np.full((n, m), np.nan, dtype=np.float64)
    mom60 = np.full((n, m), np.nan, dtype=np.float64)
    vol20 = np.full((n, m), np.nan, dtype=np.float64)
    ret_d = np.full((n, m), np.nan, dtype=np.float64)
    ewm_dual = np.full((n, m), np.nan, dtype=np.float64)
    mom_dual_raw = np.full((n, m), np.nan, dtype=np.float64)

    for j in range(m):
        valid = np.flatnonzero(np.isfinite(close_m[:, j]) & (close_m[:, j] > 0.0))
        if len(valid) == 0:
            continue
        c = close_m[valid, j]
        ln = len(c)
        r = np.full(ln, np.nan, dtype=np.float64)
        m20 = np.full(ln, np.nan, dtype=np.float64)
        m60 = np.full(ln, np.nan, dtype=np.float64)
        v20 = np.full(ln, np.nan, dtype=np.float64)
        if ln > 1:
            r[1:] = c[1:] / c[:-1] - 1.0
        if ln > 20:
            m20[20:] = c[20:] / c[:-20] - 1.0
        if ln > 60:
            m60[60:] = c[60:] / c[:-60] - 1.0
        for t in range(15, ln):
            seg = r[max(1, t - 19) : t + 1]
            ok = seg[np.isfinite(seg)]
            if len(ok) >= 15:
                v20[t] = float(np.std(ok, ddof=1))

        blend = np.where(np.isfinite(m60), 0.6 * m20 + 0.4 * (m60 / 3.0), m20)
        mom20[valid, j] = m20
        mom60[valid, j] = m60
        vol20[valid, j] = v20
        ret_d[valid, j] = r
        ewm_dual[valid, j] = ewm_span_adjusted(blend, 10)
        mom_dual_raw[valid, j] = rolling_mean(blend, 8, 1)

    ewm_base = sup_ext["ewm_base"]
    mom_raw = sup_ext["mom_raw"]
    vol_raw = sup_ext["vol_raw"]
    return {
        "mom20": mom20,
        "mom60": mom60,
        "vol20": vol20,
        "ret_d": ret_d,
        "ewm_base": ewm_base,
        "mom_raw": mom_raw,
        "vol_raw": vol_raw,
        "ra_atk_raw": ewm_base / np.maximum(np.where(np.isfinite(vol20), vol20, 0.008), 0.008),
        "ra_def_raw": mom_raw / np.maximum(np.where(np.isfinite(vol20), vol20, 0.010), 0.010),
        "dh_atk_raw": ewm_dual / np.maximum(np.where(np.isfinite(vol20), vol20, 0.008), 0.008),
        "dh_def_raw": mom_dual_raw / np.maximum(np.where(np.isfinite(vol20), vol20, 0.010), 0.010),
    }


def _robust_z_raw(row: np.ndarray) -> np.ndarray:
    out = np.full(len(row), np.nan, dtype=np.float64)
    ok = np.isfinite(row)
    if int(ok.sum()) < 2:
        return out
    v = row[ok]
    med = float(np.median(v))
    mad = float(np.median(np.abs(v - med)))
    scale = 1.4826 * mad
    if not np.isfinite(scale) or scale < 1e-9:
        scale = float(np.std(v, ddof=1))
    if not np.isfinite(scale) or scale < 1e-9:
        out[ok] = 0.0
        return out
    out[ok] = (v - med) / scale
    return out


def _robust_z_unit(row: np.ndarray) -> np.ndarray:
    z = _robust_z_raw(row)
    return np.where(np.isfinite(z), np.clip(0.5 + 0.20 * np.clip(z, -2.5, 2.5), 0.0, 1.0), np.nan)


def compute_scoring_grids(comp: Dict[str, Any], sup_ext: Dict[str, Any], sup_sc: Dict[str, Any]) -> Dict[str, Any]:
    c2c = sup_ext["code_to_col"]
    idx = np.array([c2c[c] for c in comp["codes"]], dtype=np.int32)
    n, m = comp["close"].shape

    ewm_b = sup_sc["ewm_base"][:, idx]
    mom_r = sup_sc["mom_raw"][:, idx]
    vol_r = sup_sc["vol_raw"][:, idx]
    ra_a = np.where(np.isfinite(ewm_b) & np.isfinite(sup_sc["vol20"][:, idx]), sup_sc["ra_atk_raw"][:, idx], np.nan)
    ra_d = np.where(np.isfinite(mom_r) & np.isfinite(sup_sc["vol20"][:, idx]), sup_sc["ra_def_raw"][:, idx], np.nan)
    dh_a = np.where(np.isfinite(sup_sc["dh_atk_raw"][:, idx]) & np.isfinite(sup_sc["vol20"][:, idx]), sup_sc["dh_atk_raw"][:, idx], np.nan)
    dh_d = np.where(np.isfinite(sup_sc["dh_def_raw"][:, idx]) & np.isfinite(sup_sc["vol20"][:, idx]), sup_sc["dh_def_raw"][:, idx], np.nan)

    z_atk = np.full((n, m), np.nan, dtype=np.float64)
    z_def = np.full((n, m), np.nan, dtype=np.float64)
    r_atk = np.full((n, m), np.nan, dtype=np.float64)
    r_def = np.full((n, m), np.nan, dtype=np.float64)
    d_atk = np.full((n, m), np.nan, dtype=np.float64)
    d_def = np.full((n, m), np.nan, dtype=np.float64)

    for i in range(n):
        z_atk[i] = _robust_z_unit(ewm_b[i])
        zm = _robust_z_raw(mom_r[i])
        zv = _robust_z_raw(vol_r[i])
        z_def[i] = _robust_z_unit(np.where(np.isfinite(zm) & np.isfinite(zv), 0.5 * zm + 0.5 * zv, np.nan))

        r_atk[i] = _robust_z_unit(ra_a[i])
        zrd = _robust_z_raw(ra_d[i])
        r_def[i] = _robust_z_unit(np.where(np.isfinite(zrd) & np.isfinite(zv), 0.6 * zrd + 0.4 * zv, np.nan))

        d_atk[i] = _robust_z_unit(dh_a[i])
        zdd = _robust_z_raw(dh_d[i])
        d_def[i] = _robust_z_unit(np.where(np.isfinite(zdd) & np.isfinite(zv), 0.6 * zdd + 0.4 * zv, np.nan))

    return {
        "pct_rank": (comp["ewm_rank"], comp["def_rank"]),
        "zscore": (z_atk, z_def),
        "risk_adj": (r_atk, r_def),
        "dual_hor": (d_atk, d_def),
        "mom20": sup_sc["mom20"][:, idx],
        "ret_d": sup_sc["ret_d"][:, idx],
    }


def align_bond_arrays(bond_df: pd.DataFrame, base_all_dates: List[str]) -> Dict[str, np.ndarray]:
    n = len(base_all_dates)
    pos_map = {d: i for i, d in enumerate(base_all_dates)}
    b_close = np.full(n, np.nan, dtype=np.float64)
    b_open = np.full(n, np.nan, dtype=np.float64)
    b_low = np.full(n, np.nan, dtype=np.float64)
    for dt, row in bond_df.iterrows():
        ds = dt.strftime("%Y-%m-%d")
        k = pos_map.get(ds)
        if k is not None:
            b_close[k] = float(row["close"])
            b_open[k] = float(row["open"])
            b_low[k] = float(row["low"])
    return {"close": b_close, "open": b_open, "low": b_low}


# ---------------------------------------------------------------------------
# Module 3: Unified Surgical Simulator (supports A/B/C + BondPark + P0)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ScoreCfg:
    name: str
    is_p0: bool = False
    score_mode: str = "pct_rank"   # "pct_rank" | "zscore" | "risk_adj" | "dual_hor"
    div_mode: str = "none"         # "none" | "cat_cap1" | "corr_cap85"
    abs_gate: str = "none"         # "none" | "soft" | "strict"
    bond_park: bool = False
    w_chan: float = M3_W_CHAN
    stop_pct: float = 0.05


def _trailing_corr60(ret_d: np.ndarray, i: int, j1: int, j2: int) -> float:
    i0 = max(0, i - 59)
    a = ret_d[i0 : i + 1, j1]
    b = ret_d[i0 : i + 1, j2]
    ok = np.isfinite(a) & np.isfinite(b)
    if int(ok.sum()) < 20:
        return 0.0
    aa, bb = a[ok], b[ok]
    sa, sb = float(np.std(aa)), float(np.std(bb))
    if sa < 1e-12 or sb < 1e-12:
        return 0.0
    c = float(np.corrcoef(aa, bb)[0, 1])
    return c if math.isfinite(c) else 0.0


def _select_surgical(
    i: int,
    world: Dict[str, Any],
    cs: Dict[str, Any],
    sc_grids: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    scfg: ScoreCfg,
    state: str,
    mode: str,
) -> Dict[str, float]:
    if mode == "cash":
        return {}
    codes = world["codes"]
    cats = world["categories"]
    fv = world["first_valid"]
    pit = world["pit"]
    sleeve_mask = world["sleeve_mask"]
    atk_m, def_m = sc_grids[scfg.score_mode]
    e = atk_m[i]
    d = def_m[i]
    cscore = chan["chan_score"][i]
    m20 = sc_grids["mom20"][i]
    eligible = (fv >= 0) & (i >= fv + pit)

    if mode == "growth":
        score = e.copy()
        eligible = eligible & (~sleeve_mask) & np.isfinite(e)
    elif mode == "defense":
        score = d.copy()
        eligible = eligible & sleeve_mask & np.isfinite(d)
    else:
        blend = {"bull": 1.0, "transition": 0.5, "bear": 0.0}[state] if scfg.is_p0 else float(cs["exp_c"][i])
        score = blend * e + (1.0 - blend) * d
        eligible = eligible & np.isfinite(e) & np.isfinite(d)

    if scfg.w_chan > 0.0 and mode in ("prod", "growth"):
        score = score + scfg.w_chan * cscore

    cand = np.flatnonzero(eligible & np.isfinite(score))
    if len(cand) == 0:
        return {}
    sorted_cand = [int(j) for j in cand[np.argsort(-score[cand], kind="mergesort")]]

    # Diversification cap (B1_CatCap1 / B2_Corr85) in prod/growth
    if scfg.div_mode == "cat_cap1" and mode != "defense":
        picked: List[int] = []
        seen_cats: Set[str] = set()
        skipped: List[int] = []
        for j in sorted_cand:
            ct = cats[j]
            if ct not in seen_cats:
                picked.append(j)
                seen_cats.add(ct)
                if len(picked) == 3:
                    break
            else:
                skipped.append(j)
        for j in skipped:
            if len(picked) == 3:
                break
            picked.append(j)
    elif scfg.div_mode == "corr_cap85" and mode != "defense":
        ret_d = sc_grids["ret_d"]
        picked = []
        skipped = []
        for j in sorted_cand:
            if all(_trailing_corr60(ret_d, i, j, p) < 0.85 for p in picked):
                picked.append(j)
                if len(picked) == 3:
                    break
            else:
                skipped.append(j)
        for j in skipped:
            if len(picked) == 3:
                break
            picked.append(j)
    else:
        picked = sorted_cand[:3]

    if not picked:
        return {}
    slot_w = 1.0 / len(picked)
    out: Dict[str, float] = {}
    for j in picked:
        if scfg.abs_gate == "soft":
            ok_m = np.isfinite(m20[j]) and m20[j] > 0.0
            ok_c = float(cscore[j]) > 0.0
            if not (ok_m or ok_c):
                continue
        elif scfg.abs_gate == "strict":
            if not (np.isfinite(m20[j]) and m20[j] > 0.0):
                continue
        out[codes[j]] = slot_w
    return out


def run_scoring_sim(
    world: Dict[str, Any],
    cs: Dict[str, Any],
    sc_grids: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    bond_arrs: Dict[str, np.ndarray],
    scfg: ScoreCfg,
    exec_mode: str = "close",
    start_date: str = START_DATE,
    end_date: str = "2026-12-31",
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
    modes = world["dual_modes"] if scfg.is_p0 else cs["modes_wide"]
    n = len(dates)

    s_idx = int(np.searchsorted(dates, start_date, side="left"))
    e_idx = int(np.searchsorted(dates, end_date, side="right")) - 1
    ci = {c: j for j, c in enumerate(codes)}

    def _px_close(c: str, idx_i: int) -> float:
        return float(b_close[idx_i]) if c == BOND_SENTINEL else float(close[idx_i, ci[c]])

    def _px_open(c: str, idx_i: int) -> float:
        return float(b_open[idx_i]) if c == BOND_SENTINEL else float(open_[idx_i, ci[c]])

    def _apply_bond(eq_t: Dict[str, float], idx_i: int) -> Dict[str, float]:
        t = dict(eq_t)
        if scfg.bond_park and np.isfinite(b_close[idx_i]) and b_close[idx_i] > 0.0:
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
    cost_sum = 0.0
    turnover_sum = 0.0
    eq_wt_sum = 0.0
    bond_wt_sum = 0.0
    eq_hold_days = 0
    pending_target: Optional[Dict[str, float]] = None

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
                step_nav = nav_after * (1.0 + intra_ret)
                step_ret = (step_nav / pv_nav - 1.0) if pv_nav > 0 else 0.0
                prev_w = w_close

            nav = step_nav
            sim_dates.append(d)
            daily_rets.append(step_ret)
            eq_wt_sum += sum(wt for c, wt in prev_w.items() if c != BOND_SENTINEL)
            bond_wt_sum += prev_w.get(BOND_SENTINEL, 0.0)

            # Decide at close of day i for day i+1 open
            if due:
                eq_t = _select_surgical(i, world, cs, sc_grids, chan, scfg, state, mode)
                if scfg.is_p0:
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

            stop_on = True if not scfg.is_p0 else (True if state != "bull" else (bull_age > 3))
            if stop_on:
                exits = []
                for c in list(eq_t):
                    j = ci[c]
                    cl = close[i, j]
                    if np.isfinite(cl):
                        peaks[c] = max(peaks.get(c, cl), cl)
                    pk = peaks.get(c)
                    lo = low[i, j]
                    if c in prev_w and pk is not None and np.isfinite(lo) and lo < pk * (1.0 - scfg.stop_pct):
                        exits.append(c)
                for c in exits:
                    eq_t.pop(c, None)
                    peaks.pop(c, None)
                    if scfg.is_p0:
                        if state == "bull":
                            bull_stopped.add(c)
                    else:
                        cooldown_until[c] = i + STOP_COOLDOWN_DAYS
                    changed = True
            peaks = {c: v for c, v in peaks.items() if c in eq_t}

            if changed:
                pending_target = _apply_bond(eq_t, i)
            else:
                pending_target = None
            prev_state = state
            prev_mode = mode
            continue

        # === close execution mode ===
        if due:
            eq_t = _select_surgical(i, world, cs, sc_grids, chan, scfg, state, mode)
            if scfg.is_p0:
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
            eq_t = {c: wt for c, wt in prev_w.items() if c != BOND_SENTINEL}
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

        stop_on = True if not scfg.is_p0 else (True if state != "bull" else (bull_age > 3))
        if stop_on:
            exits = []
            for c in list(eq_t):
                j = ci[c]
                cl = close[i, j]
                if np.isfinite(cl):
                    peaks[c] = max(peaks.get(c, cl), cl)
                pk = peaks.get(c)
                lo = low[i, j]
                if c in prev_w and pk is not None and np.isfinite(lo) and lo < pk * (1.0 - scfg.stop_pct):
                    exits.append(c)
            for c in exits:
                eq_t.pop(c, None)
                peaks.pop(c, None)
                if scfg.is_p0:
                    if state == "bull":
                        bull_stopped.add(c)
                else:
                    cooldown_until[c] = i + STOP_COOLDOWN_DAYS
                rebal_bond = True
        peaks = {c: v for c, v in peaks.items() if c in eq_t}

        if rebal_bond or (scfg.bond_park and BOND_SENTINEL not in prev_w and sum(eq_t.values()) < 0.999):
            target = _apply_bond(eq_t, i)
        else:
            target = dict(eq_t)
            if BOND_SENTINEL in prev_w:
                target[BOND_SENTINEL] = prev_w[BOND_SENTINEL]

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

        eq_w = sum(wt for c, wt in target.items() if c != BOND_SENTINEL)
        eq_wt_sum += eq_w
        bond_wt_sum += target.get(BOND_SENTINEL, 0.0)
        if eq_w > 1e-6:
            eq_hold_days += 1

        g = 0.0
        if target and i + 1 < n:
            for c, wt in target.items():
                p0, p1 = _px_close(c, i), _px_close(c, i + 1)
                if np.isfinite(p0) and np.isfinite(p1) and p0 > 0:
                    g += wt * (p1 / p0 - 1.0)
        nav *= (1.0 + g)
        prev_state = state
        prev_mode = mode
        sim_dates.append(d)
        daily_rets.append((nav / pv - 1.0) if pv > 0 else 0.0)

    nd = max(len(sim_dates), 1)
    return {
        "dates": sim_dates,
        "daily_rets": daily_rets,
        "cost_sum": cost_sum,
        "turnover_sum": turnover_sum,
        "avg_eq_pct": round(eq_wt_sum / nd * 100.0, 1),
        "avg_bond_pct": round(bond_wt_sum / nd * 100.0, 1),
        "eq_hold_days": int(eq_hold_days),
    }


def _strip_dd(m: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(m)
    out.pop("dd_series", None)
    return out


# ---------------------------------------------------------------------------
# Module 5: Fork-Shared L3O & WFO
# ---------------------------------------------------------------------------

def _l3o_worker(drop_codes: Tuple[str, ...]) -> Dict[str, Dict[str, Dict[str, float]]]:
    ds = set(drop_codes)
    sub_univ = [u for u in _G_POOL_UNIV if str(u["code"]) not in ds]
    comp, med20, incr = build_comp_with_latch_mats(sub_univ, _G_POOL_CFG, _G_SUP_EXT)
    world = assemble_world(comp)
    cs = compute_cont_sig_p(comp, med20, incr)
    sc_grids = compute_scoring_grids(comp, _G_SUP_EXT, _G_SUP_SC)
    chan = comp["chan"]

    out: Dict[str, Dict[str, Dict[str, float]]] = {}
    for scfg in _G_SCORECFG_LIST:
        out[scfg.name] = {}
        for em in ("close", "next_open"):
            s = run_scoring_sim(world, cs, sc_grids, chan, _G_BOND_ARRS, scfg, exec_mode=em, end_date=_G_END_DATE)
            m = calc_metrics(s["daily_rets"], s["dates"])
            out[scfg.name][em] = {"ret": float(m["total_return_pct"]), "dd": float(m["max_drawdown_pct"]), "sh": float(m["sharpe"])}
    return out


def _run_l3o_pool(
    univ: List[dict],
    cfg: dict,
    sup_ext: Dict[str, Any],
    sup_sc: Dict[str, Any],
    bond_arrs: Dict[str, np.ndarray],
    cfgs: List[ScoreCfg],
    base_mat: Dict[str, Dict[str, Any]],
    end_date: str,
    workers: int,
    n_trials: int,
) -> Dict[str, Any]:
    global _G_SUP_EXT, _G_SUP_SC, _G_BOND_ARRS, _G_POOL_UNIV, _G_POOL_CFG, _G_END_DATE, _G_SCORECFG_LIST
    _G_SUP_EXT = sup_ext
    _G_SUP_SC = sup_sc
    _G_BOND_ARRS = bond_arrs
    _G_POOL_UNIV = univ
    _G_POOL_CFG = cfg
    _G_END_DATE = end_date
    _G_SCORECFG_LIST = cfgs

    sleeve_set = set(str(x) for x in cfg["dual_mainline"]["sleeve"])
    non_d6 = [str(u["code"]) for u in univ if str(u["code"]) not in sleeve_set]
    rng = np.random.default_rng(42)
    seen: Set[Tuple[str, ...]] = set()
    draws: List[Tuple[str, ...]] = []
    while len(draws) < n_trials:
        tup = tuple(sorted(rng.choice(non_d6, size=3, replace=False).tolist()))
        if tup not in seen:
            seen.add(tup)
            draws.append(tup)

    t0 = time.time()
    with mp.get_context("fork").Pool(processes=workers) as pool:
        raw = pool.map(_l3o_worker, draws, chunksize=2)
    print(f"    L3O ({len(univ)} ETFs, {len(cfgs)} cfgs × 2 exec, {n_trials} trials) done in {time.time()-t0:.1f}s", flush=True)

    summary: Dict[str, Any] = {}
    for scfg in cfgs:
        nm = scfg.name
        summary[nm] = {}
        for em in ("close", "next_open"):
            rets = np.asarray([x[nm][em]["ret"] for x in raw], dtype=np.float64)
            shs = np.asarray([x[nm][em]["sh"] for x in raw], dtype=np.float64)
            dds = np.asarray([x[nm][em]["dd"] for x in raw], dtype=np.float64)
            br = float(base_mat[nm][em]["total_return_pct"])
            summary[nm][em] = {
                "base_ret": round(br, 2),
                "mean": round(float(np.mean(rets)), 2),
                "std": round(float(np.std(rets, ddof=1)), 2),
                "overfit_gap": round(br - float(np.mean(rets)), 2),
                "sh_mean": round(float(np.mean(shs)), 3),
                "dd_mean": round(float(np.mean(dds)), 2),
                "p10": round(float(np.percentile(rets, 10)), 2),
                "median": round(float(np.median(rets)), 2),
                "p90": round(float(np.percentile(rets, 90)), 2),
            }
    return summary


def run_wfo(
    po: Dict[str, Any],
    bond_arrs: Dict[str, np.ndarray],
    grid: List[ScoreCfg],
    s0_cfg: ScoreCfg,
    end_date: str,
) -> Dict[str, Any]:
    res: Dict[str, Any] = {}
    for em in ("close", "next_open"):
        sims = {
            gc.name: run_scoring_sim(po["world"], po["cs"], po["sc_grids"], po["chan"], bond_arrs, gc, exec_mode=em, end_date=end_date)
            for gc in grid
        }
        dates = sims[s0_cfg.name]["dates"]
        folds = []
        oos_r: List[float] = []
        oos_d: List[str] = []
        for fy, tr_s, tr_e, te_s, te_e in WFO_FOLDS:
            best_nm, best_key = "", (-1e9, -1e9)
            for gc in grid:
                tm = slice_metrics(sims[gc.name]["daily_rets"], dates, tr_s, tr_e)
                key = (float(tm.get("sharpe", -99)), float(tm.get("calmar", -99)))
                if key > best_key:
                    best_key = key
                    best_nm = gc.name
            te_m = slice_metrics(sims[best_nm]["daily_rets"], dates, te_s, te_e)
            s0_te = slice_metrics(sims[s0_cfg.name]["daily_rets"], dates, te_s, te_e)
            for d, rv in zip(dates, sims[best_nm]["daily_rets"]):
                if te_s <= d <= te_e:
                    oos_d.append(d)
                    oos_r.append(rv)
            folds.append({
                "fold": fy, "picked": best_nm,
                "test_ret": te_m.get("total_return_pct", 0.0),
                "test_sh": te_m.get("sharpe", 0.0),
                "s0_ret": s0_te.get("total_return_pct", 0.0),
            })
        res[em] = {
            "folds": folds,
            "stitched_oos": _strip_dd(calc_metrics(oos_r, oos_d)),
            "fixed_oos": {gc.name: _strip_dd(slice_metrics(sims[gc.name]["daily_rets"], dates, "2024-01-01", end_date)) for gc in grid},
        }
    return res


# ---------------------------------------------------------------------------
# Markdown Report Renderer (Pure Text, NO HTML)
# ---------------------------------------------------------------------------

def render_report(data: Dict[str, Any]) -> str:
    lines: List[str] = [
        "# 打分体系外科手术式升级消融报告（基准：`S0 = C2 + M3(0.06)`）",
        "",
        f"- **生成时间（CST）**：`{data['generated_at_cst']}` | **区间**：`2022-01-04 ~ {data['end_date']}`（盲测 `2026-11-04 ~ {data['end_date']}`）",
        f"- **主执行口径**：`14:57 Close`（附 `T+1 Open` 对照）；**`511260` 十年国债仅作闲置现金停泊，严禁进入权益打分池**。",
        f"- **Parity 校验（`S0` vs 前轮 `C2+M3`）**：`V0 C={data['parity']['V0_c']:+.2f}%/O={data['parity']['V0_o']:+.2f}%` | "
        f"`V3_Clean C={data['parity']['V3_Clean_c']:+.2f}%/O={data['parity']['V3_Clean_o']:+.2f}%` | "
        f"`V3_Style C={data['parity']['V3_Style_c']:+.2f}%/O={data['parity']['V3_Style_o']:+.2f}%`，**PASS**。",
        f"- **预注册组合自动选出的最佳 A 分支**：`{data['best_a_name']}`（按三池 `Close` 平均夏普确定）。",
        "",
        "---",
        "",
        "## 一、主战场：`14:57 Close` 三池全景矩阵（含跨池极差与均值）",
        "",
        "| 配置 | `V0` (75) 5Y (DD/Sh) | `V3_Clean` (64) 5Y (DD/Sh) | `V3_Style` (70) 5Y (DD/Sh) | 三池均值 / Sh均值 | 三池极差 | `V3_Clean` 换手 / 股仓% / 债% |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    mat = data["matrix"]
    order = data["cfg_order"]
    for nm in order:
        cells = []
        rets, shs = [], []
        for pk in ("V0", "V3_Clean", "V3_Style"):
            m = mat[nm][pk]["close"]
            rets.append(m["total_return_pct"])
            shs.append(m["sharpe"])
            cells.append(f"`{m['total_return_pct']:+.1f}%` (`{m['max_drawdown_pct']:.1f}%`/`{m['sharpe']:.2f}`)")
        mv = mat[nm]["V3_Clean"]["close"]
        lines.append(
            f"| **`{nm}`** | " + " | ".join(cells) +
            f" | **`{sum(rets)/3:+.1f}%`** / `{sum(shs)/3:.2f}` | `{max(rets)-min(rets):.1f}pp` | "
            f"`{mv['ann_turnover_x']:.1f}×` / `{mv['avg_eq_pct']:.0f}%` / `{mv['avg_bond_pct']:.0f}%` |"
        )

    lines += [
        "",
        "### 1.1 `T+1 Open` 辅助对照（5Y 收益 / Sharpe）",
        "",
        "| 配置 | `V0` Open (Sh) | `V3_Clean` Open (Sh) | `V3_Style` Open (Sh) | 三池均值 / Sh均值 |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    for nm in order:
        cells, rets, shs = [], [], []
        for pk in ("V0", "V3_Clean", "V3_Style"):
            m = mat[nm][pk]["next_open"]
            rets.append(m["total_return_pct"])
            shs.append(m["sharpe"])
            cells.append(f"`{m['total_return_pct']:+.1f}%` (`{m['sharpe']:.2f}`)")
        lines.append(f"| **`{nm}`** | " + " | ".join(cells) + f" | `{sum(rets)/3:+.1f}%` / `{sum(shs)/3:.2f}` |")

    lines += [
        "",
        "### 1.2 分年度收益 & `2026-06~12` / 盲测（`14:57 Close`，重点展示 `V3_Clean` 与 `V0`）",
        "",
        "| 配置 · 池子 | 2022 | 2023 | 2024 | 2025 | 2026 | `26-06~12` | `11-04~12-31` |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for nm in data["yr_show_cfgs"]:
        for pk in ("V0", "V3_Clean"):
            m = mat[nm][pk]["close"]
            yr = m["yearly_returns_pct"]
            rc = data["recent"][nm][pk]["close"]
            lines.append(
                f"| `{nm}` · `{pk}` | `{yr.get('2022',0):+.1f}%` | `{yr.get('2023',0):+.1f}%` | `{yr.get('2024',0):+.1f}%` | "
                f"`{yr.get('2025',0):+.1f}%` | `{yr.get('2026',0):+.1f}%` | `{rc['june']:+.2f}%` | `{rc['oos']:+.2f}%` |"
            )

    # Section 2: 50-trial L3O
    lines += [
        "",
        "---",
        "",
        "## 二、50 次随机删 3 只（Leave-3-Out）稳健度验收（主看 `14:57 Close`）",
        "",
    ]
    for pk in ("V0", "V3_Clean"):
        lines += [
            f"### `{pk}` — 50 次 L3O",
            "| 配置 | `Close` 基线 | L3O `Close` 均值±标准差 | 缺口 | **`Sh` 均值** | `DD` 均值 | L3O `Open` 均值 (`Sh`) |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
        for nm, res_m in data["l3o"][pk].items():
            c = res_m["close"]
            o = res_m["next_open"]
            lines.append(
                f"| **`{nm}`** | `{c['base_ret']:+.1f}%` | `{c['mean']:+.1f}% ± {c['std']:.1f}pp` | `{c['overfit_gap']:+.1f}pp` | "
                f"**`{c['sh_mean']:.3f}`** | `{c['dd_mean']:.1f}%` | `{o['mean']:+.1f}%` (`{o['sh_mean']:.3f}`) |"
            )
        lines.append("")

    # Section 3: 3-Fold Expanding WFO
    lines += [
        "---",
        "",
        "## 三、严格 3 折扩展 WFO（`2024 / 2025 / 2026`，`14:57 Close`）",
        "",
    ]
    for pk in ("V0", "V3_Clean"):
        wf = data["wfo"][pk]["close"]
        lines += [
            f"### `{pk}`（自动选型 vs 固定 `S0` 与各组件）",
            "| 折 | 自动选中 | 当折收益 (Sh) | `S0` 当折收益 |",
            "| --- | --- | ---: | ---: |",
        ]
        for f in wf["folds"]:
            lines.append(f"| `{f['fold']}` | `{f['picked']}` | `{f['test_ret']:+.1f}%` (`{f['test_sh']:.2f}`) | `{f['s0_ret']:+.1f}%` |")
        so = wf["stitched_oos"]
        lines.append(f"- **拼接自动 WFO OOS (2024–2026)**：`{so['total_return_pct']:+.1f}%`（DD `{so['max_drawdown_pct']:.1f}%` / Sh `{so['sharpe']:.2f}`）")
        lines.append("")
        lines += ["| 固定配置 (2024–2026 OOS) | `Close` 收益 | MaxDD | Sharpe |", "| --- | ---: | ---: | ---: |"]
        for gn, gm in wf["fixed_oos"].items():
            lines.append(f"| `{gn}` | `{gm['total_return_pct']:+.1f}%` | `{gm['max_drawdown_pct']:.1f}%` | `{gm['sharpe']:.2f}` |")
        lines.append("")

    lines += [
        "---",
        "",
        "## 四、分项裁决计分板（相对 `S0 = C2+M3(0.06)`，`14:57 Close`）",
        "",
        "| 改动项 | 三池 `Close` 均值Δ | 三池 `Sh` 均值Δ | `V0` L3O `Sh` Δ | `V3_Clean` L3O `Sh` Δ | 初步裁决 |",
        "| --- | ---: | ---: | ---: | ---: | --- |",
    ]
    for r in data["scorecard"]:
        lines.append(
            f"| **`{r['name']}`** | `{r['mean_ret_delta']:+.1f}pp` | `{r['mean_sh_delta']:+.3f}` | "
            f"`{r['v0_l3o_sh_delta']:+.3f}` | `{r['v3_l3o_sh_delta']:+.3f}` | **`{r['verdict']}`** |"
        )
    lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Main CLI
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="Surgical Scoring Upgrade Study vs C2+M3(0.06)")
    parser.add_argument("--snapshot", default="data/etf_main_snapshot.tar.gz")
    parser.add_argument("--out", default="reports/etf_chan_fusion")
    parser.add_argument("--workers", type=int, default=max(1, min(os.cpu_count() or 2, 4)))
    parser.add_argument("--jackknife-n", type=int, default=50)
    args = parser.parse_args()

    t0 = time.time()
    snap_path = Path(args.snapshot)
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    # 1. Read-only snapshot + V3 configs
    print("[1/5] Loading V0 snapshot (read-only) & V3_Clean / V3_Style configs...", flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        root_dir = Path(tmp)
        with tarfile.open(snap_path, "r:gz") as tf:
            tf.extractall(root_dir, filter="data")
        universe_v0, cfg_v0, prices_v0, calendar = load_raw_snapshot(root_dir)

    vc_j = json.loads((out_dir / "etf_universe_v3_clean.json").read_text(encoding="utf-8"))
    vs_j = json.loads((out_dir / "etf_universe_v3_style.json").read_text(encoding="utf-8"))
    u_v3c = vc_j["universe"]
    u_v3s = vs_j["universe"]
    cfg_v3c = copy.deepcopy(cfg_v0)
    cfg_v3c["sector_mapping"]["code_overrides"] = vc_j["sector_mapping_overrides"]
    cfg_v3s = copy.deepcopy(cfg_v0)
    cfg_v3s["sector_mapping"]["code_overrides"] = vs_j["sector_mapping_overrides"]

    v0_codes = {str(u["code"]) for u in universe_v0}
    extra_eq = sorted(({str(u["code"]) for u in (u_v3c + u_v3s)}) - v0_codes)
    fetch_codes = sorted(set(extra_eq) | {BOND_CODE})

    base_all_dates = sorted({d.strftime("%Y-%m-%d") for f in prices_v0.values() for d in f.index})
    base_date_set = set(base_all_dates)
    end_date = base_all_dates[-1]

    # 2. Sequential fetch of 18 extra codes (BEFORE any mp.Pool)
    print(f"[2/5] Fetching {len(fetch_codes)} extra ETFs (incl. {BOND_CODE} bond-park leg) sequentially...", flush=True)
    cand_prices: Dict[str, pd.DataFrame] = {}
    for idx, code in enumerate(fetch_codes, 1):
        df, src, meta = _fetch_candidate_full(code, base_date_set, end_date)
        if df is None or df.empty:
            raise RuntimeError(f"Failed to fetch required ETF {code}")
        cand_prices[code] = df
        print(f"  [{idx:2d}/{len(fetch_codes)}] OK {code} ({meta['first_date']}..{meta['last_date']}) via {src}", flush=True)
        time.sleep(0.12)

    # Keep 511260 STRICTLY out of equity superset!
    bond_df = cand_prices.pop(BOND_CODE)
    bond_arrs = align_bond_arrays(bond_df, base_all_dates)
    assert BOND_CODE not in cand_prices

    # 3. Precompute equity superset + scoring grids once
    print("[3/5] Precomputing equity superset + causal scoring features...", flush=True)
    prices_superset = {**prices_v0, **cand_prices}
    superset = precompute_superset(prices_superset, base_all_dates, workers=args.workers)
    sup_ext = extend_superset(superset, cfg_v0, calendar)
    sup_sc = build_scoring_superset(sup_ext)

    pool_objs: Dict[str, Dict[str, Any]] = {}
    for pk, uu, cf in (("V0", universe_v0, cfg_v0), ("V3_Clean", u_v3c, cfg_v3c), ("V3_Style", u_v3s, cfg_v3s)):
        comp, med20, incr = build_comp_with_latch_mats(uu, cf, sup_ext)
        pool_objs[pk] = {
            "univ": uu, "cfg": cf, "comp": comp,
            "world": assemble_world(comp),
            "cs": compute_cont_sig_p(comp, med20, incr),
            "sc_grids": compute_scoring_grids(comp, sup_ext, sup_sc),
            "chan": comp["chan"],
        }

    # Base OAT configs
    base_cfgs: List[ScoreCfg] = [
        ScoreCfg(name="P0", is_p0=True, score_mode="pct_rank", div_mode="none", abs_gate="none", bond_park=False, w_chan=0.0),
        ScoreCfg(name="S0", score_mode="pct_rank", div_mode="none", abs_gate="none", bond_park=False),
        ScoreCfg(name="A1_ZScore", score_mode="zscore", div_mode="none", abs_gate="none", bond_park=False),
        ScoreCfg(name="A2_RiskAdj", score_mode="risk_adj", div_mode="none", abs_gate="none", bond_park=False),
        ScoreCfg(name="A3_DualHor", score_mode="dual_hor", div_mode="none", abs_gate="none", bond_park=False),
        ScoreCfg(name="B1_CatCap1", score_mode="pct_rank", div_mode="cat_cap1", abs_gate="none", bond_park=False),
        ScoreCfg(name="B2_Corr85", score_mode="pct_rank", div_mode="corr_cap85", abs_gate="none", bond_park=False),
        ScoreCfg(name="C_AbsSoft", score_mode="pct_rank", div_mode="none", abs_gate="soft", bond_park=False),
        ScoreCfg(name="C_AbsStrict", score_mode="pct_rank", div_mode="none", abs_gate="strict", bond_park=False),
        ScoreCfg(name="C_BondOnly", score_mode="pct_rank", div_mode="none", abs_gate="none", bond_park=True),
        ScoreCfg(name="AB_Z_Cat", score_mode="zscore", div_mode="cat_cap1", abs_gate="none", bond_park=False),
        ScoreCfg(name="AB_RA_Cat", score_mode="risk_adj", div_mode="cat_cap1", abs_gate="none", bond_park=False),
        ScoreCfg(name="AB_DH_Cat", score_mode="dual_hor", div_mode="cat_cap1", abs_gate="none", bond_park=False),
        ScoreCfg(name="BC_Cat_Abs", score_mode="pct_rank", div_mode="cat_cap1", abs_gate="soft", bond_park=False),
        ScoreCfg(name="BC_Cat_Bond", score_mode="pct_rank", div_mode="cat_cap1", abs_gate="soft", bond_park=True),
    ]

    # 4. Run full matrix + parity check + pick best_A deterministically
    print("[4/5] Running full surgical matrix across V0 / V3_Clean / V3_Style...", flush=True)
    matrix: Dict[str, Dict[str, Dict[str, Any]]] = {}
    recent: Dict[str, Dict[str, Dict[str, Any]]] = {}

    def _run_cfg(scfg: ScoreCfg) -> None:
        matrix[scfg.name] = {}
        recent[scfg.name] = {}
        for pk in ("V0", "V3_Clean", "V3_Style"):
            po = pool_objs[pk]
            matrix[scfg.name][pk] = {}
            recent[scfg.name][pk] = {}
            for em in ("close", "next_open"):
                s = run_scoring_sim(po["world"], po["cs"], po["sc_grids"], po["chan"], bond_arrs, scfg, exec_mode=em, end_date=end_date)
                mf = _strip_dd(calc_metrics(s["daily_rets"], s["dates"], s["cost_sum"], s["turnover_sum"]))
                mf["avg_eq_pct"] = s["avg_eq_pct"]
                mf["avg_bond_pct"] = s["avg_bond_pct"]
                mf["eq_hold_days"] = s["eq_hold_days"]
                matrix[scfg.name][pk][em] = mf
                mj = slice_metrics(s["daily_rets"], s["dates"], JUNE_START, end_date)
                mo = slice_metrics(s["daily_rets"], s["dates"], OOS_START, end_date)
                recent[scfg.name][pk][em] = {"june": mj.get("total_return_pct", 0.0), "oos": mo.get("total_return_pct", 0.0)}

    for scfg in base_cfgs:
        _run_cfg(scfg)

    # Mandatory Parity Gate on S0 vs prior C2+M3
    parity = {
        "V0_c": matrix["S0"]["V0"]["close"]["total_return_pct"],
        "V0_o": matrix["S0"]["V0"]["next_open"]["total_return_pct"],
        "V3_Clean_c": matrix["S0"]["V3_Clean"]["close"]["total_return_pct"],
        "V3_Clean_o": matrix["S0"]["V3_Clean"]["next_open"]["total_return_pct"],
        "V3_Style_c": matrix["S0"]["V3_Style"]["close"]["total_return_pct"],
        "V3_Style_o": matrix["S0"]["V3_Style"]["next_open"]["total_return_pct"],
    }
    print(f"  PARITY S0: {parity}", flush=True)
    for k, ref in [("V0_c", 294.28), ("V0_o", 372.52), ("V3_Clean_c", 253.54), ("V3_Clean_o", 225.10), ("V3_Style_c", 203.51), ("V3_Style_o", 163.97)]:
        if abs(parity[k] - ref) > 0.05:
            raise AssertionError(f"S0 parity failed {k}: {parity[k]} vs {ref}")

    # Verify C_BondOnly has identical eq_hold_days as S0
    for pk in ("V0", "V3_Clean", "V3_Style"):
        assert matrix["C_BondOnly"][pk]["close"]["eq_hold_days"] == matrix["S0"][pk]["close"]["eq_hold_days"], "C_BondOnly changed equity days!"

    # Pick best A branch deterministically by mean Close Sharpe across 3 pools
    a_opts = [
        ("A1_ZScore", "zscore", "AB_Z_Cat"),
        ("A2_RiskAdj", "risk_adj", "AB_RA_Cat"),
        ("A3_DualHor", "dual_hor", "AB_DH_Cat"),
    ]
    best_a_name, best_a_mode, best_ab_name = max(
        a_opts, key=lambda t: sum(matrix[t[0]][pk]["close"]["sharpe"] for pk in ("V0", "V3_Clean", "V3_Style")) / 3.0
    )
    abc_cash = ScoreCfg(name="ABC_Cash", score_mode=best_a_mode, div_mode="cat_cap1", abs_gate="soft", bond_park=False)
    abc_bond = ScoreCfg(name="ABC_Bond", score_mode=best_a_mode, div_mode="cat_cap1", abs_gate="soft", bond_park=True)
    _run_cfg(abc_cash)
    _run_cfg(abc_bond)

    all_cfgs = base_cfgs + [abc_cash, abc_bond]
    cfg_by_name = {c.name: c for c in all_cfgs}
    cfg_order = [c.name for c in all_cfgs]
    print(f"  Best A branch (mean Close Sharpe): {best_a_name} -> ABC_Cash/ABC_Bond built!", flush=True)
    for nm in cfg_order:
        r3 = [matrix[nm][pk]["close"]["total_return_pct"] for pk in ("V0", "V3_Clean", "V3_Style")]
        s3 = [matrix[nm][pk]["close"]["sharpe"] for pk in ("V0", "V3_Clean", "V3_Style")]
        print(f"  {nm:12s} | C V0={r3[0]:+6.1f}% V3C={r3[1]:+6.1f}% V3S={r3[2]:+6.1f}% | mean={sum(r3)/3:+6.1f}% sh={sum(s3)/3:.2f} span={max(r3)-min(r3):5.1f}pp", flush=True)

    # 5. L3O (50 trials on V0 & V3_Clean) + 3-fold WFO
    print(f"[5/5] Running {args.jackknife_n}-trial L3O (V0 & V3_Clean) + 3-fold WFO...", flush=True)
    l3o_names = ["S0", "A1_ZScore", "A2_RiskAdj", "A3_DualHor", "B1_CatCap1", "C_AbsSoft", "C_BondOnly", best_ab_name, "ABC_Bond"]
    l3o_cfgs = [cfg_by_name[n] for n in l3o_names]
    l3o_v0 = _run_l3o_pool(universe_v0, cfg_v0, sup_ext, sup_sc, bond_arrs, l3o_cfgs, {n: matrix[n]["V0"] for n in l3o_names}, end_date, args.workers, args.jackknife_n)
    l3o_v3c = _run_l3o_pool(u_v3c, cfg_v3c, sup_ext, sup_sc, bond_arrs, l3o_cfgs, {n: matrix[n]["V3_Clean"] for n in l3o_names}, end_date, args.workers, args.jackknife_n)

    wfo_grid = [cfg_by_name[n] for n in ["S0", "A1_ZScore", "A2_RiskAdj", "A3_DualHor", "B1_CatCap1", "C_AbsSoft", best_ab_name]]
    wfo = {
        "V0": run_wfo(pool_objs["V0"], bond_arrs, wfo_grid, cfg_by_name["S0"], end_date),
        "V3_Clean": run_wfo(pool_objs["V3_Clean"], bond_arrs, wfo_grid, cfg_by_name["S0"], end_date),
    }

    # Build objective scorecard vs S0
    s0_mret = sum(matrix["S0"][pk]["close"]["total_return_pct"] for pk in ("V0", "V3_Clean", "V3_Style")) / 3.0
    s0_msh = sum(matrix["S0"][pk]["close"]["sharpe"] for pk in ("V0", "V3_Clean", "V3_Style")) / 3.0
    s0_v0_lsh = l3o_v0["S0"]["close"]["sh_mean"]
    s0_v3_lsh = l3o_v3c["S0"]["close"]["sh_mean"]
    scorecard = []
    for nm in l3o_names[1:]:
        dr = sum(matrix[nm][pk]["close"]["total_return_pct"] for pk in ("V0", "V3_Clean", "V3_Style")) / 3.0 - s0_mret
        ds = sum(matrix[nm][pk]["close"]["sharpe"] for pk in ("V0", "V3_Clean", "V3_Style")) / 3.0 - s0_msh
        dv0 = l3o_v0[nm]["close"]["sh_mean"] - s0_v0_lsh
        dv3 = l3o_v3c[nm]["close"]["sh_mean"] - s0_v3_lsh
        wins = sum(1 for x in (ds, dv0, dv3) if x > 0.005)
        verdict = "PASS" if (wins == 3 and dr >= -15.0) else ("MIXED" if wins >= 2 else "FAIL")
        scorecard.append({
            "name": nm,
            "mean_ret_delta": round(dr, 2),
            "mean_sh_delta": round(ds, 3),
            "v0_l3o_sh_delta": round(dv0, 3),
            "v3_l3o_sh_delta": round(dv3, 3),
            "verdict": verdict,
        })

    yr_show = ["S0", "A1_ZScore", "A2_RiskAdj", "A3_DualHor", "B1_CatCap1", "C_AbsSoft", "C_BondOnly", best_ab_name, "ABC_Cash", "ABC_Bond"]
    payload = {
        "generated_at_cst": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
        "end_date": end_date,
        "parity": parity,
        "best_a_name": best_a_name,
        "best_ab_name": best_ab_name,
        "cfg_order": cfg_order,
        "yr_show_cfgs": yr_show,
        "matrix": matrix,
        "recent": recent,
        "l3o": {"V0": l3o_v0, "V3_Clean": l3o_v3c},
        "wfo": wfo,
        "scorecard": scorecard,
    }
    (out_dir / "etf_scoring_upgrade_data.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    (out_dir / "etf_scoring_upgrade_report.md").write_text(render_report(payload), encoding="utf-8")
    print(f"DONE in {time.time()-t0:.1f}s -> {out_dir}/etf_scoring_upgrade_report.md", flush=True)


if __name__ == "__main__":
    main()
