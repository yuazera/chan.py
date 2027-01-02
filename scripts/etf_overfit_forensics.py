#!/usr/bin/env python3
"""Real-Trading vs Overfitting Forensics for ETF-main (dyn_pct_env + B1) & B1+M3.

Tests from an actual trading standpoint whether the pool-change drop
(V0 +325.35% -> V1b_mask +260.22% -> V1b_full +127.36% -> V2_A +133.21%)
is genuine asset-class mapping loss or true overfitting / knife-edge brittleness.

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
    _current_hist_rank,
    _lagged_hist_rank,
    _median,
    _sample_std,
    _select_portfolio,
    _tier_scale,
    calc_metrics,
    cost_of,
    ewm_span_adjusted,
    load_raw_snapshot,
    pct_rank,
    rolling_mean,
    run_simulation,
    slice_metrics,
)
from etf_pool_audit_and_v2_study import (  # noqa: E402
    CANDIDATES,
    COMMODITY_FUTURES,
    FALLBACK_ILLIQUID_17,
    _fetch_candidate_full,
    precompute_superset,
)

CST = timezone(timedelta(hours=8))

M3_W_CHAN = 0.06
GATE0_END = "2026-10-29"
JUNE_START = "2026-06-01"
OOS_START = "2026-11-04"

V2_A_ADDED_CODES = [
    "512880", "512480", "159870", "515790", "512200",
    "159363", "512890", "510880", "515180", "512170",
    "159819", "516160", "159745",
]
TWIN_SWAPS_4 = {
    "516120": "159870",  # 化工
    "159841": "512880",  # 证券
    "515060": "512200",  # 地产
    "159801": "512480",  # 半导体
}
TWIN_SWAPS_5 = {**TWIN_SWAPS_4, "515370": "515790"}  # +光伏
NEW_8_A = ["510880", "512890", "515180", "159819", "159363", "512170", "516160", "159745"]

EQUITY_COUNTERPARTS = {
    "159985": [("516810", "农业"), ("159865", "养殖")],
    "159981": [("516120", "化工"), ("159930", "能源"), ("515220", "煤炭")],
    "159980": [("512400", "有色金属")],
}

# Fork-shared globals for fast Leave-3-Out Monte Carlo Jackknife
_G_SUP_EXT: Dict[str, Any] = {}
_G_V0_UNIV: List[dict] = []
_G_V0_CFG: dict = {}
_G_V0_COMP: Dict[str, Any] = {}
_G_END_DATE: str = "2026-12-31"


# ---------------------------------------------------------------------------
# Factorized Signal Engine (Exact mirror of ETF-main + decoupled layers)
# ---------------------------------------------------------------------------

def extend_superset(superset: Dict[str, Any], cfg_ref: dict, calendar: List[str]) -> Dict[str, Any]:
    """Precompute all ETF-independent daily arrays ONCE so subset rebuilds are blazing fast."""
    all_dates = superset["dates"]
    codes = superset["codes"]
    close_m = superset["close"]
    a3_m = superset["a3"]
    modwt_m = superset["modwt"]
    z_m = superset["z"]
    n, m = close_m.shape

    cal_pos = {d: i for i, d in enumerate(calendar)}
    weekly = np.zeros(n, dtype=bool)
    for i, d in enumerate(all_dates):
        k = cal_pos.get(d)
        if k is None or k + 1 >= len(calendar):
            raise RuntimeError(f"Trading calendar missing next day after {d}")
        weekly[i] = pd.Timestamp(d).isocalendar()[:2] != pd.Timestamp(calendar[k + 1]).isocalendar()[:2]

    feat = cfg_ref["features"]
    sd, vw = int(feat["slope_days"]), int(feat["vol_window"])
    pw, pmin = int(feat["persistence_window"]), int(feat["persistence_min_periods"])
    sma_w = max(int(cfg_ref["mainline_crash"]["sma_window"]), 1)

    ewm_base = np.full((n, m), np.nan, dtype=np.float64)
    z_pos_add = np.zeros((n, m), dtype=np.float64)
    mom_raw = np.full((n, m), np.nan, dtype=np.float64)
    vol_raw = np.full((n, m), np.nan, dtype=np.float64)
    slope = np.full((n, m), np.nan, dtype=np.float64)
    norm_slope = np.full((n, m), np.nan, dtype=np.float64)
    vol = np.full((n, m), np.nan, dtype=np.float64)
    persist = np.full((n, m), np.nan, dtype=np.float64)
    mom20_g = np.full((n, m), np.nan, dtype=np.float64)
    ret5_g = np.full((n, m), np.nan, dtype=np.float64)
    moms5_g = np.full((n, m), np.nan, dtype=np.float64)

    for j in range(m):
        valid = np.flatnonzero(np.isfinite(close_m[:, j]))
        if len(valid):
            c = close_m[valid, j]
            mom = np.full(len(c), np.nan, dtype=np.float64)
            if len(c) > 20:
                mom[20:] = c[20:] / c[:-20] - 1.0
            ewm_base[valid, j] = ewm_span_adjusted(mom, 10)
            zz = z_m[valid, j]
            z_pos_add[valid, j] = np.where(np.isfinite(zz) & (zz >= 0.0), np.nan_to_num(zz), 0.0)
            mom_raw[valid, j] = rolling_mean(mom, 8, 1)
            vol_raw[valid, j] = rolling_mean(-modwt_m[valid, j], 20, 10)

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

        ok_j = np.isfinite(close_m[:, j]) & (close_m[:, j] > 0.0)
        for i in range(n):
            if not ok_j[i]:
                continue
            if i >= 5 and ok_j[i - 5]:
                ret5_g[i, j] = close_m[i, j] / close_m[i - 5, j] - 1.0
            if i >= 20 and ok_j[i - 20]:
                mom20_g[i, j] = close_m[i, j] / close_m[i - 20, j] - 1.0
        moms5_g[:, j] = rolling_mean(mom20_g[:, j], sma_w, 1)

    out = dict(superset)
    out.update({
        "weekly": weekly,
        "ewm_base": ewm_base,
        "z_pos_add": z_pos_add,
        "mom_raw": mom_raw,
        "vol_raw": vol_raw,
        "slope": slope,
        "norm_slope": norm_slope,
        "vol": vol,
        "persist": persist,
        "mom20_g": mom20_g,
        "ret5_g": ret5_g,
        "moms5_g": moms5_g,
    })
    return out


def compute_dual_modes(
    states: List[str],
    prod_latch: np.ndarray,
    dme: Dict[str, Any],
    cfg: dict,
    *,
    use_latch: bool = True,
    use_dme: bool = True,
    dm_override: Optional[Dict[str, Any]] = None,
) -> List[str]:
    n = len(states)
    if not use_latch and not use_dme:
        return ["prod"] * n
    if not use_dme:
        return ["cash" if (use_latch and bool(prod_latch[i])) else "prod" for i in range(n)]

    dm = dict(cfg["dual_mainline"])
    if dm_override:
        dm.update(dm_override)
    theta_hi = float(dm["theta_hi"])
    theta_lo = float(dm["theta_lo"])
    dm_confirm = int(dm["confirm"])
    daily_def = bool(dm["daily_defense"])

    x_slow = dme["x_slow"]
    d_slow = dme["d_slow"]
    override_ok = dme["override_ok"]
    d_crash = dme["d_crash"]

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
        elif use_latch and bool(prod_latch[i]):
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
    return dual_modes


def compute_latch_layer(
    mom20_g: np.ndarray,
    moms5_g: np.ndarray,
    categories: List[str],
    all_dates: List[str],
    mc_cfg: dict,
    override_ok: np.ndarray,
    d_crash: np.ndarray,
    *,
    record_events: bool = False,
) -> Tuple[np.ndarray, List[Dict[str, Any]], np.ndarray, np.ndarray, List[str]]:
    n, m = mom20_g.shape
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
    inc_w = max(int(mc_cfg["inc_window"]), 1)
    for k in range(ncat):
        col = np.where(identity == k, 1.0, 0.0)
        incr[k] = rolling_mean(col, inc_w, 1)

    prod_latch = np.zeros(n, dtype=bool)
    latch_events: List[Dict[str, Any]] = []
    latch_start = str(mc_cfg["latch_start"])
    start_i = int(np.searchsorted(all_dates, latch_start, side="left"))
    sstar: Optional[int] = None
    cur_ev: Optional[Dict[str, Any]] = None
    cur_thr = float(mc_cfg["cur_thr"])
    drop_thr = float(mc_cfg["drop_thr"])
    inc_thr = float(mc_cfg["inc_thr"])
    rec_thr = float(mc_cfg["recover"])
    peak_w = int(mc_cfg["peak_window"])

    for i in range(start_i, n):
        if sstar is not None:
            v = med20[sstar, i]
            if np.isfinite(v) and v >= rec_thr:
                if record_events and cur_ev is not None:
                    cur_ev["end_date"] = all_dates[i]
                    cur_ev["days"] = int(i - cur_ev["_start_i"])
                    cur_ev.pop("_start_i", None)
                    latch_events.append(cur_ev)
                    cur_ev = None
                sstar = None
        else:
            best_k, best_inc = None, -np.inf
            best_drop, best_v = 0.0, 0.0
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
                    best_k = k
                    best_inc = float(incr[k, i])
                    best_drop = float(np.max(seg) - v)
                    best_v = float(v)
            if best_k is not None:
                sstar = best_k
                if record_events:
                    outcome = "cash(d_crash)" if bool(d_crash[i]) else ("defense" if bool(override_ok[i]) else "cash")
                    cur_ev = {
                        "_start_i": i,
                        "start_date": all_dates[i],
                        "end_date": "",
                        "days": 0,
                        "culprit_cat": all_cats[best_k],
                        "med20_trig_pct": round(best_v * 100.0, 2),
                        "drop_pct": round(best_drop * 100.0, 2),
                        "inc_rate": round(best_inc, 3),
                        "sticky_outcome": outcome,
                    }
        prod_latch[i] = sstar is not None

    if record_events and cur_ev is not None:
        cur_ev["end_date"] = all_dates[-1] + "(open)"
        cur_ev["days"] = int(n - 1 - cur_ev["_start_i"])
        cur_ev.pop("_start_i", None)
        latch_events.append(cur_ev)

    return prod_latch, latch_events, med20, incr, all_cats


def compute_world_components(
    subset_universe: List[dict],
    cfg: dict,
    sup_ext: Dict[str, Any],
    *,
    z_k: Optional[float] = None,
    reg_override: Optional[Dict[str, Any]] = None,
    mc_override: Optional[Dict[str, Any]] = None,
    compute_no_z: bool = False,
    record_latch_events: bool = False,
    fast_skip_states: bool = False,
) -> Dict[str, Any]:
    all_dates = sup_ext["dates"]
    c2c = sup_ext["code_to_col"]
    codes = [str(x["code"]) for x in subset_universe]
    names = [str(x["name"]) for x in subset_universe]
    idx = np.array([c2c[c] for c in codes], dtype=np.int32)
    n, m = len(all_dates), len(codes)

    close_m = sup_ext["close"][:, idx]
    open_m = sup_ext["open"][:, idx]
    high_m = sup_ext["high"][:, idx]
    low_m = sup_ext["low"][:, idx]
    first_valid = sup_ext["first_valid"][idx].copy()
    sub_chan = {k: v[:, idx] for k, v in sup_ext["chan"].items()}

    # Ranks
    k_z = float(cfg["z_confirm"]["k"]) if z_k is None else float(z_k)
    ewm_raw = sup_ext["ewm_base"][:, idx] + k_z * sup_ext["z_pos_add"][:, idx]
    mom_raw = sup_ext["mom_raw"][:, idx]
    vol_raw = sup_ext["vol_raw"][:, idx]

    ewm_rank = np.full((n, m), np.nan, dtype=np.float64)
    def_rank = np.full((n, m), np.nan, dtype=np.float64)
    for i in range(n):
        ewm_rank[i] = pct_rank(ewm_raw[i])
        r1 = pct_rank(mom_raw[i])
        r2 = pct_rank(vol_raw[i])
        raw = np.where(np.isfinite(r1) & np.isfinite(r2), 0.5 * r1 + 0.5 * r2, np.nan)
        def_rank[i] = pct_rank(raw)

    ewm_rank_no_z = None
    if compute_no_z:
        eb = sup_ext["ewm_base"][:, idx]
        ewm_rank_no_z = np.full((n, m), np.nan, dtype=np.float64)
        for i in range(n):
            ewm_rank_no_z[i] = pct_rank(eb[i])

    base_map = cfg["sector_mapping"]["base"]
    overrides = cfg["sector_mapping"]["code_overrides"]
    categories = [overrides.get(u["code"], base_map[u["industry"]]) for u in subset_universe]

    # Regime states
    reg = dict(cfg["regime"])
    if reg_override:
        reg.update(reg_override)

    states: List[str] = ["transition"] * n
    score_pct = np.full(n, np.nan, dtype=np.float64)
    breadth_rank = np.full(n, np.nan, dtype=np.float64)
    stress = np.full(n, np.nan, dtype=np.float64)
    if not fast_skip_states:
        slope = sup_ext["slope"][:, idx]
        norm_slope = sup_ext["norm_slope"][:, idx]
        vol = sup_ext["vol"][:, idx]
        persist = sup_ext["persist"][:, idx]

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

        states = []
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

    # DME-2 series
    mom20_g = sup_ext["mom20_g"][:, idx]
    ret5_g = sup_ext["ret5_g"][:, idx]
    moms5_g = sup_ext["moms5_g"][:, idx]
    all_cats = sorted(set(categories))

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

    mc_cfg = dict(cfg["mainline_crash"])
    if mc_override:
        mc_cfg.update(mc_override)
    prod_latch, latch_events, med20, incr, lcats = compute_latch_layer(
        mom20_g, moms5_g, categories, all_dates, mc_cfg, override_ok, d_crash, record_events=record_latch_events
    )

    dme = {
        "x_slow": x_slow, "d_slow": d_slow, "g_slow": g_slow,
        "g_fast": g_fast, "d_fast": d_fast, "override_ok": override_ok, "d_crash": d_crash,
    }
    return {
        "codes": codes,
        "code_to_j": {c: j for j, c in enumerate(codes)},
        "names": names,
        "categories": categories,
        "dates": all_dates,
        "close": close_m,
        "open": open_m,
        "high": high_m,
        "low": low_m,
        "first_valid": first_valid,
        "weekly": sup_ext["weekly"],
        "ewm_rank": ewm_rank,
        "ewm_rank_no_z": ewm_rank_no_z,
        "def_rank": def_rank,
        "states": states,
        "score_pct": score_pct,
        "breadth_rank": breadth_rank,
        "stress": stress,
        "prod_latch": prod_latch,
        "latch_events": latch_events,
        "dme": dme,
        "sleeve_idx": sleeve_idx,
        "sleeve_mask": np.isin(np.arange(m), sleeve_idx),
        "pit": int(dm["pit_min_listing_days"]),
        "cfg": cfg,
        "chan": sub_chan,
        "mom20_g": mom20_g,
    }


def assemble_world(
    base_comp: Dict[str, Any],
    *,
    ranks_from: Optional[Dict[str, Any]] = None,
    states_from: Optional[Dict[str, Any]] = None,
    latch_from: Optional[Dict[str, Any]] = None,
    dme_from: Optional[Dict[str, Any]] = None,
    use_latch: bool = True,
    use_dme: bool = True,
    dm_override: Optional[Dict[str, Any]] = None,
    mask_codes: Optional[Set[str]] = None,
) -> Dict[str, Any]:
    if ranks_from is not None:
        r_c2j = ranks_from["code_to_j"]
        cols = np.array([r_c2j[c] for c in base_comp["codes"]], dtype=np.int32)
        ewm_rank = ranks_from["ewm_rank"][:, cols]
        def_rank = ranks_from["def_rank"][:, cols]
    else:
        ewm_rank = base_comp["ewm_rank"]
        def_rank = base_comp["def_rank"]

    fv = base_comp["first_valid"].copy()
    if mask_codes:
        for j, c in enumerate(base_comp["codes"]):
            if c in mask_codes:
                fv[j] = -1

    states = (states_from or base_comp)["states"]
    prod_latch = (latch_from or base_comp)["prod_latch"]
    dme = (dme_from or base_comp)["dme"]
    dual_modes = compute_dual_modes(
        states, prod_latch, dme, base_comp["cfg"],
        use_latch=use_latch, use_dme=use_dme, dm_override=dm_override,
    )
    return {
        "codes": base_comp["codes"],
        "names": base_comp["names"],
        "categories": base_comp["categories"],
        "dates": base_comp["dates"],
        "close": base_comp["close"],
        "open": base_comp["open"],
        "high": base_comp["high"],
        "low": base_comp["low"],
        "first_valid": fv,
        "weekly": base_comp["weekly"],
        "ewm_rank": ewm_rank,
        "def_rank": def_rank,
        "states": states,
        "dual_modes": dual_modes,
        "sleeve_idx": base_comp["sleeve_idx"],
        "sleeve_mask": base_comp["sleeve_mask"],
        "pit": base_comp["pit"],
        "cfg": base_comp["cfg"],
    }


def _run_pair(
    world: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    b1_cfg: FusionCfg,
    m3_cfg: Optional[FusionCfg],
    end_date: str,
) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    cfgs = [("B1", b1_cfg)] + ([("M3", m3_cfg)] if m3_cfg is not None else [])
    for em in ("close", "next_open"):
        out[em] = {}
        for sk, fc in cfgs:
            sim = run_simulation(world, chan, fc, exec_mode=em, start_date=START_DATE, end_date=end_date)
            m = calc_metrics(sim["daily_rets"], sim["dates"], sim["cost_sum"], sim["turnover_sum"])
            m.pop("dd_series", None)
            out[em][sk] = m
    return out


# ---------------------------------------------------------------------------
# Suite 1 helpers: Divergence Windows between V1b_mask & V1b_full
# ---------------------------------------------------------------------------

def _trace_daily_state_holdings(
    world: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    fcfg: FusionCfg,
    end_date: str,
) -> Dict[str, Any]:
    dates = world["dates"]
    codes = world["codes"]
    close = world["close"]
    low = world["low"]
    weekly = world["weekly"]
    states = world["states"]
    modes = world["dual_modes"]
    n = len(dates)

    s_idx = int(np.searchsorted(dates, START_DATE, side="left"))
    e_idx = int(np.searchsorted(dates, end_date, side="right")) - 1
    ci = {c: j for j, c in enumerate(codes)}

    nav = 1.0
    ever = False
    prev_w: Dict[str, float] = {}
    peaks: Dict[str, float] = {}
    bull_age = 0
    bull_stopped: Set[str] = set()
    prev_state = ""
    prev_mode = "prod"
    rows = []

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
                for c in list(target):
                    sc = _tier_scale(bull_age, extended=False)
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
        stop_on = True if state != "bull" else ((fcfg.bull_stop_pct is not None) and (bull_age > fcfg.bull_stop_min_age))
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
        cost = 0.0
        if not ((not ever) and bool(target)):
            for c in set(prev_w) | set(target):
                cost += cost_of(target.get(c, 0.0) - prev_w.get(c, 0.0), nav)
        pv = nav
        nav = max(nav - cost, 0.0)
        if target:
            ever = True
        g = 0.0
        if target and i + 1 < n:
            for c, wt in target.items():
                j = ci[c]
                p0, p1 = close[i, j], close[i + 1, j]
                if np.isfinite(p0) and np.isfinite(p1) and p0 > 0:
                    g += wt * (p1 / p0 - 1.0)
        nav *= (1.0 + g)
        ret = (nav / pv - 1.0) if pv > 0 else 0.0
        rows.append({
            "i": i, "date": d, "state": state, "mode": mode, "ret": ret, "nav": nav,
            "holdings": sorted(target.keys()),
        })
        prev_w = dict(target)
        prev_state = state
        prev_mode = mode
    return {"rows": rows}


def find_divergence_windows(
    w_mask: Dict[str, Any],
    w_full: Dict[str, Any],
    v0_latch: np.ndarray,
    v1b_latch: np.ndarray,
    chan: Dict[str, np.ndarray],
    b1_cfg: FusionCfg,
    name_map: Dict[str, str],
    end_date: str,
) -> Dict[str, Any]:
    tm = _trace_daily_state_holdings(w_mask, chan, b1_cfg, end_date)["rows"]
    tf = _trace_daily_state_holdings(w_full, chan, b1_cfg, end_date)["rows"]

    # 1) Monthly attribution of log-return gap (sums accurately across compounding!)
    months: Dict[str, Dict[str, float]] = {}
    for rm, rf in zip(tm, tf):
        ym = rm["date"][:7]
        if ym not in months:
            months[ym] = {"m": 1.0, "f": 1.0, "diff_sig_days": 0, "diff_latch_days": 0, "diff_mode_days": 0}
        months[ym]["m"] *= (1.0 + rm["ret"])
        months[ym]["f"] *= (1.0 + rf["ret"])
        if rm["state"] != rf["state"]:
            months[ym]["diff_sig_days"] += 1
        if bool(v0_latch[rm["i"]]) != bool(v1b_latch[rf["i"]]):
            months[ym]["diff_latch_days"] += 1
        if rm["mode"] != rf["mode"]:
            months[ym]["diff_mode_days"] += 1

    month_rows = []
    for ym, v in sorted(months.items()):
        mr = (v["m"] - 1.0) * 100.0
        fr = (v["f"] - 1.0) * 100.0
        month_rows.append({
            "month": ym,
            "mask_pct": round(mr, 2),
            "full_pct": round(fr, 2),
            "diff_pp": round(fr - mr, 2),
            "diff_state_days": int(v["diff_sig_days"]),
            "diff_latch_days": int(v["diff_latch_days"]),
            "diff_mode_days": int(v["diff_mode_days"]),
        })
    month_rows.sort(key=lambda x: abs(x["diff_pp"]), reverse=True)

    # 2) Contiguous episodes where (state, mode, latch) differs
    eps = []
    k = 0
    while k < len(tm):
        rm, rf = tm[k], tf[k]
        if (rm["state"] == rf["state"]) and (rm["mode"] == rf["mode"]) and (bool(v0_latch[rm["i"]]) == bool(v1b_latch[rf["i"]])):
            k += 1
            continue
        k0 = k
        acc_m, acc_f = 1.0, 1.0
        while k < len(tm):
            r1, r2 = tm[k], tf[k]
            if (r1["state"] == r2["state"]) and (r1["mode"] == r2["mode"]) and (bool(v0_latch[r1["i"]]) == bool(v1b_latch[r2["i"]])):
                break
            acc_m *= (1.0 + r1["ret"])
            acc_f *= (1.0 + r2["ret"])
            k += 1
        r0m, r0f = tm[k0], tf[k0]
        r1m = tm[k - 1]
        eps.append({
            "start": r0m["date"],
            "end": r1m["date"],
            "days": int(k - k0),
            "v0_sig": f"{r0m['state']}/{r0m['mode']}(L={int(v0_latch[r0m['i']])})",
            "v1b_sig": f"{r0f['state']}/{r0f['mode']}(L={int(v1b_latch[r0f['i']])})",
            "mask_ret_pct": round((acc_m - 1.0) * 100.0, 2),
            "full_ret_pct": round((acc_f - 1.0) * 100.0, 2),
            "diff_pp": round((acc_f - acc_m) * 100.0, 2),
            "mask_hold": [f"{c}({name_map.get(c,c)[:5]})" for c in r0m["holdings"]],
            "full_hold": [f"{c}({name_map.get(c,c)[:5]})" for c in r0f["holdings"]],
        })
    eps.sort(key=lambda x: abs(x["diff_pp"]), reverse=True)

    # Also summarize total signal agreement days
    n_tot = len(tm)
    agree_state = sum(1 for rm, rf in zip(tm, tf) if rm["state"] == rf["state"])
    agree_latch = sum(1 for rm, rf in zip(tm, tf) if bool(v0_latch[rm["i"]]) == bool(v1b_latch[rf["i"]]))
    agree_mode = sum(1 for rm, rf in zip(tm, tf) if rm["mode"] == rf["mode"])
    return {
        "total_days": n_tot,
        "agree_state_days": agree_state,
        "agree_latch_days": agree_latch,
        "agree_mode_days": agree_mode,
        "top8_months": month_rows[:8],
        "top8_episodes": eps[:8],
    }


# ---------------------------------------------------------------------------
# Suite 2: Real-Trading Event Forensics on Commodity Episodes
# ---------------------------------------------------------------------------

def _rank_candidates_at_day(
    i: int,
    v0_comp: Dict[str, Any],
    state: str,
    mode: str,
    use_no_z: bool = False,
) -> List[int]:
    if mode == "cash":
        return []
    fv = v0_comp["first_valid"]
    pit = v0_comp["pit"]
    sleeve_mask = v0_comp["sleeve_mask"]
    e = v0_comp["ewm_rank_no_z"][i] if use_no_z else v0_comp["ewm_rank"][i]
    d = v0_comp["def_rank"][i]
    blend = {"bull": 1.0, "transition": 0.5, "bear": 0.0}[state]
    eligible = (fv >= 0) & (i >= fv + pit)
    if mode == "growth":
        score = e.copy()
        eligible = eligible & (~sleeve_mask) & np.isfinite(e)
    elif mode == "defense":
        score = d.copy()
        eligible = eligible & sleeve_mask & np.isfinite(d)
    else:
        score = blend * e + (1.0 - blend) * d
        eligible = eligible & np.isfinite(e) & np.isfinite(d)
    cand = np.flatnonzero(eligible & np.isfinite(score))
    if len(cand) == 0:
        return []
    return [int(j) for j in cand[np.argsort(-score[cand], kind="mergesort")]]


def analyze_commodity_episodes(
    w_v0: Dict[str, Any],
    v0_comp: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    b1_cfg: FusionCfg,
    end_date: str,
) -> Dict[str, Any]:
    dates = w_v0["dates"]
    codes = w_v0["codes"]
    names = w_v0["names"]
    close = w_v0["close"]
    low = w_v0["low"]
    weekly = w_v0["weekly"]
    states = w_v0["states"]
    modes = w_v0["dual_modes"]
    n = len(dates)
    ci = {c: j for j, c in enumerate(codes)}
    name_map = {c: nm for c, nm in zip(codes, names)}
    mom20 = v0_comp["mom20_g"]
    non_comm_idx = [j for j, c in enumerate(codes) if c not in COMMODITY_FUTURES]

    s_idx = int(np.searchsorted(dates, START_DATE, side="left"))
    e_idx = int(np.searchsorted(dates, end_date, side="right")) - 1

    nav = 1.0
    ever = False
    prev_w: Dict[str, float] = {}
    peaks: Dict[str, float] = {}
    bull_age = 0
    bull_stopped: Set[str] = set()
    prev_state = ""
    prev_mode = "prod"

    open_eps: Dict[str, Dict[str, Any]] = {}
    finished_eps: List[Dict[str, Any]] = []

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
            raw_t = _select_portfolio(i, w_v0, chan, state, mode, b1_cfg)
            target = {codes[j]: wt for j, wt in raw_t.items()}
            if state == "bull" and target and b1_cfg.use_b1_tiers:
                for c in list(target):
                    sc = _tier_scale(bull_age, extended=False)
                    if sc < 0.9999:
                        target[c] *= sc
            if state == "bull" and b1_cfg.bull_no_reentry and bull_stopped:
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
        stop_on = True if state != "bull" else ((b1_cfg.bull_stop_pct is not None) and (bull_age > b1_cfg.bull_stop_min_age))
        if stop_on:
            exits = []
            for c in list(target):
                j = ci[c]
                cl = close[i, j]
                if np.isfinite(cl):
                    peaks[c] = max(peaks.get(c, cl), cl)
                pk = peaks.get(c)
                lo = low[i, j]
                thr = b1_cfg.bull_stop_pct if (state == "bull" and b1_cfg.bull_stop_pct is not None) else b1_cfg.stop_pct
                if c in prev_w and pk is not None and np.isfinite(lo) and lo < pk * (1.0 - thr):
                    exits.append(c)
            for c in exits:
                target.pop(c, None)
                peaks.pop(c, None)
                if state == "bull":
                    bull_stopped.add(c)
        peaks = {c: v for c, v in peaks.items() if c in target}

        cost_by_c: Dict[str, float] = {}
        cost = 0.0
        if not ((not ever) and bool(target)):
            for c in set(prev_w) | set(target):
                cc = cost_of(target.get(c, 0.0) - prev_w.get(c, 0.0), nav)
                cost_by_c[c] = cc
                cost += cc
        nav_after_cost = max(nav - cost, 0.0)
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

        # Track commodity episode open / close / pnl
        for c in list(COMMODITY_FUTURES):
            if c in target and c not in open_eps:
                order_z = _rank_candidates_at_day(i, v0_comp, state, mode, use_no_z=False)
                order_nz = _rank_candidates_at_day(i, v0_comp, state, mode, use_no_z=True)
                j_c = ci[c]
                rank_z = (order_z.index(j_c) + 1) if j_c in order_z else 99
                rank_nz = (order_nz.index(j_c) + 1) if j_c in order_nz else 99
                # Exact #4 non-commodity substitute (first candidate not in top-3 and not commodity)
                top3_set = {codes[jj] for jj in order_z[:3]}
                sub_j = next((jj for jj in order_z if (codes[jj] not in top3_set) and (codes[jj] not in COMMODITY_FUTURES)), None)
                open_eps[c] = {
                    "code": c,
                    "name": name_map.get(c, c),
                    "entry_i": i,
                    "entry_date": d,
                    "state_mode": f"{state}/{mode}",
                    "hold_days": 0,
                    "pnl_init": 0.0,
                    "mom20_pct": round(float(mom20[i, j_c] * 100.0), 2) if np.isfinite(mom20[i, j_c]) else None,
                    "rank_with_z": rank_z,
                    "rank_no_z": rank_nz,
                    "ewm_rank_pct": round(float(v0_comp["ewm_rank"][i, j_c]), 3) if np.isfinite(v0_comp["ewm_rank"][i, j_c]) else None,
                    "would_pick_no_z": bool(rank_nz <= 3),
                    "sub_code": codes[sub_j] if sub_j is not None else "",
                    "sub_name": name_map.get(codes[sub_j], "") if sub_j is not None else "",
                }
            if c in open_eps:
                if c in target:
                    ep = open_eps[c]
                    ep["hold_days"] += 1
                    ep["pnl_init"] += nav_after_cost * target[c] * r_by_c.get(c, 0.0) - cost_by_c.get(c, 0.0)
                else:
                    ep = open_eps.pop(c)
                    ep["pnl_init"] -= cost_by_c.get(c, 0.0)
                    ep["exit_i"] = i
                    ep["exit_date"] = d
                    finished_eps.append(ep)

        nav = nav_after_cost * (1.0 + g)
        prev_w = dict(target)
        prev_state = state
        prev_mode = mode

    for c, ep in open_eps.items():
        ep["exit_i"] = e_idx
        ep["exit_date"] = dates[e_idx] + "(open)"
        finished_eps.append(ep)

    # Enrich each episode with exact window return vs #4 substitute vs equity counterpart vs market median
    for ep in finished_eps:
        i0, i1 = ep["entry_i"], min(ep["exit_i"], n - 1)
        jc = ci[ep["code"]]

        def _win_ret(j_idx: int) -> Optional[float]:
            p0, p1 = close[i0, j_idx], close[i1, j_idx]
            if np.isfinite(p0) and np.isfinite(p1) and p0 > 0 and p1 > 0:
                return float((p1 / p0 - 1.0) * 100.0)
            return None

        tr = _win_ret(jc)
        sr = _win_ret(ci[ep["sub_code"]]) if ep["sub_code"] else None
        eq_list = []
        for ec, enm in EQUITY_COUNTERPARTS.get(ep["code"], []):
            if ec in ci:
                er = _win_ret(ci[ec])
                if er is not None:
                    eq_list.append((ec, enm, er))
        eq_avg = float(np.mean([x[2] for x in eq_list])) if eq_list else None

        mkt_rets = []
        for jm in non_comm_idx:
            if v0_comp["first_valid"][jm] >= 0 and i0 >= v0_comp["first_valid"][jm] + v0_comp["pit"]:
                mr = _win_ret(jm)
                if mr is not None:
                    mkt_rets.append(mr)
        mkt_med = float(np.median(mkt_rets)) if mkt_rets else None

        ep["trade_ret_pct"] = round(tr, 2) if tr is not None else None
        ep["pnl_pct_init"] = round(ep["pnl_init"] * 100.0, 2)
        ep["sub_ret_pct"] = round(sr, 2) if sr is not None else None
        ep["eq_counterpart_ret_pct"] = round(eq_avg, 2) if eq_avg is not None else None
        ep["eq_counterpart_detail"] = ", ".join(f"{enm}:{er:+.1f}%" for _, enm, er in eq_list)
        ep["mkt_median_ret_pct"] = round(mkt_med, 2) if mkt_med is not None else None
        ep.pop("entry_i", None)
        ep.pop("exit_i", None)
        ep.pop("pnl_init", None)

    # Aggregate stats across all episodes
    valid_tr = [ep["trade_ret_pct"] for ep in finished_eps if ep["trade_ret_pct"] is not None]
    valid_sub = [ep["sub_ret_pct"] for ep in finished_eps if ep["sub_ret_pct"] is not None]
    valid_eq = [ep["eq_counterpart_ret_pct"] for ep in finished_eps if ep["eq_counterpart_ret_pct"] is not None]
    valid_mkt = [ep["mkt_median_ret_pct"] for ep in finished_eps if ep["mkt_median_ret_pct"] is not None]
    valid_m20 = [ep["mom20_pct"] for ep in finished_eps if ep["mom20_pct"] is not None]
    beat_eq = [1 for ep in finished_eps if ep["trade_ret_pct"] is not None and ep["eq_counterpart_ret_pct"] is not None and ep["trade_ret_pct"] > ep["eq_counterpart_ret_pct"]]
    beat_sub = [1 for ep in finished_eps if ep["trade_ret_pct"] is not None and ep["sub_ret_pct"] is not None and ep["trade_ret_pct"] > ep["sub_ret_pct"]]

    summary = {
        "total_episodes": len(finished_eps),
        "win_rate_pct": round(float(np.mean([r > 0 for r in valid_tr]) * 100.0), 1) if valid_tr else 0.0,
        "avg_trade_ret_pct": round(float(np.mean(valid_tr)), 2) if valid_tr else 0.0,
        "avg_sub_ret_pct": round(float(np.mean(valid_sub)), 2) if valid_sub else 0.0,
        "avg_eq_counterpart_ret_pct": round(float(np.mean(valid_eq)), 2) if valid_eq else 0.0,
        "avg_mkt_median_ret_pct": round(float(np.mean(valid_mkt)), 2) if valid_mkt else 0.0,
        "pct_beat_eq_counterpart": round(len(beat_eq) / max(len(valid_eq), 1) * 100.0, 1),
        "pct_beat_runner_up": round(len(beat_sub) / max(len(valid_sub), 1) * 100.0, 1),
        "pct_would_pick_no_z": round(float(np.mean([ep["would_pick_no_z"] for ep in finished_eps]) * 100.0), 1) if finished_eps else 0.0,
        "pct_mom20_positive": round(float(np.mean([m2 > 0 for m2 in valid_m20]) * 100.0), 1) if valid_m20 else 0.0,
        "sum_pnl_pct_init": round(sum(ep["pnl_pct_init"] for ep in finished_eps), 2),
    }

    by_pnl = sorted(finished_eps, key=lambda x: abs(x["pnl_pct_init"]), reverse=True)
    return {
        "summary": summary,
        "top12_by_abs_pnl": by_pnl[:12],
        "all_episodes": finished_eps,
    }


# ---------------------------------------------------------------------------
# Suite 3: 50-Trial Random Leave-3-Out Monte Carlo Jackknife
# ---------------------------------------------------------------------------

def _jackknife_worker(drop_codes: Tuple[str, ...]) -> Dict[str, Dict[str, float]]:
    drop_set = set(drop_codes)
    sub_univ = [u for u in _G_V0_UNIV if str(u["code"]) not in drop_set]
    b1_cfg = FusionCfg(name="B1", w_chan=0.0)

    comp = compute_world_components(sub_univ, _G_V0_CFG, _G_SUP_EXT)
    sub_chan = comp["chan"]

    variants = {
        "Prod_mask": assemble_world(
            comp, ranks_from=_G_V0_COMP, states_from=_G_V0_COMP, latch_from=_G_V0_COMP, dme_from=_G_V0_COMP,
            use_latch=True, use_dme=True,
        ),
        "Prod_full": assemble_world(comp, use_latch=True, use_dme=True),
        "NoLatch_full": assemble_world(comp, use_latch=False, use_dme=True),
        "NoDME_full": assemble_world(comp, use_latch=True, use_dme=False),
        "Core_full": assemble_world(comp, use_latch=False, use_dme=False),
    }
    res: Dict[str, Dict[str, float]] = {}
    for vk, wp in variants.items():
        sim = run_simulation(wp, sub_chan, b1_cfg, exec_mode="close", start_date=START_DATE, end_date=_G_END_DATE)
        m = calc_metrics(sim["daily_rets"], sim["dates"])
        res[vk] = {
            "ret": float(m["total_return_pct"]),
            "dd": float(m["max_drawdown_pct"]),
            "sh": float(m["sharpe"]),
        }
    return res


def _summarize_dist(vals: List[float], v1b_val: float, v0_val: float) -> Dict[str, Any]:
    arr = np.asarray(vals, dtype=np.float64)
    pct_below = float(np.mean(arr < v1b_val) * 100.0)
    return {
        "n": int(len(arr)),
        "v0_ref": round(v0_val, 2),
        "v1b_val": round(v1b_val, 2),
        "v1b_percentile": round(pct_below, 1),
        "min": round(float(np.min(arr)), 2),
        "p10": round(float(np.percentile(arr, 10)), 2),
        "p25": round(float(np.percentile(arr, 25)), 2),
        "median": round(float(np.median(arr)), 2),
        "mean": round(float(np.mean(arr)), 2),
        "p75": round(float(np.percentile(arr, 75)), 2),
        "p90": round(float(np.percentile(arr, 90)), 2),
        "max": round(float(np.max(arr)), 2),
        "std": round(float(np.std(arr, ddof=1)), 2),
    }


# ---------------------------------------------------------------------------
# Markdown Report Renderer (Pure Text, NO HTML)
# ---------------------------------------------------------------------------

def render_report(data: Dict[str, Any]) -> str:
    lines: List[str] = [
        "# ETF-main 实盘交易视角 vs 过拟合取证报告（`B1` / `B1+M3`）",
        "",
        f"- **生成时间（CST）**：`{data['generated_at_cst']}` | **区间**：`2022-01-04 ~ {data['end_date']}`",
        f"- **Parity 校验**：`V0 Gate0={data['parity']['v0_oct29']:+.2f}%`（ref `+335.34%`），`V0={data['parity']['v0_full']:+.2f}%`（ref `+325.35%`），"
        f"`V1b_mask={data['parity']['v1b_mask']:+.2f}%`（ref `+260.22%`），`V1b_full={data['parity']['v1b_full']:+.2f}%`（ref `+127.36%`），"
        f"`V2_A={data['parity']['v2_a']:+.2f}%`（ref `+133.21%`），`dual_modes_exact={data['parity']['dual_modes_exact']}`，**PASS**。",
        f"- **约束**：原快照 `data/etf_main_snapshot.tar.gz` **未修改**；纯文字报告（无 HTML）。",
        "",
        "---",
        "",
        "## 一、四层瀑布拆解：到底是谁吃掉了那 `-198pp`（`V0 +325.35% → V1b_full +127.36%`）？",
        "",
        "### 1.1 `V0 → V1b_mask → V1b_full`（只去掉 3 只商品期货 `159985/159981/159980`）",
        "",
        "| 阶段 / 信号层组合 (`ranks / states / latch / dme`) | B1 `Close` | M3 `Close` | B1 `Open` | M3 `Open` | 相对 `V1b_mask` (B1 Close) |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    wf = data["suite1"]["v1b_waterfall"]
    base_m = wf["V1b_mask"]["close"]["B1"]["total_return_pct"]
    wf_order = [
        ("V0", "V0 (75只原基线)"),
        ("V1b_mask", "L0: `V1b_mask` (V0/V0/V0/V0) — 缺品种映射"),
        ("OAT_ranks", "OAT 仅换 `ranks` (V1b/V0/V0/V0)"),
        ("OAT_states", "OAT 仅换 `states` (V0/V1b/V0/V0)"),
        ("OAT_latch", "OAT 仅换 `M9a2` (V0/V0/V1b/V0)"),
        ("OAT_dme", "OAT 仅换 `DME-2` (V0/V0/V0/V1b)"),
        ("WF_1_ranks", "WF1: `+ranks` (V1b/V0/V0/V0)"),
        ("WF_2_states", "WF2: `+states` (V1b/V1b/V0/V0)"),
        ("WF_3_latch", "WF3: `+M9a2` (V1b/V1b/V1b/V0)"),
        ("WF_4_full", "WF4: `+DME-2 = V1b_full` (V1b/V1b/V1b/V1b)"),
    ]
    for k, lbl in wf_order:
        ev = wf[k]
        b_c = ev["close"]["B1"]["total_return_pct"]
        m_c = ev["close"]["M3"]["total_return_pct"]
        b_o = ev["next_open"]["B1"]["total_return_pct"]
        m_o = ev["next_open"]["M3"]["total_return_pct"]
        delta = f"`{b_c - base_m:+.2f}pp`" if k != "V0" else "—"
        lines.append(f"| {lbl} | `{b_c:+.2f}%` (DD `{ev['close']['B1']['max_drawdown_pct']:.2f}%`) | `{m_c:+.2f}%` | `{b_o:+.2f}%` | `{m_o:+.2f}%` | {delta} |")

    # V2_A Incremental Bridge
    lines += [
        "",
        "### 1.2 `V2_A` 渐进桥接（含“**同指数孪生 ETF 零经济含义换壳**”控制实验）",
        "",
        "| 实验 | B1 `Close` | M3 `Close` | B1 `Open` | M3 `Open` | 说明 |",
        "| --- | ---: | ---: | ---: | ---: | --- |",
    ]
    vb = data["suite1"]["v2a_bridge"]
    vb_order = [
        ("V0", "原 75 只"),
        ("V0_twins_4", "仅换 4 只 98-99% 同指数孪生壳(化工/证券/地产/半导体)"),
        ("V0_twins_5", "再换光伏 `515370→515790`"),
        ("V0_plus_new8", "保留全 75 只 + 新增 8 只主流 A 股(83只)"),
        ("V2A_v0_sig", "V2_A(63) 自有 ranks + V0 全套择时(states/latch/dme)"),
        ("V2A_oat_states", "从上行仅切 `states` → V2_A"),
        ("V2A_oat_latch", "从上行仅切 `M9a2` → V2_A"),
        ("V2A_oat_dme", "从上行仅切 `DME-2` → V2_A"),
        ("V2_A", "V2_A(63) 全量重算"),
    ]
    for k, desc in vb_order:
        ev = vb[k]
        lines.append(
            f"| `{k}` | `{ev['close']['B1']['total_return_pct']:+.2f}%` | `{ev['close']['M3']['total_return_pct']:+.2f}%` | "
            f"`{ev['next_open']['B1']['total_return_pct']:+.2f}%` | `{ev['next_open']['M3']['total_return_pct']:+.2f}%` | {desc} |"
        )

    # M9a2 latch events
    lines += [
        "",
        "### 1.3 `M9a2` 主线崩盘锁（Latch）触发事件对比（`V0` vs `V1b_full` vs `V2_A`）",
        "",
    ]
    for tag in ("V0", "V1b_full", "V2_A"):
        evs = [e for e in data["suite1"]["latch_events"][tag] if e["start_date"] >= "2022-01-01"]
        lines.append(f"- **`{tag}`**（共 `{len(evs)}` 次，累计 `{sum(e['days'] for e in evs)}` 天）：")
        if not evs:
            lines.append("  - 无触发")
        else:
            for e in evs:
                lines.append(
                    f"  - `{e['start_date']} ~ {e['end_date']}` (`{e['days']}d`) | 触发类：`{e['culprit_cat']}` | "
                    f"`med20={e['med20_trig_pct']:+.1f}%` `drop={e['drop_pct']:.1f}%` `inc={e['inc_rate']:.2f}` → **`{e['sticky_outcome']}`**"
                )

    # Top divergence months & episodes
    dv = data["suite1"]["v1b_divergence"]
    lines += [
        "",
        f"### 1.4 `V1b_mask` vs `V1b_full` 信号一致度与最大分歧窗口（`B1 Close`）",
        "",
        f"- **总交易日 `{dv['total_days']}`**：`state` 一致 **`{dv['agree_state_days']}`** 天（`{dv['agree_state_days']/dv['total_days']*100:.1f}%`） | "
        f"`M9a2 latch` 一致 **`{dv['agree_latch_days']}`** 天（`{dv['agree_latch_days']/dv['total_days']*100:.1f}%`） | "
        f"`dual_mode` 一致 **`{dv['agree_mode_days']}`** 天（`{dv['agree_mode_days']/dv['total_days']*100:.1f}%`）。",
        "",
        "| 月份 | `V1b_mask` | `V1b_full` | 差值 | `state` 异天 | `latch` 异天 | `mode` 异天 |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for mr in dv["top8_months"]:
        lines.append(
            f"| `{mr['month']}` | `{mr['mask_pct']:+.2f}%` | `{mr['full_pct']:+.2f}%` | **`{mr['diff_pp']:+.2f}pp`** | "
            f"`{mr['diff_state_days']}` | `{mr['diff_latch_days']}` | `{mr['diff_mode_days']}` |"
        )
    lines += [
        "",
        "| 分歧片段 | 天数 | `V0` 信号 | `V1b` 信号 | `mask` 收益 | `full` 收益 | 差值 | `mask` 首日持仓 | `full` 首日持仓 |",
        "| --- | ---: | --- | --- | ---: | ---: | ---: | --- | --- |",
    ]
    for ep in dv["top8_episodes"]:
        lines.append(
            f"| `{ep['start']}~{ep['end']}` | `{ep['days']}` | `{ep['v0_sig']}` | `{ep['v1b_sig']}` | "
            f"`{ep['mask_ret_pct']:+.2f}%` | `{ep['full_ret_pct']:+.2f}%` | **`{ep['diff_pp']:+.2f}pp`** | "
            f"{', '.join(ep['mask_hold']) or '空仓'} | {', '.join(ep['full_hold']) or '空仓'} |"
        )

    # Suite 2: Real-Trading Commodity Episodes
    s2 = data["suite2_commodities"]
    sm = s2["summary"]
    lines += [
        "",
        "---",
        "",
        "## 二、实盘交易视角取证：商品期货的钱，到底是“资产映射独有行情”还是“参数硬凑”？",
        "",
        f"- **全期 `159985/159981/159980` 交易回合总数**：`{sm['total_episodes']}` 笔，合计贡献 **`{sm['sum_pnl_pct_init']:+.2f}%`**（占初始本金），胜率 **`{sm['win_rate_pct']}%`**。",
        f"- **去掉 `z_confirm`（纯朴素动量 `ewm10`）仍会被选入 Top 3 的比例**：**`{sm['pct_would_pick_no_z']}%`**；入场时 `mom20 > 0` 比例：**`{sm['pct_mom20_positive']}%`**。",
        f"- **同期对比（同一持有窗口均值）**：商品期货 **`{sm['avg_trade_ret_pct']:+.2f}%`** vs #4 替代权益标的 **`{sm['avg_sub_ret_pct']:+.2f}%`**（跑赢率 **`{sm['pct_beat_runner_up']}%`**）"
        f"vs 最近似 A 股股票映射 ETF **`{sm['avg_eq_counterpart_ret_pct']:+.2f}%`**（跑赢率 **`{sm['pct_beat_eq_counterpart']}%`**）"
        f"vs 全市场权益中位数 **`{sm['avg_mkt_median_ret_pct']:+.2f}%`**。",
        "",
        "| 买入~卖出 | 标的 | 天数 | 实际收益 | 组合贡献 | `mom20` | 排名(含z/去z) | #4 替补(收益) | 近似A股映射(收益) | 全市场中位 |",
        "| --- | --- | ---: | ---: | ---: | ---: | --- | --- | --- | ---: |",
    ]
    for ep in s2["top12_by_abs_pnl"]:
        m20s = f"{ep['mom20_pct']:+.1f}%" if ep["mom20_pct"] is not None else "—"
        sub_s = f"`{ep['sub_code']}`({ep['sub_ret_pct']:+.1f}%)" if ep["sub_ret_pct"] is not None else "—"
        eq_s = f"{ep['eq_counterpart_detail']}" if ep["eq_counterpart_detail"] else "—"
        mk_s = f"{ep['mkt_median_ret_pct']:+.1f}%" if ep["mkt_median_ret_pct"] is not None else "—"
        lines.append(
            f"| `{ep['entry_date']}~{ep['exit_date']}` | `{ep['code']}` {ep['name'][:6]} | `{ep['hold_days']}` | "
            f"`{ep['trade_ret_pct']:+.2f}%` | **`{ep['pnl_pct_init']:+.2f}%`** | `{m20s}` | `#{ep['rank_with_z']}/#{ep['rank_no_z']}` | "
            f"{sub_s} | {eq_s} | `{mk_s}` |"
        )

    # Suite 3: 50-Trial Random Leave-3-Out Monte Carlo Jackknife
    jk = data["suite3_jackknife"]
    lines += [
        "",
        "---",
        "",
        "## 三、50 次随机删 3 只 ETF（Leave-3-Out）压力测试：到底谁对池子脆弱？",
        "",
        "固定从 69 只非 D6 ETF 中随机删除 3 只（50 组确定性抽样 `seed=42`），观察 **V0 → 随机删 3 只分布 → 专门删 3 只期货 (`V1b`) 所在分位**：",
        "",
        "| 策略架构（全为 `B1 Close` 5Y） | V0 基线 | 随机删3只 均值±标准差 | `min / p10 / 中位 / p90 / max` | `V1b` 值 | `V1b` 所在分位 |",
        "| --- | ---: | ---: | --- | ---: | ---: |",
    ]
    for vk, vlabel in [
        ("Prod_mask", "`Prod_mask`（仅选股屏蔽，固定择时）"),
        ("Prod_full", "`Prod_full`（完整重算：状态+M9a2+DME2）"),
        ("NoLatch_full", "`NoLatch_full`（去 M9a2，保留 DME-2）"),
        ("NoDME_full", "`NoDME_full`（保留 M9a2，去 DME-2）"),
        ("Core_full", "`Core_full`（纯核心：去 M9a2 & DME-2）"),
    ]:
        st = jk[vk]
        lines.append(
            f"| {vlabel} | `{st['v0_ref']:+.2f}%` | `{st['mean']:+.2f}% ± {st['std']:.1f}pp` | "
            f"`{st['min']:+.1f} / {st['p10']:+.1f} / {st['median']:+.1f} / {st['p90']:+.1f} / {st['max']:+.1f}` | "
            f"**`{st['v1b_val']:+.2f}%`** | **`p{st['v1b_percentile']:.1f}`** |"
        )

    lines += [
        "",
        "### 剥离二元开关后，四个池子（`V0 / V1b_full / V1c_full / V2_A`）的跨池一致性",
        "",
        "| 架构（`Close`） | `V0` (75) | `V1b_full` (72) | `V1c_full` (55) | `V2_A` (63) | 最大极差 (`max-min`) |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    cp = data["suite3_cross_pool_layers"]
    for ak, albl in [
        ("Prod", "完整生产版 (`M9a2 + DME-2`) · B1"),
        ("NoLatch", "去 `M9a2`（保留 `DME-2`） · B1"),
        ("NoDME", "去 `DME-2`（保留 `M9a2`） · B1"),
        ("Core", "纯核心（去 `M9a2 & DME-2`） · B1"),
        ("Core_M3", "纯核心（去 `M9a2 & DME-2`） · **M3**"),
    ]:
        vals = [cp[ak][pk]["close"]["B1"]["total_return_pct"] for pk in ("V0", "V1b_full", "V1c_full", "V2_A")]
        span = max(vals) - min(vals)
        lines.append(
            f"| {albl} | `{vals[0]:+.2f}%` | `{vals[1]:+.2f}%` | `{vals[2]:+.2f}%` | `{vals[3]:+.2f}%` | **`{span:.1f}pp`** |"
        )

    # Suite 4: 1D Parameter Neighborhood Plateau Scan
    lines += [
        "",
        "---",
        "",
        "## 四、1D 参数邻域扰动高原检验（在 `V0` 上，检查是否踩在“参数针尖”上）",
        "",
    ]
    for grp_name, rows in data["suite4_plateaus"].items():
        lines += [
            f"### {grp_name}",
            "| 参数值 | `Close` 5Y | 较生产差 | `Close` DD | `Close` Sh | `Open` 5Y | `Open` Sh |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
        for r in rows:
            mark = " **`*`**" if r.get("is_prod") else ""
            lines.append(
                f"| `{r['label']}`{mark} | `{r['close_ret']:+.2f}%` | `{r['close_delta']:+.2f}pp` | "
                f"`{r['close_dd']:.2f}%` | `{r['close_sh']:.3f}` | `{r['open_ret']:+.2f}%` | `{r['open_sh']:.3f}` |"
            )
        lines.append("")

    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Main CLI
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="Real-Trading vs Overfitting Forensics")
    parser.add_argument("--snapshot", default="data/etf_main_snapshot.tar.gz")
    parser.add_argument("--out", default="reports/etf_chan_fusion")
    parser.add_argument("--workers", type=int, default=max(1, min(os.cpu_count() or 2, 4)))
    parser.add_argument("--jackknife-n", type=int, default=50)
    args = parser.parse_args()

    t0 = time.time()
    snap_path = Path(args.snapshot)
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    # 1. Read-only load snapshot
    print("[1/6] Loading V0 snapshot (read-only) & V2_A universe config...", flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        root_dir = Path(tmp)
        with tarfile.open(snap_path, "r:gz") as tf:
            tf.extractall(root_dir, filter="data")
        universe_v0, cfg_v0, prices_v0, calendar = load_raw_snapshot(root_dir)

    v2a_json = json.loads((out_dir / "etf_universe_v2_a.json").read_text(encoding="utf-8"))
    u_v2a = v2a_json["universe"]
    cfg_v2a = copy.deepcopy(cfg_v0)
    cfg_v2a["sector_mapping"]["code_overrides"] = v2a_json["sector_mapping_overrides"]

    base_all_dates = sorted({d.strftime("%Y-%m-%d") for f in prices_v0.values() for d in f.index})
    base_date_set = set(base_all_dates)
    end_date = base_all_dates[-1]
    sleeve_set = set(str(x) for x in cfg_v0["dual_mainline"]["sleeve"])
    illiquid_codes = set(FALLBACK_ILLIQUID_17)

    # 2. Sequential fetch of 13 V2_A candidate ETFs (BEFORE any mp.Pool!)
    print(f"[2/6] Fetching {len(V2_A_ADDED_CODES)} V2_A candidate ETFs sequentially...", flush=True)
    cand_prices: Dict[str, pd.DataFrame] = {}
    cand_meta: Dict[str, dict] = {}
    for idx, code in enumerate(V2_A_ADDED_CODES, 1):
        df, src, meta = _fetch_candidate_full(code, base_date_set, end_date)
        if df is None or df.empty:
            raise RuntimeError(f"Failed to fetch required V2_A candidate {code}")
        cand_prices[code] = df
        cand_meta[code] = meta
        print(f"  [{idx:2d}/{len(V2_A_ADDED_CODES)}] OK {code} ({meta['first_date']}..{meta['last_date']}) via {src}", flush=True)
        time.sleep(0.12)

    # 3. Superset precompute + extend
    print("[3/6] Precomputing superset Wavelet + z + CChan + ETF-independent arrays...", flush=True)
    prices_superset = {**prices_v0, **cand_prices}
    superset = precompute_superset(prices_superset, base_all_dates, workers=args.workers)
    sup_ext = extend_superset(superset, cfg_v0, calendar)

    all_names = {str(u["code"]): str(u["name"]) for u in universe_v0}
    for u in u_v2a:
        all_names[str(u["code"])] = str(u["name"])

    b1_cfg = FusionCfg(name="B1", w_chan=0.0)
    m3_cfg = FusionCfg(name="M3", w_chan=M3_W_CHAN)

    # Build base components
    v0_comp = compute_world_components(universe_v0, cfg_v0, sup_ext, compute_no_z=True, record_latch_events=True)
    u_v1b = [u for u in universe_v0 if str(u["code"]) not in COMMODITY_FUTURES]
    v1b_comp = compute_world_components(u_v1b, cfg_v0, sup_ext, record_latch_events=True)
    u_v1c = [u for u in universe_v0 if str(u["code"]) not in (COMMODITY_FUTURES | illiquid_codes)]
    v1c_comp = compute_world_components(u_v1c, cfg_v0, sup_ext)
    v2a_comp = compute_world_components(u_v2a, cfg_v2a, sup_ext, record_latch_events=True)

    # Parity check against exact etf_pool_v2_data.json
    w_v0 = assemble_world(v0_comp)
    w_v1b_mask = assemble_world(v1b_comp, ranks_from=v0_comp, states_from=v0_comp, latch_from=v0_comp, dme_from=v0_comp)
    w_v1b_full = assemble_world(v1b_comp)
    w_v1c_full = assemble_world(v1c_comp)
    w_v2a_full = assemble_world(v2a_comp)

    from etf_pool_audit_and_v2_study import build_subset_world  # noqa: E402
    w_v0_ref, _ = build_subset_world(universe_v0, cfg_v0, superset, calendar)
    dm_exact = (w_v0["dual_modes"] == w_v0_ref["dual_modes"]) and (w_v0["states"] == w_v0_ref["states"])

    def _b1c(wp, cp, ed=end_date):
        s = run_simulation(wp, cp, b1_cfg, exec_mode="close", start_date=START_DATE, end_date=ed)
        return float(calc_metrics(s["daily_rets"], s["dates"])["total_return_pct"])

    p_g0 = _b1c(w_v0, v0_comp["chan"], GATE0_END)
    p_v0 = _b1c(w_v0, v0_comp["chan"])
    p_1bm = _b1c(w_v1b_mask, v1b_comp["chan"])
    p_1bf = _b1c(w_v1b_full, v1b_comp["chan"])
    p_2a = _b1c(w_v2a_full, v2a_comp["chan"])
    print(
        f"  PARITY: dm_exact={dm_exact} | G0={p_g0:+.2f}%(335.34) V0={p_v0:+.2f}%(325.35) "
        f"V1b_mask={p_1bm:+.2f}%(260.22) V1b_full={p_1bf:+.2f}%(127.36) V2_A={p_2a:+.2f}%(133.21)",
        flush=True,
    )
    assert dm_exact, "dual_modes/states mismatch vs build_subset_world!"
    for lbl, got, ref in [("G0", p_g0, 335.34), ("V0", p_v0, 325.35), ("V1b_mask", p_1bm, 260.22), ("V1b_full", p_1bf, 127.36), ("V2_A", p_2a, 133.21)]:
        if abs(got - ref) > 0.05:
            raise AssertionError(f"Parity failed {lbl}: {got} vs {ref}")

    # 4. Suite 1: 4-layer waterfall + V2_A incremental bridge + divergence windows
    print("[4/6] Running Suite 1 (Waterfall & Twin Bridge) + Suite 2 (Commodity Episodes)...", flush=True)
    v1b_wf = {
        "V0": _run_pair(w_v0, v0_comp["chan"], b1_cfg, m3_cfg, end_date),
        "V1b_mask": _run_pair(w_v1b_mask, v1b_comp["chan"], b1_cfg, m3_cfg, end_date),
        "OAT_ranks": _run_pair(assemble_world(v1b_comp, ranks_from=v1b_comp, states_from=v0_comp, latch_from=v0_comp, dme_from=v0_comp), v1b_comp["chan"], b1_cfg, m3_cfg, end_date),
        "OAT_states": _run_pair(assemble_world(v1b_comp, ranks_from=v0_comp, states_from=v1b_comp, latch_from=v0_comp, dme_from=v0_comp), v1b_comp["chan"], b1_cfg, m3_cfg, end_date),
        "OAT_latch": _run_pair(assemble_world(v1b_comp, ranks_from=v0_comp, states_from=v0_comp, latch_from=v1b_comp, dme_from=v0_comp), v1b_comp["chan"], b1_cfg, m3_cfg, end_date),
        "OAT_dme": _run_pair(assemble_world(v1b_comp, ranks_from=v0_comp, states_from=v0_comp, latch_from=v0_comp, dme_from=v1b_comp), v1b_comp["chan"], b1_cfg, m3_cfg, end_date),
        "WF_1_ranks": _run_pair(assemble_world(v1b_comp, ranks_from=v1b_comp, states_from=v0_comp, latch_from=v0_comp, dme_from=v0_comp), v1b_comp["chan"], b1_cfg, m3_cfg, end_date),
        "WF_2_states": _run_pair(assemble_world(v1b_comp, ranks_from=v1b_comp, states_from=v1b_comp, latch_from=v0_comp, dme_from=v0_comp), v1b_comp["chan"], b1_cfg, m3_cfg, end_date),
        "WF_3_latch": _run_pair(assemble_world(v1b_comp, ranks_from=v1b_comp, states_from=v1b_comp, latch_from=v1b_comp, dme_from=v0_comp), v1b_comp["chan"], b1_cfg, m3_cfg, end_date),
        "WF_4_full": _run_pair(w_v1b_full, v1b_comp["chan"], b1_cfg, m3_cfg, end_date),
    }

    # V2_A incremental bridge
    v2a_by_code = {str(u["code"]): u for u in u_v2a}
    ov_v2a = cfg_v2a["sector_mapping"]["code_overrides"]

    def _make_swapped(swap_map: Dict[str, str]):
        u_new = []
        cfg_n = copy.deepcopy(cfg_v0)
        ov_n = cfg_n["sector_mapping"]["code_overrides"]
        for u in universe_v0:
            oc = str(u["code"])
            if oc in swap_map:
                nc = swap_map[oc]
                u_new.append(copy.deepcopy(v2a_by_code[nc]))
                ov_n[nc] = ov_v2a.get(nc, cfg_v0["sector_mapping"]["base"][v2a_by_code[nc]["industry"]])
            else:
                u_new.append(copy.deepcopy(u))
        return u_new, cfg_n

    u_tw4, cfg_tw4 = _make_swapped(TWIN_SWAPS_4)
    u_tw5, cfg_tw5 = _make_swapped(TWIN_SWAPS_5)
    u_p8 = [copy.deepcopy(u) for u in universe_v0] + [copy.deepcopy(v2a_by_code[c]) for c in NEW_8_A]
    cfg_p8 = copy.deepcopy(cfg_v0)
    for c in NEW_8_A:
        cfg_p8["sector_mapping"]["code_overrides"][c] = ov_v2a[c]

    tw4_comp = compute_world_components(u_tw4, cfg_tw4, sup_ext)
    tw5_comp = compute_world_components(u_tw5, cfg_tw5, sup_ext)
    p8_comp = compute_world_components(u_p8, cfg_p8, sup_ext)

    v2a_bridge = {
        "V0": v1b_wf["V0"],
        "V0_twins_4": _run_pair(assemble_world(tw4_comp), tw4_comp["chan"], b1_cfg, m3_cfg, end_date),
        "V0_twins_5": _run_pair(assemble_world(tw5_comp), tw5_comp["chan"], b1_cfg, m3_cfg, end_date),
        "V0_plus_new8": _run_pair(assemble_world(p8_comp), p8_comp["chan"], b1_cfg, m3_cfg, end_date),
        "V2A_v0_sig": _run_pair(assemble_world(v2a_comp, states_from=v0_comp, latch_from=v0_comp, dme_from=v0_comp), v2a_comp["chan"], b1_cfg, m3_cfg, end_date),
        "V2A_oat_states": _run_pair(assemble_world(v2a_comp, states_from=v2a_comp, latch_from=v0_comp, dme_from=v0_comp), v2a_comp["chan"], b1_cfg, m3_cfg, end_date),
        "V2A_oat_latch": _run_pair(assemble_world(v2a_comp, states_from=v0_comp, latch_from=v2a_comp, dme_from=v0_comp), v2a_comp["chan"], b1_cfg, m3_cfg, end_date),
        "V2A_oat_dme": _run_pair(assemble_world(v2a_comp, states_from=v0_comp, latch_from=v0_comp, dme_from=v2a_comp), v2a_comp["chan"], b1_cfg, m3_cfg, end_date),
        "V2_A": _run_pair(w_v2a_full, v2a_comp["chan"], b1_cfg, m3_cfg, end_date),
    }

    div_v1b = find_divergence_windows(
        w_v1b_mask, w_v1b_full, v0_comp["prod_latch"], v1b_comp["prod_latch"],
        v1b_comp["chan"], b1_cfg, all_names, end_date,
    )

    # Suite 2: Real-trading commodity episodes
    suite2 = analyze_commodity_episodes(w_v0, v0_comp, v0_comp["chan"], b1_cfg, end_date)
    print(f"  Suite 2: {suite2['summary']}", flush=True)

    # 5. Suite 3: 50-trial Random Leave-3-Out Monte Carlo Jackknife (fork globals!)
    print(f"[5/6] Running Suite 3: {args.jackknife_n}-trial Random Leave-3-Out Jackknife...", flush=True)
    global _G_SUP_EXT, _G_V0_UNIV, _G_V0_CFG, _G_V0_COMP, _G_END_DATE
    _G_SUP_EXT = sup_ext
    _G_V0_UNIV = universe_v0
    _G_V0_CFG = cfg_v0
    _G_V0_COMP = v0_comp
    _G_END_DATE = end_date

    non_d6 = [str(u["code"]) for u in universe_v0 if str(u["code"]) not in sleeve_set]
    rng = np.random.default_rng(42)
    seen_draws: Set[Tuple[str, ...]] = set()
    draws: List[Tuple[str, ...]] = []
    while len(draws) < args.jackknife_n:
        tup = tuple(sorted(rng.choice(non_d6, size=3, replace=False).tolist()))
        if tup not in seen_draws and set(tup) != COMMODITY_FUTURES:
            seen_draws.add(tup)
            draws.append(tup)

    t_jk = time.time()
    with mp.get_context("fork").Pool(processes=args.workers) as pool:
        jk_raw = pool.map(_jackknife_worker, draws, chunksize=2)
    print(f"  Jackknife {len(jk_raw)} trials done in {time.time()-t_jk:.1f}s", flush=True)

    # Compute exact V1b & V0 values for all 5 Jackknife architectures
    def _layer_b1_close(comp, use_l: bool, use_d: bool, mask_v0: bool = False):
        if mask_v0:
            wp = assemble_world(comp, ranks_from=v0_comp, states_from=v0_comp, latch_from=v0_comp, dme_from=v0_comp, use_latch=use_l, use_dme=use_d)
        else:
            wp = assemble_world(comp, use_latch=use_l, use_dme=use_d)
        s = run_simulation(wp, comp["chan"], b1_cfg, exec_mode="close", start_date=START_DATE, end_date=end_date)
        return float(calc_metrics(s["daily_rets"], s["dates"])["total_return_pct"])

    jk_v0 = {
        "Prod_mask": p_v0,
        "Prod_full": p_v0,
        "NoLatch_full": _layer_b1_close(v0_comp, False, True),
        "NoDME_full": _layer_b1_close(v0_comp, True, False),
        "Core_full": _layer_b1_close(v0_comp, False, False),
    }
    jk_v1b = {
        "Prod_mask": p_1bm,
        "Prod_full": p_1bf,
        "NoLatch_full": _layer_b1_close(v1b_comp, False, True),
        "NoDME_full": _layer_b1_close(v1b_comp, True, False),
        "Core_full": _layer_b1_close(v1b_comp, False, False),
    }
    jk_summary = {
        vk: _summarize_dist([x[vk]["ret"] for x in jk_raw], jk_v1b[vk], jk_v0[vk])
        for vk in ("Prod_mask", "Prod_full", "NoLatch_full", "NoDME_full", "Core_full")
    }
    for vk, st in jk_summary.items():
        print(f"  JK {vk:13s} | mean={st['mean']:+6.2f}% std={st['std']:5.1f}pp | p10..p90=[{st['p10']:+.1f},{st['p90']:+.1f}] | V1b={st['v1b_val']:+.1f}%(p{st['v1b_percentile']})", flush=True)

    # Cross-pool layer comparison (V0, V1b_full, V1c_full, V2_A)
    cp_comps = [("V0", v0_comp), ("V1b_full", v1b_comp), ("V1c_full", v1c_comp), ("V2_A", v2a_comp)]
    cross_pool: Dict[str, Dict[str, Any]] = {k: {} for k in ("Prod", "NoLatch", "NoDME", "Core", "Core_M3")}
    for pk, cp in cp_comps:
        cross_pool["Prod"][pk] = _run_pair(assemble_world(cp, use_latch=True, use_dme=True), cp["chan"], b1_cfg, None, end_date)
        cross_pool["NoLatch"][pk] = _run_pair(assemble_world(cp, use_latch=False, use_dme=True), cp["chan"], b1_cfg, None, end_date)
        cross_pool["NoDME"][pk] = _run_pair(assemble_world(cp, use_latch=True, use_dme=False), cp["chan"], b1_cfg, None, end_date)
        core_w = assemble_world(cp, use_latch=False, use_dme=False)
        cross_pool["Core"][pk] = _run_pair(core_w, cp["chan"], b1_cfg, None, end_date)
        cross_pool["Core_M3"][pk] = _run_pair(core_w, cp["chan"], m3_cfg, None, end_date)

    # 6. Suite 4: 1D Parameter Neighborhood Perturbation Plateau Scan (on V0)
    print("[6/6] Running Suite 4: 1D Parameter Neighborhood Plateau Scan...", flush=True)
    plateaus: Dict[str, List[Dict[str, Any]]] = {}

    def _eval_pt(lbl: str, wp: Dict[str, Any], fcfg: FusionCfg, is_prod: bool) -> Dict[str, Any]:
        pr = _run_pair(wp, v0_comp["chan"], fcfg, None, end_date)
        mc = pr["close"]["B1"]
        mo = pr["next_open"]["B1"]
        return {
            "label": lbl,
            "is_prod": is_prod,
            "close_ret": mc["total_return_pct"],
            "close_delta": round(mc["total_return_pct"] - p_v0, 2),
            "close_dd": mc["max_drawdown_pct"],
            "close_sh": mc["sharpe"],
            "open_ret": mo["total_return_pct"],
            "open_sh": mo["sharpe"],
        }

    # z_confirm.k
    plateaus["z_confirm.k（动量确认项）"] = [
        _eval_pt(f"k={k:.2f}", assemble_world(compute_world_components(universe_v0, cfg_v0, sup_ext, z_k=k, fast_skip_states=True), states_from=v0_comp, latch_from=v0_comp, dme_from=v0_comp), b1_cfg, abs(k - 0.02) < 1e-9)
        for k in (0.00, 0.01, 0.02, 0.03, 0.04)
    ]
    # stop_pct & bull_stop_pct
    plateaus["stop_pct / bull_stop_pct（止损阈值）"] = [
        _eval_pt(f"stop={s*100:.0f}%", w_v0, FusionCfg(name=f"s{s}", stop_pct=s, bull_stop_pct=s), abs(s - 0.05) < 1e-9)
        for s in (0.03, 0.04, 0.05, 0.06, 0.07, 0.08)
    ]
    # regime (score_bull_pct, score_bear_pct)
    plateaus["regime 分位阈值（score_bull / score_bear）"] = [
        _eval_pt(f"({sb:.3f},{sr:.3f})", assemble_world(v0_comp, states_from=compute_world_components(universe_v0, cfg_v0, sup_ext, reg_override={"score_bull_pct": sb, "score_bear_pct": sr})), b1_cfg, abs(sb - 0.75) < 1e-9)
        for sb, sr in ((0.70, 0.30), (0.725, 0.275), (0.75, 0.25), (0.775, 0.225), (0.80, 0.20))
    ]
    # regime.confirm_days
    plateaus["regime.confirm_days（状态确认天数）"] = [
        _eval_pt(f"confirm={cd}d", assemble_world(v0_comp, states_from=compute_world_components(universe_v0, cfg_v0, sup_ext, reg_override={"confirm_days": cd})), b1_cfg, cd == 2)
        for cd in (1, 2, 3, 4)
    ]
    # M9a2 sweeps
    m9_rows = [_eval_pt("M9a2=OFF", assemble_world(v0_comp, use_latch=False, use_dme=True), b1_cfg, False)]
    for ct in (-0.03, -0.04, -0.05, -0.06, -0.07):
        lc = compute_world_components(universe_v0, cfg_v0, sup_ext, mc_override={"cur_thr": ct}, fast_skip_states=True)
        m9_rows.append(_eval_pt(f"cur_thr={ct:+.2f}", assemble_world(v0_comp, latch_from=lc), b1_cfg, abs(ct - (-0.05)) < 1e-9))
    for dt in (0.11, 0.13, 0.15, 0.17, 0.19):
        lc = compute_world_components(universe_v0, cfg_v0, sup_ext, mc_override={"drop_thr": dt}, fast_skip_states=True)
        m9_rows.append(_eval_pt(f"drop_thr={dt:.2f}", assemble_world(v0_comp, latch_from=lc), b1_cfg, abs(dt - 0.15) < 1e-9))
    for it in (0.15, 0.20, 0.25, 0.30):
        lc = compute_world_components(universe_v0, cfg_v0, sup_ext, mc_override={"inc_thr": it}, fast_skip_states=True)
        m9_rows.append(_eval_pt(f"inc_thr={it:.2f}", assemble_world(v0_comp, latch_from=lc), b1_cfg, abs(it - 0.20) < 1e-9))
    plateaus["M9a2 主线崩盘锁参数邻域"] = m9_rows

    # DME-2 sweeps
    dm_rows = [_eval_pt("DME-2=OFF", assemble_world(v0_comp, use_latch=True, use_dme=False), b1_cfg, False)]
    for th in (0.06, 0.08, 0.10, 0.12, 0.14):
        dm_rows.append(_eval_pt(f"theta_hi={th:.2f}", assemble_world(v0_comp, dm_override={"theta_hi": th}), b1_cfg, abs(th - 0.10) < 1e-9))
    for tl in (0.00, 0.01, 0.02, 0.03, 0.04):
        dm_rows.append(_eval_pt(f"theta_lo={tl:.2f}", assemble_world(v0_comp, dm_override={"theta_lo": tl}), b1_cfg, abs(tl - 0.02) < 1e-9))
    for cf in (1, 2, 3):
        dm_rows.append(_eval_pt(f"confirm={cf}d", assemble_world(v0_comp, dm_override={"confirm": cf}), b1_cfg, cf == 2))
    plateaus["DME-2 双主线参数邻域"] = dm_rows

    payload = {
        "generated_at_cst": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
        "end_date": end_date,
        "parity": {
            "dual_modes_exact": dm_exact,
            "v0_oct29": p_g0,
            "v0_full": p_v0,
            "v1b_mask": p_1bm,
            "v1b_full": p_1bf,
            "v2_a": p_2a,
        },
        "suite1": {
            "v1b_waterfall": v1b_wf,
            "v2a_bridge": v2a_bridge,
            "latch_events": {
                "V0": v0_comp["latch_events"],
                "V1b_full": v1b_comp["latch_events"],
                "V2_A": v2a_comp["latch_events"],
            },
            "v1b_divergence": div_v1b,
        },
        "suite2_commodities": suite2,
        "suite3_jackknife": jk_summary,
        "suite3_cross_pool_layers": cross_pool,
        "suite4_plateaus": plateaus,
    }

    (out_dir / "etf_overfit_forensics_data.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    (out_dir / "etf_overfit_forensics_report.md").write_text(render_report(payload), encoding="utf-8")
    print(f"DONE in {time.time()-t0:.1f}s -> {out_dir}/etf_overfit_forensics_report.md", flush=True)


if __name__ == "__main__":
    main()
