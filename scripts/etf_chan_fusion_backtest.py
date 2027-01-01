#!/usr/bin/env python3
"""Controlled Fusion Backtest & 3-Fold Expanding WFO:
`ETF-main` (dyn_pct_env + B1, 75 ETFs) × `chan.py` (Zero-Lookahead CChan + ATR Vol Stop + Dynamic 1-3).

Stages:
  A. Extract snapshot & reconstruct exact ETF-main data and causal features
     (qfq via pct_chg, A3 DWT, db4 MODWT variance, z_wavelet, factor ranks,
      regime state machine, M9a2 mainline crash latch, DME-2 dual mainline).
  B. Gate 0 Parity check against official ETF-main Rust replay
     (OLD: +282.64% / -22.88% / 1.427; B1: +334.55% / -18.11% / 1.613;
      179 bull / 660 transition / 327 bear).
  C. Parallelized strict zero-lookahead incremental daily CChan(trigger_step=True)
     + Wilder ATR14 across all 75 ETFs (2020-01-01 ~ 2026-11-03).
  D. Controlled OAT ablation & fusion candidates under BOTH execution modes:
     - `close` (14:57 close proxy, ETF-main primary convention)
     - `next_open` (T+1 next-day open stress boundary, overnight drift + open cost)
  E. Strict 3-fold expanding WFO (2024 / 2025 / 2026) over compact pre-registered grid,
     producing a stitched strictly OOS Fusion curve vs Baseline_B1 OOS.
  F. Write JSON data, Markdown Chinese report, and interactive HTML dark quant dashboard.
"""

from __future__ import annotations

import argparse
import itertools
import json
import math
import multiprocessing as mp
import os
import sys
import tarfile
import tempfile
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
os.environ.setdefault("OMP_NUM_THREADS", "1")

import numpy as np
import pandas as pd
import pywt

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from Chan import CChan  # noqa: E402
from ChanConfig import CChanConfig  # noqa: E402
from Common.CEnum import DATA_FIELD, DATA_SRC, KL_TYPE  # noqa: E402
from Common.CTime import CTime  # noqa: E402
from KLine.KLine_Unit import CKLine_Unit  # noqa: E402

CST = timezone(timedelta(hours=8))

# Exact ETF-main cost model constants
CAP = 200_000.0
COMM = 0.0001
COMM_MIN = 5.0
SLIP = 0.0005

START_DATE = "2022-01-04"
END_DATE = "2026-10-29"
CHAN_WARMUP_DATE = "2020-01-01"

WAVELET = "db4"
WAV_LEVEL = 3
WAV_WINDOW = 128

# Official ETF-main Rust replay benchmarks for Gate 0 parity
RUST_REF = {
    "OLD": {"ret_pct": 282.64, "dd_pct": -22.88, "sharpe": 1.427},
    "B1": {"ret_pct": 334.55, "dd_pct": -18.11, "sharpe": 1.613},
    "states": {"bull": 179, "transition": 660, "bear": 327},
}

FOLDS = [
    ("2024", "2022-01-04", "2023-12-31", "2024-01-01", "2024-12-31"),
    ("2025", "2022-01-04", "2024-12-31", "2025-01-01", "2025-12-31"),
    ("2026", "2022-01-04", "2025-12-31", "2026-01-01", "2026-10-29"),
]

# Key bull episodes documented in ETF-main B1_ATTRIBUTION.md / BULL_STATE_RESEARCH.md
KEY_EPISODES = [
    ("2022-11-07", "2022-11-25", "2022-11 反转段 (B1最好)"),
    ("2023-04-10", "2023-04-21", "2023-04 游戏/传媒段 (B1误杀 -4.68pp)"),
    ("2024-04-29", "2024-05-28", "2024-05 地产/周期段 (B1大救)"),
    ("2025-07-21", "2025-08-25", "2025-07/08 科技/新材料主升"),
    ("2026-08-17", "2026-09-09", "2026-08 长 bull 回撤段 ep44"),
    ("2026-09-23", "2026-10-16", "2026-09 长 bull 回撤段 ep45"),
]


# ---------------------------------------------------------------------------
# Stage A: Exact ETF-main Helpers & Causal Feature Reconstruction
# ---------------------------------------------------------------------------

def cost_of(dw: float, nav: float) -> float:
    if abs(dw) < 1e-12:
        return 0.0
    tv = abs(dw) * nav
    return max(tv * CAP * COMM, COMM_MIN) / CAP + tv * SLIP


def rolling_mean(values: np.ndarray, window: int, min_periods: int) -> np.ndarray:
    n = len(values)
    out = np.full(n, np.nan, dtype=np.float64)
    s, c = 0.0, 0
    need = min(min_periods, max(window, 1))
    for i in range(n):
        v = values[i]
        if not np.isnan(v):
            s += v
            c += 1
        if i >= window:
            old = values[i - window]
            if not np.isnan(old):
                s -= old
                c -= 1
        if c >= need:
            out[i] = s / c
    return out


def ewm_span_adjusted(values: np.ndarray, span: int) -> np.ndarray:
    alpha = 2.0 / (span + 1.0)
    out = np.full(len(values), np.nan, dtype=np.float64)
    weighted, denominator = 0.0, 0.0
    for i, v in enumerate(values):
        if np.isfinite(v):
            weighted = alpha * v + (1.0 - alpha) * weighted
            denominator = alpha + (1.0 - alpha) * denominator
            out[i] = weighted / denominator
    return out


def pct_rank(values: np.ndarray) -> np.ndarray:
    out = np.full(len(values), np.nan, dtype=np.float64)
    ok = np.isfinite(values)
    total = int(ok.sum())
    if total == 0:
        return out
    idx = np.flatnonzero(ok)
    order = np.argsort(values[idx], kind="mergesort")
    sv = values[idx][order]
    i = 0
    while i < total:
        j = i
        while j + 1 < total and sv[j + 1] == sv[i]:
            j += 1
        pct = ((i + 1) + (j + 1)) / 2.0 / total
        out[idx[order[i : j + 1]]] = pct
        i = j + 1
    return out


def _median(values: List[float] | np.ndarray) -> float:
    v = np.asarray(values, dtype=np.float64)
    v = v[np.isfinite(v)]
    if len(v) == 0:
        return float("nan")
    v = np.sort(v)
    return float(v[len(v) // 2]) if len(v) % 2 else float((v[len(v) // 2 - 1] + v[len(v) // 2]) / 2.0)


def _sample_std(values: np.ndarray | List[float]) -> float:
    v = np.asarray(values, dtype=np.float64)
    v = v[np.isfinite(v)]
    if len(v) < 2:
        return float("nan")
    mean = v.mean()
    return float(np.sqrt(np.sum((v - mean) ** 2) / (len(v) - 1)))


def _rank_of_last(values: np.ndarray) -> float:
    ok = values[np.isfinite(values)]
    if len(ok) == 0 or not np.isfinite(values[-1]):
        return float("nan")
    last = values[-1]
    less = int(np.sum(ok < last))
    equal = int(np.sum(ok == last))
    return (less + (equal + 1.0) / 2.0) / len(ok)


def _lagged_hist_rank(values: np.ndarray, i: int, window: int, min_periods: int) -> float:
    if i == 0:
        return float("nan")
    sample = values[max(i - window, 0) : i]
    if int(np.isfinite(sample).sum()) < min_periods:
        return float("nan")
    return _rank_of_last(sample)


def _current_hist_rank(values: np.ndarray, i: int, window: int, min_periods: int) -> float:
    sample = values[max(i + 1 - window, 0) : i + 1]
    if int(np.isfinite(sample).sum()) < min_periods:
        return float("nan")
    return _rank_of_last(sample)


def _backward_adjust(g: pd.DataFrame) -> pd.DataFrame:
    """Exact ETF-main forward adjustment (前复权) using authoritative pct_chg."""
    n = len(g)
    if n < 2 or "pct_chg" not in g:
        return g
    close = g["close"].to_numpy(dtype=np.float64)
    pct = g["pct_chg"].to_numpy(dtype=np.float64)
    if not np.isfinite(pct).any():
        return g
    adj_close = np.empty(n, dtype=np.float64)
    adj_close[-1] = close[-1]
    for i in range(n - 2, -1, -1):
        nxt = adj_close[i + 1]
        pc = pct[i + 1]
        if np.isfinite(pc):
            eff_ret = float(pc) / 100.0
        else:
            p0, p1 = close[i], close[i + 1]
            if np.isfinite(p0) and np.isfinite(p1) and p0 > 0.0:
                eff_ret = p1 / p0 - 1.0
            else:
                adj_close[i] = nxt
                continue
        denom = 1.0 + eff_ret
        adj_close[i] = nxt / denom if abs(denom) > 1e-12 else nxt

    ratio = np.where(
        np.isfinite(close) & (close > 0.0),
        adj_close / np.where(close > 0.0, close, 1.0),
        1.0,
    )
    out = g.copy()
    for col in ("open", "high", "low"):
        out[col] = out[col].to_numpy(dtype=np.float64) * ratio
    out["close"] = adj_close
    return out


def load_raw_snapshot(root_dir: Path) -> Tuple[List[dict], dict, Dict[str, pd.DataFrame], List[str]]:
    cfg = json.loads((root_dir / "config/dyn_pct_env_production.json").read_text(encoding="utf-8"))
    universe = json.loads((root_dir / "config/etf_rotation_universe.json").read_text(encoding="utf-8"))
    codes = {str(x["code"]) for x in universe}

    data_dir = root_dir / "data/processed/etf"
    frames = []
    for year in range(2015, 2027):
        p = data_dir / f"etf_{year}_ohlcva.csv"
        if not p.exists():
            continue
        hdr = pd.read_csv(p, nrows=0)
        usecols = ["date", "code", "open", "high", "low", "close", "vol", "amount"]
        has_pc = "pct_chg" in hdr.columns
        if has_pc:
            usecols.append("pct_chg")
        df = pd.read_csv(p, usecols=usecols, dtype={"code": str})
        if not has_pc:
            df["pct_chg"] = np.nan
        df = df[df["code"].isin(codes)]
        frames.append(df)

    combined = pd.concat(frames, ignore_index=True)
    combined["date"] = pd.to_datetime(combined["date"])
    combined = combined.sort_values(["code", "date"]).drop_duplicates(subset=["code", "date"], keep="last")

    prices: Dict[str, pd.DataFrame] = {}
    for code, grp in combined.groupby("code"):
        prices[str(code)] = _backward_adjust(grp.set_index("date").sort_index())

    cal = pd.read_csv(root_dir / "data/processed/exchange_trading_calendar.csv")
    calendar = [str(d) for d in cal.loc[cal.is_trading_day.eq(1), "calendar_date"]]
    return universe, cfg, prices, calendar


def _periodic_filter(values: np.ndarray, filt: np.ndarray, step: int) -> np.ndarray:
    out = np.zeros_like(values, dtype=np.float64)
    for lag, w in enumerate(filt):
        out += float(w) * np.roll(values, lag * step)
    return out


def _wavelet_worker(args: Tuple[int, str, np.ndarray]) -> Tuple[int, np.ndarray, np.ndarray]:
    """Compute causal A3 (DWT) and MODWT total_variance on an ETF's own bar sequence."""
    j, _code, c = args
    n = len(c)
    a3_out = np.full(n, np.nan, dtype=np.float64)
    modwt_out = np.full(n, np.nan, dtype=np.float64)
    if n < WAV_WINDOW:
        return j, a3_out, modwt_out

    w = pywt.Wavelet(WAVELET)
    dec_hi = np.asarray(w.dec_hi, dtype=np.float64)
    dec_lo = np.asarray(w.dec_lo, dtype=np.float64)
    support = (w.dec_len - 1) * (2 ** WAV_LEVEL - 1) + 1
    left = min(WAV_WINDOW // 2, support - 1)
    if WAV_WINDOW - 2 * left <= 0:
        left = max(WAV_WINDOW // 4, 1)
    right = WAV_WINDOW - left

    # Precompute scale/step
    step_scales = [(2 ** (lv - 1), math.sqrt(2.0 ** lv)) for lv in range(1, WAV_LEVEL + 1)]
    zeros_template = None

    for i in range(WAV_WINDOW - 1, n):
        win = c[i - WAV_WINDOW + 1 : i + 1]
        if not np.all(np.isfinite(win)) or np.any(win <= 0.0):
            continue
        x = np.log(win / win[0])
        # 1) DWT A3 component (symmetric)
        coeffs = pywt.wavedec(x, WAVELET, level=WAV_LEVEL, mode="symmetric")
        if zeros_template is None:
            zeros_template = [np.zeros_like(arr) for arr in coeffs]
        isolated = [coeffs[0]] + zeros_template[1:]
        rec = pywt.waverec(isolated, WAVELET, mode="symmetric")[:WAV_WINDOW]
        val_a3 = float(rec[-1])
        if math.isfinite(val_a3):
            a3_out[i] = val_a3

        # 2) Explicit periodic MODWT level-3 variance on effective slice [left:right]
        cur = x.copy()
        tot_var = 0.0
        for step, scale in step_scales:
            det = _periodic_filter(cur, dec_hi, step) / scale
            cur = _periodic_filter(cur, dec_lo, step) / scale
            seg = det[left:right]
            if len(seg) > 1:
                v = float(np.var(seg, ddof=1))
                if math.isfinite(v):
                    tot_var += v
        seg_a = cur[left:right]
        if len(seg_a) > 1:
            va = float(np.var(seg_a, ddof=1))
            if math.isfinite(va):
                tot_var += va
        modwt_out[i] = tot_var

    return j, a3_out, modwt_out


def compute_z_wavelet_grid(close_m: np.ndarray) -> np.ndarray:
    """Exact update_chaodi_center.py on global date grid (no forward-fill)."""
    n, m = close_m.shape
    z_out = np.full((n, m), np.nan, dtype=np.float64)
    reg_w = 60
    filt = np.asarray(pywt.Wavelet("db4").dec_lo, dtype=np.float64)
    filt = filt / filt.sum()
    flen = len(filt)  # 8
    x = np.arange(reg_w, dtype=np.float64)
    xm = float(x.mean())
    xc = x - xm
    denom = float(np.dot(xc, xc))

    for j in range(m):
        v = close_m[:, j]
        zr = np.full(n, np.nan, dtype=np.float64)
        for i in range(reg_w, n):
            cur = v[i]
            hist = v[i - reg_w : i]
            if (not np.isfinite(cur)) or cur <= 0.0 or (not np.all(np.isfinite(hist))) or np.any(hist <= 0.0):
                continue
            y = np.log(hist)
            ym = float(y.mean())
            b = float(np.dot(xc, y - ym) / denom)
            a = ym - b * xm
            resid = y - (a + b * x)
            s = float(np.sqrt(np.dot(resid, resid) / (reg_w - 2)))
            if (not np.isfinite(s)) or s <= 1e-8:
                continue
            c_pred = a + b * reg_w
            zr[i] = (math.log(cur) - c_pred) / s
        for i in range(flen - 1, n):
            win = zr[i - flen + 1 : i + 1]
            if np.all(np.isfinite(win)):
                z_out[i, j] = float(np.dot(filt, win))
    return z_out


def build_etf_main_world(
    universe: List[dict],
    cfg: dict,
    prices: Dict[str, pd.DataFrame],
    calendar: List[str],
    workers: int,
) -> Dict[str, Any]:
    codes = [str(x["code"]) for x in universe]
    names = [str(x["name"]) for x in universe]
    all_dates = sorted({d.strftime("%Y-%m-%d") for f in prices.values() for d in f.index})
    n, m = len(all_dates), len(codes)
    date_pos = {d: i for i, d in enumerate(all_dates)}

    close_m = np.full((n, m), np.nan, dtype=np.float64)
    open_m = np.full((n, m), np.nan, dtype=np.float64)
    high_m = np.full((n, m), np.nan, dtype=np.float64)
    low_m = np.full((n, m), np.nan, dtype=np.float64)
    first_valid = np.full(m, -1, dtype=np.int32)

    # Map ETF bar arrays
    own_idx_list: List[Tuple[int, np.ndarray, np.ndarray]] = []
    for j, c in enumerate(codes):
        f = prices.get(c)
        if f is None or f.empty:
            continue
        pos = np.array([date_pos[d.strftime("%Y-%m-%d")] for d in f.index], dtype=np.int32)
        c_arr = f["close"].to_numpy(dtype=np.float64)
        close_m[pos, j] = c_arr
        open_m[pos, j] = f["open"].to_numpy(dtype=np.float64)
        high_m[pos, j] = f["high"].to_numpy(dtype=np.float64)
        low_m[pos, j] = f["low"].to_numpy(dtype=np.float64)
        fv = np.flatnonzero(np.isfinite(close_m[:, j]))
        if len(fv):
            first_valid[j] = int(fv[0])
        own_idx_list.append((j, pos, c_arr))

    # Weekly rebalance calendar mask
    cal_pos = {d: i for i, d in enumerate(calendar)}
    weekly = np.zeros(n, dtype=bool)
    for i, d in enumerate(all_dates):
        k = cal_pos.get(d)
        if k is None or k + 1 >= len(calendar):
            raise RuntimeError(f"Trading calendar missing next day after {d}")
        weekly[i] = pd.Timestamp(d).isocalendar()[:2] != pd.Timestamp(calendar[k + 1]).isocalendar()[:2]

    # Parallel causal A3 & MODWT variance on each ETF's own bar sequence
    t0 = time.time()
    a3_m = np.full((n, m), np.nan, dtype=np.float64)
    modwt_m = np.full((n, m), np.nan, dtype=np.float64)
    tasks = [(j, codes[j], c_arr) for j, _, c_arr in own_idx_list]
    pos_by_j = {j: pos for j, pos, _ in own_idx_list}
    with mp.Pool(processes=workers) as pool:
        for j, a3_own, mod_own in pool.map(_wavelet_worker, tasks, chunksize=1):
            pos = pos_by_j[j]
            a3_m[pos, j] = a3_own
            modwt_m[pos, j] = mod_own
    print(f"  [A] Wavelet A3 + MODWT done for {len(tasks)} ETFs in {time.time()-t0:.1f}s", flush=True)

    # z_wavelet on global date grid
    t1 = time.time()
    z_m = compute_z_wavelet_grid(close_m)
    print(f"  [A] z_wavelet grid done in {time.time()-t1:.1f}s", flush=True)

    # Factor ranks (exact rebuild_ranks.py / rust build_factor_ranks)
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
    categories = [overrides.get(u["code"], base_map[u["industry"]]) for u in universe]

    # Regime state machine (exact p1p2_engine.py / rust build_global_rows + build_history)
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

    # M9a2 mainline crash latch & DME-2 dual mainline (exact rust/src/dyn_pct_env.rs)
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

    # DME-2 dual series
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

    # Exact DME-2 state machine (rust lines 1277-1344)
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
    return {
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


# ---------------------------------------------------------------------------
# Stage C: Strict Zero-Lookahead Incremental CChan + ATR14 for All 75 ETFs
# ---------------------------------------------------------------------------

def _chan_worker(
    args: Tuple[int, str, List[str], np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]
) -> Tuple[int, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Run bar-by-bar CChan(trigger_step=True) + Wilder ATR14 on one ETF."""
    j, code, dates_j, op, hi, lo, cl, vol = args
    ln = len(dates_j)
    atr14_pct = np.full(ln, np.nan, dtype=np.float64)
    zs_pos = np.full(ln, 2, dtype=np.int8)       # 2=none, 1=above_ZG, 0=inside, -1=below_ZD
    bi_dir = np.zeros(ln, dtype=np.int8)         # 1=up, -1=down, 0=none
    seg_dir = np.zeros(ln, dtype=np.int8)
    div_bear = np.zeros(ln, dtype=bool)
    div_bull = np.zeros(ln, dtype=bool)
    bsp_side = np.zeros(ln, dtype=np.int8)       # 1=buy, -1=sell, 0=none
    bsp_age = np.full(ln, 999, dtype=np.int16)
    chan_score = np.zeros(ln, dtype=np.float64)

    if ln == 0:
        return j, atr14_pct, zs_pos, bi_dir, seg_dir, div_bear, div_bull, bsp_side, bsp_age, chan_score

    conf = CChanConfig({
        "trigger_step": True,
        "bi_strict": True,
        "print_warning": False,
        "zs_combine": True,
    })
    chan = CChan(code=code, data_src=DATA_SRC.CSV, lv_list=[KL_TYPE.K_DAY], config=conf)

    wilder_atr = np.nan
    prev_c = np.nan
    tr_init: List[float] = []

    for idx in range(ln):
        d_s = dates_j[idx]
        yr, mo, dy = int(d_s[:4]), int(d_s[5:7]), int(d_s[8:10])
        o = float(op[idx])
        c = float(cl[idx])
        h = max(float(hi[idx]), o, c)
        l = min(float(lo[idx]), o, c)
        v = float(vol[idx]) if np.isfinite(vol[idx]) else 0.0

        # Wilder ATR14
        if np.isfinite(prev_c):
            tr = max(h - l, abs(h - prev_c), abs(l - prev_c))
        else:
            tr = h - l
        if len(tr_init) < 14:
            tr_init.append(tr)
            wilder_atr = sum(tr_init) / len(tr_init)
        else:
            wilder_atr = (wilder_atr * 13.0 + tr) / 14.0
        if c > 0.0 and np.isfinite(wilder_atr):
            atr14_pct[idx] = wilder_atr / c
        prev_c = c

        klu = CKLine_Unit(
            {
                DATA_FIELD.FIELD_TIME: CTime(yr, mo, dy, 0, 0, auto=True),
                DATA_FIELD.FIELD_OPEN: o,
                DATA_FIELD.FIELD_HIGH: h,
                DATA_FIELD.FIELD_LOW: l,
                DATA_FIELD.FIELD_CLOSE: c,
                DATA_FIELD.FIELD_VOLUME: v,
            },
            autofix=True,
        )
        klu.set_idx(idx)
        chan.trigger_load({KL_TYPE.K_DAY: [klu]})

        kd = chan.kl_datas[KL_TYPE.K_DAY]
        bi_list = kd.bi_list
        seg_list = kd.seg_list
        zs_list = kd.zs_list

        bd = 0
        dbear = False
        dbull = False
        if len(bi_list) >= 1:
            lb = bi_list[-1]
            bd = 1 if lb.is_up() else -1
            if len(bi_list) >= 3:
                prev_same = bi_list[-3]
                if prev_same.is_up() == lb.is_up():
                    try:
                        a_cur = abs(float(lb.Cal_MACD_area()))
                        a_prev = abs(float(prev_same.Cal_MACD_area()))
                        if a_prev > 1e-9:
                            if lb.is_up() and lb.get_end_val() > prev_same.get_end_val() and a_cur < 0.72 * a_prev:
                                dbear = True
                            elif (not lb.is_up()) and lb.get_end_val() < prev_same.get_end_val() and a_cur < 0.75 * a_prev:
                                dbull = True
                    except Exception:
                        pass

        sd_ = 0
        if len(seg_list) >= 1:
            sd_ = 1 if seg_list[-1].is_up() else -1

        zp = 2
        if len(zs_list) >= 1:
            lz = zs_list[-1]
            if c > float(lz.high):
                zp = 1
            elif c < float(lz.low):
                zp = -1
            else:
                zp = 0

        bs = 0
        ba = 999
        bsp_all = kd.bs_point_lst.getSortedBspList()
        if bsp_all:
            bp = bsp_all[-1]
            bs = 1 if bp.is_buy else -1
            ba = int(idx - bp.klu.idx)

        # Normalized causal Chan structural score in [-1.0, +1.0]
        sc = 0.0
        if zp == 1:
            sc += 0.45
        elif zp == -1:
            sc -= 0.45
        if sd_ == 1:
            sc += 0.25
        elif sd_ == -1:
            sc -= 0.25
        if bd == 1:
            sc += 0.15
        elif bd == -1:
            sc -= 0.15
        if ba <= 12:
            sc += 0.25 * bs
        if dbull:
            sc += 0.20
        if dbear:
            sc -= 0.20
        sc = max(-1.0, min(1.0, sc))

        zs_pos[idx] = zp
        bi_dir[idx] = bd
        seg_dir[idx] = sd_
        div_bear[idx] = dbear
        div_bull[idx] = dbull
        bsp_side[idx] = bs
        bsp_age[idx] = min(ba, 999)
        chan_score[idx] = sc

    return j, atr14_pct, zs_pos, bi_dir, seg_dir, div_bear, div_bull, bsp_side, bsp_age, chan_score


def compute_all_chan_features(
    world: Dict[str, Any],
    prices: Dict[str, pd.DataFrame],
    workers: int,
) -> Dict[str, np.ndarray]:
    dates = world["dates"]
    codes = world["codes"]
    n, m = len(dates), len(codes)
    date_pos = {d: i for i, d in enumerate(dates)}

    atr14_pct = np.full((n, m), np.nan, dtype=np.float64)
    zs_pos = np.full((n, m), 2, dtype=np.int8)
    bi_dir = np.zeros((n, m), dtype=np.int8)
    seg_dir = np.zeros((n, m), dtype=np.int8)
    div_bear = np.zeros((n, m), dtype=bool)
    div_bull = np.zeros((n, m), dtype=bool)
    bsp_side = np.zeros((n, m), dtype=np.int8)
    bsp_age = np.full((n, m), 999, dtype=np.int16)
    chan_score = np.zeros((n, m), dtype=np.float64)

    tasks = []
    pos_map: Dict[int, np.ndarray] = {}
    for j, c in enumerate(codes):
        f = prices.get(c)
        if f is None or f.empty:
            continue
        f_sub = f[f.index >= pd.Timestamp(CHAN_WARMUP_DATE)]
        if f_sub.empty:
            continue
        ds = [d.strftime("%Y-%m-%d") for d in f_sub.index]
        pos = np.array([date_pos[d] for d in ds], dtype=np.int32)
        pos_map[j] = pos
        tasks.append((
            j,
            c,
            ds,
            f_sub["open"].to_numpy(dtype=np.float64),
            f_sub["high"].to_numpy(dtype=np.float64),
            f_sub["low"].to_numpy(dtype=np.float64),
            f_sub["close"].to_numpy(dtype=np.float64),
            f_sub["vol"].to_numpy(dtype=np.float64),
        ))

    t0 = time.time()
    with mp.Pool(processes=workers) as pool:
        for res in pool.map(_chan_worker, tasks, chunksize=1):
            j, a14, zp, bd, sd_, dbr, dbl, bs, ba, sc = res
            p = pos_map[j]
            atr14_pct[p, j] = a14
            zs_pos[p, j] = zp
            bi_dir[p, j] = bd
            seg_dir[p, j] = sd_
            div_bear[p, j] = dbr
            div_bull[p, j] = dbl
            bsp_side[p, j] = bs
            bsp_age[p, j] = ba
            chan_score[p, j] = sc
    print(f"  [C] Incremental CChan(trigger_step=True) + ATR14 done for {len(tasks)} ETFs in {time.time()-t0:.1f}s", flush=True)

    bull_shield = (zs_pos == 1) & (~div_bear) & ~((bsp_side == -1) & (bsp_age <= 8))
    bear_warn = ((bsp_side == -1) & (bsp_age <= 5)) | div_bear | ((zs_pos == -1) & (bi_dir == -1))
    broken_down = (zs_pos == -1) & (seg_dir == -1) & ~((bsp_side == 1) & (bsp_age <= 10)) & (~div_bull)

    return {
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
    }


# ---------------------------------------------------------------------------
# Stage D: Unified Parameterized Simulator (`close` + `next_open`)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class FusionCfg:
    name: str
    # B1 controls
    use_b1_tiers: bool = True
    bull_stop_pct: Optional[float] = 0.05
    bull_stop_min_age: int = 3
    bull_no_reentry: bool = True
    stop_pct: float = 0.05
    # Plugin P1: Chan Entry
    chan_veto: bool = False
    w_chan: float = 0.0
    # Plugin P2: Chan + ATR Adaptive Stop / Age Extend
    stop_mode: str = "fixed_b1"   # "fixed_b1" | "bull_adapt" | "all_adapt" | "bull_adapt_ext"
    # Plugin P3: Dynamic 1-3 Concentration
    conc_mode: str = "eq3"        # "eq3" | "score_w" | "dyn_1to3"


def _tier_scale(age: int, extended: bool = False) -> float:
    if extended:
        if age <= 5:
            return 1.0
        if age <= 10:
            return 0.8
        return 0.5
    if age <= 5:
        return 1.0
    if age <= 10:
        return 0.6
    return 0.3


def _adaptive_stop_thr(
    base_thr: float,
    j: int,
    i: int,
    chan: Dict[str, np.ndarray],
) -> float:
    if chan["bull_shield"][i, j]:
        atr = chan["atr14_pct"][i, j]
        if np.isfinite(atr):
            return min(0.085, max(0.05, 2.5 * float(atr)))
        return 0.065
    if chan["bear_warn"][i, j]:
        return 0.03
    return base_thr


def _select_portfolio(
    i: int,
    world: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    state: str,
    mode: str,
    fcfg: FusionCfg,
) -> Dict[int, float]:
    """Select ETF indices & raw unscaled weights (sum=1.0, or 0.65 when dyn_1to3 k=1)."""
    m = len(world["codes"])
    fv = world["first_valid"]
    pit = world["pit"]
    sleeve_mask = world["sleeve_mask"]
    e = world["ewm_rank"][i]
    d = world["def_rank"][i]
    cs = chan["chan_score"][i]

    if mode == "cash":
        return {}

    blend = {"bull": 1.0, "transition": 0.5, "bear": 0.0}[state]
    eligible = (fv >= 0) & (i >= fv + pit)

    if mode == "growth":
        score = e.copy()
        eligible = eligible & (~sleeve_mask) & np.isfinite(e)
    elif mode == "defense":
        score = d.copy()
        eligible = eligible & sleeve_mask & np.isfinite(d)
    else:  # prod
        score = blend * e + (1.0 - blend) * d
        eligible = eligible & np.isfinite(e) & np.isfinite(d)

    # Plugin P1a: Veto broken daily Chan downtrend in prod/growth (keep fallback if <3 remain)
    if fcfg.chan_veto and mode in ("prod", "growth"):
        cand_veto = eligible & (~chan["broken_down"][i])
        if int(cand_veto.sum()) >= 3:
            eligible = cand_veto

    # Plugin P1b: Chan structural resonance tilt in prod/growth
    if fcfg.w_chan > 0.0 and mode in ("prod", "growth"):
        score = score + fcfg.w_chan * cs

    cand = np.flatnonzero(eligible & np.isfinite(score))
    if len(cand) == 0:
        return {}
    order = cand[np.argsort(-score[cand], kind="mergesort")][:3]
    k = len(order)

    # Plugin P3: Weighting / Dynamic 1-3 concentration
    if fcfg.conc_mode == "eq3" or mode == "defense" or k == 1:
        return {int(j): 1.0 / k for j in order}

    if fcfg.conc_mode == "score_w":
        raw_ws = []
        for j in order:
            sc_j = float(score[j])
            ch_j = float(cs[j])
            w_j = max(0.05, sc_j - 0.65) * (1.0 + 0.25 * max(ch_j, 0.0))
            raw_ws.append(w_j)
        tot = sum(raw_ws) or 1.0
        ws = [min(0.55, w / tot) for w in raw_ws]
        tot2 = sum(ws) or 1.0
        # Re-normalize capped residual proportionally onto uncapped slots (preserve <=0.55)
        ws = [w / tot2 for w in ws]
        if max(ws) > 0.55:
            capped = [min(0.55, w) for w in ws]
            rem = 1.0 - sum(capped)
            free_idx = [idx for idx, w in enumerate(capped) if w < 0.55 - 1e-9]
            if free_idx:
                for idx in free_idx:
                    capped[idx] += rem / len(free_idx)
            ws = capped
        return {int(j): float(w) for j, w in zip(order, ws)}

    if fcfg.conc_mode == "dyn_1to3":
        s_vals = [float(score[j]) for j in order]
        c_vals = [float(cs[j]) for j in order]
        kept = [int(order[0])]
        # Keep slot 2 only if close to leader
        if k >= 2 and s_vals[1] >= s_vals[0] - 0.06:
            kept.append(int(order[1]))
            # Keep slot 3 only if close to leader AND non-negative Chan score
            if k >= 3 and s_vals[2] >= s_vals[0] - 0.04 and c_vals[2] >= 0.0:
                kept.append(int(order[2]))
        if len(kept) == 1:
            return {kept[0]: 0.65}  # 65% single high-conviction leader + 35% cash
        return {j: 1.0 / len(kept) for j in kept}

    return {int(j): 1.0 / k for j in order}


def run_simulation(
    world: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    fcfg: FusionCfg,
    exec_mode: str = "close",
    start_date: str = START_DATE,
    end_date: str = END_DATE,
    record_stops: bool = False,
) -> Dict[str, Any]:
    dates = world["dates"]
    codes = world["codes"]
    close = world["close"]
    open_ = world["open"]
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

    sim_dates: List[str] = []
    nav_series: List[float] = []
    daily_rets: List[float] = []
    cost_sum = 0.0
    turnover_sum = 0.0
    slot_counts = {1: 0, 2: 0, 3: 0}
    stop_events: List[Dict[str, Any]] = []
    state_list: List[str] = []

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

        # In next_open mode, apply yesterday's pending decision at TODAY's open first
        if exec_mode == "next_open":
            pv_nav = nav
            if i == s_idx:
                # Day 0: buy at open? Actually in ETF-main next_open_exec, signal at i=s_idx fills at s_idx+1 open.
                # To keep identical date span [s_idx..e_idx], record day s_idx as cash before first open fill.
                step_nav = nav
                step_ret = 0.0
            else:
                tgt_exec = pending_target if pending_target is not None else prev_w
                # Overnight move on old held weights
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
            nav_series.append(round(nav, 6))
            daily_rets.append(step_ret)
            state_list.append(state)

            # Decide at close of day i for day i+1 OPEN
            # Note: use the un-drifted target slot memory for non-rebalance stops
            if due:
                raw_t = _select_portfolio(i, world, chan, state, mode, fcfg)
                if raw_t:
                    slot_counts[len(raw_t)] = slot_counts.get(len(raw_t), 0) + 1
                target = {codes[j]: wt for j, wt in raw_t.items()}
                if state == "bull" and target and fcfg.use_b1_tiers:
                    for c in list(target.keys()):
                        ext = (fcfg.stop_mode == "bull_adapt_ext") and bool(chan["bull_shield"][i, ci[c]])
                        sc = _tier_scale(bull_age, extended=ext)
                        target[c] *= sc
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
                    base_thr = fcfg.bull_stop_pct if (state == "bull" and fcfg.bull_stop_pct is not None) else fcfg.stop_pct
                    if fcfg.stop_mode == "all_adapt" or (state == "bull" and fcfg.stop_mode in ("bull_adapt", "bull_adapt_ext")):
                        thr = _adaptive_stop_thr(base_thr, j, i, chan)
                    else:
                        thr = base_thr
                    if c in prev_w and pk is not None and np.isfinite(lo) and lo < pk * (1.0 - thr):
                        exits.append((c, thr))
                for c, _thr in exits:
                    target.pop(c, None)
                    peaks.pop(c, None)
                    if state == "bull":
                        bull_stopped.add(c)
                    changed = True
            peaks = {c: v for c, v in peaks.items() if c in target}
            pending_target = target if changed else None
            prev_state = state
            prev_mode = mode
            continue

        # === `close` execution mode (14:57 close proxy, exact match to b2_engine.py / Rust B1) ===
        if due:
            raw_t = _select_portfolio(i, world, chan, state, mode, fcfg)
            if raw_t:
                slot_counts[len(raw_t)] = slot_counts.get(len(raw_t), 0) + 1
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
                if fcfg.stop_mode == "all_adapt" or (state == "bull" and fcfg.stop_mode in ("bull_adapt", "bull_adapt_ext")):
                    thr = _adaptive_stop_thr(base_thr, j, i, chan)
                else:
                    thr = base_thr
                if c in prev_w and pk is not None and np.isfinite(lo) and lo < pk * (1.0 - thr):
                    exits.append((c, thr, cl, j))
            for c, thr, cl, j in exits:
                if record_stops:
                    rec: Dict[str, Any] = {
                        "date": d,
                        "code": c,
                        "state": state,
                        "age": bull_age,
                        "thr_pct": round(thr * 100.0, 2),
                        "zs_pos": int(chan["zs_pos"][i, j]),
                        "bull_shield": bool(chan["bull_shield"][i, j]),
                        "bear_warn": bool(chan["bear_warn"][i, j]),
                    }
                    for h in (5, 10, 20):
                        if i + h < n and np.isfinite(close[i + h, j]) and np.isfinite(cl) and cl > 0:
                            rec[f"fwd{h}_pct"] = round((close[i + h, j] / cl - 1.0) * 100.0, 2)
                    stop_events.append(rec)
                target.pop(c, None)
                peaks.pop(c, None)
                if state == "bull":
                    bull_stopped.add(c)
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
        nav_series.append(round(nav, 6))
        daily_rets.append((nav / pv - 1.0) if pv > 0 else 0.0)
        state_list.append(state)

    return {
        "dates": sim_dates,
        "nav_series": nav_series,
        "daily_rets": daily_rets,
        "cost_sum": cost_sum,
        "turnover_sum": turnover_sum,
        "slot_counts": slot_counts,
        "stop_events": stop_events,
        "states": state_list,
    }


def calc_metrics(daily_rets: List[float], dates: List[str], cost_sum: float = 0.0, turnover_sum: float = 0.0) -> Dict[str, Any]:
    r = np.asarray(daily_rets, dtype=np.float64)
    nav = np.cumprod(1.0 + r)
    peak = np.maximum.accumulate(nav)
    dd = nav / peak - 1.0
    total_ret = float(nav[-1] - 1.0)
    years = max(len(r) / 252.0, 0.01)
    cagr = float(nav[-1] ** (1.0 / years) - 1.0) if nav[-1] > 0 else -1.0
    sd = float(np.std(r, ddof=1)) if len(r) > 1 else 0.0
    sharpe = float(r.mean() / sd * math.sqrt(252.0)) if sd > 0 else 0.0
    max_dd = float(dd.min())
    calmar = float(total_ret / abs(max_dd)) if max_dd < 0 else 0.0

    # Yearly breakdown
    yr_rets: Dict[str, float] = {}
    cur_y = ""
    y_acc = 1.0
    for d, rv in zip(dates, daily_rets):
        y = d[:4]
        if y != cur_y:
            if cur_y:
                yr_rets[cur_y] = round((y_acc - 1.0) * 100.0, 2)
            cur_y = y
            y_acc = 1.0
        y_acc *= (1.0 + rv)
    if cur_y:
        yr_rets[cur_y] = round((y_acc - 1.0) * 100.0, 2)

    return {
        "total_return_pct": round(total_ret * 100.0, 2),
        "cagr_pct": round(cagr * 100.0, 2),
        "max_drawdown_pct": round(max_dd * 100.0, 2),
        "ann_vol_pct": round(sd * math.sqrt(252.0) * 100.0, 2),
        "sharpe": round(sharpe, 3),
        "calmar": round(calmar, 2),
        "total_cost_pct": round(cost_sum * 100.0, 2),
        "ann_turnover_x": round(turnover_sum / years, 1),
        "yearly_returns_pct": yr_rets,
        "dd_series": [round(float(x) * 100.0, 2) for x in dd],
    }


def slice_metrics(daily_rets: List[float], dates: List[str], s: str, e: str) -> Dict[str, Any]:
    rs = [rv for d, rv in zip(dates, daily_rets) if s <= d <= e]
    ds = [d for d in dates if s <= d <= e]
    if not rs:
        return {}
    return calc_metrics(rs, ds)


# ---------------------------------------------------------------------------
# Stage E: Strict 3-Fold Expanding WFO
# ---------------------------------------------------------------------------

def run_expanding_wfo(
    world: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    exec_mode: str,
    b1_sim: Dict[str, Any],
) -> Dict[str, Any]:
    grid: List[FusionCfg] = []
    for veto, wc, sm, cm in itertools.product(
        (False, True),
        (0.0, 0.04, 0.08),
        ("fixed_b1", "bull_adapt", "all_adapt"),
        ("eq3", "score_w"),
    ):
        lbl = f"v{int(veto)}_wc{int(wc*100)}_{sm}_{cm}"
        grid.append(FusionCfg(name=lbl, chan_veto=veto, w_chan=wc, stop_mode=sm, conc_mode=cm))
    # Also include 6 dynamic 1-3 focused candidates
    for veto, wc, sm in itertools.product((False, True), (0.0, 0.04), ("fixed_b1", "bull_adapt")):
        lbl = f"v{int(veto)}_wc{int(wc*100)}_{sm}_dyn1to3"
        grid.append(FusionCfg(name=lbl, chan_veto=veto, w_chan=wc, stop_mode=sm, conc_mode="dyn_1to3"))

    print(f"  [E] Running {exec_mode} WFO across {len(grid)} pre-registered candidates x 3 folds...", flush=True)
    sim_cache: Dict[str, Dict[str, Any]] = {}
    for g in grid:
        sim_cache[g.name] = run_simulation(world, chan, g, exec_mode=exec_mode)

    dates = b1_sim["dates"]
    b1_rets = b1_sim["daily_rets"]

    fold_rows = []
    stitched_rets: List[float] = []
    stitched_b1_rets: List[float] = []
    stitched_dates: List[str] = []

    for fname, tr_s, tr_e, te_s, te_e in FOLDS:
        b1_tr = slice_metrics(b1_rets, dates, tr_s, tr_e)
        floor_dd = b1_tr["max_drawdown_pct"] - 2.5
        best_cfg = None
        best_cal = -1e9
        best_tr = None

        for g in grid:
            sc = sim_cache[g.name]
            tr_m = slice_metrics(sc["daily_rets"], dates, tr_s, tr_e)
            if not tr_m or tr_m["max_drawdown_pct"] < floor_dd:
                continue
            if tr_m["calmar"] > best_cal:
                best_cal = tr_m["calmar"]
                best_cfg = g
                best_tr = tr_m

        if best_cfg is None:
            best_cfg = FusionCfg(name="fallback_B1")
            best_tr = b1_tr
            best_sc = b1_sim
        else:
            best_sc = sim_cache[best_cfg.name]

        te_f = slice_metrics(best_sc["daily_rets"], dates, te_s, te_e)
        te_b = slice_metrics(b1_rets, dates, te_s, te_e)

        for d, rf, rb in zip(dates, best_sc["daily_rets"], b1_rets):
            if te_s <= d <= te_e:
                stitched_dates.append(d)
                stitched_rets.append(rf)
                stitched_b1_rets.append(rb)

        fold_rows.append({
            "fold": fname,
            "chosen": best_cfg.name,
            "params": {
                "chan_veto": best_cfg.chan_veto,
                "w_chan": best_cfg.w_chan,
                "stop_mode": best_cfg.stop_mode,
                "conc_mode": best_cfg.conc_mode,
            },
            "train_ret_pct": best_tr["total_return_pct"],
            "train_dd_pct": best_tr["max_drawdown_pct"],
            "train_calmar": best_tr["calmar"],
            "b1_test_ret_pct": te_b["total_return_pct"],
            "b1_test_dd_pct": te_b["max_drawdown_pct"],
            "b1_test_sharpe": te_b["sharpe"],
            "fusion_test_ret_pct": te_f["total_return_pct"],
            "fusion_test_dd_pct": te_f["max_drawdown_pct"],
            "fusion_test_sharpe": te_f["sharpe"],
            "delta_ret_pp": round(te_f["total_return_pct"] - te_b["total_return_pct"], 2),
            "delta_dd_pp": round(te_f["max_drawdown_pct"] - te_b["max_drawdown_pct"], 2),
            "delta_sharpe": round(te_f["sharpe"] - te_b["sharpe"], 3),
        })

    oos_fusion_m = calc_metrics(stitched_rets, stitched_dates)
    oos_b1_m = calc_metrics(stitched_b1_rets, stitched_dates)
    oos_fusion_nav = [round(float(x), 6) for x in np.cumprod(1.0 + np.asarray(stitched_rets))]
    oos_b1_nav = [round(float(x), 6) for x in np.cumprod(1.0 + np.asarray(stitched_b1_rets))]

    wins_ret = sum(1 for r in fold_rows if r["delta_ret_pp"] > 0)
    wins_sh = sum(1 for r in fold_rows if r["delta_sharpe"] > 0)
    wins_dd = sum(1 for r in fold_rows if r["delta_dd_pp"] > 0)

    return {
        "grid_size": len(grid),
        "folds": fold_rows,
        "folds_won_ret": wins_ret,
        "folds_won_sharpe": wins_sh,
        "folds_won_dd": wins_dd,
        "oos_dates": stitched_dates,
        "oos_b1": oos_b1_m,
        "oos_fusion": oos_fusion_m,
        "oos_b1_nav": oos_b1_nav,
        "oos_fusion_nav": oos_fusion_nav,
        "delta_oos_ret_pp": round(oos_fusion_m["total_return_pct"] - oos_b1_m["total_return_pct"], 2),
        "delta_oos_dd_pp": round(oos_fusion_m["max_drawdown_pct"] - oos_b1_m["max_drawdown_pct"], 2),
        "delta_oos_sharpe": round(oos_fusion_m["sharpe"] - oos_b1_m["sharpe"], 3),
    }


# ---------------------------------------------------------------------------
# Stage F: Markdown Report & Interactive HTML Dark Quant Dashboard
# ---------------------------------------------------------------------------

def render_markdown_report(payload: Dict[str, Any]) -> str:
    parity = payload["gate0_parity"]
    close_m = payload["modes"]["close"]["metrics"]
    open_m = payload["modes"]["next_open"]["metrics"]
    wfo_c = payload["modes"]["close"]["wfo"]
    wfo_o = payload["modes"]["next_open"]["wfo"]
    ep_rows = payload["episodes"]
    stop_attr = payload["stop_attribution"]

    lines = [
        "# `ETF-main (dyn_pct_env + B1)` × `chan.py` 缠论/波动率/动态1–3 融合回测与 WFO 实证报告",
        "",
        f"- **生成时间（CST）**：{payload['generated_at_cst']}",
        f"- **回测区间**：`{START_DATE}` ~ `{END_DATE}`（**{payload['trading_days']}** 个交易日，复用 `ETF-main` 原版 **75 只 ETF** 与 `pct_chg` 前复权快照）",
        "- **严苛验证协议**：① Gate 0 精确对齐官方 Rust replay；② 单变量 OAT 消融实验；③ 三折 **expanding WFO（2024/2025/2026）** 严格样本外拼接；④ **双执行口径**（`14:57 close` 主口径 + `T+1 next_open` 压力边界）。",
        "",
        "---",
        "",
        "## 一、Gate 0 复现校验（对齐 `ETF-main` 官方 Rust B1 Replay）",
        "",
        "| 校验项 | 官方 Rust 参考 | 本次 Python 复现 | 误差 | 结论 |",
        "| --- | ---: | ---: | ---: | --- |",
        f"| `OLD`（无 B1）总收益 | `{RUST_REF['OLD']['ret_pct']:+.2f}%` | `{parity['old_ret_pct']:+.2f}%` | `{parity['old_diff_pp']:+.2f}pp` | `{parity['status']}` |",
        f"| `B1`（现生产）总收益 | `{RUST_REF['B1']['ret_pct']:+.2f}%` | `{parity['b1_ret_pct']:+.2f}%` | `{parity['b1_diff_pp']:+.2f}pp` | `{parity['status']}` |",
        f"| `B1` 最大回撤 / Sharpe | `{RUST_REF['B1']['dd_pct']:.2f}%` / `{RUST_REF['B1']['sharpe']:.3f}` | `{parity['b1_dd_pct']:.2f}%` / `{parity['b1_sharpe']:.3f}` | — | — |",
        f"| 状态日数 (`bull/trans/bear`) | `179 / 660 / 327` | `{parity['state_counts']['bull']} / {parity['state_counts']['transition']} / {parity['state_counts']['bear']}` | — | — |",
        "",
        "---",
        "",
        "## 二、核心结论：单变量消融（OAT）全样本表现（`14:57 close` 主口径）",
        "",
        "| 模型 | 累计收益 | vs B1 Δ收益 | 最大回撤 | Sharpe | Calmar | 成本损耗 | 2022 | 2023 | 2024 | 2025 | 2026 |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    b1_ret = close_m["Baseline_B1"]["total_return_pct"]
    order = [
        ("Baseline_OLD", "Baseline_OLD（无B1）"),
        ("Baseline_B1", "**Baseline_B1（现生产基准）**"),
        ("P1a_ChanVeto", "P1a: 缠论破位入场否决"),
        ("P1b_ChanTilt", "P1b: 缠论结构共振加分(+0.05)"),
        ("P1c_VetoTilt", "P1c: 缠论否决+加分"),
        ("P2a_BullAdaptive", "P2a: bull期 缠论×ATR自适应止损"),
        ("P2b_AllAdaptive", "P2b: 全状态 缠论×ATR自适应止损"),
        ("P2c_ChanAgeExtend", "P2c: bull盾牌延缓段龄衰减+止损"),
        ("P3a_ScoreWeight", "P3a: Top3置信度+缠论倾斜加权"),
        ("P3b_Dynamic1to3", "P3b: 动态 1–3 聚焦（宁缺毋滥）"),
        ("Fusion_Safe", "Fusion_Safe（P1c + P2a）"),
        ("Fusion_Full", "Fusion_Full（P1c + P2a + P3b）"),
    ]
    for k, lbl in order:
        if k not in close_m:
            continue
        m = close_m[k]
        yr = m["yearly_returns_pct"]
        dr = m["total_return_pct"] - b1_ret
        lines.append(
            f"| {lbl} | `{m['total_return_pct']:+.2f}%` | `{dr:+.2f}pp` | `{m['max_drawdown_pct']:.2f}%` | "
            f"`{m['sharpe']:.3f}` | `{m['calmar']:.2f}` | `-{m['total_cost_pct']:.1f}%` | "
            f"`{yr.get('2022',0):+.1f}%` | `{yr.get('2023',0):+.1f}%` | `{yr.get('2024',0):+.1f}%` | "
            f"`{yr.get('2025',0):+.1f}%` | `{yr.get('2026',0):+.1f}%` |"
        )

    lines += [
        "",
        "### 动态 1–3 聚焦（`P3b_Dynamic1to3`）调仓槽位分布",
        f"- `close` 口径下调仓日选中主题数：**1 只 {payload['slot_dist_p3b'].get('1', 0)} 次 / 2 只 {payload['slot_dist_p3b'].get('2', 0)} 次 / 3 只 {payload['slot_dist_p3b'].get('3', 0)} 次**。",
        "",
        "---",
        "",
        "## 三、压力边界：`T+1 next_open` 开盘执行对比",
        "",
        "| 模型 | `next_open` 累计收益 | vs B1 Δ收益 | 最大回撤 | Sharpe | Calmar | 成本损耗 |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    b1_o = open_m["Baseline_B1"]["total_return_pct"]
    for k, lbl in order:
        if k not in open_m:
            continue
        m = open_m[k]
        dr = m["total_return_pct"] - b1_o
        lines.append(
            f"| {lbl} | `{m['total_return_pct']:+.2f}%` | `{dr:+.2f}pp` | `{m['max_drawdown_pct']:.2f}%` | "
            f"`{m['sharpe']:.3f}` | `{m['calmar']:.2f}` | `-{m['total_cost_pct']:.1f}%` |"
        )

    lines += [
        "",
        "---",
        "",
        "## 四、决定性裁判：三折严格 Expanding WFO（`2024 / 2025 / 2026` 样本外）",
        "",
        f"### 4.1 `14:57 close` 主口径 WFO（网格大小：{wfo_c['grid_size']} 组）",
        "",
        "| Fold | 训练期选中参数 | B1 测试收益 | 融合测试收益 | Δ收益 | B1 回撤 | 融合回撤 | B1 Sharpe | 融合 Sharpe | ΔSharpe |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for r in wfo_c["folds"]:
        lines.append(
            f"| `{r['fold']}` | `{r['chosen']}` | `{r['b1_test_ret_pct']:+.2f}%` | `{r['fusion_test_ret_pct']:+.2f}%` | "
            f"`{r['delta_ret_pp']:+.2f}pp` | `{r['b1_test_dd_pct']:.2f}%` | `{r['fusion_test_dd_pct']:.2f}%` | "
            f"`{r['b1_test_sharpe']:.3f}` | `{r['fusion_test_sharpe']:.3f}` | `{r['delta_sharpe']:+.3f}` |"
        )
    lines += [
        "",
        f"- **拼接样本外（2024-01 ~ 2026-10）**：`B1` **`{wfo_c['oos_b1']['total_return_pct']:+.2f}%`** / 回撤 `{wfo_c['oos_b1']['max_drawdown_pct']:.2f}%` / Sharpe `{wfo_c['oos_b1']['sharpe']:.3f}` / Calmar `{wfo_c['oos_b1']['calmar']:.2f}`",
        f"- **融合 WFO-OOS**：**`{wfo_c['oos_fusion']['total_return_pct']:+.2f}%`**（**`{wfo_c['delta_oos_ret_pp']:+.2f}pp`**）/ 回撤 `{wfo_c['oos_fusion']['max_drawdown_pct']:.2f}%`（`{wfo_c['delta_oos_dd_pp']:+.2f}pp`）/ Sharpe **`{wfo_c['oos_fusion']['sharpe']:.3f}`**（`{wfo_c['delta_oos_sharpe']:+.3f}`）/ Calmar **`{wfo_c['oos_fusion']['calmar']:.2f}`**",
        f"- **逐折胜率**：收益胜 **{wfo_c['folds_won_ret']}/3** · Sharpe 胜 **{wfo_c['folds_won_sharpe']}/3** · 回撤改善 **{wfo_c['folds_won_dd']}/3**",
        "",
        f"### 4.2 `T+1 next_open` 压力口径 WFO",
        "",
        f"- **拼接样本外（2024-01 ~ 2026-10）**：`B1` **`{wfo_o['oos_b1']['total_return_pct']:+.2f}%`** / 回撤 `{wfo_o['oos_b1']['max_drawdown_pct']:.2f}%` / Sharpe `{wfo_o['oos_b1']['sharpe']:.3f}`",
        f"- **融合 WFO-OOS**：**`{wfo_o['oos_fusion']['total_return_pct']:+.2f}%`**（**`{wfo_o['delta_oos_ret_pp']:+.2f}pp`**）/ 回撤 `{wfo_o['oos_fusion']['max_drawdown_pct']:.2f}%`（`{wfo_o['delta_oos_dd_pp']:+.2f}pp`）/ Sharpe **`{wfo_o['oos_fusion']['sharpe']:.3f}`**（`{wfo_o['delta_oos_sharpe']:+.3f}`）",
        f"- **逐折胜率**：收益胜 **{wfo_o['folds_won_ret']}/3** · Sharpe 胜 **{wfo_o['folds_won_sharpe']}/3** · 回撤改善 **{wfo_o['folds_won_dd']}/3**",
        "",
        "---",
        "",
        "## 五、关键历史 Bull 段拆解（`B1` vs `P2a_BullAdaptive` vs `Fusion_Safe`）",
        "",
        "| 区间 | 说明 | B1 段收益 | P2a(自适应止损) | ΔP2a | Fusion_Safe | ΔSafe |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for er in ep_rows:
        lines.append(
            f"| `{er['start']}~{er['end']}` | {er['label']} | `{er['b1_pct']:+.2f}%` | `{er['p2a_pct']:+.2f}%` | "
            f"`{er['d_p2a_pp']:+.2f}pp` | `{er['safe_pct']:+.2f}%` | `{er['d_safe_pp']:+.2f}pp` |"
        )

    lines += [
        "",
        "### 止损事件归因（`bull` 期 `B1` vs `P2a_BullAdaptive`）",
        f"- `Baseline_B1` bull 止损次数：**{stop_attr['b1_bull_stops']}** 笔（卖出后 10日均值 `{stop_attr['b1_fwd10_avg']:+.2f}%` / 20日均值 `{stop_attr['b1_fwd20_avg']:+.2f}%`）",
        f"- `P2a_BullAdaptive` bull 止损次数：**{stop_attr['p2a_bull_stops']}** 笔（卖出后 10日均值 `{stop_attr['p2a_fwd10_avg']:+.2f}%` / 20日均值 `{stop_attr['p2a_fwd20_avg']:+.2f}%`）",
        "",
        "> **诚实边界说明**：① 沿用 `ETF-main` 原版 75 只存活 ETF 快照，存在已知的 ~8pp 非 PIT 生存者偏差（但所有对比模型共享完全相同的标的池，因此相对增量公平无偏）；② 大模型研报负向过滤不可用历史记忆作弊回测，需自 2027 起以影子盘单独检验。",
    ]
    return "\n".join(lines) + "\n"


def render_html_dashboard(payload: Dict[str, Any]) -> str:
    embed = {
        "meta": {
            "generated_at": payload["generated_at_cst"],
            "start_date": START_DATE,
            "end_date": END_DATE,
            "trading_days": payload["trading_days"],
        },
        "gate0": payload["gate0_parity"],
        "modes": {
            em: {
                "dates": mdata["dates"],
                "navs": mdata["navs"],
                "metrics": mdata["metrics"],
                "wfo": {
                    k: v for k, v in mdata["wfo"].items()
                },
            }
            for em, mdata in payload["modes"].items()
        },
        "episodes": payload["episodes"],
        "slot_dist_p3b": payload["slot_dist_p3b"],
    }
    json_str = json.dumps(embed, ensure_ascii=False).replace("</script>", "<\\/script>")

    return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>ETF-main × chan.py 融合回测与 WFO 实证看板</title>
<style>
  :root {{
    --bg: #0b1120; --panel: #111827; --panel2: #1e293b; --border: #263248;
    --text: #e2e8f0; --muted: #94a3b8; --green: #22c55e; --red: #ef4444;
    --amber: #f59e0b; --cyan: #38bdf8; --purple: #a855f7; --pink: #ec4899;
  }}
  * {{ box-sizing: border-box; margin: 0; padding: 0; }}
  body {{ background: var(--bg); color: var(--text); font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif; line-height: 1.5; padding: 16px; }}
  .wrap {{ max-width: 1380px; margin: 0 auto; display: flex; flex-direction: column; gap: 14px; }}
  .header {{ background: linear-gradient(135deg, #0f172a, #172554); border: 1px solid var(--border); border-radius: 14px; padding: 16px 20px; display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px; }}
  .header h1 {{ font-size: 19px; font-weight: 700; color: #f8fafc; }}
  .header .sub {{ font-size: 12px; color: var(--muted); margin-top: 4px; }}
  .controls {{ display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }}
  .btn {{ background: var(--panel2); color: var(--text); border: 1px solid var(--border); border-radius: 8px; padding: 5px 12px; font-size: 12px; cursor: pointer; }}
  .btn.active, .btn:hover {{ background: rgba(56,189,248,0.18); border-color: var(--cyan); color: #fff; }}
  .pill {{ display: inline-flex; padding: 3px 9px; border-radius: 999px; font-size: 11.5px; font-weight: 600; background: rgba(34,197,94,0.14); color: var(--green); border: 1px solid rgba(34,197,94,0.35); }}
  .kpi-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: 10px; }}
  .kpi {{ background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 12px 14px; }}
  .kpi .lbl {{ font-size: 12px; color: var(--muted); }}
  .kpi .val {{ font-size: 22px; font-weight: 800; margin-top: 3px; font-variant-numeric: tabular-nums; }}
  .kpi .delta {{ font-size: 11.5px; margin-top: 3px; color: var(--muted); }}
  .pos {{ color: var(--green); }} .neg {{ color: var(--red); }} .warn {{ color: var(--amber); }}
  .card {{ background: var(--panel); border: 1px solid var(--border); border-radius: 14px; padding: 14px 16px; }}
  .card-head {{ display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 8px; margin-bottom: 10px; }}
  .card-title {{ font-size: 14.5px; font-weight: 700; color: #f1f5f9; }}
  canvas {{ width: 100%; display: block; border-radius: 8px; background: #090f1d; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 12px; font-variant-numeric: tabular-nums; }}
  th, td {{ padding: 7px 9px; border-bottom: 1px solid rgba(148,163,184,0.12); text-align: right; }}
  th:first-child, td:first-child {{ text-align: left; }}
  th {{ color: var(--muted); font-weight: 600; background: rgba(15,23,42,0.6); position: sticky; top: 0; }}
  tr.hl-base {{ background: rgba(148,163,184,0.10); font-weight: 700; }}
  tr.hl-win {{ background: rgba(56,189,248,0.10); font-weight: 700; }}
  .two-col {{ display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }}
  @media (max-width: 960px) {{ .two-col {{ grid-template-columns: 1fr; }} }}
  .legend {{ display: flex; flex-wrap: wrap; gap: 12px; font-size: 11.5px; margin-bottom: 8px; }}
  .leg-item {{ display: inline-flex; align-items: center; gap: 5px; cursor: pointer; user-select: none; }}
  .leg-dot {{ width: 10px; height: 10px; border-radius: 3px; }}
</style>
</head>
<body>
<div class="wrap">
  <div class="header">
    <div>
      <h1>ETF-main (`dyn_pct_env + B1`) × `chan.py` 融合回测与 WFO 实证看板</h1>
      <div class="sub" id="metaSub"></div>
    </div>
    <div class="controls">
      <span class="pill" id="parityPill"></span>
      <button class="btn active" id="btnClose" onclick="setExec('close')">14:57 Close 主口径</button>
      <button class="btn" id="btnOpen" onclick="setExec('next_open')">T+1 Next Open 压力口径</button>
    </div>
  </div>

  <div class="kpi-grid" id="kpiGrid"></div>

  <div class="card">
    <div class="card-head">
      <div class="card-title">一、全样本净值与水下回撤（75 只 ETF · 2022–2026.10）</div>
      <div class="controls">
        <button class="btn active" id="btnLin" onclick="setScale('linear')">线性坐标</button>
        <button class="btn" id="btnLog" onclick="setScale('log')">对数坐标</button>
      </div>
    </div>
    <div class="legend" id="navLegend"></div>
    <canvas id="navCanvas" height="310"></canvas>
    <div style="height:8px"></div>
    <canvas id="ddCanvas" height="130"></canvas>
  </div>

  <div class="two-col">
    <div class="card">
      <div class="card-head"><div class="card-title">二、三折 Expanding WFO 样本外净值（2024–2026.10）</div></div>
      <canvas id="wfoCanvas" height="230"></canvas>
      <div style="overflow-x:auto;margin-top:10px"><table id="wfoTable"></table></div>
    </div>
    <div class="card">
      <div class="card-head"><div class="card-title">三、逐年收益对比（Baseline B1 vs 最佳融合）</div></div>
      <canvas id="yrCanvas" height="230"></canvas>
      <div style="overflow-x:auto;margin-top:10px"><table id="epTable"></table></div>
    </div>
  </div>

  <div class="card">
    <div class="card-head">
      <div class="card-title">四、单变量消融（OAT）全量指标表</div>
      <div style="font-size:12px;color:#94a3b8" id="slotSub"></div>
    </div>
    <div style="overflow-x:auto"><table id="oatTable"></table></div>
  </div>
</div>

<script>
const DATA = {json_str};

const SERIES = [
  {{ key: "Baseline_B1", label: "Baseline B1 (现生产)", color: "#94a3b8", w: 2.3, dash: [6, 4] }},
  {{ key: "P1c_VetoTilt", label: "P1c: 缠论入场否决+加分", color: "#a855f7", w: 1.6 }},
  {{ key: "P2a_BullAdaptive", label: "P2a: bull 缠论×ATR止损", color: "#22c55e", w: 2.0 }},
  {{ key: "P3b_Dynamic1to3", label: "P3b: 动态1-3聚焦", color: "#f59e0b", w: 1.7 }},
  {{ key: "Fusion_Safe", label: "Fusion_Safe (P1c+P2a)", color: "#38bdf8", w: 2.4 }},
  {{ key: "Fusion_Full", label: "Fusion_Full (P1c+P2a+P3b)", color: "#ec4899", w: 2.0 }},
];

let execMode = "close";
let scaleMode = "linear";
let hidden = new Set(["P1c_VetoTilt", "P3b_Dynamic1to3"]);

function fmtPct(v) {{
  return `<span class="${{v >= 0 ? 'pos' : 'neg'}}">${{v >= 0 ? '+' : ''}}${{Number(v).toFixed(2)}}%</span>`;
}}
function fmtDelta(v, suf="pp") {{
  return `<span class="${{v >= 0 ? 'pos' : 'neg'}}">${{v >= 0 ? '+' : ''}}${{Number(v).toFixed(2)}}${{suf}}</span>`;
}}

function setExec(m) {{
  execMode = m;
  document.getElementById("btnClose").classList.toggle("active", m === "close");
  document.getElementById("btnOpen").classList.toggle("active", m === "next_open");
  renderAll();
}}
function setScale(s) {{
  scaleMode = s;
  document.getElementById("btnLin").classList.toggle("active", s === "linear");
  document.getElementById("btnLog").classList.toggle("active", s === "log");
  renderNavDD();
}}
function toggleSer(k) {{
  if (hidden.has(k)) hidden.delete(k); else hidden.add(k);
  renderAll();
}}

function renderAll() {{
  const md = DATA.modes[execMode];
  const m = md.metrics;
  const b1 = m["Baseline_B1"];
  const wfo = md.wfo;
  const sd = DATA.slot_dist_p3b || {{}};
  document.getElementById("metaSub").textContent =
    `区间: ${{DATA.meta.start_date}} ~ ${{DATA.meta.end_date}} (${{DATA.meta.trading_days}} 交易日) · 75 ETF · 口径: ${{execMode === 'close' ? '14:57 Close' : 'T+1 Next Open'}} · 生成: ${{DATA.meta.generated_at}} CST`;
  document.getElementById("parityPill").textContent =
    `Gate 0: B1 ${{DATA.gate0.b1_ret_pct >= 0 ? '+' : ''}}${{DATA.gate0.b1_ret_pct.toFixed(2)}}% (误差 ${{DATA.gate0.b1_diff_pp >= 0 ? '+' : ''}}${{DATA.gate0.b1_diff_pp.toFixed(2)}}pp)`;
  document.getElementById("slotSub").textContent =
    `P3b 动态 1-3 调仓分布 — 1只: ${{sd['1']||0}}次 / 2只: ${{sd['2']||0}}次 / 3只: ${{sd['3']||0}}次`;

  // Find best non-baseline by total return
  let bestKey = "Fusion_Safe";
  Object.keys(m).forEach(k => {{
    if (k.startsWith("Baseline")) return;
    if (m[k].total_return_pct > m[bestKey].total_return_pct) bestKey = k;
  }});
  const bestM = m[bestKey];

  const kpis = [
    {{ lbl: "Baseline B1 收益", val: `${{b1.total_return_pct>=0?'+':''}}${{b1.total_return_pct.toFixed(2)}}%`, cls: "", sub: `回撤 ${{b1.max_drawdown_pct.toFixed(2)}}% · Sharpe ${{b1.sharpe.toFixed(3)}}` }},
    {{ lbl: `最佳插件 (${{bestKey}})`, val: `${{bestM.total_return_pct>=0?'+':''}}${{bestM.total_return_pct.toFixed(2)}}%`, cls: bestM.total_return_pct > b1.total_return_pct ? "pos" : "warn", sub: `相对 B1 ${{(bestM.total_return_pct - b1.total_return_pct)>=0?'+':''}}${{(bestM.total_return_pct - b1.total_return_pct).toFixed(2)}}pp · Sharpe ${{bestM.sharpe.toFixed(3)}}` }},
    {{ lbl: "WFO 样本外 (2024–26.10)", val: `${{wfo.oos_fusion.total_return_pct>=0?'+':''}}${{wfo.oos_fusion.total_return_pct.toFixed(2)}}%`, cls: wfo.delta_oos_ret_pp > 0 ? "pos" : "neg", sub: `B1 OOS: ${{wfo.oos_b1.total_return_pct>=0?'+':''}}${{wfo.oos_b1.total_return_pct.toFixed(2)}}% · Δ ${{wfo.delta_oos_ret_pp>=0?'+':''}}${{wfo.delta_oos_ret_pp.toFixed(2)}}pp` }},
    {{ lbl: "WFO 样本外回撤 / Sharpe", val: `${{wfo.oos_fusion.max_drawdown_pct.toFixed(2)}}% / ${{wfo.oos_fusion.sharpe.toFixed(3)}}`, cls: wfo.delta_oos_sharpe > 0 ? "pos" : "warn", sub: `B1 OOS: ${{wfo.oos_b1.max_drawdown_pct.toFixed(2)}}% / ${{wfo.oos_b1.sharpe.toFixed(3)}}` }},
    {{ lbl: "WFO 逐折胜率", val: `收益 ${{wfo.folds_won_ret}}/3 · Sharpe ${{wfo.folds_won_sharpe}}/3`, cls: wfo.folds_won_ret >= 2 ? "pos" : "warn", sub: `回撤改善 ${{wfo.folds_won_dd}}/3 · 网格 ${{wfo.grid_size}} 组` }},
  ];
  document.getElementById("kpiGrid").innerHTML = kpis.map(k =>
    `<div class="kpi"><div class="lbl">${{k.lbl}}</div><div class="val ${{k.cls}}">${{k.val}}</div><div class="delta">${{k.sub}}</div></div>`
  ).join("");

  document.getElementById("navLegend").innerHTML = SERIES.map(s =>
    `<div class="leg-item" onclick="toggleSer('${{s.key}}')" style="opacity:${{hidden.has(s.key)?0.35:1}}"><span class="leg-dot" style="background:${{s.color}}"></span><span>${{s.label}}</span></div>`
  ).join("");

  // OAT Table
  const names = [
    ["Baseline_OLD", "Baseline_OLD (无B1)"],
    ["Baseline_B1", "Baseline_B1 (现生产基准)"],
    ["P1a_ChanVeto", "P1a: 缠论破位入场否决"],
    ["P1b_ChanTilt", "P1b: 缠论结构共振加分"],
    ["P1c_VetoTilt", "P1c: 缠论否决+加分"],
    ["P2a_BullAdaptive", "P2a: bull 缠论×ATR止损"],
    ["P2b_AllAdaptive", "P2b: 全状态 缠论×ATR止损"],
    ["P2c_ChanAgeExtend", "P2c: bull盾牌延缓衰减+止损"],
    ["P3a_ScoreWeight", "P3a: Top3置信度倾斜加权"],
    ["P3b_Dynamic1to3", "P3b: 动态1-3聚焦"],
    ["Fusion_Safe", "Fusion_Safe (P1c+P2a)"],
    ["Fusion_Full", "Fusion_Full (P1c+P2a+P3b)"],
  ];
  const oatRows = names.filter(([k]) => m[k]).map(([k, lbl]) => {{
    const x = m[k];
    const cls = k === "Baseline_B1" ? "hl-base" : (k === bestKey ? "hl-win" : "");
    return `<tr class="${{cls}}"><td>${{lbl}}</td><td>${{fmtPct(x.total_return_pct)}}</td><td>${{fmtDelta(x.total_return_pct - b1.total_return_pct)}}</td><td class="neg">${{x.max_drawdown_pct.toFixed(2)}}%</td><td>${{x.sharpe.toFixed(3)}}</td><td>${{x.calmar.toFixed(2)}}</td><td>-${{x.total_cost_pct.toFixed(1)}}%</td><td>${{fmtPct(x.yearly_returns_pct["2022"]||0)}}</td><td>${{fmtPct(x.yearly_returns_pct["2023"]||0)}}</td><td>${{fmtPct(x.yearly_returns_pct["2024"]||0)}}</td><td>${{fmtPct(x.yearly_returns_pct["2025"]||0)}}</td><td>${{fmtPct(x.yearly_returns_pct["2026"]||0)}}</td></tr>`;
  }}).join("");
  document.getElementById("oatTable").innerHTML =
    `<thead><tr><th>模型</th><th>累计收益</th><th>Δ收益 vs B1</th><th>最大回撤</th><th>Sharpe</th><th>Calmar</th><th>成本</th><th>2022</th><th>2023</th><th>2024</th><th>2025</th><th>2026</th></tr></thead><tbody>${{oatRows}}</tbody>`;

  // WFO Table
  const wRows = wfo.folds.map(f => `<tr><td><strong>${{f.fold}}</strong></td><td style="text-align:left"><code>${{f.chosen}}</code></td><td>${{fmtPct(f.b1_test_ret_pct)}}</td><td>${{fmtPct(f.fusion_test_ret_pct)}}</td><td>${{fmtDelta(f.delta_ret_pp)}}</td><td class="neg">${{f.b1_test_dd_pct.toFixed(2)}}%</td><td class="neg">${{f.fusion_test_dd_pct.toFixed(2)}}%</td><td>${{f.delta_sharpe>=0?'+':''}}${{f.delta_sharpe.toFixed(3)}}</td></tr>`).join("");
  document.getElementById("wfoTable").innerHTML =
    `<thead><tr><th>Fold</th><th style="text-align:left">选中参数</th><th>B1 OOS</th><th>融合 OOS</th><th>Δ收益</th><th>B1 回撤</th><th>融合回撤</th><th>ΔSharpe</th></tr></thead><tbody>${{wRows}}</tbody>`;

  // Episode table
  const eRows = (DATA.episodes || []).map(e => `<tr><td style="text-align:left">${{e.label}}</td><td>${{fmtPct(e.b1_pct)}}</td><td>${{fmtPct(e.p2a_pct)}}</td><td>${{fmtDelta(e.d_p2a_pp)}}</td><td>${{fmtDelta(e.d_safe_pp)}}</td></tr>`).join("");
  document.getElementById("epTable").innerHTML =
    `<thead><tr><th style="text-align:left">关键 Bull 段</th><th>B1</th><th>P2a</th><th>ΔP2a</th><th>ΔSafe</th></tr></thead><tbody>${{eRows}}</tbody>`;

  renderNavDD();
  renderWfoChart();
  renderYrChart(bestKey);
}}

function renderLinePair(canvas, dates, linesArr, isDD) {{
  const dpr = window.devicePixelRatio || 1;
  const W = canvas.clientWidth || 600, H = parseInt(canvas.getAttribute("height"), 10) || 240;
  canvas.width = W * dpr; canvas.height = H * dpr;
  const ctx = canvas.getContext("2d"); ctx.scale(dpr, dpr);
  const pad = {{ l: 52, r: 14, t: 14, b: 22 }};
  const cw = W - pad.l - pad.r, ch = H - pad.t - pad.b;
  const N = dates.length;
  let ymin = Infinity, ymax = -Infinity;
  linesArr.forEach(s => s.arr.forEach(v => {{
    const yv = (!isDD && scaleMode === "log") ? Math.log(Math.max(v, 0.1)) : v;
    if (yv < ymin) ymin = yv; if (yv > ymax) ymax = yv;
  }}));
  if (isDD) {{ ymax = 0; ymin = Math.min(ymin, -5); }}
  const yp = (ymax - ymin) * 0.08 || 0.1;
  if (!isDD) {{ ymin -= yp; ymax += yp; }} else {{ ymin -= 2; }}
  const xOf = i => pad.l + (i / Math.max(N - 1, 1)) * cw;
  const yOf = v => {{
    const yv = (!isDD && scaleMode === "log") ? Math.log(Math.max(v, 0.1)) : v;
    return pad.t + ch - ((yv - ymin) / (ymax - ymin)) * ch;
  }};
  ctx.clearRect(0, 0, W, H);
  ctx.strokeStyle = "rgba(148,163,184,0.12)"; ctx.font = "10.5px monospace"; ctx.fillStyle = "#94a3b8";
  for (let g = 0; g <= 4; g++) {{
    const yv = ymin + (ymax - ymin) * (g / 4);
    const py = pad.t + ch - (g / 4) * ch;
    ctx.beginPath(); ctx.moveTo(pad.l, py); ctx.lineTo(W - pad.r, py); ctx.stroke();
    const lbl = isDD ? (yv.toFixed(0) + "%") : ((scaleMode === "log" ? Math.exp(yv) : yv).toFixed(2));
    ctx.fillText(lbl, 6, py + 4);
  }}
  let ly = "";
  for (let i = 0; i < N; i++) {{
    const y = dates[i].slice(0, 4);
    if (y !== ly) {{
      const px = xOf(i);
      ctx.beginPath(); ctx.moveTo(px, pad.t); ctx.lineTo(px, pad.t + ch); ctx.stroke();
      ctx.fillText(y, px + 3, H - 6);
      ly = y;
    }}
  }}
  linesArr.forEach(s => {{
    ctx.save(); ctx.strokeStyle = s.color; ctx.lineWidth = s.w || 2;
    if (s.dash) ctx.setLineDash(s.dash);
    ctx.beginPath();
    for (let i = 0; i < s.arr.length; i++) {{
      const px = xOf(i), py = yOf(s.arr[i]);
      if (i === 0) ctx.moveTo(px, py); else ctx.lineTo(px, py);
    }}
    ctx.stroke(); ctx.restore();
  }});
}}

function renderNavDD() {{
  const md = DATA.modes[execMode];
  const act = SERIES.filter(s => !hidden.has(s.key) && md.navs[s.key]);
  renderLinePair(document.getElementById("navCanvas"), md.dates, act.map(s => ({{ arr: md.navs[s.key], color: s.color, w: s.w, dash: s.dash }})), false);
  renderLinePair(document.getElementById("ddCanvas"), md.dates, act.map(s => ({{ arr: md.metrics[s.key].dd_series, color: s.color, w: s.key === "Fusion_Safe" ? 2.1 : 1.4, dash: s.dash }})), true);
}}

function renderWfoChart() {{
  const wfo = DATA.modes[execMode].wfo;
  renderLinePair(document.getElementById("wfoCanvas"), wfo.oos_dates, [
    {{ arr: wfo.oos_b1_nav, color: "#94a3b8", w: 2.0, dash: [5, 4] }},
    {{ arr: wfo.oos_fusion_nav, color: "#38bdf8", w: 2.4 }},
  ], false);
}}

function renderYrChart(bestKey) {{
  const c = document.getElementById("yrCanvas");
  const dpr = window.devicePixelRatio || 1;
  const W = c.clientWidth || 540, H = 230;
  c.width = W * dpr; c.height = H * dpr;
  const ctx = c.getContext("2d"); ctx.scale(dpr, dpr);
  const m = DATA.modes[execMode].metrics;
  const years = ["2022", "2023", "2024", "2025", "2026"];
  const keys = [
    {{ k: "Baseline_B1", color: "#94a3b8" }},
    {{ k: "P2a_BullAdaptive", color: "#22c55e" }},
    {{ k: bestKey, color: "#38bdf8" }},
  ];
  let vmin = -10, vmax = 15;
  years.forEach(y => keys.forEach(s => {{
    const v = m[s.k].yearly_returns_pct[y] || 0;
    if (v < vmin) vmin = v; if (v > vmax) vmax = v;
  }}));
  vmin -= 5; vmax += 8;
  const pad = {{ l: 42, r: 12, t: 16, b: 24 }};
  const cw = W - pad.l - pad.r, ch = H - pad.t - pad.b;
  const yOf = v => pad.t + ch - ((v - vmin) / (vmax - vmin)) * ch;
  const y0 = yOf(0);
  ctx.clearRect(0, 0, W, H);
  ctx.strokeStyle = "rgba(148,163,184,0.2)"; ctx.beginPath(); ctx.moveTo(pad.l, y0); ctx.lineTo(W - pad.r, y0); ctx.stroke();
  ctx.font = "10.5px monospace"; ctx.fillStyle = "#94a3b8";
  [vmin, 0, vmax].forEach(v => ctx.fillText(v.toFixed(0) + "%", 4, yOf(v) + 4));
  const gw = cw / years.length, bw = Math.min(24, (gw - 16) / keys.length);
  years.forEach((y, yi) => {{
    const gx = pad.l + yi * gw + (gw - bw * keys.length - 4) / 2;
    keys.forEach((s, ki) => {{
      const v = m[s.k].yearly_returns_pct[y] || 0;
      const bx = gx + ki * (bw + 2);
      const by = v >= 0 ? yOf(v) : y0;
      ctx.fillStyle = s.color;
      ctx.fillRect(bx, by, bw, Math.max(2, Math.abs(yOf(v) - y0)));
    }});
    ctx.fillStyle = "#cbd5e1"; ctx.fillText(y, pad.l + yi * gw + gw / 2 - 14, H - 6);
  }});
}}

window.addEventListener("resize", renderAll);
renderAll();
</script>
</body>
</html>"""


# ---------------------------------------------------------------------------
# CLI Entrypoint
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="ETF-main x chan.py Fusion Backtest & Expanding WFO")
    parser.add_argument("--snapshot", default="data/etf_main_snapshot.tar.gz")
    parser.add_argument("--out", default="reports/etf_chan_fusion")
    parser.add_argument("--workers", type=int, default=max(1, min(os.cpu_count() or 2, 4)))
    args = parser.parse_args()

    t_start = time.time()
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    snap_path = Path(args.snapshot)
    if not snap_path.exists():
        raise FileNotFoundError(f"Snapshot not found: {snap_path}")

    with tempfile.TemporaryDirectory() as tmp:
        print(f"[1/6] Extracting {snap_path} -> {tmp}...", flush=True)
        with tarfile.open(snap_path, "r:gz") as tf:
            tf.extractall(tmp)
        root_dir = Path(tmp)
        universe, cfg, prices, calendar = load_raw_snapshot(root_dir)
        print(f"  Loaded {len(prices)} / {len(universe)} ETFs across 2015-2026", flush=True)

        print(f"[2/6] Reconstructing exact ETF-main features (workers={args.workers})...", flush=True)
        world = build_etf_main_world(universe, cfg, prices, calendar, workers=args.workers)

        print(f"[3/6] Computing strict incremental CChan(trigger_step=True) + ATR14 for all 75 ETFs...", flush=True)
        chan = compute_all_chan_features(world, prices, workers=args.workers)

    # Gate 0 Parity check
    print("[4/6] Gate 0 Parity Verification vs ETF-main Official Rust Replay...", flush=True)
    old_cfg = FusionCfg(name="Baseline_OLD", use_b1_tiers=False, bull_stop_pct=None, bull_no_reentry=False)
    b1_cfg = FusionCfg(name="Baseline_B1")

    old_close = run_simulation(world, chan, old_cfg, exec_mode="close")
    b1_close = run_simulation(world, chan, b1_cfg, exec_mode="close", record_stops=True)

    old_m = calc_metrics(old_close["daily_rets"], old_close["dates"], old_close["cost_sum"], old_close["turnover_sum"])
    b1_m = calc_metrics(b1_close["daily_rets"], b1_close["dates"], b1_close["cost_sum"], b1_close["turnover_sum"])

    scounts = {"bull": 0, "transition": 0, "bear": 0}
    for st in b1_close["states"]:
        scounts[st] = scounts.get(st, 0) + 1

    old_diff = round(old_m["total_return_pct"] - RUST_REF["OLD"]["ret_pct"], 2)
    b1_diff = round(b1_m["total_return_pct"] - RUST_REF["B1"]["ret_pct"], 2)
    parity_ok = abs(b1_diff) <= 3.0 and abs(scounts["bull"] - 179) <= 5
    parity_status = "PASS" if parity_ok else "DRIFT_WARN"

    print(f"  OLD : Python={old_m['total_return_pct']:+.2f}% / DD={old_m['max_drawdown_pct']:.2f}% / Sh={old_m['sharpe']:.3f} (ref +282.64%, diff={old_diff:+.2f}pp)", flush=True)
    print(f"  B1  : Python={b1_m['total_return_pct']:+.2f}% / DD={b1_m['max_drawdown_pct']:.2f}% / Sh={b1_m['sharpe']:.3f} (ref +334.55%, diff={b1_diff:+.2f}pp)", flush=True)
    print(f"  States: bull={scounts['bull']} (ref 179), transition={scounts['transition']} (ref 660), bear={scounts['bear']} (ref 327) -> {parity_status}", flush=True)

    # Pre-registered OAT ablation configs
    oat_cfgs = [
        old_cfg,
        b1_cfg,
        FusionCfg(name="P1a_ChanVeto", chan_veto=True),
        FusionCfg(name="P1b_ChanTilt", w_chan=0.05),
        FusionCfg(name="P1c_VetoTilt", chan_veto=True, w_chan=0.05),
        FusionCfg(name="P2a_BullAdaptive", stop_mode="bull_adapt"),
        FusionCfg(name="P2b_AllAdaptive", stop_mode="all_adapt"),
        FusionCfg(name="P2c_ChanAgeExtend", stop_mode="bull_adapt_ext"),
        FusionCfg(name="P3a_ScoreWeight", conc_mode="score_w"),
        FusionCfg(name="P3b_Dynamic1to3", conc_mode="dyn_1to3"),
        FusionCfg(name="Fusion_Safe", chan_veto=True, w_chan=0.05, stop_mode="bull_adapt"),
        FusionCfg(name="Fusion_Full", chan_veto=True, w_chan=0.05, stop_mode="bull_adapt", conc_mode="dyn_1to3"),
    ]

    print("[5/6] Running OAT ablation & 3-fold expanding WFO (close + next_open)...", flush=True)
    modes_payload: Dict[str, Any] = {}
    close_sims: Dict[str, Dict[str, Any]] = {}

    for em in ("close", "next_open"):
        navs_map: Dict[str, List[float]] = {}
        metrics_map: Dict[str, Dict[str, Any]] = {}
        em_sims: Dict[str, Dict[str, Any]] = {}
        print(f"  --- Execution mode: {em} ---", flush=True)
        for c in oat_cfgs:
            rec = (em == "close" and c.name in ("Baseline_B1", "P2a_BullAdaptive"))
            sim_r = run_simulation(world, chan, c, exec_mode=em, record_stops=rec)
            em_sims[c.name] = sim_r
            mm = calc_metrics(sim_r["daily_rets"], sim_r["dates"], sim_r["cost_sum"], sim_r["turnover_sum"])
            navs_map[c.name] = sim_r["nav_series"]
            metrics_map[c.name] = mm
            print(
                f"    {c.name:20s} | Ret={mm['total_return_pct']:+7.2f}% | DD={mm['max_drawdown_pct']:6.2f}% | "
                f"Sh={mm['sharpe']:.3f} | Cal={mm['calmar']:.2f} | Cost=-{mm['total_cost_pct']:.1f}%",
                flush=True,
            )
        if em == "close":
            close_sims = em_sims

        wfo = run_expanding_wfo(world, chan, exec_mode=em, b1_sim=em_sims["Baseline_B1"])
        print(
            f"  WFO({em}): B1_OOS={wfo['oos_b1']['total_return_pct']:+.2f}% (Sh {wfo['oos_b1']['sharpe']:.3f}) "
            f"vs Fusion_OOS={wfo['oos_fusion']['total_return_pct']:+.2f}% (Sh {wfo['oos_fusion']['sharpe']:.3f}) "
            f"| Δ={wfo['delta_oos_ret_pp']:+.2f}pp | Wins={wfo['folds_won_ret']}/3",
            flush=True,
        )
        modes_payload[em] = {
            "dates": em_sims["Baseline_B1"]["dates"],
            "navs": navs_map,
            "metrics": metrics_map,
            "wfo": wfo,
        }

    # Episode attribution (close mode)
    def seg_ret_pct(sim_d: Dict[str, Any], a: str, b: str) -> float:
        rs = [rv for d, rv in zip(sim_d["dates"], sim_d["daily_rets"]) if a <= d <= b]
        return round((float(np.prod(1.0 + np.asarray(rs))) - 1.0) * 100.0, 2) if rs else 0.0

    ep_rows = []
    for a, b, lbl in KEY_EPISODES:
        rb1 = seg_ret_pct(close_sims["Baseline_B1"], a, b)
        rp2 = seg_ret_pct(close_sims["P2a_BullAdaptive"], a, b)
        rsf = seg_ret_pct(close_sims["Fusion_Safe"], a, b)
        ep_rows.append({
            "start": a, "end": b, "label": lbl,
            "b1_pct": rb1, "p2a_pct": rp2, "d_p2a_pp": round(rp2 - rb1, 2),
            "safe_pct": rsf, "d_safe_pp": round(rsf - rb1, 2),
        })

    # Bull stop event attribution
    def stop_stats(ev_list: List[Dict[str, Any]]) -> Tuple[int, float, float]:
        bull_ev = [e for e in ev_list if e["state"] == "bull"]
        f10 = [e["fwd10_pct"] for e in bull_ev if "fwd10_pct" in e]
        f20 = [e["fwd20_pct"] for e in bull_ev if "fwd20_pct" in e]
        return (
            len(bull_ev),
            round(float(np.mean(f10)), 2) if f10 else 0.0,
            round(float(np.mean(f20)), 2) if f20 else 0.0,
        )

    b1_cnt, b1_f10, b1_f20 = stop_stats(close_sims["Baseline_B1"]["stop_events"])
    p2_cnt, p2_f10, p2_f20 = stop_stats(close_sims["P2a_BullAdaptive"]["stop_events"])

    payload = {
        "generated_at_cst": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
        "trading_days": len(close_sims["Baseline_B1"]["dates"]),
        "gate0_parity": {
            "status": parity_status,
            "old_ret_pct": old_m["total_return_pct"],
            "old_diff_pp": old_diff,
            "b1_ret_pct": b1_m["total_return_pct"],
            "b1_diff_pp": b1_diff,
            "b1_dd_pct": b1_m["max_drawdown_pct"],
            "b1_sharpe": b1_m["sharpe"],
            "state_counts": scounts,
        },
        "slot_dist_p3b": {str(k): int(v) for k, v in close_sims["P3b_Dynamic1to3"]["slot_counts"].items()},
        "modes": modes_payload,
        "episodes": ep_rows,
        "stop_attribution": {
            "b1_bull_stops": b1_cnt, "b1_fwd10_avg": b1_f10, "b1_fwd20_avg": b1_f20,
            "p2a_bull_stops": p2_cnt, "p2a_fwd10_avg": p2_f10, "p2a_fwd20_avg": p2_f20,
        },
    }

    print("[6/6] Writing fusion_backtest_data.json, report.md, and dashboard.html...", flush=True)
    (out_dir / "fusion_backtest_data.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    (out_dir / "fusion_backtest_report.md").write_text(render_markdown_report(payload), encoding="utf-8")
    (out_dir / "fusion_backtest_dashboard.html").write_text(render_html_dashboard(payload), encoding="utf-8")
    print(f"DONE in {time.time()-t_start:.1f}s -> {out_dir}", flush=True)


if __name__ == "__main__":
    main()
