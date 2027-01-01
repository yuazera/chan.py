#!/usr/bin/env python3
"""2021-2027 (6-Year) Strict Zero-Lookahead Quarterly & Monthly Theme Investing Backtester.

Workflow:
  1. Fetch multiplicatively adjusted total-return daily bars (2019-06 ~ 2026-12) for
     all 12 themes (17 ETFs) + CSI 300 ETF (510300) + CSI 300 Index (sh000300).
  2. Run strict incremental zero-lookahead daily CChan (trigger_step=True, bar-by-bar)
     plus rolling momentum & volatility metrics on every ETF.
  3. At each Quarter-End and Month-End, classify Macro Regime (RISK_ON / NEUTRAL / RISK_OFF)
     and select up to 3 Themes (defensive sectors + core narratives) and their best eligible ETF.
  4. Run a 4-model controlled ablation study with next-day OPEN execution & 10bps one-way costs:
     - Model A: Theme-Q           (Quarterly Top-<=3 Themes, Equal Weight)
     - Model B: Theme-QM          (Quarterly Anchor + Monthly Top-<=3 Themes, Equal Weight)
     - Model C: Theme-QM+Vol      (Monthly Top-<=3 + Inverse-Vol Risk Parity + 14% Target Vol)
     - Model D: Theme-QM+Chan+Vol (Full: Theme + Daily Chan Structure Timing + Vol Sizing/Stops)
     Benchmarked against 510300 (CSI 300 ETF Total Return) and sh000300 (CSI 300 Price Index).
  5. Output full JSON, Markdown research report, and interactive HTML dashboard (including
     live 2027Q1 & 2027-01 Top-3 Theme forecasts).
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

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

from theme_universe import (  # noqa: E402
    BENCHMARK_ETF_CODE,
    BENCHMARK_ETF_NAME,
    BENCHMARK_INDEX_CODE,
    BENCHMARK_INDEX_NAME,
    THEME_MAP,
    THEMES,
    ThemeSpec,
    fetch_etf_daily_history,
    fetch_index_daily_history,
    list_all_etf_codes,
)

CST = timezone(timedelta(hours=8))
CASH_KEY = "CASH_MMF"
CASH_ANNUAL_YIELD = 0.018
CASH_DAILY_RET = (1.0 + CASH_ANNUAL_YIELD) ** (1.0 / 252.0) - 1.0
ONE_WAY_TX_COST = 0.0010  # 10 bps per side (0.20% round-trip: ETF commission + slippage, 0 stamp duty)
MIN_ELIGIBLE_BARS = 60


def _clamp(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


def _safe_float(v: Any, default: float = 0.0) -> float:
    try:
        fv = float(v)
        return default if (math.isnan(fv) or math.isinf(fv)) else fv
    except Exception:
        return default


def _quarter_label(d_str: str) -> str:
    y, m, _ = d_str.split("-")
    q = (int(m) - 1) // 3 + 1
    return f"{y}Q{q}"


def _next_quarter_label(d_str: str) -> str:
    y, m, _ = d_str.split("-")
    yi = int(y)
    q = (int(m) - 1) // 3 + 1
    if q == 4:
        return f"{yi + 1}Q1"
    return f"{yi}Q{q + 1}"


def _next_month_label(d_str: str) -> str:
    y, m, _ = d_str.split("-")
    yi, mi = int(y), int(m)
    if mi == 12:
        return f"{yi + 1}-01"
    return f"{yi}-{mi + 1:02d}"


# ---------------------------------------------------------------------------
# 1. Strict Incremental Zero-Lookahead CChan + Volatility Feature Extractor
# ---------------------------------------------------------------------------

def compute_causal_etf_features(code: str, df: pd.DataFrame) -> Dict[str, Dict[str, Any]]:
    """Feed daily OHLCV bar-by-bar into CChan(trigger_step=True) with zero look-ahead.

    Returns dict keyed by 'YYYY-MM-DD' -> causal feature dictionary.
    """
    conf = CChanConfig({
        "trigger_step": True,
        "bi_strict": True,
        "print_warning": False,
        "zs_combine": True,
    })
    chan = CChan(code=code, data_src=DATA_SRC.CSV, lv_list=[KL_TYPE.K_DAY], config=conf)

    closes: List[float] = []
    highs: List[float] = []
    lows: List[float] = []
    trs: List[float] = []
    log_rets: List[float] = []
    park_sq: List[float] = []

    features: Dict[str, Dict[str, Any]] = {}

    for idx, row in df.iterrows():
        ts = row["dt"]
        d_str = f"{ts.year:04d}-{ts.month:02d}-{ts.day:02d}"
        o = float(row["open"])
        h = float(row["high"])
        l = float(row["low"])
        c = float(row["close"])
        v = float(row["volume"]) if pd.notna(row["volume"]) else 0.0

        # Ensure OHLC sanity before feeding CChan
        h = max(h, o, c)
        l = min(l, o, c)

        prev_c = closes[-1] if closes else o
        tr = max(h - l, abs(h - prev_c), abs(l - prev_c))
        lr = math.log(c / prev_c) if (prev_c > 0 and c > 0) else 0.0
        psq = (math.log(h / l) ** 2) if (h > l > 0) else 0.0

        closes.append(c)
        highs.append(h)
        lows.append(l)
        trs.append(tr)
        log_rets.append(lr)
        park_sq.append(psq)
        n = len(closes)

        # Feed bar idx strictly one-by-one into CChan
        klu = CKLine_Unit(
            {
                DATA_FIELD.FIELD_TIME: CTime(int(ts.year), int(ts.month), int(ts.day), 0, 0, auto=True),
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

        # Rolling momentum & MA metrics (strictly <= idx)
        ret_1d = (c / closes[-2] - 1.0) if n >= 2 else 0.0
        ret_5d = (c / closes[-6] - 1.0) if n >= 6 else 0.0
        ret_20d = (c / closes[-21] - 1.0) if n >= 21 else (c / closes[0] - 1.0)
        ret_60d = (c / closes[-61] - 1.0) if n >= 61 else (c / closes[0] - 1.0)
        ret_120d = (c / closes[-121] - 1.0) if n >= 121 else ret_60d

        ma5 = sum(closes[-5:]) / min(n, 5)
        ma10 = sum(closes[-10:]) / min(n, 10)
        ma20 = sum(closes[-20:]) / min(n, 20)
        ma60 = sum(closes[-60:]) / min(n, 60)
        ma120 = sum(closes[-120:]) / min(n, 120)

        atr14 = sum(trs[-14:]) / min(n, 14)
        atr14_pct = atr14 / c if c > 0 else 0.015

        if n >= 21:
            rv20_ann = statistics.stdev(log_rets[-20:]) * math.sqrt(252.0)
        elif n >= 5:
            rv20_ann = statistics.stdev(log_rets[-n + 1:]) * math.sqrt(252.0)
        else:
            rv20_ann = 0.18

        if n >= 61:
            rv60_ann = statistics.stdev(log_rets[-60:]) * math.sqrt(252.0)
        else:
            rv60_ann = rv20_ann

        park_win = park_sq[-20:]
        park20_ann = math.sqrt((sum(park_win) / max(len(park_win), 1)) / (4.0 * math.log(2.0))) * math.sqrt(252.0)
        eff_vol20_ann = 0.65 * rv20_ann + 0.35 * park20_ann

        # Extract strict real-time CChan structural state at bar idx
        kd = chan.kl_datas[KL_TYPE.K_DAY]
        bi_list = kd.bi_list
        seg_list = kd.seg_list
        zs_list = kd.zs_list

        last_bi_dir = "none"
        last_bi_sure = False
        bi_div_bear = False
        bi_div_bull = False
        if len(bi_list) >= 1:
            lb = bi_list[-1]
            last_bi_dir = "up" if lb.is_up() else "down"
            last_bi_sure = bool(lb.is_sure)
            # Check classic Chan same-direction bi MACD divergence
            if len(bi_list) >= 3:
                prev_same = bi_list[-3]
                if prev_same.is_up() == lb.is_up():
                    try:
                        a_cur = abs(float(lb.Cal_MACD_area()))
                        a_prev = abs(float(prev_same.Cal_MACD_area()))
                        if a_prev > 1e-9:
                            if lb.is_up() and lb.get_end_val() > prev_same.get_end_val() and a_cur < 0.72 * a_prev:
                                bi_div_bear = True
                            elif (not lb.is_up()) and lb.get_end_val() < prev_same.get_end_val() and a_cur < 0.75 * a_prev:
                                bi_div_bull = True
                    except Exception:
                        pass

        last_seg_dir = "none"
        last_seg_sure = False
        if len(seg_list) >= 1:
            ls = seg_list[-1]
            last_seg_dir = "up" if ls.is_up() else "down"
            last_seg_sure = bool(ls.is_sure)

        zs_zd: Optional[float] = None
        zs_zg: Optional[float] = None
        zs_mid: Optional[float] = None
        zs_pos = "none"
        if len(zs_list) >= 1:
            lz = zs_list[-1]
            zs_zd = float(lz.low)
            zs_zg = float(lz.high)
            zs_mid = float(lz.mid)
            if c > zs_zg:
                zs_pos = "above_ZG"
            elif c < zs_zd:
                zs_pos = "below_ZD"
            else:
                zs_pos = "inside"

        recent_bsp_side = "none"
        recent_bsp_types: List[str] = []
        recent_bsp_age = 999
        recent_bsp_sure = False
        bsp_all = kd.bs_point_lst.getSortedBspList()
        if bsp_all:
            bp = bsp_all[-1]
            recent_bsp_side = "buy" if bp.is_buy else "sell"
            recent_bsp_types = [t.value for t in bp.type]
            recent_bsp_age = int(idx - bp.klu.idx)
            recent_bsp_sure = bool(bp.bi.is_sure)

        # Composite causal Chan structural score in [-2.0, +2.0]
        chan_score = 0.0
        if zs_pos == "above_ZG":
            chan_score += 0.75
        elif zs_pos == "inside":
            chan_score += 0.10
        elif zs_pos == "below_ZD":
            chan_score -= 0.75

        if last_seg_dir == "up":
            chan_score += 0.45 if last_seg_sure else 0.25
        elif last_seg_dir == "down":
            chan_score -= 0.45 if last_seg_sure else 0.25

        if last_bi_dir == "up":
            chan_score += 0.20
        elif last_bi_dir == "down":
            chan_score -= 0.20

        if recent_bsp_age <= 15:
            if recent_bsp_side == "buy":
                chan_score += 0.55 if recent_bsp_sure else 0.30
            elif recent_bsp_side == "sell":
                chan_score -= 0.55 if recent_bsp_sure else 0.30

        if bi_div_bull:
            chan_score += 0.35
        if bi_div_bear:
            chan_score -= 0.35
        chan_score = round(_clamp(chan_score, -2.0, 2.0), 3)

        features[d_str] = {
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "bars": n,
            "ret_1d": ret_1d,
            "ret_5d": ret_5d,
            "ret_20d": ret_20d,
            "ret_60d": ret_60d,
            "ret_120d": ret_120d,
            "ma5": ma5,
            "ma10": ma10,
            "ma20": ma20,
            "ma60": ma60,
            "ma120": ma120,
            "atr14": atr14,
            "atr14_pct": atr14_pct,
            "rv20_ann": rv20_ann,
            "rv60_ann": rv60_ann,
            "eff_vol20_ann": eff_vol20_ann,
            "last_bi_dir": last_bi_dir,
            "last_bi_sure": last_bi_sure,
            "bi_div_bear": bi_div_bear,
            "bi_div_bull": bi_div_bull,
            "last_seg_dir": last_seg_dir,
            "last_seg_sure": last_seg_sure,
            "zs_zd": zs_zd,
            "zs_zg": zs_zg,
            "zs_mid": zs_mid,
            "zs_pos": zs_pos,
            "recent_bsp_side": recent_bsp_side,
            "recent_bsp_types": recent_bsp_types,
            "recent_bsp_age": recent_bsp_age,
            "recent_bsp_sure": recent_bsp_sure,
            "chan_score": chan_score,
        }

    return features


# ---------------------------------------------------------------------------
# 2. Macro Regime Thermometer & Quarterly / Monthly Top-3 Theme Selector
# ---------------------------------------------------------------------------

def evaluate_market_regime(
    date_str: str,
    feat_map: Dict[str, Dict[str, Dict[str, Any]]],
) -> Dict[str, Any]:
    """Classify A-share macro regime using ONLY data available at close of date_str."""
    bf = feat_map[BENCHMARK_ETF_CODE].get(date_str)
    if not bf:
        return {"regime": "NEUTRAL", "regime_cn": "存量结构震荡", "equity_breadth": 0.5, "bench_chan": "none"}

    above_ma60 = bf["close"] > bf["ma60"]
    above_ma120 = bf["close"] > bf["ma120"]

    # Breadth across the 9 non-risk-off equity themes
    eq_themes = [t for t in THEMES if t.category != "risk_off"]
    valid_eq = 0
    up_eq = 0
    for t in eq_themes:
        # Use primary eligible ETF for breadth consistency
        for code, _ in t.etfs:
            f = feat_map.get(code, {}).get(date_str)
            if f and f["bars"] >= MIN_ELIGIBLE_BARS:
                valid_eq += 1
                if f["close"] > f["ma60"] and f["ret_60d"] > 0:
                    up_eq += 1
                break

    breadth = up_eq / max(valid_eq, 1)
    vol_panic = bf["eff_vol20_ann"] > 0.25 and bf["ret_20d"] < -0.04

    if (not above_ma60 and not above_ma120 and breadth < 0.28) or (vol_panic and breadth < 0.35):
        regime = "RISK_OFF"
        regime_cn = "系统避险态（防御优先）"
    elif (above_ma60 and breadth >= 0.44) or breadth >= 0.56:
        regime = "RISK_ON"
        regime_cn = "趋势进攻态（主线轮动）"
    else:
        regime = "NEUTRAL"
        regime_cn = "存量结构态（攻守平衡）"

    return {
        "regime": regime,
        "regime_cn": regime_cn,
        "equity_breadth": round(breadth, 3),
        "bench_above_ma60": above_ma60,
        "bench_above_ma120": above_ma120,
        "bench_ret_20d": round(bf["ret_20d"] * 100.0, 2),
        "bench_ret_60d": round(bf["ret_60d"] * 100.0, 2),
        "bench_vol_ann": round(bf["eff_vol20_ann"] * 100.0, 1),
        "bench_zs_pos": bf["zs_pos"],
        "bench_chan_score": bf["chan_score"],
    }


def score_etf_for_theme(
    f: Dict[str, Any],
    bf: Dict[str, Any],
    horizon: str,
    q_bonus: float = 0.0,
) -> float:
    """Strictly causal risk-adjusted momentum + Chan structure + relative strength score."""
    vol20 = max(f["eff_vol20_ann"], 0.08)
    vol60 = max(f["rv60_ann"], 0.08)
    rs_vol = max(f["rv60_ann"], 0.10)

    if horizon == "Q":
        mom = 0.45 * (f["ret_60d"] / vol60) + 0.55 * (f["ret_120d"] / vol60)
        rs = ((f["ret_60d"] - bf["ret_60d"]) + 0.5 * (f["ret_120d"] - bf["ret_120d"])) / rs_vol
        raw = 0.45 * _clamp(mom, -2.5, 2.5) + 0.30 * _clamp(f["chan_score"], -2.0, 2.0) + 0.25 * _clamp(rs, -2.5, 2.5)
    else:
        mom = 0.50 * (f["ret_20d"] / vol20) + 0.50 * (f["ret_60d"] / vol60)
        rs = (f["ret_20d"] - bf["ret_20d"]) / max(f["eff_vol20_ann"], 0.10)
        raw = (
            0.42 * _clamp(mom, -2.5, 2.5)
            + 0.33 * _clamp(f["chan_score"], -2.0, 2.0)
            + 0.25 * _clamp(rs, -2.5, 2.5)
            + q_bonus
        )
    return round(raw, 4)


def _passes_constructive_gate(t: ThemeSpec, f: Dict[str, Any], score: float, strict: bool = False) -> bool:
    if t.is_cash_like:
        return True
    bearish_breakdown = (
        f["zs_pos"] == "below_ZD"
        and f["last_seg_dir"] == "down"
        and not (f["recent_bsp_side"] == "buy" and f["recent_bsp_age"] <= 12)
    )
    if bearish_breakdown:
        return False
    if strict:
        return score > 0.45 and f["ret_60d"] > 0.03 and f["close"] > f["ma60"]
    return score > 0.10 and (f["ret_60d"] > -0.02 or f["ret_20d"] > 0.015) and f["close"] > f["ma60"] * 0.985


def select_top3_themes(
    date_str: str,
    feat_map: Dict[str, Dict[str, Dict[str, Any]]],
    horizon: str = "M",
    quarterly_active_ids: Optional[List[str]] = None,
    max_themes: int = 3,
    regime_override: Optional[str] = None,
) -> Dict[str, Any]:
    """Select up to 3 Themes (and their lead ETF) strictly causally as of date_str close."""
    regime_info = evaluate_market_regime(date_str, feat_map)
    if regime_override is not None:
        regime_info = dict(regime_info)
        regime_info["regime"] = regime_override
        regime_info["regime_cn"] = {
            "RISK_ON": "缠论突破转进攻",
            "NEUTRAL": "缠论反转转攻守平衡",
            "RISK_OFF": "缠论破位紧急避险",
        }.get(regime_override, regime_info["regime_cn"])
    regime = regime_info["regime"]
    bf = feat_map[BENCHMARK_ETF_CODE][date_str]
    q_set = set(quarterly_active_ids or [])

    scored_themes: List[Dict[str, Any]] = []
    for t in THEMES:
        q_bonus = 0.30 if (horizon == "M" and t.theme_id in q_set) else 0.0
        best_etf = None
        best_score = -1e9
        best_f = None
        for code, etf_name in t.etfs:
            f = feat_map.get(code, {}).get(date_str)
            if not f or f["bars"] < MIN_ELIGIBLE_BARS:
                continue
            sc = score_etf_for_theme(f, bf, horizon=horizon, q_bonus=q_bonus)
            if sc > best_score:
                best_score = sc
                best_etf = (code, etf_name)
                best_f = f
        if best_etf is None or best_f is None:
            continue
        scored_themes.append({
            "theme_id": t.theme_id,
            "name_cn": t.name_cn,
            "short_cn": t.short_cn,
            "category": t.category,
            "category_cn": t.category_cn,
            "is_cash_like": t.is_cash_like,
            "etf_code": best_etf[0],
            "etf_name": best_etf[1],
            "score": best_score,
            "ret_20d_pct": round(best_f["ret_20d"] * 100.0, 2),
            "ret_60d_pct": round(best_f["ret_60d"] * 100.0, 2),
            "vol20_ann_pct": round(best_f["eff_vol20_ann"] * 100.0, 1),
            "chan_score": best_f["chan_score"],
            "zs_pos": best_f["zs_pos"],
            "bsp": f"{best_f['recent_bsp_side']}:{','.join(best_f['recent_bsp_types'])}" if best_f["recent_bsp_age"] <= 15 else "none",
            "in_quarterly": t.theme_id in q_set,
            "_spec": t,
            "_f": best_f,
        })

    scored_themes.sort(key=lambda x: x["score"], reverse=True)

    # Enforce macro-regime risk-off floor & constructive trend gate
    selected: List[Dict[str, Any]] = []
    if regime == "RISK_OFF":
        eq_taken = 0
        for item in scored_themes:
            if len(selected) >= max_themes:
                break
            t = item["_spec"]
            if t.category == "risk_off":
                if _passes_constructive_gate(t, item["_f"], item["score"], strict=False):
                    selected.append(item)
            elif eq_taken < 1 and _passes_constructive_gate(t, item["_f"], item["score"], strict=True):
                selected.append(item)
                eq_taken += 1
        if all(x["theme_id"] != "defensive_cash_bond" for x in selected):
            cb = next((x for x in scored_themes if x["theme_id"] == "defensive_cash_bond"), None)
            if cb is not None:
                if len(selected) < max_themes:
                    selected.append(cb)
                else:
                    selected[-1] = cb
    elif regime == "NEUTRAL":
        eq_taken = 0
        for item in scored_themes:
            if len(selected) >= max_themes:
                break
            t = item["_spec"]
            if t.category == "risk_off":
                if _passes_constructive_gate(t, item["_f"], item["score"], strict=False):
                    selected.append(item)
            elif eq_taken < 2 and _passes_constructive_gate(t, item["_f"], item["score"], strict=False):
                selected.append(item)
                eq_taken += 1
        # During a mid-month Chan reversal breakout, if no equity theme has cleared 60d MA yet,
        # allow the top 2 highest short-term momentum (ret_5d > 0 & ret_20d > 0) equity themes to enter!
        if regime_override == "NEUTRAL" and eq_taken == 0:
            for item in scored_themes:
                if len(selected) >= max_themes or eq_taken >= 2:
                    break
                t = item["_spec"]
                f = item["_f"]
                if t.category != "risk_off" and f["ret_5d"] > 0.03 and f["close"] > f["ma20"]:
                    if all(x["theme_id"] != item["theme_id"] for x in selected):
                        if len(selected) < max_themes:
                            selected.append(item)
                        else:
                            selected[-1] = item
                        eq_taken += 1
    else:  # RISK_ON
        for item in scored_themes:
            if len(selected) >= max_themes:
                break
            t = item["_spec"]
            if _passes_constructive_gate(t, item["_f"], item["score"], strict=False):
                selected.append(item)

    if not selected:
        cb = next(x for x in scored_themes if x["theme_id"] == "defensive_cash_bond")
        selected.append(cb)

    clean_picks = [{k: v for k, v in it.items() if not k.startswith("_")} for it in selected]

    return {
        "decision_date": date_str,
        "horizon": horizon,
        "regime": regime_info,
        "picks": clean_picks,
        "unfilled_defensive_slots": max(0, max_themes - len(clean_picks)),
    }


# ---------------------------------------------------------------------------
# 3. 4-Model Controlled Ablation Backtester (Next-Day OPEN Execution)
# ---------------------------------------------------------------------------

def _compute_base_weights(
    selection: Dict[str, Any],
    date_str: str,
    feat_map: Dict[str, Dict[str, Dict[str, Any]]],
    use_vol_parity: bool,
    target_port_vol: float = 0.15,
    max_themes: int = 3,
) -> Dict[str, float]:
    """Convert Top-<=3 theme selection into target ETF weights (sum = 1.0)."""
    picks = selection["picks"]
    unfilled = selection["unfilled_defensive_slots"]
    cash_bond_etf = THEME_MAP["defensive_cash_bond"].etfs[0][0]  # "511010"

    if not use_vol_parity:
        w: Dict[str, float] = defaultdict(float)
        slot_w = 1.0 / max_themes
        for p in picks:
            w[p["etf_code"]] += slot_w
        if unfilled > 0:
            w[cash_bond_etf] += slot_w * unfilled
        return dict(w)

    active_budget = len(picks) / max_themes

    inv_vols: Dict[str, float] = {}
    for p in picks:
        code = p["etf_code"]
        f = feat_map[code][date_str]
        v = max(f["eff_vol20_ann"], 0.06 if p["is_cash_like"] else 0.10)
        inv_vols[code] = 1.0 / v

    tot_iv = sum(inv_vols.values()) or 1.0
    w = defaultdict(float)
    for p in picks:
        code = p["etf_code"]
        raw_w = active_budget * (inv_vols[code] / tot_iv)
        if not p["is_cash_like"]:
            raw_w = min(raw_w, 0.55)
        w[code] += raw_w

    used = sum(w.values())
    if used < 1.0 - 1e-9:
        w[cash_bond_etf] += (1.0 - used)

    # Portfolio Target Annualized Volatility Cap (15%):
    risky_codes = [c for c in w if c != cash_bond_etf and w[c] > 0]
    if risky_codes:
        var_sum = 0.0
        for i, ci in enumerate(risky_codes):
            vi = max(feat_map[ci][date_str]["eff_vol20_ann"], 0.08)
            var_sum += (w[ci] * vi) ** 2
            for j in range(i + 1, len(risky_codes)):
                cj = risky_codes[j]
                vj = max(feat_map[cj][date_str]["eff_vol20_ann"], 0.08)
                var_sum += 2.0 * 0.62 * w[ci] * w[cj] * vi * vj
        port_vol = math.sqrt(max(var_sum, 0.0))
        if port_vol > target_port_vol:
            scale = target_port_vol / port_vol
            freed = 0.0
            for c in risky_codes:
                new_wc = w[c] * scale
                freed += w[c] - new_wc
                w[c] = new_wc
            w[cash_bond_etf] += freed

    return {k: v for k, v in w.items() if v > 1e-6}


def _apply_rebalance_chan_sizing(
    base_weights: Dict[str, float],
    date_str: str,
    feat_map: Dict[str, Dict[str, Dict[str, Any]]],
    stats: Dict[str, int],
) -> Dict[str, float]:
    """Low-turnover Chan structural sizing applied ONCE at monthly/regime rebalances."""
    cash_bond_etf = THEME_MAP["defensive_cash_bond"].etfs[0][0]
    bf_bond = feat_map.get(cash_bond_etf, {}).get(date_str)
    park_asset = cash_bond_etf if (bf_bond and bf_bond["close"] >= bf_bond["ma60"] * 0.995) else CASH_KEY

    adj_w: Dict[str, float] = defaultdict(float)
    for code, bw in base_weights.items():
        if code in (cash_bond_etf, CASH_KEY):
            adj_w[park_asset] += bw
            continue
        f = feat_map[code][date_str]
        # Confirmed daily sell point or top MACD divergence -> start defensively at 65%
        has_top_risk = (
            (f["recent_bsp_side"] == "sell" and f["recent_bsp_age"] <= 10 and f["recent_bsp_sure"])
            or (f["bi_div_bear"] and f["close"] < f["ma10"])
        )
        # Confirmed bullish Chan trend (above_ZG or fresh Buy BSP without divergence) -> 1.12x
        has_bull_struct = (
            (f["zs_pos"] == "above_ZG" or (f["recent_bsp_side"] == "buy" and f["recent_bsp_age"] <= 15))
            and f["close"] > f["ma20"]
            and not f["bi_div_bear"]
        )
        if has_top_risk:
            adj_w[code] += bw * 0.65
            stats["chan_div_trims"] += 1
        elif has_bull_struct:
            adj_w[code] += bw * 1.12
            stats["chan_bull_boosts"] += 1
        else:
            adj_w[code] += bw

    non_park_sum = sum(v for k, v in adj_w.items() if k not in (cash_bond_etf, CASH_KEY))
    max_risky_cap = min(1.0, sum(v for k, v in base_weights.items() if k not in (cash_bond_etf, CASH_KEY)) + 0.12)
    if non_park_sum > max_risky_cap and non_park_sum > 0:
        sc = max_risky_cap / non_park_sum
        for k in list(adj_w.keys()):
            if k not in (cash_bond_etf, CASH_KEY):
                adj_w[k] *= sc

    total_used = sum(adj_w.values())
    if total_used < 1.0 - 1e-9:
        adj_w[park_asset] += (1.0 - total_used)
    elif total_used > 1.0 + 1e-9:
        for k in list(adj_w.keys()):
            adj_w[k] /= total_used
    return {k: v for k, v in adj_w.items() if v > 1e-6}


def _check_midmonth_chan_stops(
    sized_weights: Dict[str, float],
    date_str: str,
    feat_map: Dict[str, Dict[str, Dict[str, Any]]],
    peak_tracker: Dict[str, float],
    stopped_set: set,
    stats: Dict[str, int],
) -> Tuple[Dict[str, float], bool]:
    """High-SNR mid-month tail-risk & Chan trungshu breakdown guard (no MA5 whipsaw!)."""
    cash_bond_etf = THEME_MAP["defensive_cash_bond"].etfs[0][0]
    bf_bond = feat_map.get(cash_bond_etf, {}).get(date_str)
    park_asset = cash_bond_etf if (bf_bond and bf_bond["close"] >= bf_bond["ma60"] * 0.995) else CASH_KEY

    changed = False
    adj_w: Dict[str, float] = defaultdict(float)

    for code, bw in sized_weights.items():
        if code in (cash_bond_etf, CASH_KEY):
            adj_w[park_asset] += bw
            continue

        f = feat_map[code][date_str]
        c = f["close"]
        atr14 = f["atr14"]

        prev_peak = peak_tracker.get(code, c)
        cur_peak = max(prev_peak, c)
        peak_tracker[code] = cur_peak

        if code in stopped_set:
            # Clean re-entry only once daily trend & Chan bi turn back up above MA20
            if c > f["ma20"] and f["last_bi_dir"] == "up":
                stopped_set.remove(code)
                peak_tracker[code] = c
                stats["chan_reentries"] += 1
                changed = True
                adj_w[code] += bw
            continue

        # 1. Genuine Chan Trungshu Breakdown: close < ZD - 1.8*ATR14 AND below MA20 AND down-bi
        zs_break = (
            f["zs_zd"] is not None
            and c < f["zs_zd"] - 1.80 * atr14
            and c < f["ma20"]
            and f["last_bi_dir"] == "down"
        )
        # 2. Catastrophic Volatility Tail-Stop: >= max(3.5*ATR14, 12%) drop from peak & below MA20
        vol_tail_hit = (cur_peak - c) >= max(3.50 * atr14, 0.12 * cur_peak) and c < f["ma20"]

        if zs_break or vol_tail_hit:
            stopped_set.add(code)
            changed = True
            if zs_break:
                stats["chan_zs_stops"] += 1
            else:
                stats["vol_trail_stops"] += 1
            continue

        adj_w[code] += bw

    total_used = sum(adj_w.values())
    if total_used < 1.0 - 1e-9:
        adj_w[park_asset] += (1.0 - total_used)
    return {k: v for k, v in adj_w.items() if v > 1e-6}, changed


def run_ablation_simulation(
    trading_dates: List[str],
    feat_map: Dict[str, Dict[str, Dict[str, Any]]],
    start_date: str = "2021-01-01",
    end_date: str = "2026-12-31",
) -> Dict[str, Any]:
    """Run all 4 strategy models + benchmarks over [start_date, end_date] with next-day OPEN fills."""
    sim_indices = [i for i, d in enumerate(trading_dates) if start_date <= d <= end_date]
    if not sim_indices or sim_indices[0] == 0:
        raise RuntimeError(f"Insufficient warmup before {start_date}")

    init_decision_idx = sim_indices[0] - 1
    sim_dates = [trading_dates[i] for i in sim_indices]

    q_end_dates = {trading_dates[init_decision_idx]}
    m_end_dates = {trading_dates[init_decision_idx]}
    for i in range(init_decision_idx, sim_indices[-1]):
        d_cur = trading_dates[i]
        d_nxt = trading_dates[i + 1]
        if d_cur[:7] != d_nxt[:7]:
            m_end_dates.add(d_cur)
        if _quarter_label(d_cur) != _quarter_label(d_nxt):
            q_end_dates.add(d_cur)

    quarterly_ledger: List[Dict[str, Any]] = []
    monthly_ledger: List[Dict[str, Any]] = []

    active_q_sel: Optional[Dict[str, Any]] = None
    active_m_sel: Optional[Dict[str, Any]] = None

    q_decision_by_exec: Dict[str, Dict[str, Any]] = {}
    m_decision_by_exec: Dict[str, Dict[str, Any]] = {}

    for i in range(init_decision_idx, sim_indices[-1]):
        d_cur = trading_dates[i]
        d_nxt = trading_dates[i + 1]
        if d_cur in q_end_dates:
            active_q_sel = select_top3_themes(d_cur, feat_map, horizon="Q", max_themes=3)
            active_q_sel["effective_quarter"] = _quarter_label(d_nxt)
            active_q_sel["effective_start"] = d_nxt
            q_decision_by_exec[d_nxt] = active_q_sel
            quarterly_ledger.append(active_q_sel)
        if d_cur in m_end_dates:
            q_ids = [p["theme_id"] for p in active_q_sel["picks"]] if active_q_sel else []
            active_m_sel = select_top3_themes(d_cur, feat_map, horizon="M", quarterly_active_ids=q_ids, max_themes=3)
            active_m_sel["effective_month"] = d_nxt[:7]
            active_m_sel["effective_start"] = d_nxt
            m_decision_by_exec[d_nxt] = active_m_sel
            monthly_ledger.append(active_m_sel)

    last_d = sim_dates[-1]
    live_q_2027 = select_top3_themes(last_d, feat_map, horizon="Q", max_themes=3)
    live_q_2027["effective_quarter"] = _next_quarter_label(last_d)
    live_m_2027 = select_top3_themes(
        last_d,
        feat_map,
        horizon="M",
        quarterly_active_ids=[p["theme_id"] for p in live_q_2027["picks"]],
        max_themes=3,
    )
    live_m_2027["effective_month"] = _next_month_label(last_d)

    model_names = ["Theme-Q", "Theme-QM", "Theme-QM+Vol", "Theme-QM+Chan+Vol"]
    state: Dict[str, Dict[str, Any]] = {}
    for m in model_names:
        state[m] = {
            "nav": 1.0,
            "weights": {CASH_KEY: 1.0},
            "nav_series": [],
            "daily_rets": [],
            "turnover_sum": 0.0,
            "tx_cost_sum": 0.0,
            "rebalance_days": 0,
            "peak_tracker": {},
            "stopped_set": set(),
            "chan_stats": {
                "chan_regime_breakouts": 0,
                "chan_crash_defenses": 0,
                "chan_zs_stops": 0,
                "vol_trail_stops": 0,
                "chan_div_trims": 0,
                "chan_bull_boosts": 0,
                "chan_reentries": 0,
            },
            "sized_weights": {},
            "active_regime": "NEUTRAL",
            "last_regime_switch_idx": -99,
            "pending_weights": None,
        }

    first_d = sim_dates[0]
    d0_dec = trading_dates[init_decision_idx]
    cur_q = q_decision_by_exec[first_d]
    cur_m = m_decision_by_exec[first_d]

    state["Theme-Q"]["pending_weights"] = _compute_base_weights(cur_q, d0_dec, feat_map, use_vol_parity=False)
    state["Theme-QM"]["pending_weights"] = _compute_base_weights(cur_m, d0_dec, feat_map, use_vol_parity=False)
    w_vol_0 = _compute_base_weights(cur_m, d0_dec, feat_map, use_vol_parity=True)
    state["Theme-QM+Vol"]["pending_weights"] = dict(w_vol_0)

    st_cv0 = state["Theme-QM+Chan+Vol"]
    st_cv0["active_regime"] = cur_m["regime"]["regime"]
    w_sized_0 = _apply_rebalance_chan_sizing(w_vol_0, d0_dec, feat_map, st_cv0["chan_stats"])
    st_cv0["sized_weights"] = dict(w_sized_0)
    st_cv0["peak_tracker"] = {c: feat_map[c][d0_dec]["close"] for c in w_sized_0 if c != CASH_KEY and c in feat_map}
    st_cv0["pending_weights"] = dict(w_sized_0)

    prev_date = d0_dec

    for d_idx, d in enumerate(sim_dates):
        # Step A: Morning OPEN gap on existing holdings, rebalance at OPEN (10bps/side), then OPEN->CLOSE
        for m in model_names:
            st = state[m]
            w_prev = st["weights"]
            nav_prev = st["nav"]

            gap_ret = 0.0
            drifted_val: Dict[str, float] = {}
            for code, wt in w_prev.items():
                if code == CASH_KEY:
                    r_gap = 0.0
                else:
                    c_prev = feat_map[code][prev_date]["close"]
                    o_cur = feat_map[code][d]["open"]
                    r_gap = (o_cur / c_prev - 1.0) if c_prev > 0 else 0.0
                gap_ret += wt * r_gap
                drifted_val[code] = wt * (1.0 + r_gap)

            nav_open = nav_prev * (1.0 + gap_ret)
            tot_drifted = sum(drifted_val.values()) or 1.0
            w_open = {k: v / tot_drifted for k, v in drifted_val.items()}

            w_after = w_open
            tx_cost_rate = 0.0
            if st["pending_weights"] is not None:
                w_tgt = st["pending_weights"]
                all_keys = set(w_open.keys()) | set(w_tgt.keys())
                traded_notional = sum(abs(w_tgt.get(k, 0.0) - w_open.get(k, 0.0)) for k in all_keys if k != CASH_KEY)
                if traded_notional > 0.02:
                    tx_cost_rate = traded_notional * ONE_WAY_TX_COST
                    st["turnover_sum"] += traded_notional * 0.5
                    st["tx_cost_sum"] += tx_cost_rate
                    st["rebalance_days"] += 1
                    w_after = dict(w_tgt)
                st["pending_weights"] = None

            nav_after_open = nav_open * (1.0 - tx_cost_rate)

            intra_ret = 0.0
            end_val: Dict[str, float] = {}
            for code, wt in w_after.items():
                if code == CASH_KEY:
                    r_intra = CASH_DAILY_RET
                else:
                    o_cur = feat_map[code][d]["open"]
                    c_cur = feat_map[code][d]["close"]
                    r_intra = (c_cur / o_cur - 1.0) if o_cur > 0 else 0.0
                intra_ret += wt * r_intra
                end_val[code] = wt * (1.0 + r_intra)

            nav_close = nav_after_open * (1.0 + intra_ret)
            tot_end = sum(end_val.values()) or 1.0
            st["weights"] = {k: v / tot_end for k, v in end_val.items() if v > 1e-7}
            daily_r = (nav_close / nav_prev - 1.0) if nav_prev > 0 else 0.0
            st["nav"] = nav_close
            st["nav_series"].append(round(nav_close, 6))
            st["daily_rets"].append(daily_r)

        # Step B: After close of day d, compute causal decisions for day d+1 OPEN
        if d_idx + 1 < len(sim_dates):
            d_next = sim_dates[d_idx + 1]
            is_q_reb = d_next in q_decision_by_exec
            is_m_reb = d_next in m_decision_by_exec

            if is_q_reb:
                cur_q = q_decision_by_exec[d_next]
                state["Theme-Q"]["pending_weights"] = _compute_base_weights(cur_q, d, feat_map, use_vol_parity=False)

            if is_m_reb:
                cur_m = m_decision_by_exec[d_next]
                state["Theme-QM"]["pending_weights"] = _compute_base_weights(cur_m, d, feat_map, use_vol_parity=False)
                w_vol_m = _compute_base_weights(cur_m, d, feat_map, use_vol_parity=True)
                state["Theme-QM+Vol"]["pending_weights"] = dict(w_vol_m)

                st_cv = state["Theme-QM+Chan+Vol"]
                st_cv["active_regime"] = cur_m["regime"]["regime"]
                st_cv["stopped_set"].clear()
                w_sized = _apply_rebalance_chan_sizing(w_vol_m, d, feat_map, st_cv["chan_stats"])
                st_cv["sized_weights"] = dict(w_sized)
                st_cv["peak_tracker"] = {
                    c: feat_map[c][d]["close"]
                    for c in w_sized
                    if c != CASH_KEY and c in feat_map and d in feat_map[c]
                }
                st_cv["pending_weights"] = dict(w_sized)
            else:
                # 1. Model C mid-month volatility drift guard (only if large vol spike shifts weights >22%)
                w_vol_check = _compute_base_weights(cur_m, d, feat_map, use_vol_parity=True)
                cur_w_v = state["Theme-QM+Vol"]["weights"]
                drift_v = sum(abs(w_vol_check.get(k, 0.0) - cur_w_v.get(k, 0.0)) for k in set(w_vol_check) | set(cur_w_v))
                if drift_v >= 0.22:
                    state["Theme-QM+Vol"]["pending_weights"] = w_vol_check

                # 2. Model D causal mid-month Chan Macro Turning-Point Detector + Tail-Risk Structural Stop
                st_cv = state["Theme-QM+Chan+Vol"]
                bf = feat_map[BENCHMARK_ETF_CODE][d]
                cooldown_ok = (d_idx - st_cv["last_regime_switch_idx"]) >= 10
                regime_switched = False

                # 2a. Mid-month Policy/Bottom Breakout Upgrade (RISK_OFF -> NEUTRAL)
                if cooldown_ok and st_cv["active_regime"] == "RISK_OFF":
                    bull_breakout = (
                        bf["close"] > bf["ma20"] * 1.015
                        and bf["ret_5d"] >= 0.045
                        and (
                            bf["last_bi_dir"] == "up"
                            or bf["bi_div_bull"]
                            or (bf["recent_bsp_side"] == "buy" and bf["recent_bsp_age"] <= 15)
                        )
                    )
                    if bull_breakout:
                        q_ids = [p["theme_id"] for p in cur_q["picks"]]
                        mid_sel = select_top3_themes(d, feat_map, horizon="M", quarterly_active_ids=q_ids, max_themes=3, regime_override="NEUTRAL")
                        w_mid = _compute_base_weights(mid_sel, d, feat_map, use_vol_parity=True)
                        w_sized = _apply_rebalance_chan_sizing(w_mid, d, feat_map, st_cv["chan_stats"])
                        st_cv["sized_weights"] = dict(w_sized)
                        st_cv["stopped_set"].clear()
                        st_cv["peak_tracker"] = {c: feat_map[c][d]["close"] for c in w_sized if c != CASH_KEY and c in feat_map}
                        st_cv["pending_weights"] = dict(w_sized)
                        st_cv["active_regime"] = "NEUTRAL"
                        st_cv["last_regime_switch_idx"] = d_idx
                        st_cv["chan_stats"]["chan_regime_breakouts"] += 1
                        regime_switched = True

                # 2b. Mid-month Crash Defense Downgrade (RISK_ON -> RISK_OFF)
                if (not regime_switched) and cooldown_ok and st_cv["active_regime"] == "RISK_ON":
                    crash_breakdown = (
                        bf["zs_pos"] == "below_ZD"
                        and bf["close"] < bf["ma60"]
                        and bf["ret_20d"] <= -0.065
                        and bf["eff_vol20_ann"] >= 0.24
                    )
                    if crash_breakdown:
                        q_ids = [p["theme_id"] for p in cur_q["picks"]]
                        mid_sel = select_top3_themes(d, feat_map, horizon="M", quarterly_active_ids=q_ids, max_themes=3, regime_override="RISK_OFF")
                        w_mid = _compute_base_weights(mid_sel, d, feat_map, use_vol_parity=True)
                        st_cv["sized_weights"] = dict(w_mid)
                        st_cv["stopped_set"].clear()
                        st_cv["peak_tracker"] = {c: feat_map[c][d]["close"] for c in w_mid if c != CASH_KEY and c in feat_map}
                        st_cv["pending_weights"] = dict(w_mid)
                        st_cv["active_regime"] = "RISK_OFF"
                        st_cv["last_regime_switch_idx"] = d_idx
                        st_cv["chan_stats"]["chan_crash_defenses"] += 1
                        regime_switched = True

                # 2c. Single-ETF High-SNR Chan Structural Stop / Re-entry
                if not regime_switched:
                    w_cv_new, stop_changed = _check_midmonth_chan_stops(
                        st_cv["sized_weights"], d, feat_map, st_cv["peak_tracker"], st_cv["stopped_set"], st_cv["chan_stats"]
                    )
                    if stop_changed:
                        st_cv["pending_weights"] = w_cv_new

        prev_date = d

    # Build Benchmark NAV series (510300 ETF Total Return)
    b_nav0 = feat_map[BENCHMARK_ETF_CODE][d0_dec]["close"]
    bench_navs = [round(feat_map[BENCHMARK_ETF_CODE][d]["close"] / b_nav0, 6) for d in sim_dates]
    bench_rets = []
    p_b = 1.0
    for nv in bench_navs:
        bench_rets.append(nv / p_b - 1.0)
        p_b = nv

    return {
        "sim_dates": sim_dates,
        "init_decision_date": d0_dec,
        "models": state,
        "bench_etf_navs": bench_navs,
        "bench_etf_rets": bench_rets,
        "quarterly_ledger": quarterly_ledger,
        "monthly_ledger": monthly_ledger,
        "live_2027_q": live_q_2027,
        "live_2027_m": live_m_2027,
    }


# ---------------------------------------------------------------------------
# 4. Performance Analytics & Attribution
# ---------------------------------------------------------------------------

def calc_perf_metrics(
    navs: List[float],
    daily_rets: List[float],
    dates: List[str],
    bench_navs: List[float],
    turnover_sum: float = 0.0,
    tx_cost_sum: float = 0.0,
    rebalance_days: int = 0,
) -> Dict[str, Any]:
    n = len(navs)
    years = n / 252.0
    total_ret = navs[-1] - 1.0
    cagr = (navs[-1] ** (1.0 / max(years, 0.01)) - 1.0) if navs[-1] > 0 else -1.0

    b_total_ret = bench_navs[-1] - 1.0
    b_cagr = (bench_navs[-1] ** (1.0 / max(years, 0.01)) - 1.0) if bench_navs[-1] > 0 else -1.0

    peak = 1.0
    max_dd = 0.0
    dd_series = []
    for nv in navs:
        if nv > peak:
            peak = nv
        dd = nv / peak - 1.0
        dd_series.append(round(dd * 100.0, 2))
        if dd < max_dd:
            max_dd = dd

    ann_vol = statistics.stdev(daily_rets) * math.sqrt(252.0) if len(daily_rets) > 1 else 0.0
    sharpe = (cagr - CASH_ANNUAL_YIELD) / ann_vol if ann_vol > 1e-6 else 0.0
    calmar = cagr / abs(max_dd) if abs(max_dd) > 1e-6 else 0.0

    # Monthly excess win rate vs benchmark
    by_month_nav: Dict[str, Tuple[float, float]] = {}
    prev_nv, prev_bnv = 1.0, 1.0
    month_rets_p: Dict[str, float] = {}
    month_rets_b: Dict[str, float] = {}
    last_m = dates[0][:7]
    m_start_nv, m_start_bnv = 1.0, 1.0
    for idx, d in enumerate(dates):
        m = d[:7]
        if m != last_m:
            month_rets_p[last_m] = prev_nv / m_start_nv - 1.0
            month_rets_b[last_m] = prev_bnv / m_start_bnv - 1.0
            m_start_nv, m_start_bnv = prev_nv, prev_bnv
            last_m = m
        prev_nv, prev_bnv = navs[idx], bench_navs[idx]
    month_rets_p[last_m] = prev_nv / m_start_nv - 1.0
    month_rets_b[last_m] = prev_bnv / m_start_bnv - 1.0

    m_wins = sum(1 for m in month_rets_p if month_rets_p[m] > month_rets_b[m])
    m_win_rate = m_wins / max(len(month_rets_p), 1) * 100.0

    # Yearly returns
    yearly: Dict[str, float] = {}
    prev_y = dates[0][:4]
    y_start = 1.0
    prev_nv = 1.0
    for idx, d in enumerate(dates):
        y = d[:4]
        if y != prev_y:
            yearly[prev_y] = round((prev_nv / y_start - 1.0) * 100.0, 2)
            y_start = prev_nv
            prev_y = y
        prev_nv = navs[idx]
    yearly[prev_y] = round((prev_nv / y_start - 1.0) * 100.0, 2)

    return {
        "total_return_pct": round(total_ret * 100.0, 2),
        "cagr_pct": round(cagr * 100.0, 2),
        "excess_total_pct": round((total_ret - b_total_ret) * 100.0, 2),
        "excess_cagr_pct": round((cagr - b_cagr) * 100.0, 2),
        "max_drawdown_pct": round(max_dd * 100.0, 2),
        "ann_vol_pct": round(ann_vol * 100.0, 2),
        "sharpe": round(sharpe, 2),
        "calmar": round(calmar, 2),
        "monthly_win_rate_vs_bench_pct": round(m_win_rate, 1),
        "ann_turnover_x": round(turnover_sum / max(years, 0.01), 2),
        "total_tx_cost_pct": round(tx_cost_sum * 100.0, 2),
        "rebalance_days": rebalance_days,
        "yearly_returns_pct": yearly,
        "monthly_returns_pct": {k: round(v * 100.0, 2) for k, v in month_rets_p.items()},
        "dd_series": dd_series,
    }


def enrich_ledgers_with_realized(
    sim: Dict[str, Any],
    metrics_by_model: Dict[str, Dict[str, Any]],
    bench_metrics: Dict[str, Any],
) -> None:
    """Attach realized quarterly & monthly strategy vs CSI 300 returns to ledgers."""
    dates = sim["sim_dates"]
    m_full = metrics_by_model["Theme-QM+Chan+Vol"]["monthly_returns_pct"]
    m_qm = metrics_by_model["Theme-QM"]["monthly_returns_pct"]
    m_b = bench_metrics["monthly_returns_pct"]

    for item in sim["monthly_ledger"]:
        ym = item["effective_month"]
        item["realized_chan_vol_pct"] = m_full.get(ym, 0.0)
        item["realized_qm_pct"] = m_qm.get(ym, 0.0)
        item["realized_csi300_pct"] = m_b.get(ym, 0.0)
        item["excess_vs_csi300_pct"] = round(item["realized_chan_vol_pct"] - item["realized_csi300_pct"], 2)

    # Quarterly realized returns
    nav_q = sim["models"]["Theme-Q"]["nav_series"]
    nav_cv = sim["models"]["Theme-QM+Chan+Vol"]["nav_series"]
    nav_b = sim["bench_etf_navs"]

    q_bounds: Dict[str, Tuple[int, int]] = {}
    for idx, d in enumerate(dates):
        ql = _quarter_label(d)
        if ql not in q_bounds:
            q_bounds[ql] = (idx, idx)
        else:
            q_bounds[ql] = (q_bounds[ql][0], idx)

    for item in sim["quarterly_ledger"]:
        ql = item["effective_quarter"]
        if ql in q_bounds:
            i0, i1 = q_bounds[ql]
            p0_q = nav_q[i0 - 1] if i0 > 0 else 1.0
            p0_cv = nav_cv[i0 - 1] if i0 > 0 else 1.0
            p0_b = nav_b[i0 - 1] if i0 > 0 else 1.0
            r_q = round((nav_q[i1] / p0_q - 1.0) * 100.0, 2)
            r_cv = round((nav_cv[i1] / p0_cv - 1.0) * 100.0, 2)
            r_b = round((nav_b[i1] / p0_b - 1.0) * 100.0, 2)
            item["realized_theme_q_pct"] = r_q
            item["realized_chan_vol_pct"] = r_cv
            item["realized_csi300_pct"] = r_b
            item["excess_vs_csi300_pct"] = round(r_cv - r_b, 2)


# ---------------------------------------------------------------------------
# 5. Markdown Report & Interactive HTML Dashboard Generators
# ---------------------------------------------------------------------------

def render_markdown_report(payload: Dict[str, Any]) -> str:
    perf = payload["performance"]
    b_etf = perf["CSI300_ETF_510300"]
    b_idx = perf.get("CSI300_INDEX_000300")
    cv = perf["Theme-QM+Chan+Vol"]
    years = sorted(b_etf["yearly_returns_pct"].keys())

    lines: List[str] = [
        "# 2021–2027（6年）季度/月度主题轮动 × 缠论结构 × 波动率回测研究报告",
        "",
        f"- **生成时间（UTC+8）**：{payload['generated_at_cst']}",
        f"- **回测区间**：`{payload['start_date']}` ~ `{payload['end_date']}`（共 **{payload['trading_days']}** 个交易日，6 个完整自然年 / 24 个季度 / 72 个月）",
        "- **严格无未来函数与真实成本约束**：",
        "  - 每日对全部 ETF 从零逐根喂入 `CChan(trigger_step=True)`，仅使用 `t` 日收盘前已知 K 线计算笔/段/中枢/买卖点/背驰与波动率；",
        "  - 所有季度/月度换仓及日频缠论择时信号均在 **`t+1` 日开盘价（OPEN）** 撮合执行（不偷吃隔夜跳空）；",
        "  - 单边交易成本 **`10 bps`（0.10%，双边 0.20%）**，闲置现金仅按保守 **`1.8%` 年化**货币收益计息；",
        "  - 全部 ETF 与基准 `510300`（沪深300ETF）均采用**乘法总收益复权**（含分红再投资），动态过滤上市不足 60 个交易日的次新 ETF（如 `159516` 在 2023Q4 后自然纳入），零幸存者偏差。",
        "",
        "---",
        "",
        "## 一、核心结论：能否超越沪深300基准？（四组消融实验对比）",
        "",
        "| 策略 / 基准 | 6年累计收益 | 年化收益 (CAGR) | 相对510300年化超额 | 最大回撤 | 年化波动率 | 夏普比率 | 卡玛比率 | 月度跑赢胜率 | 年化换手 / 成本损耗 |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]

    order = [
        ("CSI300_INDEX_000300", "沪深300价格指数 (000300)"),
        ("CSI300_ETF_510300", "沪深300ETF全收益 (510300·主基准)"),
        ("Theme-Q", "Model A: 纯季度 Top-3 主题轮动（等权）"),
        ("Theme-QM", "Model B: 季度+月度 Top-3 主题轮动（等权）"),
        ("Theme-QM+Vol", "Model C: 主题轮动 + 反波动率 + 15%目标波幅"),
        ("Theme-QM+Chan+Vol", "**Model D: 完整版（主题 + 缠论拐点/结构择时 + 波动率）**"),
    ]
    for key, label in order:
        if key not in perf:
            continue
        p = perf[key]
        turn_str = "—" if key.startswith("CSI300") else f"{p['ann_turnover_x']:.1f}× / -{p['total_tx_cost_pct']:.2f}%"
        m_win = "—" if key.startswith("CSI300") else f"{p['monthly_win_rate_vs_bench_pct']:.1f}%"
        ex_str = "—" if key == "CSI300_ETF_510300" else f"{p['excess_cagr_pct']:+.2f}%"
        lines.append(
            f"| {label} | `{p['total_return_pct']:+.2f}%` | `{p['cagr_pct']:+.2f}%` | `{ex_str}` | "
            f"`{p['max_drawdown_pct']:.2f}%` | `{p['ann_vol_pct']:.2f}%` | `{p['sharpe']:.2f}` | "
            f"`{p['calmar']:.2f}` | `{m_win}` | `{turn_str}` |"
        )

    lines += [
        "",
        "### 缠论日线结构与波动率风控触发归因（Model D · 6年累计）",
        f"- 缠论月中宏观反转抢跑（`RISK_OFF → 转攻守平衡`）：**{payload['chan_stats'].get('chan_regime_breakouts', 0)}** 次",
        f"- 缠论月中破位紧急避险（`RISK_ON → 转避险`）：**{payload['chan_stats'].get('chan_crash_defenses', 0)}** 次",
        f"- 缠论日线中枢下沿破位止损（`ZD - 1.8×ATR14`）：**{payload['chan_stats']['chan_zs_stops']}** 次",
        f"- 波动率尾部回撤止损（`max(3.5×ATR14, 12%)`）：**{payload['chan_stats']['vol_trail_stops']}** 次",
        f"- 调仓日缠论卖点 / 顶背驰降仓（`0.65×`）：**{payload['chan_stats']['chan_div_trims']}** 次 · 强多结构加权（`1.12×`）：**{payload['chan_stats']['chan_bull_boosts']}** 次 · 站回MA20接回：**{payload['chan_stats']['chan_reentries']}** 次",
        "",
        "---",
        "",
        "## 二、逐年收益表现拆解（2021–2026）",
        "",
        "| 年份 | 沪深300指数 | 沪深300ETF (510300) | Theme-Q | Theme-QM | Theme-QM+Vol | **Theme-QM+Chan+Vol** | **完整版年超额(vs 510300)** |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for y in years:
        bi = b_idx["yearly_returns_pct"].get(y, 0.0) if b_idx else 0.0
        be = b_etf["yearly_returns_pct"].get(y, 0.0)
        rq = perf["Theme-Q"]["yearly_returns_pct"].get(y, 0.0)
        rqm = perf["Theme-QM"]["yearly_returns_pct"].get(y, 0.0)
        rv = perf["Theme-QM+Vol"]["yearly_returns_pct"].get(y, 0.0)
        rcv = cv["yearly_returns_pct"].get(y, 0.0)
        ex = rcv - be
        mark = "✅" if ex > 0 else "⚠️"
        lines.append(
            f"| **{y}** | `{bi:+.2f}%` | `{be:+.2f}%` | `{rq:+.2f}%` | `{rqm:+.2f}%` | `{rv:+.2f}%` | **`{rcv:+.2f}%`** | {mark} `{ex:+.2f}%` |"
        )

    lines += [
        "",
        "---",
        "",
        "## 三、2021Q1–2026Q4 季度战略主线台账（每季最多 3 个主题）",
        "",
        "| 季度 | 决策日宏观体制 | 季度 Top-≤3 主题（映射ETF） | Theme-Q 收益 | 完整版收益 | 510300 基准 | 完整版超额 |",
        "| --- | --- | --- | ---: | ---: | ---: | ---: |",
    ]
    for q in payload["quarterly_ledger"]:
        picks_str = " / ".join(f"{p['short_cn']}({p['etf_code']})" for p in q["picks"])
        ex = q.get("excess_vs_csi300_pct", 0.0)
        lines.append(
            f"| `{q['effective_quarter']}` | {q['regime']['regime_cn']} | {picks_str} | "
            f"`{q.get('realized_theme_q_pct', 0.0):+.2f}%` | `{q.get('realized_chan_vol_pct', 0.0):+.2f}%` | "
            f"`{q.get('realized_csi300_pct', 0.0):+.2f}%` | `{'✅' if ex >= 0 else '⚠️'} {ex:+.2f}%` |"
        )

    # Live 2027Q1 & 2027-01 forecast
    lq = payload["live_2027_q"]
    lm = payload["live_2027_m"]
    lines += [
        "",
        "---",
        "",
        f"## 四、迈入 2027 实盘展望（截至 `{payload['end_date']}` 收盘无未来数据推演）",
        "",
        f"- **2027 Q1 季度战略主线（{lq['regime']['regime_cn']}，市场宽度 {lq['regime']['equity_breadth']*100:.0f}%）**：",
    ]
    for idx, p in enumerate(lq["picks"], 1):
        lines.append(
            f"  {idx}. **{p['name_cn']}** → `{p['etf_code']} {p['etf_name']}`（综合分 `{p['score']:+.2f}`，60日 `{p['ret_60d_pct']:+.1f}%`，年化波幅 `{p['vol20_ann_pct']:.1f}%`，日线缠论 `{p['zs_pos']}` / 分 `{p['chan_score']:+.2f}`）"
        )
    lines.append(f"- **2027-01 月度战术精选（锚定 Q1 主线 + 月度动量/缠论校准）**：")
    for idx, p in enumerate(lm["picks"], 1):
        lines.append(
            f"  {idx}. **{p['name_cn']}** → `{p['etf_code']} {p['etf_name']}`（综合分 `{p['score']:+.2f}`，20日 `{p['ret_20d_pct']:+.1f}%`，60日 `{p['ret_60d_pct']:+.1f}%`，缠论 `{p['zs_pos']}` / BSP `{p['bsp']}`）"
        )

    lines += [
        "",
        "---",
        "",
        "## 五、数据源与复权完整性审计",
        "",
        "| 代码 | 来源 | 复权 | 首日 ~ 末日 | K线数 | 校验 |",
        "| --- | --- | --- | --- | ---: | --- |",
    ]
    for code, m in sorted(payload["data_audit"].items()):
        lines.append(
            f"| `{code}` | `{m['source']}` | `{'是' if m['adjusted'] else '指数'}` | `{m['first_date']} ~ {m['last_date']}` | {m['bars']} | `{m['validation']}` |"
        )

    lines += [
        "",
        "> **免责声明**：本报告为历史量化策略回测与缠论/波动率研究实验，虽已严格执行零未来函数、次日开盘价撮合与双边 0.20% 交易成本扣除，但历史业绩不代表未来表现，不构成任何投资建议。",
    ]
    return "\n".join(lines) + "\n"


def render_html_dashboard(payload: Dict[str, Any]) -> str:
    """Render a self-contained interactive dark quant HTML dashboard."""
    # Downsample daily equity curve slightly if needed? 1455 points is super light (<80KB) - keep every trading day!
    embed = {
        "dates": payload["dates"],
        "navs": payload["nav_curves"],
        "dds": {k: v["dd_series"] for k, v in payload["performance"].items()},
        "performance": {
            k: {mk: mv for mk, mv in v.items() if mk not in ("dd_series", "monthly_returns_pct")}
            for k, v in payload["performance"].items()
        },
        "quarterly_ledger": payload["quarterly_ledger"],
        "monthly_ledger": payload["monthly_ledger"],
        "live_2027_q": payload["live_2027_q"],
        "live_2027_m": payload["live_2027_m"],
        "chan_stats": payload["chan_stats"],
        "themes": [
            {"id": t.theme_id, "name": t.name_cn, "short": t.short_cn, "cat": t.category_cn, "color": t.color}
            for t in THEMES
        ],
        "meta": {
            "generated_at": payload["generated_at_cst"],
            "start_date": payload["start_date"],
            "end_date": payload["end_date"],
            "trading_days": payload["trading_days"],
        },
    }
    json_str = json.dumps(embed, ensure_ascii=False).replace("</script>", "<\\/script>")

    return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8" />
<meta name="viewport" content="width=device-width, initial-scale=1.0" />
<title>2021–2027 主题轮动 × 缠论结构 × 波动率回测看板</title>
<style>
  :root {{
    --bg: #0b1120; --panel: #111827; --panel2: #1e293b; --border: #263248;
    --text: #e2e8f0; --muted: #94a3b8; --green: #22c55e; --red: #ef4444;
    --amber: #f59e0b; --cyan: #38bdf8; --purple: #a855f7;
  }}
  * {{ box-sizing: border-box; margin: 0; padding: 0; }}
  body {{ background: var(--bg); color: var(--text); font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif; line-height: 1.5; padding: 18px; }}
  .wrap {{ max-width: 1380px; margin: 0 auto; display: flex; flex-direction: column; gap: 16px; }}
  .header {{ background: linear-gradient(135deg, #0f172a, #172554); border: 1px solid var(--border); border-radius: 14px; padding: 18px 22px; display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px; }}
  .header h1 {{ font-size: 20px; font-weight: 700; color: #f8fafc; }}
  .header .sub {{ font-size: 12.5px; color: var(--muted); margin-top: 4px; }}
  .pill {{ display: inline-flex; align-items: center; gap: 6px; padding: 4px 10px; border-radius: 999px; font-size: 12px; font-weight: 600; background: rgba(56,189,248,0.14); color: var(--cyan); border: 1px solid rgba(56,189,248,0.3); }}
  .kpi-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: 12px; }}
  .kpi {{ background: var(--panel); border: 1px solid var(--border); border-radius: 12px; padding: 14px 16px; }}
  .kpi .lbl {{ font-size: 12px; color: var(--muted); }}
  .kpi .val {{ font-size: 24px; font-weight: 800; margin-top: 4px; font-variant-numeric: tabular-nums; }}
  .kpi .delta {{ font-size: 12px; margin-top: 4px; color: var(--muted); }}
  .pos {{ color: var(--green); }} .neg {{ color: var(--red); }} .warn {{ color: var(--amber); }}
  .card {{ background: var(--panel); border: 1px solid var(--border); border-radius: 14px; padding: 16px 18px; }}
  .card-head {{ display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 10px; margin-bottom: 12px; }}
  .card-title {{ font-size: 15px; font-weight: 700; color: #f1f5f9; }}
  .controls {{ display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }}
  .btn {{ background: var(--panel2); color: var(--text); border: 1px solid var(--border); border-radius: 8px; padding: 5px 11px; font-size: 12px; cursor: pointer; transition: all .15s; }}
  .btn.active, .btn:hover {{ background: rgba(56,189,248,0.18); border-color: var(--cyan); color: #fff; }}
  canvas {{ width: 100%; display: block; border-radius: 8px; background: #090f1d; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 12.5px; font-variant-numeric: tabular-nums; }}
  th, td {{ padding: 8px 10px; border-bottom: 1px solid rgba(148,163,184,0.12); text-align: right; }}
  th:first-child, td:first-child {{ text-align: left; }}
  th {{ color: var(--muted); font-weight: 600; background: rgba(15,23,42,0.6); position: sticky; top: 0; }}
  tr.highlight {{ background: rgba(56,189,248,0.08); font-weight: 700; }}
  .badge {{ display: inline-block; padding: 2px 7px; border-radius: 6px; font-size: 11px; font-weight: 600; margin: 1px 3px 1px 0; }}
  .reg-RISK_ON {{ background: rgba(34,197,94,0.16); color: #4ade80; border: 1px solid rgba(34,197,94,0.35); }}
  .reg-NEUTRAL {{ background: rgba(245,158,11,0.16); color: #fbbf24; border: 1px solid rgba(245,158,11,0.35); }}
  .reg-RISK_OFF {{ background: rgba(239,68,68,0.16); color: #f87171; border: 1px solid rgba(239,68,68,0.35); }}
  .two-col {{ display: grid; grid-template-columns: 1fr 1fr; gap: 16px; }}
  @media (max-width: 960px) {{ .two-col {{ grid-template-columns: 1fr; }} }}
  .scroll-box {{ max-height: 430px; overflow-y: auto; border: 1px solid var(--border); border-radius: 10px; }}
  .live-box {{ display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }}
  @media (max-width: 820px) {{ .live-box {{ grid-template-columns: 1fr; }} }}
  .live-card {{ background: rgba(30,41,59,0.55); border: 1px solid var(--border); border-radius: 10px; padding: 12px 14px; }}
  .legend {{ display: flex; flex-wrap: wrap; gap: 12px; font-size: 12px; margin-bottom: 8px; }}
  .leg-item {{ display: inline-flex; align-items: center; gap: 6px; cursor: pointer; user-select: none; }}
  .leg-dot {{ width: 10px; height: 10px; border-radius: 3px; }}
</style>
</head>
<body>
<div class="wrap">
  <div class="header">
    <div>
      <h1>2021–2027（6年）季度/月度主题轮动 × 缠论结构 × 波动率回测看板</h1>
      <div class="sub" id="metaSub"></div>
    </div>
    <div style="display:flex;gap:8px;flex-wrap:wrap;">
      <span class="pill">零未来函数 · 逐根 CChan</span>
      <span class="pill">次日开盘撮合 · 单边 10bps</span>
      <span class="pill">全收益复权 vs 沪深300</span>
    </div>
  </div>

  <div class="kpi-grid" id="kpiGrid"></div>

  <div class="card">
    <div class="card-head">
      <div class="card-title">一、6年累计净值曲线与水下回撤（2021–2026）</div>
      <div class="controls">
        <button class="btn active" id="btnLinear" onclick="setScale('linear')">线性坐标</button>
        <button class="btn" id="btnLog" onclick="setScale('log')">对数坐标</button>
      </div>
    </div>
    <div class="legend" id="chartLegend"></div>
    <canvas id="navCanvas" height="330"></canvas>
    <div style="height:10px"></div>
    <canvas id="ddCanvas" height="140"></canvas>
  </div>

  <div class="two-col">
    <div class="card">
      <div class="card-head"><div class="card-title">二、四组消融实验核心指标对比</div></div>
      <div style="overflow-x:auto"><table id="ablationTable"></table></div>
    </div>
    <div class="card">
      <div class="card-head"><div class="card-title">三、逐年收益对比（2021–2026）</div></div>
      <canvas id="yearCanvas" height="250"></canvas>
    </div>
  </div>

  <div class="card">
    <div class="card-head"><div class="card-title">四、迈入 2027 实盘前瞻：2027Q1 季度主线 & 2027-01 月度精选（无未来数据）</div></div>
    <div class="live-box" id="live2027"></div>
  </div>

  <div class="card">
    <div class="card-head">
      <div class="card-title">五、2021–2026 季度 / 月度 Top-3 主题轮动台账</div>
      <div class="controls">
        <button class="btn active" id="btnTabQ" onclick="switchLedger('Q')">24 个季度主线</button>
        <button class="btn" id="btnTabM" onclick="switchLedger('M')">72 个月度精选</button>
        <select class="btn" id="yearFilter" onchange="renderLedger()">
          <option value="ALL">全部年份 (2021–2026)</option>
          <option value="2021">2021</option><option value="2022">2022</option>
          <option value="2023">2023</option><option value="2024">2024</option>
          <option value="2025">2025</option><option value="2026">2026</option>
        </select>
      </div>
    </div>
    <div class="scroll-box"><table id="ledgerTable"></table></div>
  </div>
</div>

<script>
const DATA = {json_str};

const SERIES_META = [
  {{ key: "Theme-QM+Chan+Vol", label: "完整版: 主题+缠论+波动率", color: "#38bdf8", width: 2.6 }},
  {{ key: "Theme-QM+Vol", label: "主题+波动率(无缠论)", color: "#a855f7", width: 1.9 }},
  {{ key: "Theme-QM", label: "季+月主题轮动(等权)", color: "#22c55e", width: 1.6 }},
  {{ key: "Theme-Q", label: "纯季度主题轮动(等权)", color: "#f59e0b", width: 1.5 }},
  {{ key: "CSI300_ETF_510300", label: "沪深300ETF (510300·全收益)", color: "#94a3b8", width: 2.0, dash: [6, 4] }},
  {{ key: "CSI300_INDEX_000300", label: "沪深300价格指数 (000300)", color: "#64748b", width: 1.4, dash: [3, 3] }},
];

const THEME_COLOR = {{}};
DATA.themes.forEach(t => THEME_COLOR[t.id] = t.color);

let scaleMode = "linear";
let hiddenSeries = new Set(["CSI300_INDEX_000300"]);
let ledgerMode = "Q";

function fmtPct(v) {{
  const s = (v >= 0 ? "+" : "") + Number(v).toFixed(2) + "%";
  return `<span class="${{v >= 0 ? 'pos' : 'neg'}}">${{s}}</span>`;
}}

function initDashboard() {{
  document.getElementById("metaSub").textContent =
    `区间: ${{DATA.meta.start_date}} ~ ${{DATA.meta.end_date}} (${{DATA.meta.trading_days}} 交易日) · 生成时间: ${{DATA.meta.generated_at}} CST`;

  // KPI cards
  const cv = DATA.performance["Theme-QM+Chan+Vol"];
  const bm = DATA.performance["CSI300_ETF_510300"];
  const cs = DATA.chan_stats;
  const kpis = [
    {{ lbl: "完整版 6 年累计收益", val: (cv.total_return_pct>=0?"+":"")+cv.total_return_pct.toFixed(2)+"%", cls: cv.total_return_pct>=0?"pos":"neg", delta: `沪深300ETF: ${{bm.total_return_pct>=0?"+":""}}${{bm.total_return_pct.toFixed(2)}}% · 超额 ${{(cv.excess_total_pct>=0?"+":"")+cv.excess_total_pct.toFixed(2)}}%` }},
    {{ lbl: "年化收益 (CAGR)", val: (cv.cagr_pct>=0?"+":"")+cv.cagr_pct.toFixed(2)+"%", cls: cv.cagr_pct>=0?"pos":"neg", delta: `年化超额 vs 510300: ${{(cv.excess_cagr_pct>=0?"+":"")+cv.excess_cagr_pct.toFixed(2)}}%` }},
    {{ lbl: "最大回撤 (MaxDD)", val: cv.max_drawdown_pct.toFixed(2)+"%", cls: Math.abs(cv.max_drawdown_pct) < Math.abs(bm.max_drawdown_pct) ? "pos" : "warn", delta: `沪深300ETF回撤: ${{bm.max_drawdown_pct.toFixed(2)}}%` }},
    {{ lbl: "夏普 / 卡玛比率", val: `${{cv.sharpe.toFixed(2)}} / ${{cv.calmar.toFixed(2)}}`, cls: "pos", delta: `沪深300ETF: ${{bm.sharpe.toFixed(2)}} / ${{bm.calmar.toFixed(2)}}` }},
    {{ lbl: "月度跑赢胜率 (72月)", val: cv.monthly_win_rate_vs_bench_pct.toFixed(1)+"%", cls: cv.monthly_win_rate_vs_bench_pct>=50?"pos":"warn", delta: `年化换手 ${{cv.ann_turnover_x.toFixed(1)}}× · 6年总成本 -${{cv.total_tx_cost_pct.toFixed(2)}}%` }},
    {{ lbl: "缠论拐点 + 波动风控", val: `${{(cs.chan_regime_breakouts||0)}} 反转 / ${{(cs.chan_crash_defenses||0)}} 避险`, cls: "", delta: `结构止损 ${{cs.chan_zs_stops + cs.vol_trail_stops}} 次 · 卖点降仓 ${{cs.chan_div_trims}} 次 · 强多加权 ${{cs.chan_bull_boosts}} 次` }},
  ];
  document.getElementById("kpiGrid").innerHTML = kpis.map(k =>
    `<div class="kpi"><div class="lbl">${{k.lbl}}</div><div class="val ${{k.cls}}">${{k.val}}</div><div class="delta">${{k.delta}}</div></div>`
  ).join("");

  // Legend
  document.getElementById("chartLegend").innerHTML = SERIES_META.map(s =>
    `<div class="leg-item" id="leg-${{s.key}}" onclick="toggleSeries('${{s.key}}')" style="opacity:${{hiddenSeries.has(s.key)?0.35:1}}">
      <span class="leg-dot" style="background:${{s.color}}"></span><span>${{s.label}}</span>
    </div>`
  ).join("");

  // Ablation table
  const rows = SERIES_META.filter(s => DATA.performance[s.key]).map(s => {{
    const p = DATA.performance[s.key];
    const hl = s.key === "Theme-QM+Chan+Vol" ? "highlight" : "";
    return `<tr class="${{hl}}">
      <td><span class="leg-dot" style="background:${{s.color}};display:inline-block;margin-right:6px"></span>${{s.label}}</td>
      <td>${{fmtPct(p.total_return_pct)}}</td>
      <td>${{fmtPct(p.cagr_pct)}}</td>
      <td class="neg">${{p.max_drawdown_pct.toFixed(2)}}%</td>
      <td>${{p.ann_vol_pct.toFixed(1)}}%</td>
      <td>${{p.sharpe.toFixed(2)}}</td>
      <td>${{p.calmar.toFixed(2)}}</td>
    </tr>`;
  }}).join("");
  document.getElementById("ablationTable").innerHTML =
    `<thead><tr><th>模型 / 基准</th><th>6年收益</th><th>CAGR</th><th>最大回撤</th><th>波动率</th><th>夏普</th><th>卡玛</th></tr></thead><tbody>${{rows}}</tbody>`;

  // Live 2027
  renderLive2027();
  renderCharts();
  renderYearlyBars();
  renderLedger();
}}

function toggleSeries(key) {{
  if (hiddenSeries.has(key)) hiddenSeries.delete(key); else hiddenSeries.add(key);
  document.getElementById("leg-" + key).style.opacity = hiddenSeries.has(key) ? 0.35 : 1;
  renderCharts();
}}

function setScale(mode) {{
  scaleMode = mode;
  document.getElementById("btnLinear").classList.toggle("active", mode === "linear");
  document.getElementById("btnLog").classList.toggle("active", mode === "log");
  renderCharts();
}}

function renderLive2027() {{
  const cards = [
    {{ title: `2027 季度战略主线 (${{DATA.live_2027_q.effective_quarter}})`, data: DATA.live_2027_q }},
    {{ title: `2027 月度战术精选 (${{DATA.live_2027_m.effective_month}})`, data: DATA.live_2027_m }},
  ];
  document.getElementById("live2027").innerHTML = cards.map(c => {{
    const r = c.data.regime;
    const picks = c.data.picks.map((p, i) => `
      <div style="display:flex;justify-content:space-between;align-items:center;padding:7px 0;border-bottom:1px solid rgba(148,163,184,0.12);">
        <div>
          <span class="badge" style="background:${{THEME_COLOR[p.theme_id]||'#38bdf8'}}22;color:${{THEME_COLOR[p.theme_id]||'#38bdf8'}};border:1px solid ${{THEME_COLOR[p.theme_id]||'#38bdf8'}}66">${{i+1}}. ${{p.name_cn}}</span>
          <strong style="font-size:13px">${{p.etf_code}} ${{p.etf_name}}</strong>
        </div>
        <div style="font-size:12px;color:#94a3b8;text-align:right">
          分 <strong>${{p.score>=0?"+":""}}${{p.score.toFixed(2)}}</strong> · 60日 ${{fmtPct(p.ret_60d_pct)}} · 缠论 <code>${{p.zs_pos}}</code>
        </div>
      </div>`).join("");
    return `<div class="live-card">
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;">
        <strong>${{c.title}}</strong>
        <span class="badge reg-${{r.regime}}">${{r.regime_cn}} (宽度 ${{Math.round(r.equity_breadth*100)}}%)</span>
      </div>
      ${{picks}}
    </div>`;
  }}).join("");
}}

function renderCharts() {{
  const navC = document.getElementById("navCanvas");
  const ddC = document.getElementById("ddCanvas");
  const dpr = window.devicePixelRatio || 1;
  const W = navC.clientWidth || 1100;
  navC.width = W * dpr; navC.height = 330 * dpr;
  ddC.width = W * dpr; ddC.height = 140 * dpr;

  const ctx = navC.getContext("2d"); ctx.scale(dpr, dpr);
  const dctx = ddC.getContext("2d"); dctx.scale(dpr, dpr);

  const active = SERIES_META.filter(s => !hiddenSeries.has(s.key) && DATA.navs[s.key]);
  const N = DATA.dates.length;
  const pad = {{ l: 56, r: 18, t: 16, b: 26 }};
  const cw = W - pad.l - pad.r, ch = 330 - pad.t - pad.b;

  // Min/Max NAV
  let ymin = Infinity, ymax = -Infinity;
  active.forEach(s => {{
    DATA.navs[s.key].forEach(v => {{
      const yv = scaleMode === "log" ? Math.log(Math.max(v, 0.1)) : v;
      if (yv < ymin) ymin = yv;
      if (yv > ymax) ymax = yv;
    }});
  }});
  const ypad = (ymax - ymin) * 0.08 || 0.1;
  ymin -= ypad; ymax += ypad;

  const xOf = i => pad.l + (i / Math.max(N - 1, 1)) * cw;
  const yOf = v => {{
    const yv = scaleMode === "log" ? Math.log(Math.max(v, 0.1)) : v;
    return pad.t + ch - ((yv - ymin) / (ymax - ymin)) * ch;
  }};

  ctx.clearRect(0, 0, W, 330);
  // Grid lines
  ctx.strokeStyle = "rgba(148,163,184,0.12)"; ctx.lineWidth = 1; ctx.font = "11px monospace"; ctx.fillStyle = "#94a3b8";
  for (let g = 0; g <= 5; g++) {{
    const yv = ymin + (ymax - ymin) * (g / 5);
    const py = pad.t + ch - (g / 5) * ch;
    ctx.beginPath(); ctx.moveTo(pad.l, py); ctx.lineTo(W - pad.r, py); ctx.stroke();
    const disp = scaleMode === "log" ? Math.exp(yv) : yv;
    ctx.fillText(disp.toFixed(2), 8, py + 4);
  }}
  // Year markers
  let lastY = "";
  for (let i = 0; i < N; i++) {{
    const y = DATA.dates[i].slice(0, 4);
    if (y !== lastY) {{
      const px = xOf(i);
      ctx.beginPath(); ctx.moveTo(px, pad.t); ctx.lineTo(px, pad.t + ch); ctx.stroke();
      ctx.fillText(y, px + 3, 330 - 8);
      lastY = y;
    }}
  }}
  // Plot NAV lines
  active.forEach(s => {{
    const arr = DATA.navs[s.key];
    ctx.save();
    ctx.strokeStyle = s.color; ctx.lineWidth = s.width;
    if (s.dash) ctx.setLineDash(s.dash);
    ctx.beginPath();
    for (let i = 0; i < N; i++) {{
      const px = xOf(i), py = yOf(arr[i]);
      if (i === 0) ctx.moveTo(px, py); else ctx.lineTo(px, py);
    }}
    ctx.stroke();
    ctx.restore();
  }});

  // Drawdown chart
  const dh = 140 - 16 - 20;
  let ddMin = -5;
  active.forEach(s => {{
    (DATA.dds[s.key] || []).forEach(v => {{ if (v < ddMin) ddMin = v; }});
  }});
  ddMin = Math.floor(ddMin / 5) * 5 - 2;
  const yDD = v => 14 + (v / ddMin) * dh;
  dctx.clearRect(0, 0, W, 140);
  dctx.strokeStyle = "rgba(148,163,184,0.12)"; dctx.font = "11px monospace"; dctx.fillStyle = "#94a3b8";
  [0, ddMin * 0.5, ddMin].forEach(val => {{
    const py = yDD(val);
    dctx.beginPath(); dctx.moveTo(pad.l, py); dctx.lineTo(W - pad.r, py); dctx.stroke();
    dctx.fillText(val.toFixed(0) + "%", 8, py + 4);
  }});
  active.forEach(s => {{
    const arr = DATA.dds[s.key] || [];
    dctx.save();
    dctx.strokeStyle = s.color; dctx.lineWidth = s.key === "Theme-QM+Chan+Vol" ? 2.0 : 1.3;
    if (s.dash) dctx.setLineDash(s.dash);
    dctx.beginPath();
    for (let i = 0; i < arr.length; i++) {{
      const px = xOf(i), py = yDD(arr[i]);
      if (i === 0) dctx.moveTo(px, py); else dctx.lineTo(px, py);
    }}
    dctx.stroke();
    dctx.restore();
  }});
}}

function renderYearlyBars() {{
  const c = document.getElementById("yearCanvas");
  const dpr = window.devicePixelRatio || 1;
  const W = c.clientWidth || 540, H = 250;
  c.width = W * dpr; c.height = H * dpr;
  const ctx = c.getContext("2d"); ctx.scale(dpr, dpr);

  const years = Object.keys(DATA.performance["CSI300_ETF_510300"].yearly_returns_pct).sort();
  const keys = [
    {{ k: "CSI300_ETF_510300", color: "#94a3b8", lbl: "510300" }},
    {{ k: "Theme-QM", color: "#22c55e", lbl: "Theme-QM" }},
    {{ k: "Theme-QM+Chan+Vol", color: "#38bdf8", lbl: "完整版" }},
  ];
  let vmin = -10, vmax = 10;
  years.forEach(y => keys.forEach(s => {{
    const v = DATA.performance[s.k].yearly_returns_pct[y] || 0;
    if (v < vmin) vmin = v; if (v > vmax) vmax = v;
  }}));
  vmin -= 6; vmax += 8;
  const pad = {{ l: 44, r: 12, t: 22, b: 28 }};
  const cw = W - pad.l - pad.r, ch = H - pad.t - pad.b;
  const yOf = v => pad.t + ch - ((v - vmin) / (vmax - vmin)) * ch;
  const y0 = yOf(0);

  ctx.clearRect(0, 0, W, H);
  ctx.strokeStyle = "rgba(148,163,184,0.22)"; ctx.beginPath(); ctx.moveTo(pad.l, y0); ctx.lineTo(W - pad.r, y0); ctx.stroke();
  ctx.font = "11px monospace"; ctx.fillStyle = "#94a3b8";
  [vmin, 0, vmax].forEach(v => ctx.fillText(v.toFixed(0) + "%", 4, yOf(v) + 4));

  const grpW = cw / years.length;
  const barW = Math.min(22, (grpW - 14) / keys.length);
  years.forEach((y, yi) => {{
    const gx = pad.l + yi * grpW + (grpW - barW * keys.length - 4) / 2;
    keys.forEach((s, ki) => {{
      const v = DATA.performance[s.k].yearly_returns_pct[y] || 0;
      const bx = gx + ki * (barW + 2);
      const by = v >= 0 ? yOf(v) : y0;
      const bh = Math.max(2, Math.abs(yOf(v) - y0));
      ctx.fillStyle = s.color;
      ctx.fillRect(bx, by, barW, bh);
    }});
    ctx.fillStyle = "#cbd5e1"; ctx.fillText(y, pad.l + yi * grpW + grpW / 2 - 14, H - 8);
  }});
}}

function switchLedger(mode) {{
  ledgerMode = mode;
  document.getElementById("btnTabQ").classList.toggle("active", mode === "Q");
  document.getElementById("btnTabM").classList.toggle("active", mode === "M");
  renderLedger();
}}

function renderLedger() {{
  const yr = document.getElementById("yearFilter").value;
  const src = ledgerMode === "Q" ? DATA.quarterly_ledger : DATA.monthly_ledger;
  const filtered = src.filter(r => {{
    const p = ledgerMode === "Q" ? r.effective_quarter : r.effective_month;
    return yr === "ALL" || p.startsWith(yr);
  }});
  const rows = filtered.map(r => {{
    const period = ledgerMode === "Q" ? r.effective_quarter : r.effective_month;
    const reg = r.regime;
    const badges = r.picks.map(p => {{
      const col = THEME_COLOR[p.theme_id] || "#38bdf8";
      return `<span class="badge" style="background:${{col}}20;color:${{col}};border:1px solid ${{col}}55">${{p.short_cn}} · ${{p.etf_code}}</span>`;
    }}).join("");
    const stratR = r.realized_chan_vol_pct ?? 0;
    const benchR = r.realized_csi300_pct ?? 0;
    const exR = r.excess_vs_csi300_pct ?? 0;
    return `<tr>
      <td><strong>${{period}}</strong></td>
      <td style="text-align:left"><span class="badge reg-${{reg.regime}}">${{reg.regime_cn}}</span></td>
      <td style="text-align:left">${{badges}}</td>
      <td>${{fmtPct(stratR)}}</td>
      <td>${{fmtPct(benchR)}}</td>
      <td>${{fmtPct(exR)}}</td>
    </tr>`;
  }}).join("");
  document.getElementById("ledgerTable").innerHTML =
    `<thead><tr><th>周期</th><th style="text-align:left">宏观体制</th><th style="text-align:left">入选 Top-≤3 主题与 ETF</th><th>完整版收益</th><th>510300基准</th><th>超额收益</th></tr></thead><tbody>${{rows}}</tbody>`;
}}

window.addEventListener("resize", () => {{ renderCharts(); renderYearlyBars(); }});
initDashboard();
</script>
</body>
</html>"""


# ---------------------------------------------------------------------------
# 6. CLI Entrypoint
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="2021-2027 Quarterly/Monthly Theme + Chan + Volatility Backtest")
    parser.add_argument("--start-date", default="2021-01-01")
    parser.add_argument("--end-date", default="2026-12-31")
    parser.add_argument("--warmup-start", default="2019-06-01")
    parser.add_argument("--out", default="reports/theme_research")
    parser.add_argument("--cache-dir", default="/tmp/theme_etf_cache")
    args = parser.parse_args()

    t0 = time.time()
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    cache_dir = Path(args.cache_dir) if args.cache_dir else None

    print(f"[1/4] Fetching multiplicatively adjusted daily histories ({args.warmup_start} ~ {args.end_date})...", flush=True)
    etf_dfs: Dict[str, pd.DataFrame] = {}
    data_audit: Dict[str, Dict[str, Any]] = {}
    for code, name in list_all_etf_codes():
        try:
            df, meta = fetch_etf_daily_history(code, start_date=args.warmup_start, end_date="2027-01-05", cache_dir=cache_dir)
            etf_dfs[code] = df
            data_audit[code] = meta
            print(f"  OK {code} ({name}): {meta['bars']} bars [{meta['first_date']}..{meta['last_date']}] via {meta['source']}", flush=True)
        except Exception as e:
            print(f"  WARN {code} ({name}) failed: {e}", flush=True)

    if BENCHMARK_ETF_CODE not in etf_dfs:
        raise RuntimeError(f"Benchmark {BENCHMARK_ETF_CODE} failed to load!")

    # Fetch CSI 300 price index for reference
    idx_df = None
    try:
        idx_df, idx_meta = fetch_index_daily_history(BENCHMARK_INDEX_CODE, start_date=args.warmup_start, end_date="2027-01-05", cache_dir=cache_dir)
        data_audit[BENCHMARK_INDEX_CODE] = idx_meta
        print(f"  OK {BENCHMARK_INDEX_CODE}: {idx_meta['bars']} bars via {idx_meta['source']}", flush=True)
    except Exception as e:
        print(f"  WARN index {BENCHMARK_INDEX_CODE} failed: {e}", flush=True)

    print("[2/4] Computing strict zero-lookahead incremental daily CChan & volatility features...", flush=True)
    feat_map: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for code, df in etf_dfs.items():
        tc = time.time()
        feat_map[code] = compute_causal_etf_features(code, df)
        print(f"  CChan {code}: {len(feat_map[code])} days ({time.time()-tc:.2f}s)", flush=True)

    # Master trading calendar from 510300
    trading_dates = sorted(feat_map[BENCHMARK_ETF_CODE].keys())

    # Align missing single holiday/suspension bars via last known causal bar (strictly backward fill)
    for code, fmap in feat_map.items():
        first_d = min(fmap.keys())
        last_seen = None
        for d in trading_dates:
            if d < first_d:
                continue
            if d in fmap:
                last_seen = fmap[d]
            elif last_seen is not None:
                fmap[d] = dict(last_seen)

    print("[3/4] Running 4-model controlled ablation simulation (next-day OPEN execution, 10bps/side)...", flush=True)
    sim = run_ablation_simulation(trading_dates, feat_map, start_date=args.start_date, end_date=args.end_date)

    sim_dates = sim["sim_dates"]
    bench_navs = sim["bench_etf_navs"]
    bench_rets = sim["bench_etf_rets"]

    performance: Dict[str, Dict[str, Any]] = {}
    nav_curves: Dict[str, List[float]] = {}

    performance["CSI300_ETF_510300"] = calc_perf_metrics(bench_navs, bench_rets, sim_dates, bench_navs)
    nav_curves["CSI300_ETF_510300"] = bench_navs

    if idx_df is not None:
        idx_map = {f"{r['dt'].year:04d}-{r['dt'].month:02d}-{r['dt'].day:02d}": float(r["close"]) for _, r in idx_df.iterrows()}
        init_d = sim["init_decision_date"]
        idx0 = idx_map.get(init_d) or idx_map.get(sim_dates[0])
        if idx0 and idx0 > 0:
            inavs = []
            last_v = idx0
            for d in sim_dates:
                v = idx_map.get(d, last_v)
                last_v = v
                inavs.append(round(v / idx0, 6))
            irets = []
            pv = 1.0
            for nv in inavs:
                irets.append(nv / pv - 1.0)
                pv = nv
            performance["CSI300_INDEX_000300"] = calc_perf_metrics(inavs, irets, sim_dates, bench_navs)
            nav_curves["CSI300_INDEX_000300"] = inavs

    for m_name, st in sim["models"].items():
        performance[m_name] = calc_perf_metrics(
            st["nav_series"],
            st["daily_rets"],
            sim_dates,
            bench_navs,
            turnover_sum=st["turnover_sum"],
            tx_cost_sum=st["tx_cost_sum"],
            rebalance_days=st["rebalance_days"],
        )
        nav_curves[m_name] = st["nav_series"]

    enrich_ledgers_with_realized(sim, performance, performance["CSI300_ETF_510300"])

    payload = {
        "generated_at_cst": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
        "start_date": sim_dates[0],
        "end_date": sim_dates[-1],
        "trading_days": len(sim_dates),
        "tx_cost_one_way_bps": round(ONE_WAY_TX_COST * 10000, 1),
        "cash_annual_yield_pct": round(CASH_ANNUAL_YIELD * 100, 2),
        "dates": sim_dates,
        "nav_curves": nav_curves,
        "performance": performance,
        "chan_stats": sim["models"]["Theme-QM+Chan+Vol"]["chan_stats"],
        "quarterly_ledger": sim["quarterly_ledger"],
        "monthly_ledger": sim["monthly_ledger"],
        "live_2027_q": sim["live_2027_q"],
        "live_2027_m": sim["live_2027_m"],
        "data_audit": data_audit,
    }

    print("[4/4] Writing JSON, Markdown report, and interactive HTML dashboard...", flush=True)
    (out_dir / "theme_backtest_data.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    (out_dir / "theme_backtest_report.md").write_text(render_markdown_report(payload), encoding="utf-8")
    (out_dir / "theme_backtest_dashboard.html").write_text(render_html_dashboard(payload), encoding="utf-8")

    # Print quick stdout summary
    print(f"\nDONE in {time.time()-t0:.1f}s!", flush=True)
    for k in ("CSI300_INDEX_000300", "CSI300_ETF_510300", "Theme-Q", "Theme-QM", "Theme-QM+Vol", "Theme-QM+Chan+Vol"):
        if k in performance:
            p = performance[k]
            print(
                f"  {k:20s} | Total={p['total_return_pct']:+6.2f}% | CAGR={p['cagr_pct']:+5.2f}% | "
                f"MaxDD={p['max_drawdown_pct']:6.2f}% | Sharpe={p['sharpe']:4.2f} | Calmar={p['calmar']:4.2f}",
                flush=True,
            )


if __name__ == "__main__":
    main()
