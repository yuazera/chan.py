#!/usr/bin/env python3
"""Daily & intraday volatility profiling, reachability auditing, and path-archetype engine.

Pure Python standard-library implementation (no numpy/pandas required) so it runs
reliably both in full CI environments and lightweight sandboxes.

Core responsibilities:
  1. Multi-horizon volatility profiling from 1d / 15m / 5m OHLC bars:
     - Daily ATR(5 / 14 / 20), Parkinson 10d high-low volatility, 60d volatility percentile,
       and short/long ATR compression-expansion ratio (ATR5 / ATR20).
     - Pure intraday session range distribution & empirical upside/downside excursions
       from open (P68 / P85), plus opening 15m & opening 1h volatility share.
     - Sub-level micro ATR (15m ATR14, 5m ATR14) to derive noise-aware minimum stop buffers.
     - Event / overnight gap / holiday volatility multiplier and already-consumed budget.
  2. Volatility-constrained reachability & intraday calibration:
     - Audits every If-Then scenario's trigger/target/invalidation in multiples of expected
       single-side daily reach and analytical Brownian first-passage probability.
     - In daily_15m mode, re-anchors unreachable multi-day structural triggers/targets to
       genuine nearby 5m/15m Chan structural levels inside the 1-day volatility envelope
       while preserving the farther structural zone as reference.
     - Enforces minimum 5m/15m ATR noise buffers on hard invalidation levels so high-vol
       instruments (e.g. 159516) are not wicked out by normal single-bar noise.
  3. Concrete intraday path archetype & session-rhythm forecast ("当日怎么走").
"""

from __future__ import annotations

import math
import statistics
from typing import Any, Dict, List, Optional, Tuple


def _clamp(val: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, val))


def _round_p(val: float, sym: str, ref_price: Optional[float] = None) -> float:
    ref = abs(ref_price if ref_price is not None else val)
    if sym.upper().startswith("AU") or ref >= 20.0:
        return round(float(val), 2)
    return round(float(val), 3)


def _min_tick(sym: str, ref_price: float) -> float:
    if sym.upper().startswith("AU") or abs(ref_price) >= 20.0:
        return 0.02 if sym.upper().startswith("AU") else 0.01
    return 0.001


def _quantile(values: List[float], q: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    idx = (len(s) - 1) * _clamp(q, 0.0, 1.0)
    lo = int(math.floor(idx))
    hi = min(len(s) - 1, lo + 1)
    frac = idx - lo
    return s[lo] * (1.0 - frac) + s[hi] * frac


def _compute_true_ranges(bars: List[Dict[str, Any]]) -> List[float]:
    trs: List[float] = []
    for i, b in enumerate(bars):
        h = float(b["h"])
        l = float(b["l"])
        pc = float(bars[i - 1]["c"]) if i > 0 else float(b["o"])
        tr = max(h - l, abs(h - pc), abs(l - pc))
        if tr >= 0:
            trs.append(tr)
    return trs


def _atr(trs: List[float], period: int) -> float:
    if not trs:
        return 0.0
    win = trs[-min(period, len(trs)):]
    return sum(win) / len(win)


def _parkinson_daily_pct(bars: List[Dict[str, Any]], period: int = 10) -> float:
    """Parkinson high-low daily volatility estimator (%)."""
    sub = bars[-min(period, len(bars)):]
    sq_logs: List[float] = []
    for b in sub:
        h = float(b["h"])
        l = float(b["l"])
        if h > 0 and l > 0 and h >= l:
            sq_logs.append(math.log(h / l) ** 2)
    if not sq_logs:
        return 0.0
    var = sum(sq_logs) / (4.0 * len(sq_logs) * math.log(2.0))
    return math.sqrt(max(0.0, var)) * 100.0


def _cc_rv_daily_pct(bars: List[Dict[str, Any]], period: int = 10) -> float:
    """Close-to-close realized daily volatility (%)."""
    sub = bars[-min(period + 1, len(bars)):]
    rets: List[float] = []
    for i in range(1, len(sub)):
        c0 = float(sub[i - 1]["c"])
        c1 = float(sub[i]["c"])
        if c0 > 0 and c1 > 0:
            rets.append(math.log(c1 / c0))
    if len(rets) < 2:
        return 0.0
    return statistics.stdev(rets) * 100.0


def _first_passage_prob(dist_abs: float, sigma_abs: float, drift_abs: float = 0.0) -> float:
    """Approximate intraday barrier-hit probability using drifted Brownian reflection.

    For standard Brownian motion without drift, P(max_{t in [0,1]} B_t >= d) = erfc(d / (sqrt(2)*sigma)).
    Positive drift_abs in the direction of the barrier shifts effective distance inward slightly.
    """
    if sigma_abs <= 1e-9:
        return 1.0 if dist_abs <= 0 else 0.0
    if dist_abs <= 0:
        return 0.95
    # Cap drift adjustment so probability stays physically bounded
    eff_d = max(0.0, dist_abs - _clamp(drift_abs, -0.45 * sigma_abs, 0.45 * sigma_abs))
    p = math.erfc(eff_d / (math.sqrt(2.0) * sigma_abs))
    return _clamp(p, 0.02, 0.95)


def compute_volatility_profile(
    report: Dict[str, Any],
    us_watch: Optional[Dict[str, Any]] = None,
    flags: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Build multi-timeframe daily & intraday volatility profile for a symbol report."""
    sym = report["symbol"]
    is_semi = sym in ("159516",)
    latest_price = float(report.get("latest_price") or 0.0)
    latest_time = str(report.get("latest_time") or "")

    levels = report.get("levels", {})
    d1_bars = (levels.get("1d") or {}).get("bars_for_chart") or []
    m15_bars = (levels.get("15m") or {}).get("bars_for_chart") or []
    m5_bars = (levels.get("5m") or {}).get("bars_for_chart") or []

    # Anchor price: implied open when night/gap lead exists, else latest close
    fut = report.get("futures_reference") or {}
    gap_alert = report.get("overnight_gap_alert") or {}
    if fut.get("has_night_lead") and fut.get("implied_etf_open"):
        anchor_price = float(fut["implied_etf_open"])
        anchor_source = "implied_open"
        overnight_gap_pct = float(fut.get("total_implied_pct") or 0.0)
    elif gap_alert.get("triggered") and gap_alert.get("implied_open"):
        anchor_price = float(gap_alert["implied_open"])
        anchor_source = "implied_open"
        overnight_gap_pct = float(gap_alert.get("implied_gap_pct") or 0.0)
    else:
        anchor_price = latest_price
        anchor_source = "latest_close"
        overnight_gap_pct = 0.0

    if anchor_price <= 0:
        anchor_price = latest_price or 1.0

    # --- 1. Daily True Range & Realized Volatility ---
    d1_trs = _compute_true_ranges(d1_bars)
    atr5 = _atr(d1_trs, 5)
    atr14 = _atr(d1_trs, 14)
    atr20 = _atr(d1_trs, 20)

    atr5_pct = (atr5 / anchor_price * 100.0) if anchor_price > 0 else 0.0
    atr14_pct = (atr14 / anchor_price * 100.0) if anchor_price > 0 else 0.0
    atr20_pct = (atr20 / anchor_price * 100.0) if anchor_price > 0 else 0.0
    atr_ratio_5_20 = round(atr5_pct / atr20_pct, 2) if atr20_pct > 1e-6 else 1.0

    parkinson_10d_pct = _parkinson_daily_pct(d1_bars, 10)
    rv10_daily_pct = _cc_rv_daily_pct(d1_bars, 10)
    rv20_annual_pct = _cc_rv_daily_pct(d1_bars, 20) * math.sqrt(252.0)

    # 60-day TR% percentile of recent 5-day ATR%
    tr_pcts_60: List[float] = []
    for i in range(max(1, len(d1_bars) - 60), len(d1_bars)):
        b, p = d1_bars[i], d1_bars[i - 1]
        pc = float(p["c"])
        if pc > 0:
            tr = max(float(b["h"]) - float(b["l"]), abs(float(b["h"]) - pc), abs(float(b["l"]) - pc))
            tr_pcts_60.append(tr / pc * 100.0)
    if tr_pcts_60:
        below = sum(1 for x in tr_pcts_60 if x <= atr5_pct)
        vol_percentile_60d = int(round((below / len(tr_pcts_60)) * 100.0))
    else:
        vol_percentile_60d = 50

    # --- 2. Pure Intraday Range & Empirical Single-Side Excursions from Open ---
    hl_pcts_60: List[float] = []
    up_exc_60: List[float] = []
    dn_exc_60: List[float] = []
    for b in d1_bars[-60:]:
        op = float(b["o"])
        hi = float(b["h"])
        lo = float(b["l"])
        if op > 0 and hi >= lo:
            hl_pcts_60.append((hi - lo) / op * 100.0)
            up_exc_60.append(max(0.0, (hi - op) / op * 100.0))
            dn_exc_60.append(max(0.0, (op - lo) / op * 100.0))

    hl_recent = hl_pcts_60[-14:] if len(hl_pcts_60) >= 5 else hl_pcts_60
    intraday_hl_med_pct = _quantile(hl_recent, 0.50) if hl_recent else atr14_pct * 0.85
    intraday_hl_p75_pct = _quantile(hl_recent, 0.75) if hl_recent else atr14_pct
    last_day_hl_pct = hl_pcts_60[-1] if hl_pcts_60 else intraday_hl_med_pct

    # Empirical single-side excursion quantiles (blend recent 20d & 60d to stay responsive yet stable)
    def _blend_exc(arr: List[float], q: float) -> float:
        if not arr:
            return intraday_hl_med_pct * (0.55 if q < 0.75 else 0.85)
        q60 = _quantile(arr, q)
        q20 = _quantile(arr[-20:], q) if len(arr) >= 8 else q60
        return 0.60 * q20 + 0.40 * q60

    up_p68_pct = _blend_exc(up_exc_60, 0.68)
    dn_p68_pct = _blend_exc(dn_exc_60, 0.68)
    up_p85_pct = _blend_exc(up_exc_60, 0.85)
    dn_p85_pct = _blend_exc(dn_exc_60, 0.85)
    sym_p68_pct = 0.5 * (up_p68_pct + dn_p68_pct)
    sym_p85_pct = 0.5 * (up_p85_pct + dn_p85_pct)

    # --- 3. Sub-level Micro ATR (15m & 5m) + Session Opening Rhythm ---
    m15_trs = _compute_true_ranges(m15_bars)
    m5_trs = _compute_true_ranges(m5_bars)
    atr_15m_14 = _atr(m15_trs, 14)
    atr_5m_14 = _atr(m5_trs, 14)
    atr_15m_pct = (atr_15m_14 / anchor_price * 100.0) if anchor_price > 0 else 0.0
    atr_5m_pct = (atr_5m_14 / anchor_price * 100.0) if anchor_price > 0 else 0.0

    # Group 15m bars by date to measure opening-15m & opening-1h share of daily range
    by_day: Dict[str, List[Dict[str, Any]]] = {}
    for b in m15_bars:
        day = str(b["t"])[:10]
        by_day.setdefault(day, []).append(b)

    min_bars_full = 12
    open_15m_shares: List[float] = []
    open_1h_shares: List[float] = []
    latest_session_day = ""
    latest_session_bars: List[Dict[str, Any]] = []
    for day, blist in sorted(by_day.items()):
        latest_session_day = day
        latest_session_bars = blist
        if len(blist) < min_bars_full:
            continue
        day_r = max(float(x["h"]) for x in blist) - min(float(x["l"]) for x in blist)
        if day_r <= 0:
            continue
        b1_r = float(blist[0]["h"]) - float(blist[0]["l"])
        h1_r = max(float(x["h"]) for x in blist[:4]) - min(float(x["l"]) for x in blist[:4])
        open_15m_shares.append(b1_r / day_r * 100.0)
        open_1h_shares.append(h1_r / day_r * 100.0)

    open_15m_share_pct = round(statistics.median(open_15m_shares), 1) if open_15m_shares else (28.0 if not sym.upper().startswith("AU") else 14.0)
    open_1h_share_pct = round(statistics.median(open_1h_shares), 1) if open_1h_shares else (46.0 if not sym.upper().startswith("AU") else 28.0)

    # --- 4. Event / Overnight Shock / Holiday Volatility Multiplier ---
    fl = flags or {}
    event_vol_mult = 1.0
    mult_reasons: List[str] = []

    if abs(overnight_gap_pct) >= 1.2:
        event_vol_mult += 0.20
        mult_reasons.append(f"隔夜显著跳空{overnight_gap_pct:+.2f}%(×1.20)")
    elif abs(overnight_gap_pct) >= 0.7:
        event_vol_mult += 0.10
        mult_reasons.append(f"隔夜波动{overnight_gap_pct:+.2f}%(×1.10)")

    if is_semi and us_watch:
        eq_avg = us_watch.get("equip_avg_pct")
        sm_avg = us_watch.get("semi_avg_pct")
        ref_us = eq_avg if eq_avg is not None else sm_avg
        if ref_us is not None:
            if abs(float(ref_us)) >= 1.5:
                event_vol_mult += 0.18
                mult_reasons.append(f"美股半导体设备大波动{float(ref_us):+.2f}%(+18%)")
            elif abs(float(ref_us)) >= 1.0:
                event_vol_mult += 0.10
                mult_reasons.append(f"美股半导体联动{float(ref_us):+.2f}%(+10%)")
    elif (not is_semi) and us_watch:
        gmap = {q["symbol"]: q for q in us_watch.get("gold_quotes", [])}
        gc_chg = gmap.get("GC=F", {}).get("change_pct")
        if (not fut.get("has_night_lead")) and gc_chg is not None and abs(float(gc_chg)) >= 1.3 and abs(overnight_gap_pct) < 0.7:
            event_vol_mult += 0.14
            mult_reasons.append(f"外盘COMEX金异动{float(gc_chg):+.2f}%(+14%)")

    if fl.get("fomc_imminent") or fl.get("pmi_imminent") or fl.get("us_data_imminent"):
        event_vol_mult += 0.12
        mult_reasons.append("高影响宏数窗口(+12%)")
    if fl.get("geo_escalation"):
        event_vol_mult += 0.10
        mult_reasons.append("突发地缘催化(+10%)")
    if fl.get("holiday_today") or fl.get("holiday_upcoming"):
        event_vol_mult -= 0.12
        mult_reasons.append("节假日前夕/休市流动性收缩(-12%)")

    event_vol_mult = round(_clamp(event_vol_mult, 0.78, 1.45), 2)

    # --- 5. Expected Intraday Range & Volatility Envelope Bands ---
    # Pure intraday range estimators (avoid overnight-gap atr5 contamination of daytime range)
    parkinson_range_pct = parkinson_10d_pct * 1.5958
    base_intraday_hl_pct = (
        0.62 * intraday_hl_med_pct
        + 0.38 * (parkinson_range_pct if parkinson_range_pct > 0 else intraday_hl_med_pct)
    )
    if base_intraday_hl_pct <= 0:
        base_intraday_hl_pct = max(atr14_pct, 1.0)

    expected_intraday_range_pct = round(base_intraday_hl_pct * event_vol_mult, 2)
    expected_intraday_range_abs = _round_p(anchor_price * expected_intraday_range_pct / 100.0, sym, anchor_price)

    expected_daily_tr_pct = round(max(atr14_pct, atr5_pct, expected_intraday_range_pct) * max(1.0, event_vol_mult), 2)
    expected_daily_tr_abs = _round_p(anchor_price * expected_daily_tr_pct / 100.0, sym, anchor_price)

    # Multi-day volatility-normalized displacement (stretch_z = (anchor - SMA5) / ATR14)
    # Negative stretch_z <= -0.8 signals short-term oversold elasticity; positive >= +0.8 signals overbought fade elasticity
    recent_d1_closes = [float(b["c"]) for b in d1_bars[-5:] if float(b["c"]) > 0]
    sma5_close = (sum(recent_d1_closes) / len(recent_d1_closes)) if recent_d1_closes else anchor_price
    stretch_z = round((anchor_price - sma5_close) / max(atr14, _min_tick(sym, anchor_price) * 3), 2) if atr14 > 0 else 0.0

    # Single-side expected reach from open (Brownian single-side + empirical excursion quantiles)
    core_half_pct = round(
        (0.50 * (0.58 * base_intraday_hl_pct) + 0.50 * sym_p68_pct) * event_vol_mult,
        2,
    )
    full_half_pct = round(
        max(
            core_half_pct * 1.32,
            (0.50 * (0.88 * base_intraday_hl_pct) + 0.50 * sym_p85_pct) * event_vol_mult,
        ),
        2,
    )
    extreme_half_pct = round(full_half_pct * 1.42, 2)

    core_half_abs = anchor_price * core_half_pct / 100.0
    full_half_abs = anchor_price * full_half_pct / 100.0
    extreme_half_abs = anchor_price * extreme_half_pct / 100.0

    # Diffusion sigma_abs calibrated so P(hit full_half_abs) ~ 0.32 (1 sigma single-side)
    sigma_eff_abs = max(full_half_abs, _min_tick(sym, anchor_price) * 3)

    core_band = [
        _round_p(anchor_price - core_half_abs, sym, anchor_price),
        _round_p(anchor_price + core_half_abs, sym, anchor_price),
    ]
    normal_band = [
        _round_p(anchor_price - full_half_abs, sym, anchor_price),
        _round_p(anchor_price + full_half_abs, sym, anchor_price),
    ]
    extreme_band = [
        _round_p(anchor_price - extreme_half_abs, sym, anchor_price),
        _round_p(anchor_price + extreme_half_abs, sym, anchor_price),
    ]

    # V2.1 Noise-aware minimum stop buffer: >= 1.50x 5m ATR / 0.72x 15m ATR / 22% core half-width
    mt = _min_tick(sym, anchor_price)
    raw_noise_buf = max(1.50 * atr_5m_14, 0.72 * atr_15m_14, 0.22 * core_half_abs, mt * 3)
    # Cap stop buffer so it never swallows more than 50% of a single-side full intraday move
    min_noise_stop_abs = _round_p(min(raw_noise_buf, max(mt * 3, full_half_abs * 0.50)), sym, anchor_price)
    min_noise_stop_abs = max(min_noise_stop_abs, mt * 3)
    min_noise_stop_pct = round(min_noise_stop_abs / anchor_price * 100.0, 2)

    # --- 6. Volatility Regime Classification ---
    is_compressed = (atr_ratio_5_20 <= 0.82) or (vol_percentile_60d <= 30)
    is_expanded = (atr_ratio_5_20 >= 1.16) or (vol_percentile_60d >= 72)

    if event_vol_mult >= 1.22 or (is_expanded and event_vol_mult >= 1.12) or vol_percentile_60d >= 85:
        regime = "shock"
        regime_cn = "高波冲击态（扩波/事件驱动）"
        regime_behavior_cn = "波动率处于高弹状态，日内易出现快速单边延展或宽幅扫盘；须放宽防毛刺止损、缩减单笔仓位，严禁盲目逆势接飞刀。"
    elif is_compressed and event_vol_mult >= 1.10:
        regime = "compression_catalyst"
        regime_cn = "缩波遇催化（蓄势变盘警惕）"
        regime_behavior_cn = "近期波幅处于收缩区间但遭遇外部催化，极易在开盘首小时或数据节点触发「缩波转扩波」方向选择，盯紧首15m放量突破/破位信号。"
    elif is_expanded or event_vol_mult >= 1.12:
        regime = "expansion"
        regime_cn = "扩波趋势态"
        regime_behavior_cn = "波动率放大，趋势延展与破位尾部概率上升；突破/破位后顺势跟随效率提高，高抛低吸需待5m清晰背驰确认。"
    elif is_compressed or event_vol_mult <= 0.90:
        regime = "compression"
        regime_cn = "缩波收敛态（箱体震荡为主）"
        regime_behavior_cn = "近期波动率低于中期均值且流动性偏敛，日内以均值回归/窄幅拉锯为主，突破假动作多；高抛低吸优先在核心波幅带内分批落袋。"
    else:
        regime = "normal"
        regime_cn = "常态波动"
        regime_behavior_cn = "波动率处于正常区间，日内大概率围绕 ±1×预期波幅走廊运行，按近端中枢与5m区间套高抛低吸。"

    # --- 7. Consumed Volatility Budget (Overnight Gap vs Live Session) ---
    gen_date = str(report.get("generated_at_cst") or "")[:10]
    is_live_session = bool(latest_session_day and latest_session_day == gen_date and len(latest_session_bars) < 16)
    if is_live_session and latest_session_bars:
        live_hi = max(float(x["h"]) for x in latest_session_bars)
        live_lo = min(float(x["l"]) for x in latest_session_bars)
        consumed_pct_val = (live_hi - live_lo) / anchor_price * 100.0
        consumed_ratio = round(min(180.0, consumed_pct_val / max(0.05, expected_intraday_range_pct) * 100.0), 1)
        remaining_range_pct = round(max(0.0, expected_intraday_range_pct - consumed_pct_val), 2)
        budget_note_cn = (
            f"盘中已走振幅 {consumed_pct_val:.2f}%（消耗今日预期波幅 {consumed_ratio:.0f}%，剩余约 {remaining_range_pct:.2f}% 空间）"
        )
    elif abs(overnight_gap_pct) >= 0.25:
        consumed_ratio = round(min(180.0, abs(overnight_gap_pct) / max(0.05, expected_daily_tr_pct) * 100.0), 1)
        remaining_range_pct = round(max(expected_intraday_range_pct * 0.45, expected_daily_tr_pct - abs(overnight_gap_pct)), 2)
        budget_note_cn = (
            f"隔夜跳空 {overnight_gap_pct:+.2f}% 已消耗日均总波幅 {consumed_ratio:.0f}%（盘中预计仍有约 {remaining_range_pct:.2f}% 波动空间，"
            + ("需防跳空竭尽后的反向抽回" if consumed_ratio >= 65 else "早盘首小时预计集中释放主波幅")
            + "）"
        )
    else:
        consumed_ratio = 0.0
        remaining_range_pct = expected_intraday_range_pct
        budget_note_cn = (
            f"盘前波幅预算 100% 未消耗（上一日振幅 {last_day_hl_pct:.2f}%）；开盘首15m通常释放全天 ~{open_15m_share_pct:.0f}%、"
            f"首小时释放 ~{open_1h_share_pct:.0f}% 波幅"
        )

    # --- 8. Volatility-Targeting Position Sizing Multiplier ---
    # Reference baseline daily intraday range = 1.50% (typical moderate-vol ETF)
    vol_size_mult = round(_clamp(1.50 / max(0.6, expected_intraday_range_pct), 0.45, 1.15), 2)
    if expected_intraday_range_pct >= 3.2:
        vol_size_note_cn = f"高波品种（预期日波幅 {expected_intraday_range_pct:.2f}% ≈ 黄金ETF的3倍+），单笔仓位建议按常规 {int(vol_size_mult*100)}% 折算，止损须 ≥{min_noise_stop_abs}（{min_noise_stop_pct:.2f}%）防5m毛刺"
    elif expected_intraday_range_pct <= 1.15:
        vol_size_note_cn = f"绝对波幅偏窄（预期日波幅 {expected_intraday_range_pct:.2f}%），日内利润空间紧凑，做T目标须落在核心波幅带内、切忌幻想多日远端目标"
    else:
        vol_size_note_cn = f"中等波动（预期日波幅 {expected_intraday_range_pct:.2f}%），按标准仓位节奏执行，防毛刺止损下限 {min_noise_stop_abs}（{min_noise_stop_pct:.2f}%）"

    return {
        "anchor_price": _round_p(anchor_price, sym, anchor_price),
        "anchor_source": anchor_source,
        "overnight_gap_pct": round(overnight_gap_pct, 2),
        "regime": regime,
        "regime_cn": regime_cn,
        "regime_behavior_cn": regime_behavior_cn,
        "daily_metrics": {
            "atr5": _round_p(atr5, sym, anchor_price),
            "atr5_pct": round(atr5_pct, 2),
            "atr14": _round_p(atr14, sym, anchor_price),
            "atr14_pct": round(atr14_pct, 2),
            "atr20": _round_p(atr20, sym, anchor_price),
            "atr20_pct": round(atr20_pct, 2),
            "atr_ratio_5_20": atr_ratio_5_20,
            "vol_percentile_60d": vol_percentile_60d,
            "parkinson_10d_pct": round(parkinson_10d_pct, 2),
            "rv10_daily_pct": round(rv10_daily_pct, 2),
            "rv20_annual_pct": round(rv20_annual_pct, 1),
            "intraday_hl_med_pct": round(intraday_hl_med_pct, 2),
            "intraday_hl_p75_pct": round(intraday_hl_p75_pct, 2),
            "last_day_hl_pct": round(last_day_hl_pct, 2),
            "up_excursion_p68_pct": round(up_p68_pct, 2),
            "dn_excursion_p68_pct": round(dn_p68_pct, 2),
            "up_excursion_p85_pct": round(up_p85_pct, 2),
            "dn_excursion_p85_pct": round(dn_p85_pct, 2),
            "sma5_close": _round_p(sma5_close, sym, anchor_price),
            "stretch_z": stretch_z,
        },
        "intraday_micro": {
            "atr_15m_14": _round_p(atr_15m_14, sym, anchor_price),
            "atr_15m_pct": round(atr_15m_pct, 2),
            "atr_5m_14": _round_p(atr_5m_14, sym, anchor_price),
            "atr_5m_pct": round(atr_5m_pct, 2),
            "min_noise_stop_abs": min_noise_stop_abs,
            "min_noise_stop_pct": min_noise_stop_pct,
            "open_15m_share_pct": open_15m_share_pct,
            "open_1h_share_pct": open_1h_share_pct,
        },
        "expected_range": {
            "event_vol_mult": event_vol_mult,
            "mult_reasons": mult_reasons,
            "expected_intraday_range_pct": expected_intraday_range_pct,
            "expected_intraday_range_abs": expected_intraday_range_abs,
            "expected_daily_tr_pct": expected_daily_tr_pct,
            "expected_daily_tr_abs": expected_daily_tr_abs,
            "core_half_pct": core_half_pct,
            "full_half_pct": full_half_pct,
            "extreme_half_pct": extreme_half_pct,
            "sigma_eff_abs": _round_p(sigma_eff_abs, sym, anchor_price),
            "core_band": core_band,
            "normal_band": normal_band,
            "extreme_band": extreme_band,
        },
        "budget": {
            "is_live_session": is_live_session,
            "consumed_ratio_pct": consumed_ratio,
            "remaining_range_pct": remaining_range_pct,
            "budget_note_cn": budget_note_cn,
        },
        "sizing": {
            "vol_size_mult": vol_size_mult,
            "vol_size_note_cn": vol_size_note_cn,
        },
    }


def _collect_intraday_chan_anchors(report: Dict[str, Any], sym: str) -> Dict[str, List[Tuple[float, str]]]:
    """Collect genuine 5m & 15m Chan structural levels with source labels."""
    levels = report.get("levels", {})
    anchors: List[Tuple[float, str]] = []

    m5 = levels.get("5m") or {}
    for z in m5.get("recent_zs", [])[-2:]:
        anchors.append((float(z["zd"]), "5m中枢ZD"))
        anchors.append((float(z["mid"]), "5m中枢中轴"))
        anchors.append((float(z["zg"]), "5m中枢ZG"))
        anchors.append((float(z["dd"]), "5m中枢DD"))
        anchors.append((float(z["gg"]), "5m中枢GG"))
    for b in m5.get("recent_bi", [])[-6:]:
        anchors.append((float(b["begin_price"]), "5m笔端点"))
        anchors.append((float(b["end_price"]), "5m笔端点"))

    m15 = levels.get("15m") or {}
    for z in m15.get("recent_zs", [])[-2:]:
        anchors.append((float(z["zd"]), "15m中枢ZD"))
        anchors.append((float(z["mid"]), "15m中枢中轴"))
        anchors.append((float(z["zg"]), "15m中枢ZG"))
        anchors.append((float(z["dd"]), "15m中枢DD"))
        anchors.append((float(z["gg"]), "15m中枢GG"))
    for b in m15.get("recent_bi", [])[-6:]:
        anchors.append((float(b["begin_price"]), "15m笔端点"))
        anchors.append((float(b["end_price"]), "15m笔端点"))

    # Deduplicate by rounded price, keeping more informative ZS label if available
    by_p: Dict[float, str] = {}
    for p, lbl in anchors:
        if p <= 0:
            continue
        rp = _round_p(p, sym, p)
        if rp not in by_p or ("中枢" in lbl and "中枢" not in by_p[rp]):
            by_p[rp] = lbl

    sorted_all = sorted(by_p.items(), key=lambda kv: kv[0])
    return {"all": sorted_all}


def _classify_reach(ratio: float) -> Tuple[str, str]:
    if ratio <= 0.72:
        return "high", "高可达·日内核心带"
    if ratio <= 1.18:
        return "normal", "正常可达·1×日波幅内"
    if ratio <= 1.65:
        return "stretched", "偏远·需扩波放量"
    return "extreme", "超单日波幅·多日结构位"


def calibrate_scenarios_with_volatility(
    report: Dict[str, Any],
    base_scenarios: Dict[str, Any],
    vol_profile: Dict[str, Any],
    use_recal: bool = False,
    net_bias: float = 0.0,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Audit & calibrate scenario triggers, targets, and stops against daily/intraday volatility.

    Returns:
        (calibrated_scenarios, reachability_meta)
    """
    sym = report["symbol"]
    mode = report.get("mode", "daily_15m")
    anchor = float(vol_profile["anchor_price"])
    er = vol_profile["expected_range"]
    micro = vol_profile["intraday_micro"]

    core_half_abs = anchor * float(er["core_half_pct"]) / 100.0
    full_half_abs = anchor * float(er["full_half_pct"]) / 100.0
    sigma_eff_abs = max(float(er["sigma_eff_abs"]), _min_tick(sym, anchor) * 3)
    min_noise_stop = float(micro["min_noise_stop_abs"])
    mt = _min_tick(sym, anchor)

    sc: Dict[str, Any] = {k: dict(v) for k, v in base_scenarios.items()}
    cal_notes: List[str] = []

    # --- 1. In daily_15m mode (non-gap-recalibrated), re-anchor unreachable distant triggers to genuine 5m/15m Chan zones ---
    if mode == "daily_15m" and not use_recal and full_half_abs > 0:
        chan_anchors = _collect_intraday_chan_anchors(report, sym)["all"]
        m5_zs_list = (report.get("levels", {}).get("5m") or {}).get("recent_zs") or []
        m5_zs_above = sorted(
            [z for z in m5_zs_list if float(z["zd"]) > anchor + core_half_abs * 0.45],
            key=lambda z: float(z["zd"]),
        )
        m5_zs_below = sorted(
            [z for z in m5_zs_list if float(z["zg"]) < anchor - core_half_abs * 0.45],
            key=lambda z: float(z["zg"]),
            reverse=True,
        )

        # Check Scenario B (rally-sell) reachability
        b_item = sc.get("B")
        if b_item:
            orig_b_lo = float(b_item["trigger_low"])
            orig_b_hi = float(b_item["trigger_high"])
            b_ratio = (orig_b_lo - anchor) / full_half_abs
            if b_ratio > 1.15:
                # Prefer the nearest genuine 5m ZS above anchor inside [0.45*core, 1.30*full]
                near_5m_z = next(
                    (z for z in m5_zs_above if float(z["zd"]) <= anchor + full_half_abs * 1.30),
                    None,
                )
                if near_5m_z is not None:
                    z_dd = float(near_5m_z["dd"])
                    z_zd = float(near_5m_z["zd"])
                    z_zg = float(near_5m_z["zg"])
                    # If ZD sits past 1.05x normal reach while DD sits cleanly inside normal reach, anchor DD~ZD
                    if z_zd > anchor + full_half_abs * 1.05 and z_dd >= anchor + core_half_abs * 0.65:
                        new_b_lo = _round_p(z_dd, sym, anchor)
                        new_b_hi = _round_p(max(z_zd, new_b_lo + min_noise_stop * 0.7), sym, anchor)
                        src_lbl = "5m中枢下沿DD~ZD"
                    else:
                        new_b_lo = _round_p(z_zd, sym, anchor)
                        new_b_hi = _round_p(max(z_zg, new_b_lo + min_noise_stop * 0.7), sym, anchor)
                        src_lbl = "5m中枢压力"
                else:
                    cands = [
                        (p, lbl) for p, lbl in chan_anchors
                        if anchor + core_half_abs * 0.55 <= p <= anchor + full_half_abs * 1.15
                    ]
                    if cands:
                        new_b_lo, src_lbl = cands[0]
                        upper_cands = [p for p, _ in cands if p > new_b_lo + mt]
                        max_band_w = max(min_noise_stop * 1.25, core_half_abs * 0.42)
                        raw_b_hi = upper_cands[0] if upper_cands else (new_b_lo + min_noise_stop)
                        new_b_hi = _round_p(min(raw_b_hi, new_b_lo + max_band_w), sym, anchor)
                        if new_b_hi < new_b_lo + mt:
                            new_b_hi = _round_p(new_b_lo + min_noise_stop * 0.7, sym, anchor)
                    else:
                        new_b_lo = _round_p(anchor + core_half_abs * 0.95, sym, anchor)
                        new_b_hi = _round_p(anchor + full_half_abs * 1.02, sym, anchor)
                        src_lbl = "1×日内波动上沿"

                new_b_inv = _round_p(new_b_hi + min_noise_stop, sym, anchor)
                # Ensure pullback target for B sits strictly below new_b_lo (near anchor / A support)
                max_valid_b_t1 = _round_p(new_b_lo - max(min_noise_stop, core_half_abs * 0.45), sym, anchor)
                orig_b_t1 = float(b_item.get("target1") or anchor)
                if orig_b_t1 <= max_valid_b_t1:
                    new_b_t1 = _round_p(orig_b_t1, sym, anchor)
                else:
                    a_ref_hi = float((sc.get("A") or {}).get("trigger_high") or 0)
                    cand_bt1 = min(anchor, max_valid_b_t1)
                    if a_ref_hi > 0 and a_ref_hi <= max_valid_b_t1:
                        cand_bt1 = max(a_ref_hi, min(anchor, new_b_lo - full_half_abs * 0.85))
                        if cand_bt1 > max_valid_b_t1:
                            cand_bt1 = a_ref_hi
                    new_b_t1 = _round_p(cand_bt1, sym, anchor)

                b_item["structural_ref_zone"] = [orig_b_lo, orig_b_hi]
                b_item["trigger_low"] = new_b_lo
                b_item["trigger_high"] = new_b_hi
                b_item["trigger_text"] = (
                    f"冲高 [{new_b_lo} ~ {new_b_hi}]（{src_lbl}）出现5m顶分型/红柱缩短"
                    f"（若15m放量阳线实体>{micro['atr_15m_14']}则放弃逆势高抛）"
                )
                b_item["target1"] = new_b_t1
                b_item["invalidation"] = new_b_inv
                b_item["invalidation_text"] = f"放量站稳 {new_b_inv} 上方取消日内高抛防守（远端15m结构压力参考 [{orig_b_lo}~{orig_b_hi}]）"
                b_item["vol_calibration_cn"] = (
                    f"波动率日内校准：原15m结构压力 [{orig_b_lo}~{orig_b_hi}] 距锚点 {b_ratio:.1f}×日波幅、单日难及，已下沉锚定至{src_lbl} [{new_b_lo}~{new_b_hi}]"
                )
                cal_notes.append(f"B压力带由[{orig_b_lo}~{orig_b_hi}]({b_ratio:.1f}×日波幅)校准至{src_lbl}[{new_b_lo}~{new_b_hi}]")

                # Also bring A's target1 inside the 1-day volatility envelope if it was above new_b_lo (and stays safely above A trigger_high)
                a_item = sc.get("A")
                if (
                    a_item
                    and float(a_item.get("target1") or 0) > new_b_lo + mt
                    and new_b_lo >= float(a_item.get("trigger_high") or 0) + max(min_noise_stop, mt * 2)
                ):
                    old_t1 = float(a_item["target1"])
                    a_item["target1"] = new_b_lo
                    a_item["target2"] = old_t1
                    a_item["vol_calibration_cn"] = (
                        f"波动率日内校准：原第一目标 {old_t1} 超出单日波幅，收窄日内第一目标至 {new_b_lo}（{src_lbl}），{old_t1} 保留为扩波/跨日第二目标"
                    )

                # And bring C_up breakout trigger closer if it was > 1.5x daily reach
                cup = sc.get("C_up")
                if cup and (float(cup["trigger"]) - anchor) / full_half_abs > 1.50:
                    old_cu = float(cup["trigger"])
                    new_cu_trig = new_b_hi
                    new_cu_inv = new_b_lo
                    new_cu_tgt = _round_p(min(old_cu, max(new_cu_trig + core_half_abs, orig_b_lo)), sym, anchor)
                    cup["structural_ref_trigger"] = old_cu
                    cup["trigger"] = new_cu_trig
                    cup["target"] = new_cu_tgt
                    cup["invalidation"] = new_cu_inv
                    far_note = f"（远端结构 {old_cu}）" if abs(old_cu - new_cu_tgt) > mt else ""
                    cup["text"] = f"放量突破 {new_cu_trig}（{src_lbl}上沿）后回踩不破 {new_cu_inv} → 顺势扩波上看 {new_cu_tgt}{far_note}"
                    cup["vol_calibration_cn"] = f"波动率日内校准：原突破位 {old_cu} 超出单日波幅，下移日内启动线至 {new_cu_trig}"

        # Check Scenario A (pullback-buy) reachability if way too far below
        a_item = sc.get("A")
        if a_item:
            orig_a_hi = float(a_item["trigger_high"])
            orig_a_lo = float(a_item["trigger_low"])
            a_ratio = (anchor - orig_a_hi) / full_half_abs
            if a_ratio > 1.15:
                near_5m_z = next(
                    (z for z in m5_zs_below if float(z["zg"]) >= anchor - full_half_abs * 1.30),
                    None,
                )
                if near_5m_z is not None:
                    new_a_hi = _round_p(float(near_5m_z["zg"]), sym, anchor)
                    new_a_lo = _round_p(min(float(near_5m_z["zd"]), new_a_hi - min_noise_stop * 0.7), sym, anchor)
                    src_lbl = "5m中枢支撑"
                else:
                    cands = [
                        (p, lbl) for p, lbl in reversed(chan_anchors)
                        if anchor - full_half_abs * 1.25 <= p <= anchor - core_half_abs * 0.55
                    ]
                    if cands:
                        new_a_hi, src_lbl = cands[0]
                        lower_cands = [p for p, _ in cands if p < new_a_hi - mt]
                        max_band_w = max(min_noise_stop * 1.25, core_half_abs * 0.42)
                        raw_a_lo = lower_cands[0] if lower_cands else (new_a_hi - min_noise_stop)
                        new_a_lo = _round_p(max(raw_a_lo, new_a_hi - max_band_w), sym, anchor)
                        if new_a_lo > new_a_hi - mt:
                            new_a_lo = _round_p(new_a_hi - min_noise_stop * 0.7, sym, anchor)
                    else:
                        new_a_hi = _round_p(anchor - core_half_abs * 0.95, sym, anchor)
                        new_a_lo = _round_p(anchor - full_half_abs * 1.05, sym, anchor)
                        src_lbl = "1×日内波动下沿"

                new_a_inv = _round_p(new_a_lo - min_noise_stop, sym, anchor)
                # Ensure rebound target for A sits strictly above new_a_hi (fixes inverted target1 when A moves above old 15m ZG)
                min_valid_a_t1 = _round_p(new_a_hi + max(min_noise_stop, core_half_abs * 0.45), sym, anchor)
                orig_a_t1 = float(a_item.get("target1") or anchor)
                b_ref_lo = float((sc.get("B") or {}).get("trigger_low") or 0)
                if orig_a_t1 >= min_valid_a_t1:
                    new_a_t1 = _round_p(orig_a_t1, sym, anchor)
                else:
                    cand_at1 = max(anchor, min_valid_a_t1)
                    if b_ref_lo >= min_valid_a_t1:
                        cand_at1 = min(b_ref_lo, max(anchor, new_a_hi + full_half_abs * 0.85))
                        if cand_at1 < min_valid_a_t1:
                            cand_at1 = b_ref_lo
                    new_a_t1 = _round_p(cand_at1, sym, anchor)

                a_item["structural_ref_zone"] = [orig_a_lo, orig_a_hi]
                a_item["trigger_low"] = new_a_lo
                a_item["trigger_high"] = new_a_hi
                a_item["trigger_text"] = (
                    f"回踩 [{new_a_lo} ~ {new_a_hi}]（{src_lbl}）出现5m底分型/绿柱缩短"
                    f"（若15m放量阴线实体>{micro['atr_15m_14']}则放弃逆势接飞刀）"
                )
                a_item["target1"] = new_a_t1
                a_item["invalidation"] = new_a_inv
                a_item["invalidation_text"] = f"有效跌破 {new_a_inv} 止损退出（远端15m结构支撑参考 [{orig_a_lo}~{orig_a_hi}]）"
                a_item["vol_calibration_cn"] = (
                    f"波动率日内校准：原15m结构支撑 [{orig_a_lo}~{orig_a_hi}] 距锚点 {a_ratio:.1f}×日波幅，已上移锚定至{src_lbl} [{new_a_lo}~{new_a_hi}]"
                )
                cal_notes.append(f"A支撑带由[{orig_a_lo}~{orig_a_hi}]({a_ratio:.1f}×日波幅)校准至{src_lbl}[{new_a_lo}~{new_a_hi}]")

                # Symmetrically bring B's target1 inside the 1-day volatility envelope if it was far below new_a_hi
                b_item2 = sc.get("B")
                if (
                    b_item2
                    and float(b_item2.get("target1") or 0) < new_a_hi - mt
                    and float(b_item2.get("trigger_low") or 0) >= new_a_hi + max(min_noise_stop, mt * 2)
                ):
                    old_bt1 = float(b_item2["target1"])
                    b_item2["target1"] = new_a_hi
                    b_item2["target2"] = old_bt1
                    prev_bn = b_item2.get("vol_calibration_cn", "")
                    bn = f"原第一目标 {old_bt1} 超出单日下行波幅，上移日内第一目标至 {new_a_hi}（{src_lbl}），{old_bt1} 保留为扩波/跨日第二目标"
                    b_item2["vol_calibration_cn"] = f"{prev_bn}；{bn}" if prev_bn else f"波动率日内校准：{bn}"

                # Symmetrically bring C_down breakdown trigger closer if it was > 1.5x daily reach below anchor
                cdown = sc.get("C_down")
                if cdown and (anchor - float(cdown["trigger"])) / full_half_abs > 1.50:
                    old_cd = float(cdown["trigger"])
                    new_cd_trig = new_a_lo
                    new_cd_inv = new_a_hi
                    new_cd_tgt = _round_p(max(old_cd, min(new_cd_trig - core_half_abs, orig_a_hi)), sym, anchor)
                    cdown["structural_ref_trigger"] = old_cd
                    cdown["trigger"] = new_cd_trig
                    cdown["target"] = new_cd_tgt
                    cdown["invalidation"] = new_cd_inv
                    far_note = f"（远端结构 {old_cd}）" if abs(old_cd - new_cd_tgt) > mt else ""
                    cdown["text"] = f"放量跌破 {new_cd_trig}（{src_lbl}下沿）后反抽不过 {new_cd_inv} → 顺势扩波下看 {new_cd_tgt}{far_note}"
                    cdown["vol_calibration_cn"] = f"波动率日内校准：原破位线 {old_cd} 超出单日波幅，上移日内破位触发线至 {new_cd_trig}"

    # --- 2. Noise-Aware Stop-Loss Buffer Enforcement (prevents 5m noise wick-outs on high-vol symbols) ---
    a_item = sc.get("A")
    if a_item and a_item.get("invalidation") is not None and a_item.get("trigger_low") is not None:
        a_lo = float(a_item["trigger_low"])
        a_inv = float(a_item["invalidation"])
        if (a_lo - a_inv) < min_noise_stop - 1e-9:
            new_inv = _round_p(a_lo - min_noise_stop, sym, anchor)
            old_inv = a_inv
            a_item["invalidation"] = new_inv
            a_item["invalidation_text"] = f"有效跌破 {new_inv} 止损退出（原 {old_inv}，已按5m/15m ATR防毛刺放宽）"
            prev_note = a_item.get("vol_calibration_cn", "")
            note = f"止损缓冲按 5m/15m ATR({min_noise_stop}) 由 {old_inv} 放宽至 {new_inv} 防噪点扫损"
            a_item["vol_calibration_cn"] = f"{prev_note}；{note}" if prev_note else note
            cal_notes.append(f"A止损 {old_inv}→{new_inv}(防5m毛刺)")

    b_item = sc.get("B")
    if b_item and b_item.get("invalidation") is not None and b_item.get("trigger_high") is not None:
        b_hi = float(b_item["trigger_high"])
        b_inv = float(b_item["invalidation"])
        if (b_inv - b_hi) < min_noise_stop - 1e-9:
            new_inv = _round_p(b_hi + min_noise_stop, sym, anchor)
            old_inv = b_inv
            b_item["invalidation"] = new_inv
            b_item["invalidation_text"] = f"放量站稳 {new_inv} 上方取消防守（原 {old_inv}，已按5m/15m ATR防毛刺放宽）"
            prev_note = b_item.get("vol_calibration_cn", "")
            note = f"高抛失效位按 5m/15m ATR({min_noise_stop}) 由 {old_inv} 放宽至 {new_inv} 防毛刺"
            b_item["vol_calibration_cn"] = f"{prev_note}；{note}" if prev_note else note
            cal_notes.append(f"B失效 {old_inv}→{new_inv}(防5m毛刺)")

    # --- 2.5 Universal Geometric Sanity Guard (prevents inverted target/entry levels in any regime) ---
    min_tgt_gap = max(min_noise_stop, mt * 2)
    a_chk = sc.get("A")
    b_chk = sc.get("B")
    if a_chk and a_chk.get("trigger_high") is not None:
        a_hi = float(a_chk["trigger_high"])
        a_t1 = float(a_chk.get("target1") or 0)
        if a_t1 < a_hi + min_tgt_gap - 1e-9:
            b_lo_ref = float(b_chk["trigger_low"]) if (b_chk and b_chk.get("trigger_low") is not None) else 0.0
            safe_a_t1 = max(a_hi + max(min_tgt_gap, core_half_abs * 0.45), anchor)
            if b_lo_ref >= a_hi + min_tgt_gap:
                safe_a_t1 = min(b_lo_ref, safe_a_t1)
            a_chk["target1"] = _round_p(safe_a_t1, sym, anchor)
    if b_chk and b_chk.get("trigger_low") is not None:
        b_lo = float(b_chk["trigger_low"])
        b_t1 = float(b_chk.get("target1") or 0)
        if b_t1 > b_lo - min_tgt_gap + 1e-9 or b_t1 <= 0:
            a_hi_ref = float(a_chk["trigger_high"]) if (a_chk and a_chk.get("trigger_high") is not None) else 0.0
            safe_b_t1 = min(b_lo - max(min_tgt_gap, core_half_abs * 0.45), anchor)
            if 0 < a_hi_ref <= b_lo - min_tgt_gap:
                safe_b_t1 = max(a_hi_ref, safe_b_t1)
            b_chk["target1"] = _round_p(safe_b_t1, sym, anchor)
    cup_chk = sc.get("C_up")
    if cup_chk and float(cup_chk.get("target") or 0) <= float(cup_chk.get("trigger") or 0) + mt:
        cup_chk["target"] = _round_p(float(cup_chk["trigger"]) + max(core_half_abs, min_tgt_gap), sym, anchor)
    cdn_chk = sc.get("C_down")
    if cdn_chk and float(cdn_chk.get("target") or 0) >= float(cdn_chk.get("trigger") or 0) - mt:
        cdn_chk["target"] = _round_p(float(cdn_chk["trigger"]) - max(core_half_abs, min_tgt_gap), sym, anchor)

    # --- 3. Compute Analytical Reachability Audit for Every Scenario ---
    # Directional drift proxy from net_bias in [-15, +15] -> [-0.35*sigma, +0.35*sigma]
    drift_up = _clamp(net_bias / 15.0, -1.0, 1.0) * 0.35 * sigma_eff_abs
    reachability: Dict[str, Any] = {}

    for k in ("A", "B", "C_up", "C_down"):
        item = sc.get(k)
        if not item:
            continue
        if k == "A":
            # Pullback buy triggers when price reaches trigger_high from above (or already inside band)
            trig_ref = float(item["trigger_high"])
            signed_dist = trig_ref - anchor
            dist_abs = max(0.0, anchor - trig_ref) if anchor > trig_ref else 0.0
            hit_prob = _first_passage_prob(dist_abs, sigma_eff_abs, drift_abs=-drift_up)
        elif k == "B":
            # Rally sell triggers when price reaches trigger_low from below (or already inside band)
            trig_ref = float(item["trigger_low"])
            signed_dist = trig_ref - anchor
            dist_abs = max(0.0, trig_ref - anchor) if trig_ref > anchor else 0.0
            hit_prob = _first_passage_prob(dist_abs, sigma_eff_abs, drift_abs=drift_up)
        elif k == "C_up":
            trig_ref = float(item["trigger"])
            signed_dist = trig_ref - anchor
            dist_abs = max(0.0, trig_ref - anchor)
            hit_prob = _first_passage_prob(dist_abs, sigma_eff_abs, drift_abs=drift_up)
        else:  # C_down
            trig_ref = float(item["trigger"])
            signed_dist = trig_ref - anchor
            dist_abs = max(0.0, anchor - trig_ref)
            hit_prob = _first_passage_prob(dist_abs, sigma_eff_abs, drift_abs=-drift_up)

        dist_pct = round((signed_dist / anchor) * 100.0, 2) if anchor > 0 else 0.0
        vol_mult_dist = round(dist_abs / max(full_half_abs, 1e-6), 2)
        tier, tier_cn = _classify_reach(vol_mult_dist)
        hit_pct = int(round(hit_prob * 100.0))

        # Target1 reachability check as well
        tgt_val = item.get("target1") if k in ("A", "B") else item.get("target")
        tgt_vol_ratio = round(abs(float(tgt_val) - anchor) / max(full_half_abs, 1e-6), 2) if tgt_val else 0.0

        tag_cn = f"距锚点 {dist_pct:+.2f}%（{vol_mult_dist:.2f}×日波幅 · {tier_cn} · 触达率~{hit_pct}%）"
        item["vol_reach"] = {
            "trigger_ref": _round_p(trig_ref, sym, anchor),
            "dist_pct": dist_pct,
            "vol_ratio": vol_mult_dist,
            "target_vol_ratio": tgt_vol_ratio,
            "tier": tier,
            "tier_cn": tier_cn,
            "hit_prob_pct": hit_pct,
            "tag_cn": tag_cn,
        }
        reachability[k] = item["vol_reach"]

    return sc, {
        "reachability": reachability,
        "calibration_notes": cal_notes,
        "calibrated_count": len(cal_notes),
    }


def build_intraday_path_forecast(
    report: Dict[str, Any],
    vol_profile: Dict[str, Any],
    scenarios: Dict[str, Any],
    probs: Dict[str, int],
    net_bias: float,
) -> Dict[str, Any]:
    """Synthesize concrete intraday trajectory & session rhythm ("当日怎么走")."""
    sym = report["symbol"]
    anchor = float(vol_profile["anchor_price"])
    regime = vol_profile["regime"]
    er = vol_profile["expected_range"]
    micro = vol_profile["intraday_micro"]
    budget = vol_profile["budget"]

    core_lo, core_hi = er["core_band"]
    norm_lo, norm_hi = er["normal_band"]
    exp_rng_pct = er["expected_intraday_range_pct"]
    open_15m = micro["open_15m_share_pct"]
    open_1h = micro["open_1h_share_pct"]
    consumed = float(budget["consumed_ratio_pct"])

    top_k = max(["A", "B", "C_up", "C_down"], key=lambda k: probs[k])
    a_sc = scenarios.get("A", {})
    b_sc = scenarios.get("B", {})
    cu_sc = scenarios.get("C_up", {})
    cd_sc = scenarios.get("C_down", {})

    # Determine intraday path archetype combining Volatility Regime + Directional Bias + Budget
    if regime in ("shock", "expansion"):
        if net_bias <= -2.5:
            archetype_code = "expansion_bear_test"
            archetype_cn = "高波偏空 · 宽幅下探测试支撑（防反抽遇阻二次杀跌）"
            rhythm = (
                f"① 开盘首15m–1h（历史释放全天 ~{open_1h:.0f}% 波幅）：重点防范情绪惯性下探 [{a_sc.get('trigger_low')}~{a_sc.get('trigger_high')}]；"
                f"② 若首15m放量跌破 {cd_sc.get('trigger')} 且反抽不过 {cd_sc.get('invalidation')}，走势切向单边扩波下看 {cd_sc.get('target')}；"
                f"③ 若在核心下沿 {norm_lo} 附近获5m底分型承接，盘中反抽大概率受阻于 [{b_sc.get('trigger_low')}~{b_sc.get('trigger_high')}] 形成先抑后抽再回落的锯齿路径。"
            )
        elif net_bias >= 2.5:
            archetype_code = "expansion_bull_drive"
            archetype_cn = "高波偏多 · 放量上攻测试突破"
            rhythm = (
                f"① 开盘首小时（释放 ~{open_1h:.0f}% 波幅）若回踩 [{a_sc.get('trigger_low')}~{a_sc.get('trigger_high')}] 不破，多头将冲击 {cu_sc.get('trigger')}；"
                f"② 站稳 {cu_sc.get('trigger')} 后向 1×上沿 {norm_hi} / 目标 {cu_sc.get('target')} 扩波推进；"
                f"③ 若冲高至 [{b_sc.get('trigger_low')}~{b_sc.get('trigger_high')}] 无量背驰，则转为宽幅震荡回吐。"
            )
        else:
            archetype_code = "shock_two_way_whipsaw"
            archetype_cn = "高波双向拉锯 · 宽幅扫盘（先探边界再折返）"
            rhythm = (
                f"① 波动率放大但多空分歧大，早盘首15m（~{open_15m:.0f}%波幅）极易快速扫向 {core_lo} 或 {core_hi} 制造假突破；"
                f"② 严禁在开盘首根15m追单，等边界触及 + 5m分型确认后做反向回归（A低吸 ↔ B高抛），运行走廊看 [{norm_lo}~{norm_hi}]。"
            )
    elif regime == "compression_catalyst":
        archetype_code = "squeeze_breakout_watch"
        archetype_cn = "缩波遇催化 · 先窄幅蓄势后警惕方向变盘"
        rhythm = (
            f"① 近期波动率收敛但外部催化临近，早盘先观察核心带 [{core_lo}~{core_hi}] 内量价承接；"
            f"② 重点盯紧首小时（~{open_1h:.0f}%波幅）与关键数据节点：放量跌破 {cd_sc.get('trigger')} 或站稳 {cu_sc.get('trigger')} 将触发缩波转扩波；"
            f"③ 若无增量资金，走势将收敛为「反抽 [{b_sc.get('trigger_low')}~{b_sc.get('trigger_high')}] 遇阻 → 回踩 [{a_sc.get('trigger_low')}~{a_sc.get('trigger_high')}]」的箱体拉锯。"
        )
    elif regime == "compression":
        if net_bias <= -1.5:
            archetype_code = "compressed_weak_range"
            archetype_cn = "缩波弱势箱体 · 反抽受限、窄幅阴跌/拉锯"
            rhythm = (
                f"① 预期全天振幅仅 ~{exp_rng_pct:.2f}%（单日难见大趋势），核心运行带锁定在 [{core_lo}~{core_hi}]、1×常态极限 [{norm_lo}~{norm_hi}]；"
                f"② 早盘若弱反抽触及近端压力 [{b_sc.get('trigger_low')}~{b_sc.get('trigger_high')}] 易遇阻回落（主路径 {probs.get('B', 0)}%），单日向上突破远端结构的概率很低；"
                f"③ 低吸仅在 [{a_sc.get('trigger_low')}~{a_sc.get('trigger_high')}] 出现5m底分型时轻仓快做，反抽至 {a_sc.get('target1')} 附近及时落袋。"
            )
        elif net_bias >= 1.5:
            archetype_code = "compressed_mild_drift"
            archetype_cn = "缩波温和修复 · 缓步抬升为主"
            rhythm = (
                f"① 波动率偏低（预期全天振幅 ~{exp_rng_pct:.2f}%），核心走廊 [{core_lo}~{core_hi}]，适合低吸后缓步持有至 {a_sc.get('target1')}；"
                f"② 突破假动作多，触及 [{b_sc.get('trigger_low')}~{b_sc.get('trigger_high')}] / {norm_hi} 附近优先分批高抛兑现。"
            )
        else:
            archetype_code = "compressed_pingpong"
            archetype_cn = "缩波窄幅箱体 · 核心带内高抛低吸"
            rhythm = (
                f"① 波动率收敛（预期全天振幅 ~{exp_rng_pct:.2f}%），大概率在 [{core_lo}~{core_hi}] 内来回拉锯；"
                f"② 严格执行边界反做（靠近 {core_lo} 等5m底分型低吸，靠近 {core_hi} 等5m顶分型高抛），中轴附近不动手。"
            )
    else:  # normal
        if consumed >= 65.0:
            archetype_code = "normal_gap_exhaustion"
            archetype_cn = "跳空消耗大部波幅 · 早盘惯性后易现均值抽回"
            rhythm = (
                f"① 隔夜/前期已消耗约 {consumed:.0f}% 日均波幅，早盘惯性冲刺后动能易衰减；"
                f"② 在 [{norm_lo}~{norm_hi}] 边界处严禁追单，优先等待5m背驰捕捉向锚点/缺口方向的回归。"
            )
        elif net_bias <= -1.5:
            archetype_code = "normal_bear_fade"
            archetype_cn = "常态偏弱 · 反抽压力带高抛为主"
            rhythm = (
                f"① 预期日内振幅 ~{exp_rng_pct:.2f}%，运行走廊 [{norm_lo}~{norm_hi}]（核心带 [{core_lo}~{core_hi}]）；"
                f"② 首小时预计释放 ~{open_1h:.0f}% 波幅：若先反抽 [{b_sc.get('trigger_low')}~{b_sc.get('trigger_high')}] 遇5m顶分型则高抛回看 {b_sc.get('target1')}；"
                f"③ 若先下探 [{a_sc.get('trigger_low')}~{a_sc.get('trigger_high')}]，须确认不破 {a_sc.get('invalidation')} 方可博弈短反抽。"
            )
        else:
            archetype_code = "normal_oscillation"
            archetype_cn = "常态震荡 · 围绕日内波幅走廊双向博弈"
            rhythm = (
                f"① 预期日内振幅 ~{exp_rng_pct:.2f}%，运行走廊 [{norm_lo}~{norm_hi}]（核心带 [{core_lo}~{core_hi}]）；"
                f"② 观察开盘首15m（~{open_15m:.0f}%波幅）定基调，回踩 [{a_sc.get('trigger_low')}~{a_sc.get('trigger_high')}] 企稳低吸、冲高 [{b_sc.get('trigger_low')}~{b_sc.get('trigger_high')}] 遇阻高抛。"
            )

    regime_shift_trigger_cn = (
        f"变盘扩波临界：放量突破 {cu_sc.get('trigger')}（上沿扩波）或有效跌破 {cd_sc.get('trigger')}（下沿扩波），"
        f"且单根15m实体 > {micro['atr_15m_14']}（1.0×15m ATR）时，由震荡切换为单边趋势跟随。"
    )

    return {
        "archetype_code": archetype_code,
        "archetype_cn": archetype_cn,
        "primary_scenario": top_k,
        "expected_sequence_cn": rhythm,
        "regime_shift_trigger_cn": regime_shift_trigger_cn,
        "walk_boundaries": {
            "anchor": _round_p(anchor, sym, anchor),
            "core_low": core_lo,
            "core_high": core_hi,
            "normal_low": norm_lo,
            "normal_high": norm_hi,
            "extreme_low": er["extreme_band"][0],
            "extreme_high": er["extreme_band"][1],
        },
    }
