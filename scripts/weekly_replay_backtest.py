#!/usr/bin/env python3
"""Zero-lookahead point-in-time weekly report regenerator and V1 vs V2 A/B backtester.

Guarantees STRICT zero look-ahead bias:
  - For every replay date T (as of T 08:00:00 UTC+8, before domestic daytime open):
      * 1d bars are strictly truncated to date < T (completed prior days only).
      * 60m/15m/5m bars are strictly truncated to dt < T 08:00:00 CST
        (A-share ETFs end at T-1 15:00; AU0 includes night session ending at T 02:30).
      * CChan is re-instantiated from scratch on each truncated dataframe so Bi/Seg/ZS/BSP
        and is_sure flags reflect ONLY information available at T 08:00 CST.
      * US overnight linked quotes use daily bars strictly with US trade date < T
        (completed by ~05:00 CST on day T) and GC=F 15m bars strictly < T 08:00 CST.
      * Breaking news RSS is disabled during historical replay (zero future news leakage).
      * Macro calendar uses scheduled release times relative to T 08:00 CST (no actuals).

A/B Comparison:
  - V1 (Baseline, pre-volatility upgrade): pure structural if_then_plan (+ gap recalibration)
    with original 3-pillar probabilities (structure + US/FX + events, temp=1.65).
  - V2 (Upgraded, with volatility_engine): 4-pillar volatility-calibrated triggers,
    intraday target1 narrowing, 5m/15m ATR noise-aware stop widening, volatility cone bands,
    and reachability-modulated probabilities.

Usage:
  python3 scripts/weekly_replay_backtest.py \
      --week-dates 2026-12-28,2026-12-29,2026-12-30,2026-12-31 \
      --extended-days 12 \
      --symbols AU0,518880,159516 \
      --out reports
"""

from __future__ import annotations

import argparse
import copy
import json
import math
import statistics
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import yfinance as yf

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from chan_tool import (  # noqa: E402
    DISPLAY_NAMES,
    LEVEL_MAP,
    build_if_then_plan,
    classify_symbol,
    fetch_bars,
    run_chan_for_level,
)
from event_scenario_engine import (  # noqa: E402
    _clamp,
    _detect_catalysts,
    _score_chan_structure,
    _score_events_and_build_matrix,
    _score_us_linkage,
    _softmax_pcts,
    evaluate_event_driven_plan,
)
from macro_calendar import fetch_high_impact_events  # noqa: E402
from render_report import render_html, render_markdown_brief, render_summary_markdown  # noqa: E402
from scheduled_report import (  # noqa: E402
    compute_futures_reference,
    compute_gold_gap_alert,
    compute_semi_overnight_alert,
    render_enhanced_summary,
)
from us_market_watch import (  # noqa: E402
    GOLD_US_TICKERS,
    SEMI_US_TICKERS,
    strip_internal_tails,
)

CST = timezone(timedelta(hours=8))


# =============================================================================
# 1. Historical Raw Bar Cache & Strict Point-in-Time Truncation
# =============================================================================


def prefetch_all_symbol_bars(symbols: List[str], levels: List[str]) -> Dict[str, Dict[str, Any]]:
    """Fetch full historical OHLCV bars once per (symbol, level)."""
    cache: Dict[str, Dict[str, Any]] = {}
    for raw_sym in symbols:
        clean_sym, asset_type, market_sym = classify_symbol(raw_sym)
        sym_entry: Dict[str, Any] = {
            "clean_sym": clean_sym,
            "asset_type": asset_type,
            "market_sym": market_sym,
            "display_name": DISPLAY_NAMES.get(clean_sym, clean_sym),
            "levels": {},
        }
        for lv in levels:
            if lv not in LEVEL_MAP:
                continue
            df, src, actual_sym, fb = fetch_bars(clean_sym, asset_type, market_sym, lv)
            sym_entry["levels"][lv] = {
                "df": df.copy(),
                "source": src,
                "actual_symbol": actual_sym,
                "fallback_used": fb,
            }
            print(
                f"[prefetch] {clean_sym} {lv}: {len(df)} bars "
                f"({df['dt'].iloc[0]} -> {df['dt'].iloc[-1]}) src={src} fb={fb}"
            )
        cache[clean_sym] = sym_entry
    return cache


def prefetch_us_history() -> Dict[str, Any]:
    """Fetch historical daily bars for US linked tickers + 15m bars for GC=F."""
    all_specs = GOLD_US_TICKERS + SEMI_US_TICKERS
    daily_map: Dict[str, pd.DataFrame] = {}
    for sym, _label_cn, _kind in all_specs:
        try:
            df = yf.download(sym, period="3mo", interval="1d", progress=False, auto_adjust=False)
            if df is None or df.empty:
                continue
            if isinstance(df.columns, pd.MultiIndex):
                df.columns = [c[0] for c in df.columns]
            df = df.reset_index()
            tcol = "Date" if "Date" in df.columns else df.columns[0]
            dt = pd.to_datetime(df[tcol])
            if getattr(dt.dt, "tz", None) is not None:
                dt = dt.dt.tz_localize(None)
            out = pd.DataFrame(
                {
                    "date_str": dt.dt.strftime("%Y-%m-%d"),
                    "close": pd.to_numeric(df["Close"], errors="coerce"),
                }
            ).dropna(subset=["close"]).drop_duplicates(subset=["date_str"], keep="last").reset_index(drop=True)
            daily_map[sym] = out
        except Exception as e:
            print(f"[prefetch_us] WARN {sym} 1d: {e}", file=sys.stderr)

    gc_15m_rows: List[Dict[str, Any]] = []
    try:
        gdf = yf.download("GC=F", period="30d", interval="15m", progress=False, auto_adjust=False)
        if gdf is not None and not gdf.empty:
            if isinstance(gdf.columns, pd.MultiIndex):
                gdf.columns = [c[0] for c in gdf.columns]
            gdf = gdf.reset_index()
            tcol = "Datetime" if "Datetime" in gdf.columns else gdf.columns[0]
            dt = pd.to_datetime(gdf[tcol])
            if getattr(dt.dt, "tz", None) is not None:
                dt = dt.dt.tz_convert(CST).dt.tz_localize(None)
            for t_val, c_val in zip(dt, pd.to_numeric(gdf["Close"], errors="coerce")):
                if pd.notna(c_val):
                    gc_15m_rows.append({"t_cst": t_val.strftime("%Y-%m-%d %H:%M"), "c": round(float(c_val), 2)})
    except Exception as e:
        print(f"[prefetch_us] WARN GC=F 15m: {e}", file=sys.stderr)

    print(f"[prefetch_us] Loaded {len(daily_map)} US 1d series + {len(gc_15m_rows)} GC=F 15m bars")
    return {"daily": daily_map, "gc_15m": gc_15m_rows}


def build_point_in_time_us_watch(us_hist: Dict[str, Any], target_day: date) -> Dict[str, Any]:
    """Build strictly zero-lookahead US overnight watch as of target_day 08:00 CST.

    By 08:00 CST on day T, US sessions with exchange date < T have closed (~05:00 CST on T).
    """
    cutoff_date_str = target_day.strftime("%Y-%m-%d")
    cutoff_cst_str = f"{cutoff_date_str} 08:00"
    daily_map = us_hist["daily"]
    gc_tail = [r for r in us_hist["gc_15m"] if r["t_cst"] < cutoff_cst_str]

    def _build_quotes(specs: List[Tuple[str, str, str]]) -> List[Dict[str, Any]]:
        out: List[Dict[str, Any]] = []
        for sym, label_cn, kind in specs:
            df = daily_map.get(sym)
            if df is None or df.empty:
                out.append({"symbol": sym, "label_cn": label_cn, "kind": kind, "ok": False})
                continue
            sub = df[df["date_str"] < cutoff_date_str]
            if len(sub) < 2:
                out.append({"symbol": sym, "label_cn": label_cn, "kind": kind, "ok": False})
                continue
            assert sub["date_str"].iloc[-1] < cutoff_date_str, f"Look-ahead leak on {sym}!"
            cur_p = float(sub["close"].iloc[-1])
            prev_p = float(sub["close"].iloc[-2])
            chg_pct = round(((cur_p - prev_p) / prev_p) * 100.0, 2) if prev_p else 0.0
            chg_bp = round((cur_p - prev_p) * 100.0, 1) if kind == "yield" else None
            dec = 4 if kind == "fx" else 2
            rec: Dict[str, Any] = {
                "symbol": sym,
                "label_cn": label_cn,
                "kind": kind,
                "ok": True,
                "price": round(cur_p, dec),
                "prev_close": round(prev_p, dec),
                "change_pct": chg_pct,
                "change_bp": chg_bp,
                "latest_time_cst": f"{sub['date_str'].iloc[-1]} US收盘",
            }
            if sym == "GC=F" and gc_tail:
                rec["_intraday_tail"] = gc_tail[-96:]
            out.append(rec)
        return out

    gold_q = _build_quotes(GOLD_US_TICKERS)
    semi_q = _build_quotes(SEMI_US_TICKERS)

    gmap = {q["symbol"]: q for q in gold_q if q.get("ok")}
    smap = {q["symbol"]: q for q in semi_q if q.get("ok")}

    def _fmt_q(q: Dict[str, Any]) -> str:
        if q.get("kind") == "yield" and q.get("change_bp") is not None:
            return f"{q['price']}% ({q['change_bp']:+.1f}bp)"
        return f"{q['price']} ({q['change_pct']:+.2f}%)"

    g_parts = []
    for s, tag in [("GC=F", "COMEX金(GC=F)"), ("GLD", "GLD"), ("DX-Y.NYB", "DXY"), ("^TNX", "US10Y")]:
        if s in gmap:
            g_parts.append(f"{tag} {_fmt_q(gmap[s])}")

    s_parts = []
    for s, tag in [("SOXX", "SOXX"), ("SMH", "SMH"), ("ASML", "ASML"), ("AMAT", "AMAT"), ("LRCX", "LRCX"), ("KLAC", "KLAC"), ("^IXIC", "纳指")]:
        if s in smap:
            s_parts.append(f"{tag} {smap[s]['change_pct']:+.2f}%")

    eq_vals = [float(smap[s]["change_pct"]) for s in ("ASML", "AMAT", "LRCX", "KLAC") if s in smap]
    semi_vals = [float(smap[s]["change_pct"]) for s in ("SOXX", "SMH", "ASML", "AMAT", "LRCX", "KLAC") if s in smap]

    return {
        "fetched_at_cst": f"{cutoff_date_str} 08:00:00",
        "gold_quotes": gold_q,
        "semi_quotes": semi_q,
        "gold_summary_cn": " ｜ ".join(g_parts) or "无可用报价",
        "semi_summary_cn": " ｜ ".join(s_parts) or "无可用报价",
        "equip_avg_pct": round(sum(eq_vals) / len(eq_vals), 2) if eq_vals else None,
        "semi_avg_pct": round(sum(semi_vals) / len(semi_vals), 2) if semi_vals else None,
        # Strictly empty breaking news during historical replay to prevent future headline leakage
        "breaking_news": {
            "status": "replay_zero_lookahead",
            "top_headlines": [],
            "gold_headlines": [],
            "semi_headlines": [],
        },
    }


def analyze_symbol_as_of(
    sym_entry: Dict[str, Any],
    target_day: date,
    mode: str,
    macro_events: Dict[str, Any],
    us_watch_clean: Optional[Dict[str, Any]],
) -> Optional[Dict[str, Any]]:
    """Run fresh point-in-time Chan analysis strictly truncated before target_day 08:00 CST."""
    clean_sym = sym_entry["clean_sym"]
    asset_type = sym_entry["asset_type"]
    as_of_cst = datetime(target_day.year, target_day.month, target_day.day, 8, 0, 0, tzinfo=CST)
    cutoff_day_ts = pd.Timestamp(target_day)
    cutoff_intraday_ts = cutoff_day_ts + pd.Timedelta(hours=8)

    levels_data: Dict[str, Any] = {}
    any_fallback = False
    fallback_notes: List[str] = []
    cutoff_audit: Dict[str, str] = {}

    for lv in ("1d", "60m", "15m", "5m"):
        lv_pack = sym_entry["levels"].get(lv)
        if not lv_pack:
            continue
        df_full = lv_pack["df"]
        if lv == "1d":
            df_cut = df_full[df_full["dt"] < cutoff_day_ts].reset_index(drop=True)
            if len(df_cut) < 30:
                return None
            assert df_cut["dt"].max() < cutoff_day_ts, f"1d look-ahead leak on {clean_sym} {target_day}!"
        else:
            df_cut = df_full[df_full["dt"] < cutoff_intraday_ts].reset_index(drop=True)
            if len(df_cut) < 30:
                return None
            assert df_cut["dt"].max() < cutoff_intraday_ts, f"{lv} look-ahead leak on {clean_sym} {target_day}!"

        info = run_chan_for_level(df_cut, clean_sym, lv)
        info["source"] = lv_pack["source"]
        info["actual_symbol"] = lv_pack["actual_symbol"]
        info["fallback_used"] = lv_pack["fallback_used"]
        levels_data[lv] = info
        cutoff_audit[lv] = info["latest_time"]
        if lv_pack["fallback_used"]:
            any_fallback = True
            fallback_notes.append(f"{lv}使用了备用代理源")

    finest_lv = next((lv for lv in ("5m", "15m", "60m", "1d") if lv in levels_data), "1d")
    latest_price = levels_data[finest_lv]["latest_price"]
    latest_time = levels_data[finest_lv]["latest_time"]
    resonance, if_then_plan = build_if_then_plan(levels_data, clean_sym, asset_type, mode)

    report: Dict[str, Any] = {
        "symbol": clean_sym,
        "display_name": sym_entry["display_name"],
        "asset_type": asset_type,
        "mode": mode,
        "generated_at_cst": as_of_cst.strftime("%Y-%m-%d %H:%M:%S"),
        "fallback_used": any_fallback,
        "fallback_warning": ("；".join(fallback_notes) + "，不可直接作为国内挂单价！") if any_fallback else "",
        "latest_price": latest_price,
        "latest_time": latest_time,
        "latest_level": finest_lv,
        "levels": levels_data,
        "resonance_summary": resonance,
        "if_then_plan": if_then_plan,
        "macro_events": macro_events,
        "replay_audit": {
            "replay_date": target_day.strftime("%Y-%m-%d"),
            "cutoff_cst": as_of_cst.strftime("%Y-%m-%d %H:%M:%S"),
            "zero_lookahead_verified": True,
            "latest_bar_per_level": cutoff_audit,
        },
    }
    if us_watch_clean:
        is_semi = clean_sym in ("159516",)
        report["us_overnight"] = {
            "fetched_at_cst": us_watch_clean["fetched_at_cst"],
            "relevant_quotes": us_watch_clean["semi_quotes"] if is_semi else us_watch_clean["gold_quotes"],
            "summary_cn": us_watch_clean["semi_summary_cn"] if is_semi else us_watch_clean["gold_summary_cn"],
            "breaking_news": [],
        }
    return report


# =============================================================================
# 2. V1 Baseline Evaluator (Exact Pre-Volatility Logic for Fair A/B Comparison)
# =============================================================================


def evaluate_v1_baseline(report: Dict[str, Any], us_watch: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Exact pre-volatility 3-pillar evaluator (no volatility calibration or reachability penalty)."""
    sym = report["symbol"]
    is_semi = sym in ("159516",)
    gap_alert = report.get("overnight_gap_alert") or {}
    use_recal = bool(gap_alert.get("triggered") and gap_alert.get("recalibrated_scenarios"))
    base_sc = copy.deepcopy(gap_alert["recalibrated_scenarios"] if use_recal else report["if_then_plan"]["scenarios"])

    flags = _detect_catalysts(report, us_watch)
    struct_score, struct_meta = _score_chan_structure(report)
    us_score, _ = _score_us_linkage(report, us_watch, flags)
    event_score, _, _ = _score_events_and_build_matrix(report, flags)

    net_bias = struct_score + us_score + event_score
    gap_down = gap_alert.get("direction") == "gap_down"
    gap_up = gap_alert.get("direction") == "gap_up"
    has_bdiv = struct_meta["has_bottom_div"]
    has_tdiv = struct_meta["has_top_div"]
    is_holiday = bool(flags["holiday_today"] or flags["holiday_upcoming"])

    logit_a = 0.25 + (0.55 if has_bdiv else 0.0) + (0.35 if (is_semi and flags["cn_state_support"]) else 0.0) + _clamp(net_bias * 0.06, -0.45, 0.55)
    logit_b = 0.25 + (0.55 if (gap_down or struct_meta["focus_pos"] == "below_ZD") else 0.0) + (0.45 if has_tdiv else 0.0) + (0.30 if flags["hawkish_fed"] else 0.0) + (0.20 if is_holiday else 0.0) - _clamp(net_bias * 0.05, -0.45, 0.45)
    logit_cup = -0.55 + _clamp(net_bias * 0.16, -1.1, 1.2) - (0.35 if is_holiday else 0.0) - (0.40 if gap_down else 0.0) + (0.35 if gap_up else 0.0)
    logit_cdn = -0.35 - _clamp(net_bias * 0.14, -1.1, 1.2) + (0.25 if gap_down else 0.0) - (0.30 if has_bdiv else 0.0) - (0.25 if (is_semi and flags["cn_state_support"]) else 0.0)

    probs = _softmax_pcts({"A": logit_a, "B": logit_b, "C_up": logit_cup, "C_down": logit_cdn}, temperature=1.65)
    ranked_keys = sorted(["A", "B", "C_up", "C_down"], key=lambda k: probs[k], reverse=True)
    for k in ("A", "B", "C_up", "C_down"):
        base_sc[k]["prob_pct"] = probs[k]

    return {
        "using_recalibrated_base": use_recal,
        "probabilities": probs,
        "ranked_order": ranked_keys,
        "primary_scenario": ranked_keys[0],
        "secondary_scenario": ranked_keys[1],
        "net_bias": round(net_bias, 2),
        "scenarios": base_sc,
    }


# =============================================================================
# 3. Objective Intraday 5m Bar-by-Bar Backtest Evaluator
# =============================================================================


def extract_day_realized_5m(sym_entry: Dict[str, Any], target_day: date) -> List[Dict[str, Any]]:
    """Extract day T's actual daytime 5m bars (strictly >= T 09:00 and <= T 15:05)."""
    df5 = sym_entry["levels"]["5m"]["df"]
    start_ts = pd.Timestamp(target_day) + pd.Timedelta(hours=9, minutes=0)
    end_ts = pd.Timestamp(target_day) + pd.Timedelta(hours=15, minutes=10)
    sub = df5[(df5["dt"] >= start_ts) & (df5["dt"] <= end_ts)]
    bars: List[Dict[str, Any]] = []
    for _, row in sub.iterrows():
        bars.append(
            {
                "t": row["dt"].strftime("%Y-%m-%d %H:%M"),
                "o": float(row["open"]),
                "h": float(row["high"]),
                "l": float(row["low"]),
                "c": float(row["close"]),
            }
        )
    return bars


def classify_objective_ground_truth(
    bars_5m: List[Dict[str, Any]],
    prev_close: float,
    atr14_pct: float,
) -> Dict[str, Any]:
    """Classify realized day T regime purely from OHLC + historical ATR14 (independent of V1/V2)."""
    op = bars_5m[0]["o"]
    hi = max(b["h"] for b in bars_5m)
    lo = min(b["l"] for b in bars_5m)
    cl = bars_5m[-1]["c"]
    rng = max(hi - lo, 1e-9)
    close_pos = (cl - lo) / rng
    day_ret_pct = ((cl - prev_close) / prev_close * 100.0) if prev_close > 0 else 0.0
    intraday_ret_pct = ((cl - op) / op * 100.0) if op > 0 else 0.0
    hl_pct = ((hi - lo) / op * 100.0) if op > 0 else 0.0
    up_exc_pct = ((hi - op) / op * 100.0) if op > 0 else 0.0
    dn_exc_pct = ((op - lo) / op * 100.0) if op > 0 else 0.0
    atr_ref = max(atr14_pct, 0.5)

    # Objective ground-truth regime assignment
    if day_ret_pct >= 0.85 * atr_ref and close_pos >= 0.68:
        label = "C_up"
        label_cn = "趋势突破(C上)"
    elif day_ret_pct <= -0.85 * atr_ref and close_pos <= 0.32:
        label = "C_down"
        label_cn = "破位下行(C下)"
    elif intraday_ret_pct >= 0.05 or close_pos >= 0.55:
        label = "A"
        label_cn = "探底回升/低吸占优(A)"
    else:
        label = "B"
        label_cn = "冲高回落/高抛占优(B)"

    return {
        "open": round(op, 4),
        "high": round(hi, 4),
        "low": round(lo, 4),
        "close": round(cl, 4),
        "day_ret_pct": round(day_ret_pct, 2),
        "intraday_ret_pct": round(intraday_ret_pct, 2),
        "realized_hl_pct": round(hl_pct, 2),
        "up_exc_pct": round(up_exc_pct, 2),
        "dn_exc_pct": round(dn_exc_pct, 2),
        "close_pos": round(close_pos, 2),
        "ground_truth": label,
        "ground_truth_cn": label_cn,
    }


def simulate_plan_on_5m(
    scenarios: Dict[str, Any],
    probs: Dict[str, int],
    ranked_order: List[str],
    bars_5m: List[Dict[str, Any]],
    ground_truth: str,
    require_5m_confirm: bool = False,
    atr_15m: float = 0.0,
) -> Dict[str, Any]:
    """Chronological 5m bar-by-bar simulation of Scenarios A, B, C_up, C_down.

    When require_5m_confirm=True, enforces the published Chan + volatility execution discipline:
      - Wait for a 5m stabilization/rejection close inside the trigger band before entering at bar close.
      - Filter out impulsive breakout/breakdown freight-train bars whose body exceeds 0.90 * atr_15m.
    """
    a_sc = scenarios["A"]
    b_sc = scenarios["B"]
    cu_sc = scenarios["C_up"]
    cd_sc = scenarios["C_down"]

    day_close = bars_5m[-1]["c"]
    day_high = max(b["h"] for b in bars_5m)
    day_low = min(b["l"] for b in bars_5m)
    impulse_thresh = (0.90 * atr_15m) if atr_15m > 0 else 1e9

    # --- Simulate Scenario A (Pullback Long / Positive-T) ---
    a_lo = float(a_sc["trigger_low"])
    a_hi = float(a_sc["trigger_high"])
    a_t1 = float(a_sc["target1"])
    a_inv = float(a_sc["invalidation"])

    a_res: Dict[str, Any] = {
        "triggered": False,
        "entry_price": None,
        "entry_time": None,
        "exit_price": None,
        "exit_time": None,
        "outcome": "not_triggered",
        "pnl_pct": 0.0,
        "false_wick_out": False,
    }
    a_touched = False
    for i, b in enumerate(bars_5m[:-1]):
        if require_5m_confirm:
            # Skip if already broken below invalidation before confirmation
            if b["c"] <= a_inv + 1e-6:
                a_touched = False
                continue
            if b["l"] <= a_hi and b["h"] >= a_lo * 0.995:
                a_touched = True
            if not a_touched:
                continue
            # Reject falling-knife bearish impulse bar
            if (b["o"] - b["c"]) > impulse_thresh:
                continue
            rng = max(b["h"] - b["l"], 1e-9)
            lower_wick_ratio = (min(b["o"], b["c"]) - b["l"]) / rng
            is_confirm = (b["c"] >= b["o"]) or (lower_wick_ratio >= 0.45)
            if not is_confirm or b["c"] <= a_inv + 1e-6 or b["c"] >= a_t1:
                continue
            entry_p = b["c"]
        else:
            if b["o"] <= a_inv + 1e-6:
                continue
            if not (b["l"] <= a_hi and b["h"] >= a_lo * 0.995):
                continue
            entry_p = min(b["o"], a_hi)
            if entry_p <= a_inv + 1e-6:
                continue

        a_res["triggered"] = True
        a_res["entry_price"] = round(entry_p, 4)
        a_res["entry_time"] = b["t"]
        # Check remaining bars chronologically (conservative: check stop before target on same bar)
        exited = False
        for j in range(i + 1, len(bars_5m)):
            bj = bars_5m[j]
            if bj["l"] <= a_inv:
                a_res["exit_price"] = round(a_inv, 4)
                a_res["exit_time"] = bj["t"]
                a_res["outcome"] = "stop_loss"
                later_hi = max((x["h"] for x in bars_5m[j + 1:]), default=0.0)
                if later_hi >= a_t1:
                    a_res["false_wick_out"] = True
                exited = True
                break
            if bj["h"] >= a_t1:
                a_res["exit_price"] = round(a_t1, 4)
                a_res["exit_time"] = bj["t"]
                a_res["outcome"] = "target1_hit"
                exited = True
                break
        if not exited:
            a_res["exit_price"] = round(day_close, 4)
            a_res["exit_time"] = bars_5m[-1]["t"]
            a_res["outcome"] = "eod_close"
        a_res["pnl_pct"] = round(((a_res["exit_price"] - entry_p) / entry_p) * 100.0, 3)
        break

    # --- Simulate Scenario B (Rally High-Sell / Reverse-T) ---
    b_lo = float(b_sc["trigger_low"])
    b_hi = float(b_sc["trigger_high"])
    b_t1 = float(b_sc["target1"])
    b_inv = float(b_sc["invalidation"])

    b_res: Dict[str, Any] = {
        "triggered": False,
        "entry_price": None,
        "entry_time": None,
        "exit_price": None,
        "exit_time": None,
        "outcome": "not_triggered",
        "pnl_pct": 0.0,
        "false_wick_out": False,
    }
    b_touched = False
    for i, b in enumerate(bars_5m[:-1]):
        if require_5m_confirm:
            if b["c"] >= b_inv - 1e-6:
                b_touched = False
                continue
            if b["h"] >= b_lo and b["l"] <= b_hi * 1.005:
                b_touched = True
            if not b_touched:
                continue
            # Reject bullish breakout freight-train bar (momentum guard!)
            if (b["c"] - b["o"]) > impulse_thresh:
                continue
            rng = max(b["h"] - b["l"], 1e-9)
            upper_wick_ratio = (b["h"] - max(b["o"], b["c"])) / rng
            is_confirm = (b["c"] <= b["o"]) or (upper_wick_ratio >= 0.45)
            if not is_confirm or b["c"] >= b_inv - 1e-6 or b["c"] <= b_t1:
                continue
            entry_p = b["c"]
        else:
            if b["o"] >= b_inv - 1e-6:
                continue
            if not (b["h"] >= b_lo and b["l"] <= b_hi * 1.005):
                continue
            entry_p = max(b["o"], b_lo)
            if entry_p >= b_inv - 1e-6:
                continue

        b_res["triggered"] = True
        b_res["entry_price"] = round(entry_p, 4)
        b_res["entry_time"] = b["t"]
        exited = False
        for j in range(i + 1, len(bars_5m)):
            bj = bars_5m[j]
            if bj["h"] >= b_inv:
                b_res["exit_price"] = round(b_inv, 4)
                b_res["exit_time"] = bj["t"]
                b_res["outcome"] = "stop_loss"
                later_lo = min((x["l"] for x in bars_5m[j + 1:]), default=1e9)
                if later_lo <= b_t1:
                    b_res["false_wick_out"] = True
                exited = True
                break
            if bj["l"] <= b_t1:
                b_res["exit_price"] = round(b_t1, 4)
                b_res["exit_time"] = bj["t"]
                b_res["outcome"] = "target1_hit"
                exited = True
                break
        if not exited:
            b_res["exit_price"] = round(day_close, 4)
            b_res["exit_time"] = bars_5m[-1]["t"]
            b_res["outcome"] = "eod_close"
        b_res["pnl_pct"] = round(((entry_p - b_res["exit_price"]) / entry_p) * 100.0, 3)
        break

    # --- Check C_up / C_down breakout/breakdown trigger touch ---
    cu_trig = float(cu_sc["trigger"])
    cd_trig = float(cd_sc["trigger"])
    cu_triggered = any(b["c"] > cu_trig for b in bars_5m)
    cd_triggered = any(b["c"] < cd_trig for b in bars_5m)

    trig_map = {
        "A": a_res["triggered"],
        "B": b_res["triggered"],
        "C_up": cu_triggered,
        "C_down": cd_triggered,
    }
    top1 = ranked_order[0]
    top2 = ranked_order[1]

    # Brier Score against objective ground_truth (lower is better; range [0, 2])
    brier = sum(((probs[k] / 100.0) - (1.0 if k == ground_truth else 0.0)) ** 2 for k in ("A", "B", "C_up", "C_down"))

    trades: List[Dict[str, Any]] = []
    if a_res["triggered"]:
        trades.append({"side": "A", "prob_pct": probs["A"], **a_res})
    if b_res["triggered"]:
        trades.append({"side": "B", "prob_pct": probs["B"], **b_res})

    w_sum = sum(t["prob_pct"] for t in trades)
    weighted_pnl = sum(t["pnl_pct"] * (t["prob_pct"] / w_sum) for t in trades) if w_sum > 0 else 0.0
    top1_pnl = a_res["pnl_pct"] if (top1 == "A" and a_res["triggered"]) else (b_res["pnl_pct"] if (top1 == "B" and b_res["triggered"]) else 0.0)

    return {
        "top1": top1,
        "top2": top2,
        "top1_triggered": trig_map[top1],
        "any_ab_triggered": a_res["triggered"] or b_res["triggered"],
        "top1_regime_hit": top1 == ground_truth,
        "top2_regime_hit": ground_truth in (top1, top2),
        "brier_score": round(brier, 4),
        "A": a_res,
        "B": b_res,
        "C_up_triggered": cu_triggered,
        "C_down_triggered": cd_triggered,
        "trades_count": len(trades),
        "target1_hits": sum(1 for t in trades if t["outcome"] == "target1_hit"),
        "stop_losses": sum(1 for t in trades if t["outcome"] == "stop_loss"),
        "false_wick_outs": sum(1 for t in trades if t["false_wick_out"]),
        "winning_trades": sum(1 for t in trades if t["pnl_pct"] > 0),
        "weighted_pnl_pct": round(weighted_pnl, 3),
        "top1_pnl_pct": round(top1_pnl, 3),
        "sum_ab_pnl_pct": round(sum(t["pnl_pct"] for t in trades), 3),
        "day_high": day_high,
        "day_low": day_low,
    }


def aggregate_metrics(rows: List[Dict[str, Any]], ver_key: str) -> Dict[str, Any]:
    """Aggregate A/B scorecard across a list of symbol-day backtest rows."""
    n = len(rows)
    if n == 0:
        return {}
    vs = [r[ver_key] for r in rows]
    total_trades = sum(v["trades_count"] for v in vs)
    total_wins = sum(v["winning_trades"] for v in vs)
    total_t1_hits = sum(v["target1_hits"] for v in vs)
    total_stops = sum(v["stop_losses"] for v in vs)
    total_wicks = sum(v["false_wick_outs"] for v in vs)

    b_trades = [v["B"] for v in vs if v["B"]["triggered"]]
    a_trades = [v["A"] for v in vs if v["A"]["triggered"]]
    all_trade_pnls = [x["pnl_pct"] for x in a_trades + b_trades]

    out = {
        "symbol_days": n,
        "top1_trigger_rate_pct": round(sum(1 for v in vs if v["top1_triggered"]) / n * 100.0, 1),
        "any_ab_trigger_rate_pct": round(sum(1 for v in vs if v["any_ab_triggered"]) / n * 100.0, 1),
        "b_trigger_count": len(b_trades),
        "a_trigger_count": len(a_trades),
        "total_trades": total_trades,
        "win_rate_pct": round(total_wins / total_trades * 100.0, 1) if total_trades else 0.0,
        "target1_hit_rate_pct": round(total_t1_hits / total_trades * 100.0, 1) if total_trades else 0.0,
        "stop_loss_count": total_stops,
        "false_wick_out_count": total_wicks,
        "avg_trade_pnl_pct": round(sum(all_trade_pnls) / len(all_trade_pnls), 3) if all_trade_pnls else 0.0,
        "cum_weighted_pnl_pct": round(sum(v["weighted_pnl_pct"] for v in vs), 3),
        "cum_sum_ab_pnl_pct": round(sum(v["sum_ab_pnl_pct"] for v in vs), 3),
        "max_single_trade_loss_pct": round(min(all_trade_pnls), 3) if all_trade_pnls else 0.0,
        "avg_brier_score": round(sum(v["brier_score"] for v in vs) / n, 4),
        "top1_regime_hit_pct": round(sum(1 for v in vs if v["top1_regime_hit"]) / n * 100.0, 1),
        "top2_regime_hit_pct": round(sum(1 for v in vs if v["top2_regime_hit"]) / n * 100.0, 1),
    }

    if ver_key == "v2":
        vol_rows = [r["v2_vol_eval"] for r in rows if r.get("v2_vol_eval")]
        if vol_rows:
            out["vol_range_mae_pct"] = round(statistics.mean(abs(x["exp_hl_pct"] - x["real_hl_pct"]) for x in vol_rows), 2)
            out["vol_ratio_med"] = round(statistics.median(x["real_to_exp_ratio"] for x in vol_rows), 2)
            out["normal_band_both_contained_pct"] = round(sum(1 for x in vol_rows if x["both_in_normal"]) / len(vol_rows) * 100.0, 1)
            out["close_in_normal_band_pct"] = round(sum(1 for x in vol_rows if x["close_in_normal"]) / len(vol_rows) * 100.0, 1)
            out["close_in_core_band_pct"] = round(sum(1 for x in vol_rows if x["close_in_core"]) / len(vol_rows) * 100.0, 1)
            out["recalibrated_count"] = sum(1 for x in vol_rows if x["had_vol_calibration"])

    return out


# =============================================================================
# 4. Main Replay & Backtest Runner + Markdown Report Renderer
# =============================================================================


def render_backtest_markdown(payload: Dict[str, Any]) -> str:
    week_dates = payload["week_dates"]
    earlier_dates = payload.get("earlier_dates", [])
    ext_dates = payload["extended_dates"]
    wk_v1 = payload["summary"]["week"]["v1"]
    wk_v2 = payload["summary"]["week"]["v2"]
    ea_v1 = payload["summary"].get("earlier", {}).get("v1", {})
    ea_v2 = payload["summary"].get("earlier", {}).get("v2", {})
    ex_v1 = payload["summary"]["extended"]["v1"]
    ex_v2 = payload["summary"]["extended"]["v2"]
    ex_v1_5m = payload["summary"].get("extended_5m_confirm", {}).get("v1_5m", {})
    ex_v2_5m = payload["summary"].get("extended_5m_confirm", {}).get("v2_5m", {})
    wk_v1_5m = payload["summary"].get("week_5m_confirm", {}).get("v1_5m", {})
    wk_v2_5m = payload["summary"].get("week_5m_confirm", {}).get("v2_5m", {})
    by_sym = payload["summary"]["extended_by_symbol"]

    def _delta(v2_val: float, v1_val: float, lower_better: bool = False, unit: str = "") -> str:
        d = round(v2_val - v1_val, 3)
        good = (d < 0) if lower_better else (d > 0)
        mark = "✅" if good else ("➖" if d == 0 else "⚠️")
        return f"{mark} `{d:+g}{unit}`"

    def _scorecard_rows(m1: Dict[str, Any], m2: Dict[str, Any], include_vol: bool = False) -> List[str]:
        if not m1 or not m2:
            return ["- 无样本数据"]
        rows = [
            "| 核心指标 | V1（改动前·纯结构+事件） | V2.1（改动后·波动率+对称均值回归+防毛刺） | 改动变化 |",
            "| --- | --- | --- | --- |",
            f"| 主概率路径（Top-1）日内触达率 | `{m1['top1_trigger_rate_pct']}%` | `{m2['top1_trigger_rate_pct']}%` | {_delta(m2['top1_trigger_rate_pct'], m1['top1_trigger_rate_pct'], unit='%')} |",
            f"| A/B 日内可操作触发率 | `{m1['any_ab_trigger_rate_pct']}%` | `{m2['any_ab_trigger_rate_pct']}%` | {_delta(m2['any_ab_trigger_rate_pct'], m1['any_ab_trigger_rate_pct'], unit='%')} |",
            f"| 触发交易笔数（A / B） | `{m1['total_trades']}` ({m1['a_trigger_count']}/{m1['b_trigger_count']}) | `{m2['total_trades']}` ({m2['a_trigger_count']}/{m2['b_trigger_count']}) | `{m2['total_trades'] - m1['total_trades']:+d}` |",
            f"| 第一目标（Target1）当日兑现率 | `{m1['target1_hit_rate_pct']}%` | `{m2['target1_hit_rate_pct']}%` | {_delta(m2['target1_hit_rate_pct'], m1['target1_hit_rate_pct'], unit='%')} |",
            f"| 日内做T胜率 | `{m1['win_rate_pct']}%` | `{m2['win_rate_pct']}%` | {_delta(m2['win_rate_pct'], m1['win_rate_pct'], unit='%')} |",
            f"| 假破位毛刺扫损次数 | `{m1['false_wick_out_count']}` | `{m2['false_wick_out_count']}` | {_delta(m2['false_wick_out_count'], m1['false_wick_out_count'], lower_better=True)} |",
            f"| 单笔平均做T收益 | `{m1['avg_trade_pnl_pct']:+.3f}%` | `{m2['avg_trade_pnl_pct']:+.3f}%` | {_delta(m2['avg_trade_pnl_pct'], m1['avg_trade_pnl_pct'], unit='%')} |",
            f"| 累计概率加权模拟做T收益 | `{m1['cum_weighted_pnl_pct']:+.3f}%` | `{m2['cum_weighted_pnl_pct']:+.3f}%` | {_delta(m2['cum_weighted_pnl_pct'], m1['cum_weighted_pnl_pct'], unit='%')} |",
            f"| 概率校准 Brier Score（越低越准） | `{m1['avg_brier_score']:.4f}` | `{m2['avg_brier_score']:.4f}` | {_delta(m2['avg_brier_score'], m1['avg_brier_score'], lower_better=True)} |",
            f"| Top-1 / Top-2 走势形态命中率 | `{m1['top1_regime_hit_pct']}% / {m1['top2_regime_hit_pct']}%` | `{m2['top1_regime_hit_pct']}% / {m2['top2_regime_hit_pct']}%` | {_delta(m2['top1_regime_hit_pct'], m1['top1_regime_hit_pct'], unit='%')} |",
        ]
        if include_vol:
            rows.append(
                f"| 波动率 1×走廊收盘覆盖率 / 全天极值包络率 | N/A | `{m2.get('close_in_normal_band_pct', 0)}% / {m2.get('normal_band_both_contained_pct', 0)}%` | 实测/预期振幅中位比 `{m2.get('vol_ratio_med', 0)}×`（MAE `{m2.get('vol_range_mae_pct', 0)}%`） |"
            )
        return rows

    lines = [
        "# 无未来数据本周汇报重跑 & 波动率引擎 V2.1 交叉验证 A/B 回测报告",
        "",
        f"- **回测生成时间（UTC+8）**：{payload['generated_at_cst']}",
        f"- **本周完整重跑交易日**：{', '.join(week_dates)}（共 {len(week_dates)} 个交易日，已重新生成每日 `AU0`/`518880`/`159516` JSON/MD/HTML/SUMMARY）",
        f"- **扩大样本交叉验证区间**：{ext_dates[0]} ~ {ext_dates[-1]}（共 {len(ext_dates)} 个交易日，{ex_v2.get('symbol_days', 0)} 个标的·交易日样本；拆分为较早样本 `{earlier_dates[0] if earlier_dates else '-'} ~ {earlier_dates[-1] if earlier_dates else '-'}` 与本周 `{week_dates[0]} ~ {week_dates[-1]}` 独立核验防过拟合）",
        "- **严格无未来函数校验（Zero Look-Ahead）**：",
        "  - 每日模拟 `T 08:00 CST`（A 股开盘前）截断数据：`1d` 严格 `< T`，分钟级严格 `< T 08:00`（ETF 截至 `T-1 15:00`，`AU0` 截至夜盘 `T 02:30`）；",
        "  - 每日对截断后的 K 线从零重跑 `CChan`（笔/段/中枢/买卖点与 `is_sure` 均为当刻实时状态）；",
        "  - 美盘联动仅取 `< T` 已收盘日线，历史新闻 RSS 强制置空杜绝未来快讯泄露；",
        "  - 同时跑两套严格因果的 `5m` 撮合口径：① **纯触及挂单口径**（无过滤）；② **5m 分型确认 + 15m ATR 冲破过滤口径**（遵循报告纪律，等 5m 止跌/滞涨收盘且避开 `>0.9×15m ATR` 单边爆破K线）。",
        "",
        "---",
        "",
        "## 一、核心回测结论（改动前 V1 vs 改动后 V2.1）",
        "",
        f"### 1. 全样本扩大周期（{ext_dates[0]} ~ {ext_dates[-1]}，共 {ex_v2.get('symbol_days', 0)} 个标的·日 · 纯触及口径）",
    ]
    lines += _scorecard_rows(ex_v1, ex_v2, include_vol=True)

    lines += [
        "",
        f"### 2. 全样本扩大周期 · 严格遵循 5m 分型确认 + 15m ATR 动量过滤口径（{ex_v2_5m.get('symbol_days', 0)} 个标的·日）",
    ]
    lines += _scorecard_rows(ex_v1_5m, ex_v2_5m, include_vol=False)

    if ea_v1 and ea_v2:
        lines += [
            "",
            f"### 3. 防过拟合拆分核验 A：较早独立期（{earlier_dates[0]} ~ {earlier_dates[-1]}，共 {ea_v2.get('symbol_days', 0)} 个标的·日 · 纯触及口径）",
        ]
        lines += _scorecard_rows(ea_v1, ea_v2, include_vol=True)

    lines += [
        "",
        f"### 4. 防过拟合拆分核验 B：本周 4 个交易日（{week_dates[0]} ~ {week_dates[-1]}，共 {wk_v2.get('symbol_days', 0)} 个标的·日 · 纯触及口径）",
    ]
    lines += _scorecard_rows(wk_v1, wk_v2, include_vol=True)

    if wk_v1_5m and wk_v2_5m:
        lines += [
            "",
            f"### 5. 本周 4 个交易日 · 5m 分型确认 + 15m ATR 动量过滤口径",
        ]
        lines += _scorecard_rows(wk_v1_5m, wk_v2_5m, include_vol=False)

    lines += [
        "",
        "### 6. 分标的扩大样本表现（V1 vs V2.1 · 纯触及口径 / 5m 确认口径收益）",
        "| 标的 | 样本日数 | Top-1触达率 (V1→V2.1) | Target1兑现率 (V1→V2.1) | 胜率 (V1→V2.1) | 累计加权收益·纯触及 (V1→V2.1) | 累计加权收益·5m确认 (V1→V2.1) | Brier Score (V1→V2.1) | Top-1形态命中 (V1→V2.1) |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]

    for sym, sdata in by_sym.items():
        s1, s2 = sdata["v1"], sdata["v2"]
        s1_5, s2_5 = sdata["v1_5m"], sdata["v2_5m"]
        lines.append(
            f"| `{sym}` | {s2['symbol_days']} | `{s1['top1_trigger_rate_pct']}% → {s2['top1_trigger_rate_pct']}%` | "
            f"`{s1['target1_hit_rate_pct']}% → {s2['target1_hit_rate_pct']}%` | "
            f"`{s1['win_rate_pct']}% → {s2['win_rate_pct']}%` | "
            f"`{s1['cum_weighted_pnl_pct']:+.2f}% → {s2['cum_weighted_pnl_pct']:+.2f}%` | "
            f"`{s1_5['cum_weighted_pnl_pct']:+.2f}% → {s2_5['cum_weighted_pnl_pct']:+.2f}%` | "
            f"`{s1['avg_brier_score']:.4f} → {s2['avg_brier_score']:.4f}` | "
            f"`{s1['top1_regime_hit_pct']}% → {s2['top1_regime_hit_pct']}%` |"
        )

    lines += [
        "",
        "---",
        "",
        "## 二、本周逐日无未来函数复盘明细（`2026-12-28` ~ `2026-12-31`）",
        "",
        "| 日期 | 标的 | 当日实盘(O/H/L/C · 振幅) | 预期日振幅 & 1×走廊 | 实际形态 | V1 Top1 / A·B(纯触及) | V2.1 Top1 / A·B(纯触及) | V2.1 5m确认口径 | V2.1波动校准动作 |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]

    for r in payload["week_rows"]:
        rl = r["realized"]
        ve = r["v2_vol_eval"]
        v1 = r["v1"]
        v2 = r["v2"]
        v2_5 = r["v2_5m"]

        def _fmt_ab(vx: Dict[str, Any]) -> str:
            parts = []
            for side in ("A", "B"):
                if vx[side]["triggered"]:
                    parts.append(f"{side}:{vx[side]['outcome']}({vx[side]['pnl_pct']:+.2f}%)")
            ab_txt = ", ".join(parts) if parts else "均未触发"
            return f"`{vx['top1']}`({'触' if vx['top1_triggered'] else '未'}) · {ab_txt}"

        cal_s = "；".join(ve.get("calibration_notes", [])) or "原位可达/无需重锚"
        lines.append(
            f"| {r['date']} | `{r['symbol']}` | `{rl['open']}/{rl['high']}/{rl['low']}/{rl['close']}` (`{rl['realized_hl_pct']}%`) | "
            f"`{ve['exp_hl_pct']}%` `[{ve['normal_band'][0]}~{ve['normal_band'][1]}]` | {rl['ground_truth_cn']} | "
            f"{_fmt_ab(v1)} | {_fmt_ab(v2)} | {_fmt_ab(v2_5)} | {cal_s} |"
        )

    lines += [
        "",
        "## 三、本周重跑产物清单（严格零未来数据 · V2.1）",
    ]
    for arch in payload["regenerated_archives"]:
        lines.append(f"- `{arch['folder']}`（截至 `{arch['cutoff_cst']}` · 模式 `{arch['mode']}` · 文件数 `{arch['file_count']}`）")

    lines += [
        "",
        "> 免责声明：历史点位回测基于公开 5m/15m/1d 历史 K 线并采用保守逐根撮合规则，不含滑点与手续费，仅用于策略引擎改动效果验证，不构成任何实盘投资建议。",
        "",
    ]
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="Zero-lookahead weekly report regenerator & A/B backtester")
    parser.add_argument(
        "--week-dates",
        default="2026-12-28,2026-12-29,2026-12-30,2026-12-31",
        help="Comma-separated trading dates of this week to regenerate full reports",
    )
    parser.add_argument(
        "--extended-days",
        type=int,
        default=12,
        help="Number of recent completed trading days to include in statistical A/B backtest",
    )
    parser.add_argument("--symbols", default="AU0,518880,159516")
    parser.add_argument("--out", default="reports")
    args = parser.parse_args()

    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    week_dates = [date.fromisoformat(s.strip()) for s in args.week_dates.split(",") if s.strip()]
    week_date_set = set(week_dates)
    out_root = Path(args.out)

    print("[replay] Prefetching complete historical bars for symbols:", symbols)
    bar_cache = prefetch_all_symbol_bars(symbols, ["1d", "60m", "15m", "5m"])
    us_hist = prefetch_us_history()

    # Determine available completed trading dates from 518880's 5m bars (has full A-share schedule)
    ref_etf = bar_cache.get("518880") or next(iter(bar_cache.values()))
    df5_ref = ref_etf["levels"]["5m"]["df"]
    avail_days = sorted({ts.date() for ts in df5_ref["dt"]})
    # Keep only days with at least 20 5m bars (complete trading day) and <= max(week_dates)
    max_target = max(week_dates)
    complete_days: List[date] = []
    for d in avail_days:
        if d > max_target:
            continue
        cnt = int(((df5_ref["dt"] >= pd.Timestamp(d) + pd.Timedelta(hours=9)) & (df5_ref["dt"] <= pd.Timestamp(d) + pd.Timedelta(hours=15, minutes=10))).sum())
        if cnt >= 20:
            complete_days.append(d)

    # Pick last N extended trading days (ensuring enough prior 5m/15m bars exist before the earliest replay day)
    # Leave at least 3 trading days of 5m history before the first evaluated day so 5m Chan ZS/Bi can form!
    if len(complete_days) > 4:
        usable_days = complete_days[3:]
    else:
        usable_days = complete_days
    extended_dates = sorted(set(usable_days[-args.extended_days:]) | week_date_set)
    print(f"[replay] Week dates ({len(week_dates)}): {[d.isoformat() for d in week_dates]}")
    print(f"[replay] Extended backtest dates ({len(extended_dates)}): {[d.isoformat() for d in extended_dates]}")

    all_rows: List[Dict[str, Any]] = []
    regenerated_archives: List[Dict[str, Any]] = []

    for target_day in extended_dates:
        d_str = target_day.isoformat()
        is_week_day = target_day in week_date_set
        as_of_cst = datetime(target_day.year, target_day.month, target_day.day, 8, 0, 0, tzinfo=CST)
        us_watch_raw = build_point_in_time_us_watch(us_hist, target_day)
        us_watch_clean = strip_internal_tails(us_watch_raw)

        # Fetch scheduled macro calendar relative to T 08:00 CST (zero future actuals!)
        macro_daily = fetch_high_impact_events(days_ahead=2, now_cst=as_of_cst)

        # Build point-in-time daily_15m reports for all 3 symbols
        daily_reps: Dict[str, Dict[str, Any]] = {}
        for sym in symbols:
            clean_sym = classify_symbol(sym)[0]
            rep = analyze_symbol_as_of(bar_cache[clean_sym], target_day, "daily_15m", macro_daily, us_watch_clean)
            if rep is not None:
                daily_reps[clean_sym] = rep

        if "518880" in daily_reps and "AU0" in daily_reps:
            fut_ref = compute_futures_reference(daily_reps["518880"], daily_reps["AU0"], us_watch=us_watch_raw)
            daily_reps["518880"]["futures_reference"] = fut_ref
            daily_reps["518880"]["overnight_gap_alert"] = compute_gold_gap_alert(
                daily_reps["518880"], fut_ref, us_watch=us_watch_clean
            )

        if "159516" in daily_reps:
            daily_reps["159516"]["overnight_gap_alert"] = compute_semi_overnight_alert(
                daily_reps["159516"], us_watch=us_watch_clean
            )

        # Run V1 (Baseline) vs V2 (Volatility Upgraded) on exact same point-in-time reports
        v2_reps_list: List[Dict[str, Any]] = []
        for sym in symbols:
            clean_sym = classify_symbol(sym)[0]
            if clean_sym not in daily_reps:
                continue
            rep_v1 = copy.deepcopy(daily_reps[clean_sym])
            rep_v2 = copy.deepcopy(daily_reps[clean_sym])

            ev_v1 = evaluate_v1_baseline(rep_v1, us_watch=us_watch_clean)
            ev_v2 = evaluate_event_driven_plan(rep_v2, us_watch=us_watch_clean)
            rep_v2["scenario_evaluation"] = ev_v2
            v2_reps_list.append(rep_v2)

            # Evaluate against day T's real future 5m intraday bars (strictly >= T 09:00)
            bars_5m_t = extract_day_realized_5m(bar_cache[clean_sym], target_day)
            if len(bars_5m_t) < 10:
                print(f"[replay] SKIP backtest eval {d_str} {clean_sym}: only {len(bars_5m_t)} 5m bars")
                continue

            vp = rep_v2["volatility_profile"]
            er = vp["expected_range"]
            atr14_pct = float(vp["daily_metrics"]["atr14_pct"])
            atr_15m_val = float(vp["intraday_micro"]["atr_15m_14"])
            prev_close = float(rep_v2["latest_price"])
            realized = classify_objective_ground_truth(bars_5m_t, prev_close, atr14_pct)

            sim_v1 = simulate_plan_on_5m(ev_v1["scenarios"], ev_v1["probabilities"], ev_v1["ranked_order"], bars_5m_t, realized["ground_truth"], require_5m_confirm=False)
            sim_v2 = simulate_plan_on_5m(ev_v2["scenarios"], ev_v2["probabilities"], ev_v2["ranked_order"], bars_5m_t, realized["ground_truth"], require_5m_confirm=False)
            sim_v1_5m = simulate_plan_on_5m(ev_v1["scenarios"], ev_v1["probabilities"], ev_v1["ranked_order"], bars_5m_t, realized["ground_truth"], require_5m_confirm=True, atr_15m=atr_15m_val)
            sim_v2_5m = simulate_plan_on_5m(ev_v2["scenarios"], ev_v2["probabilities"], ev_v2["ranked_order"], bars_5m_t, realized["ground_truth"], require_5m_confirm=True, atr_15m=atr_15m_val)

            nb = er["normal_band"]
            cb = er["core_band"]
            exp_hl = float(er["expected_intraday_range_pct"])
            real_hl = float(realized["realized_hl_pct"])
            v2_vol_eval = {
                "regime": vp["regime"],
                "regime_cn": vp["regime_cn"],
                "anchor": vp["anchor_price"],
                "stretch_z": vp["daily_metrics"].get("stretch_z", 0.0),
                "exp_hl_pct": exp_hl,
                "real_hl_pct": real_hl,
                "real_to_exp_ratio": round(real_hl / max(0.05, exp_hl), 2),
                "core_band": cb,
                "normal_band": nb,
                "both_in_normal": (realized["high"] <= nb[1] * 1.0005) and (realized["low"] >= nb[0] * 0.9995),
                "close_in_normal": (nb[0] <= realized["close"] <= nb[1]),
                "close_in_core": (cb[0] <= realized["close"] <= cb[1]),
                "had_vol_calibration": bool(vp.get("calibration_notes")),
                "calibration_notes": vp.get("calibration_notes", []),
                "archetype_cn": vp.get("intraday_path", {}).get("archetype_cn", ""),
            }

            row = {
                "date": d_str,
                "is_week": is_week_day,
                "symbol": clean_sym,
                "cutoff_audit": rep_v2["replay_audit"]["latest_bar_per_level"],
                "realized": realized,
                "v1_probs": ev_v1["probabilities"],
                "v2_probs": ev_v2["probabilities"],
                "v1": sim_v1,
                "v2": sim_v2,
                "v1_5m": sim_v1_5m,
                "v2_5m": sim_v2_5m,
                "v2_vol_eval": v2_vol_eval,
                "v1_levels": {
                    "A": [ev_v1["scenarios"]["A"]["trigger_low"], ev_v1["scenarios"]["A"]["trigger_high"], ev_v1["scenarios"]["A"]["target1"], ev_v1["scenarios"]["A"]["invalidation"]],
                    "B": [ev_v1["scenarios"]["B"]["trigger_low"], ev_v1["scenarios"]["B"]["trigger_high"], ev_v1["scenarios"]["B"]["target1"], ev_v1["scenarios"]["B"]["invalidation"]],
                },
                "v2_levels": {
                    "A": [ev_v2["scenarios"]["A"]["trigger_low"], ev_v2["scenarios"]["A"]["trigger_high"], ev_v2["scenarios"]["A"]["target1"], ev_v2["scenarios"]["A"]["invalidation"]],
                    "B": [ev_v2["scenarios"]["B"]["trigger_low"], ev_v2["scenarios"]["B"]["trigger_high"], ev_v2["scenarios"]["B"]["target1"], ev_v2["scenarios"]["B"]["invalidation"]],
                },
            }
            all_rows.append(row)
            print(
                f"[bt] {d_str} {clean_sym:6s} | real={realized['ground_truth']:6s} HL={real_hl:4.2f}% (exp {exp_hl:4.2f}%) "
                f"| V1 top={sim_v1['top1']}({sim_v1['top1_triggered']}) pnl={sim_v1['weighted_pnl_pct']:+.2f}% brier={sim_v1['brier_score']:.3f} "
                f"| V2.1 top={sim_v2['top1']}({sim_v2['top1_triggered']}) pnl={sim_v2['weighted_pnl_pct']:+.2f}% (5m:{sim_v2_5m['weighted_pnl_pct']:+.2f}%) brier={sim_v2['brier_score']:.3f}"
            )

        # Regenerate complete zero-lookahead reports for THIS WEEK's dates!
        if is_week_day:
            # Monday uses weekly_full in the user's Drive archive; Tue-Thu use daily_15m
            arch_mode = "weekly_full" if target_day.weekday() == 0 else "daily_15m"
            if arch_mode == "weekly_full":
                macro_wk = fetch_high_impact_events(days_ahead=5, now_cst=as_of_cst)
                wk_reps: Dict[str, Dict[str, Any]] = {}
                for sym in symbols:
                    clean_sym = classify_symbol(sym)[0]
                    rep = analyze_symbol_as_of(bar_cache[clean_sym], target_day, "weekly_full", macro_wk, us_watch_clean)
                    if rep is not None:
                        wk_reps[clean_sym] = rep
                if "518880" in wk_reps and "AU0" in wk_reps:
                    fut_ref_w = compute_futures_reference(wk_reps["518880"], wk_reps["AU0"], us_watch=us_watch_raw)
                    wk_reps["518880"]["futures_reference"] = fut_ref_w
                    wk_reps["518880"]["overnight_gap_alert"] = compute_gold_gap_alert(
                        wk_reps["518880"], fut_ref_w, us_watch=us_watch_clean
                    )
                if "159516" in wk_reps:
                    wk_reps["159516"]["overnight_gap_alert"] = compute_semi_overnight_alert(
                        wk_reps["159516"], us_watch=us_watch_clean
                    )
                reps_to_save = []
                for sym in symbols:
                    cs = classify_symbol(sym)[0]
                    if cs in wk_reps:
                        wk_reps[cs]["scenario_evaluation"] = evaluate_event_driven_plan(wk_reps[cs], us_watch=us_watch_clean)
                        reps_to_save.append(wk_reps[cs])
                ev_cal_save = macro_wk
            else:
                reps_to_save = v2_reps_list
                ev_cal_save = macro_daily

            arch_folder_name = f"{d_str}_{arch_mode}"
            arch_dir = out_root / "archive" / arch_folder_name
            arch_dir.mkdir(parents=True, exist_ok=True)
            gen_ts = as_of_cst.strftime("%Y-%m-%d %H:%M:%S")

            for rep in reps_to_save:
                cs = rep["symbol"]
                (arch_dir / f"{cs}_latest.json").write_text(json.dumps(rep, ensure_ascii=False, indent=2), encoding="utf-8")
                (arch_dir / f"{cs}_latest.md").write_text(render_markdown_brief(rep), encoding="utf-8")
                render_html(rep, arch_dir / f"{cs}_latest.html")

            rep_syms = {r["symbol"] for r in reps_to_save}
            if "518880" in rep_syms and "AU0" in rep_syms:
                s_md = render_enhanced_summary(reps_to_save, arch_mode, gen_ts, "518880", "AU0", us_watch=us_watch_clean)
            else:
                s_md = render_summary_markdown(reps_to_save, arch_mode, gen_ts)
            (arch_dir / "SUMMARY_latest.md").write_text(s_md, encoding="utf-8")

            manifest = {
                "mode": arch_mode,
                "generated_at_cst": gen_ts,
                "replay_zero_lookahead": True,
                "symbols_ok": [r["symbol"] for r in reps_to_save],
                "symbols_failed": {},
                "calendar_status": ev_cal_save["calendar_status"],
                "event_count": len(ev_cal_save["events"]),
                "us_watch_ok": True,
                "breaking_news_count": 0,
                "gap_alerts": {
                    r["symbol"]: r["overnight_gap_alert"]["headline_cn"]
                    for r in reps_to_save
                    if r.get("overnight_gap_alert", {}).get("triggered")
                },
                "scenario_probabilities": {
                    r["symbol"]: r["scenario_evaluation"]["probabilities"]
                    for r in reps_to_save
                    if r.get("scenario_evaluation")
                },
                "volatility_summary": {
                    r["symbol"]: {
                        "regime": r["volatility_profile"]["regime"],
                        "regime_cn": r["volatility_profile"]["regime_cn"],
                        "expected_intraday_range_pct": r["volatility_profile"]["expected_range"]["expected_intraday_range_pct"],
                        "core_band": r["volatility_profile"]["expected_range"]["core_band"],
                        "normal_band": r["volatility_profile"]["expected_range"]["normal_band"],
                        "archetype_cn": r["volatility_profile"].get("intraday_path", {}).get("archetype_cn", ""),
                    }
                    for r in reps_to_save
                    if r.get("volatility_profile")
                },
                "files": sorted([p.name for p in arch_dir.iterdir() if p.is_file() and p.name != "manifest.json"] + ["manifest.json"]),
            }
            (arch_dir / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
            regenerated_archives.append(
                {
                    "folder": f"reports/archive/{arch_folder_name}",
                    "archive_name": arch_folder_name,
                    "mode": arch_mode,
                    "cutoff_cst": gen_ts,
                    "file_count": len(manifest["files"]),
                }
            )
            print(f"[replay] Regenerated zero-lookahead archive: {arch_dir} ({len(manifest['files'])} files)")

    week_rows = [r for r in all_rows if r["is_week"]]
    earlier_rows = [r for r in all_rows if not r["is_week"]]
    earlier_dates = sorted({r["date"] for r in earlier_rows})
    ext_by_sym: Dict[str, Any] = {}
    for sym in symbols:
        cs = classify_symbol(sym)[0]
        srows = [r for r in all_rows if r["symbol"] == cs]
        if srows:
            ext_by_sym[cs] = {
                "v1": aggregate_metrics(srows, "v1"),
                "v2": aggregate_metrics(srows, "v2"),
                "v1_5m": aggregate_metrics(srows, "v1_5m"),
                "v2_5m": aggregate_metrics(srows, "v2_5m"),
            }

    payload = {
        "generated_at_cst": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
        "zero_lookahead_verified": True,
        "week_dates": [d.isoformat() for d in week_dates],
        "earlier_dates": earlier_dates,
        "extended_dates": [d.isoformat() for d in extended_dates],
        "regenerated_archives": regenerated_archives,
        "summary": {
            "earlier": {
                "v1": aggregate_metrics(earlier_rows, "v1"),
                "v2": aggregate_metrics(earlier_rows, "v2"),
            },
            "week": {
                "v1": aggregate_metrics(week_rows, "v1"),
                "v2": aggregate_metrics(week_rows, "v2"),
            },
            "week_5m_confirm": {
                "v1_5m": aggregate_metrics(week_rows, "v1_5m"),
                "v2_5m": aggregate_metrics(week_rows, "v2_5m"),
            },
            "extended": {
                "v1": aggregate_metrics(all_rows, "v1"),
                "v2": aggregate_metrics(all_rows, "v2"),
            },
            "extended_5m_confirm": {
                "v1_5m": aggregate_metrics(all_rows, "v1_5m"),
                "v2_5m": aggregate_metrics(all_rows, "v2_5m"),
            },
            "extended_by_symbol": ext_by_sym,
        },
        "week_rows": week_rows,
        "all_rows": all_rows,
    }

    bt_dir = out_root / "backtest"
    bt_dir.mkdir(parents=True, exist_ok=True)
    (bt_dir / "weekly_backtest_data.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    (bt_dir / "weekly_backtest_report.md").write_text(render_backtest_markdown(payload), encoding="utf-8")
    print(f"[replay] Backtest report written to {bt_dir / 'weekly_backtest_report.md'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
