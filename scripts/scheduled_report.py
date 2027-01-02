#!/usr/bin/env python3
"""Scheduled entry point for chan.py multi-level reports.

Usage:
  python3 scripts/scheduled_report.py --mode weekly_full --symbols AU0,518880,159516 --out reports
  python3 scripts/scheduled_report.py --mode daily_15m --symbols AU0,518880,159516 --out reports
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from chan_tool import analyze_symbol  # noqa: E402
from event_scenario_engine import evaluate_event_driven_plan  # noqa: E402
from macro_calendar import fetch_high_impact_events  # noqa: E402
from render_report import render_html, render_markdown_brief, render_summary_markdown  # noqa: E402
from trading_calendar import check_cn_trading_day  # noqa: E402
from us_market_watch import (  # noqa: E402
    compute_gc_window_drifts,
    fetch_us_market_watch,
    strip_internal_tails,
)

CST = timezone(timedelta(hours=8))


def _r3(v: float) -> float:
    return round(float(v), 3)


def _r2(v: float) -> float:
    return round(float(v), 2)


def _round_for(v: float, sym: str) -> float:
    return _r2(v) if sym.upper().startswith("AU") else _r3(v)


def _collect_structural_levels(rep: Dict[str, Any]) -> List[float]:
    """Collect historical structural price anchors from 1d, 60m, and 15m levels."""
    vals: List[float] = []
    levels = rep.get("levels", {})
    for lv_key in ("1d", "60m", "15m"):
        lv = levels.get(lv_key, {})
        for z in lv.get("recent_zs", []):
            for k in ("dd", "zd", "mid", "zg", "gg"):
                if z.get(k) is not None:
                    vals.append(float(z[k]))
        for b in lv.get("recent_bi", [])[-8:]:
            for k in ("begin_price", "end_price"):
                if b.get(k) is not None:
                    vals.append(float(b[k]))
        for bar in lv.get("bars_for_chart", [])[-25:]:
            for k in ("l", "h"):
                if bar.get(k) is not None:
                    vals.append(float(bar[k]))
    if rep.get("latest_price"):
        vals.append(float(rep["latest_price"]))
    return sorted({round(v, 4) for v in vals if v > 0})


def compute_futures_reference(
    primary_rep: Dict[str, Any],
    ref_rep: Dict[str, Any],
    us_watch: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    etf_time = primary_rep.get("latest_time", "")
    etf_price = float(primary_rep.get("latest_price", 0.0))
    bars = ref_rep.get("levels", {}).get("15m", {}).get("bars_for_chart", [])
    matching = [b for b in bars if b.get("t", "") <= etf_time]
    ref_close = float(matching[-1]["c"]) if matching else float(ref_rep.get("latest_price", 0.0))
    ref_bar_tag = f"15m:{matching[-1]['t']}" if matching else "unknown"

    au0_price = float(ref_rep.get("latest_price", 0.0))
    au0_time = ref_rep.get("latest_time", "")
    has_night = au0_time > etf_time
    au0_pct = round(((au0_price - ref_close) / ref_close) * 100, 2) if ref_close > 0 else 0.0
    implied_from_au0 = round(etf_price * (1 + au0_pct / 100.0), 3) if etf_price > 0 else 0.0

    # Check post-02:30 COMEX GC=F drift during SHFE night-close -> A-share open vacuum
    gc_drifts: Dict[str, Any] = {}
    gc_post_au0_pct = 0.0
    if us_watch:
        gold_map = {q["symbol"]: q for q in us_watch.get("gold_quotes", [])}
        gc_rec = gold_map.get("GC=F")
        if gc_rec and gc_rec.get("ok"):
            gc_drifts = compute_gc_window_drifts(gc_rec, etf_time, au0_time)
            if gc_drifts.get("has_post_au0_drift"):
                gc_post_au0_pct = float(gc_drifts.get("gc_pct_since_au0_close", 0.0))

    # Combined overnight percentage: AU0 night move + post-02:30 GC=F drift (only when market is closed/pre-open)
    if has_night:
        total_pct = round(((1 + au0_pct / 100.0) * (1 + gc_post_au0_pct / 100.0) - 1) * 100.0, 2)
    else:
        total_pct = au0_pct
    implied_open = round(etf_price * (1 + total_pct / 100.0), 3) if etf_price > 0 else 0.0

    bsp5_list = ref_rep.get("levels", {}).get("5m", {}).get("recent_bsp", [])
    if bsp5_list:
        b = bsp5_list[-1]
        bsp5_str = f"{'/'.join(b.get('types', []))}{'买' if b.get('side') == 'buy' else '卖'}@{b.get('price')}{'（确定）' if b.get('is_sure') else '（待确认）'}"
    else:
        bsp5_str = "无明确买卖点"

    zs15 = primary_rep.get("levels", {}).get("15m", {}).get("recent_zs", [])
    zs5 = primary_rep.get("levels", {}).get("5m", {}).get("recent_zs", [])
    z15 = zs15[-1] if zs15 else {}
    z5 = zs5[-1] if zs5 else {}

    z15_str = f"[{z15.get('zd')}~{z15.get('zg')}]" if z15 else "无"
    z5_str = f"[{z5.get('zd')}~{z5.get('zg')}]" if z5 else "无"

    au0_bias = ref_rep.get("if_then_plan", {}).get("bias_label", "")
    is_bearish_sig = ("偏弱" in au0_bias) or ("卖" in bsp5_str)
    post_note = (
        f"，且02:30后 COMEX 金续动 {gc_post_au0_pct:+0.2f}%"
        if (has_night and abs(gc_post_au0_pct) >= 0.1)
        else ""
    )

    if has_night:
        if total_pct <= -0.8:
            caution = "⚠️ 隔夜跌幅显著，将大幅低开并可能直接击穿前收盘静态防守位，严禁开盘盲目抄底，先看前15m承接与5m底分型"
        elif total_pct >= 0.8:
            caution = "⚠️ 隔夜涨幅显著，早盘将大幅高开，严禁追高，等待回踩缺口上沿及5m确认"
        elif total_pct >= 0 and is_bearish_sig:
            caution = "但 AU0 仍处弱势压制或 5m 现卖点，早盘切忌追高，谨防高开回落"
        elif total_pct < 0 and is_bearish_sig:
            caution = "且 AU0 偏弱/5m 现卖点，早盘切忌盲目抄底，等待 5m 底分型确认"
        elif total_pct >= 0:
            caution = "夜盘偏强，早盘观察高开后回踩 15m/5m 支撑的承接力度，不追急拉"
        else:
            caution = "夜盘走弱但需结合 5m 结构观察低开后的背驰承接"
        guidance = (
            f"AU0 盘后较 {primary_rep.get('symbol', '518880')} 收盘{'上涨' if au0_pct >= 0 else '下跌'} {au0_pct:+0.2f}%{post_note}"
            f"（合计 {total_pct:+0.2f}%，隐含开盘参考约 {implied_open}），{caution}；"
            f"关注 {primary_rep.get('symbol', '518880')} 近端中枢 15m{z15_str} / 5m{z5_str}。"
        )
    else:
        guidance = (
            f"AU0 与 {primary_rep.get('symbol', '518880')} 同步交易中（AU0 最新 {au0_price} @ {au0_time}，{au0_bias}，5m：{bsp5_str}），"
            f"重点关注 {primary_rep.get('symbol', '518880')} 近端中枢 15m{z15_str} / 5m{z5_str} 边界得失。"
        )

    return {
        "ref_symbol": ref_rep.get("symbol", "AU0"),
        "ref_latest_price": au0_price,
        "ref_latest_time": au0_time,
        "ref_fallback_used": ref_rep.get("fallback_used", False),
        "ref_close_at_etf_time": ref_close,
        "ref_bar_tag": ref_bar_tag,
        "has_night_lead": has_night,
        "au0_post_etf_pct": au0_pct,
        "implied_etf_open_from_au0": implied_from_au0,
        "gc_post_au0_pct": gc_post_au0_pct,
        "gc_window_drifts": gc_drifts,
        "total_implied_pct": total_pct,
        "implied_etf_open": implied_open,
        "au0_focus_level": ref_rep.get("if_then_plan", {}).get("focus_level", "60m"),
        "au0_bias_label": au0_bias,
        "au0_latest_5m_bsp": bsp5_str,
        "etf_short_term_zs": {
            "15m": z15,
            "5m": z5,
        },
        "guidance_cn": guidance,
    }


def compute_gold_gap_alert(
    etf_rep: Dict[str, Any],
    fut_ref: Dict[str, Any],
    us_watch: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Emit overnight gap alert & dynamically recalibrated scenarios if implied open breaks static bounds."""
    sym = etf_rep["symbol"]
    prev_close = float(etf_rep["latest_price"])
    implied_open = float(fut_ref.get("implied_etf_open") or prev_close)
    total_pct = float(fut_ref.get("total_implied_pct") or 0.0)
    sc = etf_rep["if_then_plan"]["scenarios"]
    static_a_inv = float(sc["A"]["invalidation"])
    static_b_inv = float(sc["B"]["invalidation"])

    has_night = bool(fut_ref.get("has_night_lead"))
    breach_down = implied_open <= static_a_inv
    breach_up = implied_open >= static_b_inv
    large_gap = has_night and (abs(total_pct) >= 0.8 or breach_down or breach_up)

    if not large_gap:
        return {
            "triggered": False,
            "direction": "flat",
            "implied_open": implied_open,
            "implied_gap_pct": total_pct,
            "headline_cn": "",
        }

    direction = "gap_down" if total_pct < 0 else "gap_up"
    struct_levels = _collect_structural_levels(etf_rep)

    # Extract key US macro drivers for the alert reason
    us_reason = us_watch.get("gold_summary_cn", "") if us_watch else ""
    news_titles = [
        f"[{','.join(n['tags'])}] {n['title']}"
        for n in (us_watch.get("breaking_news", {}).get("gold_headlines", [])[:2] if us_watch else [])
    ]

    if direction == "gap_down":
        # Find structural supports near implied_open and a meaningfully lower major 1d support
        sups_near = [v for v in struct_levels if implied_open * 0.992 <= v <= implied_open * 1.004]
        near_sup = _round_for(sups_near[-1] if sups_near else implied_open * 0.996, sym)
        a_trig_low = _round_for(min(near_sup, implied_open * 0.996), sym)
        a_trig_high = _round_for(max(near_sup, implied_open * 1.002), sym)
        a_inv = _round_for(a_trig_low * 0.994, sym)

        # Pick major deeper support at least 0.6% below a_inv (prefer 1d Bi/ZS lows such as 7.169 / 7.010)
        d1 = etf_rep.get("levels", {}).get("1d", {})
        d1_anchors: List[float] = []
        for b in d1.get("recent_bi", [])[-6:]:
            d1_anchors.extend([float(b["begin_price"]), float(b["end_price"])])
        for z in d1.get("recent_zs", []):
            d1_anchors.extend([float(z["dd"]), float(z["zd"])])
        d1_below = sorted({v for v in d1_anchors if a_inv * 0.93 <= v <= a_inv * 0.995})
        if d1_below:
            deep_sup = _round_for(d1_below[-1], sym)
        else:
            sups_below = [v for v in struct_levels if a_inv * 0.93 <= v <= a_inv * 0.994]
            deep_sup = _round_for(sups_below[-1] if sups_below else a_inv * 0.985, sym)

        res_above = [v for v in struct_levels if implied_open * 1.005 < v <= prev_close * 1.012]
        res1 = _round_for(static_a_inv if static_a_inv > implied_open * 1.004 else (res_above[0] if res_above else prev_close * 0.995), sym)
        res2 = _round_for(prev_close if prev_close > res1 else max(prev_close, res1 * 1.006), sym)
        b_inv = _round_for(max(res2 * 1.004, float(sc["B"]["trigger_low"])), sym)

        recal = {
            "A": {
                "name": "跳空修正A · 低开企稳试多",
                "trigger_low": a_trig_low,
                "trigger_high": a_trig_high,
                "trigger_text": f"早盘低开后前15m不破 [{a_trig_low} ~ {a_trig_high}] 且5m出现底分型/绿柱缩短",
                "target1": res1,
                "target2": res2,
                "invalidation": a_inv,
                "invalidation_text": f"有效跌破 {a_inv} 放弃抄底，防范下探日线前低 {deep_sup}",
            },
            "B": {
                "name": "跳空修正B · 反抽缺口高抛",
                "trigger_low": res1,
                "trigger_high": res2,
                "trigger_text": f"低开反抽至原破位线/昨收缺口 [{res1} ~ {res2}] 遇阻且5m现顶分型",
                "target1": _round_for(implied_open, sym),
                "target2": deep_sup,
                "invalidation": b_inv,
                "invalidation_text": f"放量回补站稳 {b_inv} 上方则解除弱势警报",
            },
            "C_up": {
                "name": "跳空修正C上 · 回补转强",
                "trigger": res2,
                "target": _round_for(max(float(sc["B"]["trigger_low"]), res2 * 1.01), sym),
                "invalidation": res1,
                "text": f"放量回补昨收缺口 {res2} 且回踩不破 {res1} → 切换偏多修复",
            },
            "C_down": {
                "name": "跳空修正C下 · 失守前低防守",
                "trigger": a_inv,
                "target": deep_sup,
                "invalidation": a_trig_high,
                "text": f"有效跌破 {a_inv} 且反抽不过 {a_trig_high} → 严禁接飞刀，防守下看日线关键支撑 {deep_sup}",
            },
        }
        breach_txt = f"（已直接击穿原静态硬失效位 {static_a_inv}，原前收盘低吸区间失效！）" if breach_down else ""
        headline = f"🚨 隔夜重大低开预警：{sym} 隐含开盘约 {implied_open}（{total_pct:+0.2f}%）{breach_txt}"
    else:
        res_above = [v for v in struct_levels if implied_open * 1.004 < v <= implied_open * 1.04]
        near_res = _round_for(res_above[0] if res_above else implied_open * 1.012, sym)
        far_res = _round_for(res_above[1] if len(res_above) > 1 else near_res * 1.012, sym)
        sup_gap = _round_for(max(prev_close, implied_open * 0.992), sym)
        a_inv = _round_for(min(prev_close * 0.996, sup_gap * 0.994), sym)
        b_inv = _round_for(far_res * 1.005, sym)

        recal = {
            "A": {
                "name": "跳空修正A · 高开回踩不补缺低吸",
                "trigger_low": sup_gap,
                "trigger_high": _round_for(implied_open, sym),
                "trigger_text": f"高开回踩 [{sup_gap} ~ {_round_for(implied_open, sym)}] 获5m底分型承接",
                "target1": near_res,
                "target2": far_res,
                "invalidation": a_inv,
                "invalidation_text": f"完全回补缺口并跌破 {a_inv} 止损退出",
            },
            "B": {
                "name": "跳空修正B · 高开急拉兑现高抛",
                "trigger_low": near_res,
                "trigger_high": far_res,
                "trigger_text": f"高开急冲 [{near_res} ~ {far_res}] 出现5m顶分型/红柱背驰",
                "target1": _round_for(implied_open, sym),
                "target2": sup_gap,
                "invalidation": b_inv,
                "invalidation_text": f"放量站稳 {b_inv} 上方取消高抛防守",
            },
            "C_up": {
                "name": "跳空修正C上 · 强趋势突破",
                "trigger": near_res,
                "target": far_res,
                "invalidation": _round_for(implied_open, sym),
                "text": f"站稳 {near_res} 且回踩不破 {_round_for(implied_open, sym)} → 顺势上看 {far_res}",
            },
            "C_down": {
                "name": "跳空修正C下 · 假高开回补防守",
                "trigger": sup_gap,
                "target": _round_for(prev_close * 0.992, sym),
                "invalidation": _round_for(implied_open, sym),
                "text": f"跌破 {sup_gap} 回补缺口且反抽不过 {_round_for(implied_open, sym)} → 防高开低走",
            },
        }
        breach_txt = f"（已越过原静态压力失效位 {static_b_inv}）" if breach_up else ""
        headline = f"🚨 隔夜重大高开预警：{sym} 隐含开盘约 {implied_open}（{total_pct:+0.2f}%）{breach_txt}"

    return {
        "triggered": True,
        "severity": "high" if (abs(total_pct) >= 1.2 or breach_down or breach_up) else "medium",
        "direction": direction,
        "prev_close": prev_close,
        "implied_open": implied_open,
        "implied_gap_pct": total_pct,
        "breaches_static_invalidation": breach_down or breach_up,
        "static_invalidation_breached": static_a_inv if breach_down else (static_b_inv if breach_up else None),
        "headline_cn": headline,
        "us_drivers_cn": us_reason,
        "breaking_catalysts": news_titles,
        "recalibrated_scenarios": recal,
    }


def compute_semi_overnight_alert(
    rep: Dict[str, Any],
    us_watch: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Build US semiconductor overnight linkage alert for equity chip ETFs (e.g. 159516)."""
    if not us_watch:
        return {"triggered": False, "headline_cn": ""}
    semi_avg = us_watch.get("semi_avg_pct")
    equip_avg = us_watch.get("equip_avg_pct")
    semi_map = {q["symbol"]: q for q in us_watch.get("semi_quotes", [])}
    soxx_pct = semi_map.get("SOXX", {}).get("change_pct")
    smh_pct = semi_map.get("SMH", {}).get("change_pct")

    ref_pct = equip_avg if equip_avg is not None else (semi_avg if semi_avg is not None else soxx_pct)
    if ref_pct is None or abs(float(ref_pct)) < 1.2:
        return {
            "triggered": False,
            "semi_avg_pct": semi_avg,
            "equip_avg_pct": equip_avg,
            "headline_cn": "",
        }

    direction = "us_selloff" if float(ref_pct) < 0 else "us_rally"
    sym = rep["symbol"]
    news_titles = [
        f"[{','.join(n['tags'])}] {n['title']}"
        for n in us_watch.get("breaking_news", {}).get("semi_headlines", [])[:2]
    ]
    has_export_news = any("export" in t.lower() or "管制" in t for t in news_titles)

    if direction == "us_selloff":
        dual_note = (
            "但须留意芯片出口管制引发A股「国产替代」双向分化，切忌盲目杀跌或冲高追买（T+1新仓当日不可卖）。"
            if has_export_news
            else "警惕早盘情绪低开考验15m/60m支撑，严格等开盘前15m承接与5m底分型确认（T+1底仓做T）。"
        )
        headline = (
            f"⚠️ 美盘半导体联动预警：美股设备股均值 {equip_avg:+.2f}% / SOXX {soxx_pct:+.2f}% / SMH {smh_pct:+.2f}%，"
            f"{sym} 早盘承压波动放大；{dual_note}"
            if (equip_avg is not None and soxx_pct is not None and smh_pct is not None)
            else f"⚠️ 美盘半导体联动预警：隔夜外盘半导体均值 {float(ref_pct):+.2f}%，{sym} 早盘波动放大；{dual_note}"
        )
    else:
        headline = (
            f"⚠️ 美盘半导体走强预警：隔夜外盘半导体均值 {float(ref_pct):+.2f}%，{sym} 存在高开动能，"
            "严禁开盘盲目追高（T+1风险），观察高开回踩确认或借反抽做反T。"
        )

    return {
        "triggered": True,
        "severity": "high" if abs(float(ref_pct)) >= 1.8 else "medium",
        "direction": direction,
        "semi_avg_pct": semi_avg,
        "equip_avg_pct": equip_avg,
        "soxx_pct": soxx_pct,
        "smh_pct": smh_pct,
        "headline_cn": headline,
        "us_drivers_cn": us_watch.get("semi_summary_cn", ""),
        "breaking_catalysts": news_titles,
    }


def _short_term_zs_line(rep: Dict[str, Any]) -> str:
    zs15 = rep.get("levels", {}).get("15m", {}).get("recent_zs", [])
    zs5 = rep.get("levels", {}).get("5m", {}).get("recent_zs", [])
    z15 = zs15[-1] if zs15 else {}
    z5 = zs5[-1] if zs5 else {}
    z15_s = f"[{z15.get('zd')} ~ {z15.get('zg')}] ({z15.get('price_pos')})" if z15 else "无"
    z5_s = f"[{z5.get('zd')} ~ {z5.get('zg')}] ({z5.get('price_pos')})" if z5 else "无"
    return f"`15m` {z15_s} ｜ `5m` {z5_s}"


def _latest_5m_bsp_str(rep: Dict[str, Any]) -> str:
    bsp5_list = rep.get("levels", {}).get("5m", {}).get("recent_bsp", [])
    if not bsp5_list:
        return "无明确买卖点"
    b = bsp5_list[-1]
    return f"{'/'.join(b.get('types', []))}{'买' if b.get('side') == 'buy' else '卖'}@{b.get('price')}{'（确定）' if b.get('is_sure') else '（待确认）'}"


def _build_us_table_lines(quotes: List[Dict[str, Any]]) -> List[str]:
    rows = [
        "| 联动标的 | 最新价/收益率 | 日涨跌 | 更新时间(UTC+8) |",
        "| --- | --- | --- | --- |",
    ]
    for q in quotes:
        if not q.get("ok"):
            continue
        if q.get("kind") == "yield":
            val_s = f"`{q['price']}%`"
            bp = q.get("change_bp")
            chg_s = f"`{bp:+.1f}bp`" if bp is not None else f"`{q['change_pct']:+.2f}%`"
        else:
            val_s = f"`{q['price']}`"
            chg_s = f"`{q['change_pct']:+.2f}%`"
        rows.append(f"| {q['label_cn']} (`{q['symbol']}`) | {val_s} | {chg_s} | {q.get('latest_time_cst', '')} |")
    return rows if len(rows) > 2 else ["- 暂无可用美盘联动报价"]


def _render_volatility_block(rep: Dict[str, Any]) -> List[str]:
    """Render concise intraday volatility profile, envelope bands, and expected path trajectory."""
    vp = rep.get("volatility_profile")
    if not vp:
        return []
    dm = vp.get("daily_metrics", {})
    micro = vp.get("intraday_micro", {})
    er = vp.get("expected_range", {})
    budget = vp.get("budget", {})
    ip = vp.get("intraday_path", {})
    mult_txt = f"（乘数×{er.get('event_vol_mult', 1.0)}：{'、'.join(er.get('mult_reasons', []))}）" if er.get("mult_reasons") else ""
    out = [
        f"- **📈 当日波动率画像**：`{vp.get('regime_cn', '')}` ｜ 日ATR(5/14/20) `{dm.get('atr5_pct')}% / {dm.get('atr14_pct')}% / {dm.get('atr20_pct')}%`（比率 `{dm.get('atr_ratio_5_20')}` · 60日分位 `{dm.get('vol_percentile_60d')}%`）｜ 15m/5m ATR `{micro.get('atr_15m_14')}({micro.get('atr_15m_pct')}%) / {micro.get('atr_5m_14')}({micro.get('atr_5m_pct')}%)` ｜ **防毛刺止损下限**：`{micro.get('min_noise_stop_abs')}`（`{micro.get('min_noise_stop_pct')}%`）",
        f"- **📏 当日波动率走廊（锚点 `{vp.get('anchor_price')}`）**：预期日内振幅 **`{er.get('expected_intraday_range_pct')}%`（`±{er.get('expected_intraday_range_abs')}`）**{mult_txt} ｜ **68%核心带** `[{er['core_band'][0]} ~ {er['core_band'][1]}]` ｜ **1×常态极限带** `[{er['normal_band'][0]} ~ {er['normal_band'][1]}]` ｜ **1.5×扩波尾带** `[{er['extreme_band'][0]} ~ {er['extreme_band'][1]}]`",
        f"- **⏱️ 波幅预算与节律**：{budget.get('budget_note_cn', '')}",
    ]
    if ip:
        out += [
            f"- **🧭 当日怎么走（演绎形态）**：**{ip.get('archetype_cn', '')}**",
            f"  - *分时段节奏*：{ip.get('expected_sequence_cn', '')}",
            f"  - *{ip.get('regime_shift_trigger_cn', '')}*",
        ]
    return out


def _render_prob_scenarios_block(rep: Dict[str, Any]) -> List[str]:
    """Render probability-ranked scenarios + volatility reachability + event-driven adjustment matrix."""
    ev_plan = rep.get("scenario_evaluation") or {}
    gap_alert = rep.get("overnight_gap_alert") or {}
    sc_static = rep["if_then_plan"].get("static_chan_scenarios") or rep["if_then_plan"]["scenarios"]
    active_sc = ev_plan.get("scenarios") or (gap_alert.get("recalibrated_scenarios") if gap_alert.get("triggered") else sc_static)
    ranked = ev_plan.get("ranked_order") or ["A", "B", "C_up", "C_down"]

    out: List[str] = []
    if ev_plan:
        sb = ev_plan.get("score_breakdown", {})
        vol_r = "、".join(sb.get("volatility_reasons", [])) or sb.get("volatility_regime_cn", "常态")
        out += [
            f"- **🎯 走势概率评估（总和100%）**：{ev_plan.get('verdict_cn', '')}",
            f"- **四因子拆解**：缠论结构 `{sb.get('structure_score', 0):+.1f}`（{'、'.join(sb.get('structure_reasons', []))}）｜ 美盘/汇率 `{sb.get('us_linkage_score', 0):+.1f}`（{'、'.join(sb.get('us_reasons', [])) or '中性'}）｜ 事件催化 `{sb.get('event_score', 0):+.1f}`（{'、'.join(sb.get('event_reasons', [])) or '中性'}）｜ 波动率与可达性 `{sb.get('volatility_regime_cn', '常态')}`（{vol_r}）",
        ]

    header = (
        "- **🔥 按概率排序的跳空+波动率修正 If-Then（优先执行，原静态点位已偏离）**："
        if (gap_alert.get("triggered") and gap_alert.get("recalibrated_scenarios"))
        else "- **📊 按概率排序的波动率+事件修正 If-Then（总和 100%）**："
    )
    out.append(header)

    for k in ranked:
        item = active_sc.get(k)
        if not item:
            continue
        rank_lbl = item.get("prob_rank_cn") or item.get("name", k)
        if k == "A":
            core = f"{item['trigger_text']} → 目标 `{item['target1']}` / `{item['target2']}` ｜ **硬失效**：`{item['invalidation']}`"
        elif k == "B":
            core = f"{item['trigger_text']} → 回补 `{item['target1']}` ｜ **硬失效**：`{item['invalidation']}`"
        else:
            core = item.get("text", "")
        out.append(f"  - **{rank_lbl} · {item['name']}**：{core}")
        vr = item.get("vol_reach") or {}
        if vr.get("tag_cn"):
            cal_txt = f" ｜ *{item['vol_calibration_cn']}*" if item.get("vol_calibration_cn") else ""
            out.append(f"    - *波动可达性*：{vr['tag_cn']}{cal_txt}")
        if item.get("event_driver_cn"):
            out.append(f"    - *事件对应*：{item['event_driver_cn']}")
        if item.get("event_adjustment_cn"):
            out.append(f"    - *策略调整*：{item['event_adjustment_cn']} ｜ **仓位**：{item.get('position_cap_cn', '')}")
        if item.get("conditional_shift_cn"):
            out.append(f"    - *条件切换*：{item['conditional_shift_cn']}")

    if gap_alert.get("triggered") and gap_alert.get("recalibrated_scenarios"):
        out.append(
            f"- *前收盘静态中枢参考（仅作缺口回补后参考）*：A低吸 `[{sc_static['A']['trigger_low']}~{sc_static['A']['trigger_high']}]`（失效 `{sc_static['A']['invalidation']}`）｜ B高抛 `[{sc_static['B']['trigger_low']}~{sc_static['B']['trigger_high']}]`"
        )

    matrix = ev_plan.get("event_impact_matrix", [])
    if matrix:
        out += [
            "",
            "| 关键事件/波动率体制 | 影响定性 | 对应走势与概率偏移 | 具体策略调整 |",
            "| --- | --- | --- | --- |",
        ]
        for m in matrix:
            out.append(f"| {m['event']} | {m['direction']} | {m['affected_scenarios']} | {m['adjustment']} |")
        out.append("")

    return out


def render_enhanced_summary(
    reports: List[Dict[str, Any]],
    mode: str,
    generated_at_cst: str,
    primary_sym: str = "518880",
    ref_sym: str = "AU0",
    us_watch: Optional[Dict[str, Any]] = None,
) -> str:
    mode_cn = "当日 15m 走势预测（交易日 08:00）" if mode == "daily_15m" else "周度完整多级别分析（每周首交易日 08:00）"
    rep_map = {r["symbol"]: r for r in reports}
    if primary_sym not in rep_map or ref_sym not in rep_map:
        return render_summary_markdown(reports, mode, generated_at_cst)

    etf = rep_map[primary_sym]
    au0 = rep_map[ref_sym]
    extra_reps = [r for r in reports if r["symbol"] not in (primary_sym, ref_sym)]
    actionable_syms = [primary_sym] + [r["symbol"] for r in extra_reps]

    fut = etf.get("futures_reference", {})
    gap_alert = etf.get("overnight_gap_alert", {})
    sc_au0 = au0["if_then_plan"]["scenarios"]
    z15 = fut.get("etf_short_term_zs", {}).get("15m", {})
    z5 = fut.get("etf_short_term_zs", {}).get("5m", {})

    lines = [
        f"# 缠论定时分析总览 · {mode_cn}",
        "",
        f"- **更新时间（UTC+8）**：{generated_at_cst}",
        f"- **实盘操作建议标的**：{', '.join(f'`{s}`' for s in actionable_syms)}（黄金先导参考：`{ref_sym}` + 美盘联动）",
        f"- **覆盖标的**：{', '.join(r['symbol'] for r in reports)}",
        "",
    ]

    # Top-level Overnight Gap / US Shock Alerts Banner
    alerts: List[str] = []
    if gap_alert.get("triggered"):
        alerts.append(gap_alert["headline_cn"])
    for ex in extra_reps:
        ex_alert = ex.get("overnight_gap_alert", {})
        if ex_alert.get("triggered"):
            alerts.append(ex_alert["headline_cn"])
    if alerts:
        lines.append("## 🚨 隔夜跳空与突发异动置顶预警")
        for al in alerts:
            lines.append(f"> **{al}**")
        lines.append("")

    # US Overnight Market & Ad-hoc Breaking News Section
    if us_watch:
        lines += [
            "## 〇、闭市期间美盘联动标的与临时突发事件",
            f"- **黄金美盘联动**：{us_watch.get('gold_summary_cn', '-')}",
            f"- **半导体美盘联动**：{us_watch.get('semi_summary_cn', '-')}",
            "",
        ]
        all_us_q = us_watch.get("gold_quotes", []) + us_watch.get("semi_quotes", [])
        lines += _build_us_table_lines(all_us_q)
        lines.append("")
        bn = us_watch.get("breaking_news", {})
        top_hl = bn.get("top_headlines", [])
        lines.append("### 隔夜突发事件/新闻扫描（近36h高信号RSS，已映射至下方走势概率）")
        if top_hl:
            for h in top_hl[:6]:
                tag_s = "/".join(h.get("tags", [])) or h.get("bucket_cn", "")
                lines.append(f"- **[{tag_s}]** {h['title']}（{h.get('source', '')} · {h.get('time_cst', '')}）")
        else:
            lines.append(f"- 暂无高信号突发快讯（状态：{bn.get('status', 'unknown')}）")
        lines.append("")

    price_lbl = "前收盘价" if fut.get("has_night_lead") else "最新价"
    lines += [
        "---",
        "",
        f"## 一、黄金实盘操作标的：{etf['display_name']}（融合沪金 `{ref_sym}` + 美盘 `GC=F/GLD/DXY/US10Y` 先导）",
        f"- **{price_lbl}**：`{etf['latest_price']}`（{etf['latest_time']}）｜ **主级别**：`{etf['if_then_plan']['focus_level']}` ｜ **偏向**：{etf['if_then_plan']['bias_label']}",
        f"- **期货与美盘先导联动**：`{ref_sym}` 最新 `{fut.get('ref_latest_price')}`（{fut.get('ref_latest_time')}，盘后 `{fut.get('au0_post_etf_pct', 0.0):+0.2f}%`）｜ 02:30后 COMEX金续动 `{fut.get('gc_post_au0_pct', 0.0):+0.2f}%` ｜ **合计隐含开盘参考约 `{fut.get('implied_etf_open')}`（`{fut.get('total_implied_pct', 0.0):+0.2f}%`）**｜ 5m信号：{fut.get('au0_latest_5m_bsp')}",
        f"- **执行指引**：{fut.get('guidance_cn')}",
        f"- **近端中枢边界**：`15m` [{z15.get('zd')} ~ {z15.get('zg')}] ({z15.get('price_pos')}) ｜ `5m` [{z5.get('zd')} ~ {z5.get('zg')}] ({z5.get('price_pos')})",
        f"- **结构导读**：{etf['resonance_summary']['summary_cn']}",
    ]
    lines += _render_volatility_block(etf)
    lines += _render_prob_scenarios_block(etf)
    lines += [
        "- **交易纪律**：T+0 灵活滚动，严守硬失效止损红线，大幅跳空日开盘前15m严禁盲目接飞刀/追高。",
        f"- **配套文件**：`{primary_sym}_latest.html`（交互式大图）、`{primary_sym}_latest.json`、`{primary_sym}_latest.md`",
        "",
    ]

    sec_num = 2
    cn_nums = ["一", "二", "三", "四", "五", "六", "七", "八", "九", "十"]

    for ex in extra_reps:
        ex_sym = ex["symbol"]
        t_rule = ex["if_then_plan"].get("t_rule", "T+1（需底仓正T/反T）")
        sec_lbl = cn_nums[sec_num - 1] if sec_num <= len(cn_nums) else str(sec_num)
        sec_num += 1
        warn = " ⚠️*[含备用代理源]*" if ex.get("fallback_used") else ""
        ex_alert = ex.get("overnight_gap_alert", {})
        lines += [
            f"## {sec_lbl}、独立实盘操作标的：{ex['display_name']}{warn}",
            f"- **最新价**：`{ex['latest_price']}`（{ex['latest_time']}）｜ **主级别**：`{ex['if_then_plan']['focus_level']}` ｜ **交易机制**：`{t_rule}` ｜ **偏向**：{ex['if_then_plan']['bias_label']}",
        ]
        if us_watch and ex_sym == "159516":
            lines.append(f"- **美盘半导体联动**：{us_watch.get('semi_summary_cn', '-')}")
        if ex_alert.get("triggered"):
            lines.append(f"- **隔夜联动预警**：{ex_alert['headline_cn']}")
        lines += [
            f"- **近端中枢边界**：{_short_term_zs_line(ex)} ｜ **5m信号**：{_latest_5m_bsp_str(ex)}",
            f"- **结构导读**：{ex['resonance_summary']['summary_cn']}",
        ]
        lines += _render_volatility_block(ex)
        lines += _render_prob_scenarios_block(ex)
        lines += [
            f"- **交易纪律**：{t_rule}，严守硬失效止损红线，仅在关键边界+5m确认后执行波段/底仓做T。",
            f"- **配套文件**：`{ex_sym}_latest.html`（交互式大图）、`{ex_sym}_latest.json`、`{ex_sym}_latest.md`",
            "",
        ]

    au_lbl = cn_nums[sec_num - 1] if sec_num <= len(cn_nums) else str(sec_num)
    au_vp = au0.get("volatility_profile") or {}
    au_er = au_vp.get("expected_range") or {}
    au_vol_line = (
        f"- **波动率参考**：`{au_vp.get('regime_cn', '')}` ｜ 预期日内振幅 `{au_er.get('expected_intraday_range_pct')}%` ｜ 1×波幅带 `[{au_er['normal_band'][0]} ~ {au_er['normal_band'][1]}]`"
        if au_er
        else ""
    )
    lines += [
        f"## {au_lbl}、期货先导参考：{au0['display_name']}（仅作黄金方向与夜盘参考，非操作标的）",
        f"- **最新价**：`{au0['latest_price']}`（{au0['latest_time']}）｜ **主级别**：`{au0['if_then_plan']['focus_level']}` ｜ **偏向**：{au0['if_then_plan']['bias_label']}",
        f"- **结构导读**：{au0['resonance_summary']['summary_cn']}",
    ]
    if au_vol_line:
        lines.append(au_vol_line)
    lines += [
        f"- **参考边界（用于印证 `{primary_sym}`）**：A区间 `[{sc_au0['A']['trigger_low']} ~ {sc_au0['A']['trigger_high']}]`（失效 `{sc_au0['A']['invalidation']}`）｜ B区间 `[{sc_au0['B']['trigger_low']} ~ {sc_au0['B']['trigger_high']}]`（失效 `{sc_au0['B']['invalidation']}`）｜ 突破 `{sc_au0['C_up']['trigger']}` / 破位 `{sc_au0['C_down']['trigger']}`",
        f"- **配套文件**：`{ref_sym}_latest.html`、`{ref_sym}_latest.json`、`{ref_sym}_latest.md`",
        "",
    ]

    evs = reports[-1].get("macro_events", {}).get("events", []) or reports[0].get("macro_events", {}).get("events", [])
    lines.append("## 近期高影响预设事件日历状态（UTC+8，已融入上方概率与参数调整）")
    if evs:
        for e in evs[:8]:
            st_lbl = f"[{e.get('status_cn', '窗口')}] " if e.get("status_cn") else ""
            lines.append(f"- **{e['time_cst']}** {st_lbl}{e['short_label']}（{e['impact_tag']}）— {e['risk_action']}")
    else:
        lines.append("- 窗口内暂无高影响 USD/CNY 预设事件。")
    lines += [
        "",
        "> 免责声明：以上内容仅基于公开行情与缠论算法进行技术推演，不构成任何投资建议。",
        "",
    ]
    return "\n".join(lines)


def _load_existing_reports(latest_dir: Path, skip_symbols: set[str]) -> List[Dict[str, Any]]:
    loaded: List[Dict[str, Any]] = []
    for jp in sorted(latest_dir.glob("*_latest.json")):
        sym = jp.name[: -len("_latest.json")]
        if sym in skip_symbols:
            continue
        try:
            data = json.loads(jp.read_text(encoding="utf-8"))
            if isinstance(data, dict) and "symbol" in data and "if_then_plan" in data:
                loaded.append(data)
        except Exception as e:
            print(f"[scheduled_report] WARN: Could not load existing {jp.name}: {e}", file=sys.stderr)
    return loaded


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate scheduled chan.py reports")
    parser.add_argument("--mode", choices=["weekly_full", "daily_15m"], default="daily_15m")
    parser.add_argument("--symbols", default="AU0,518880,159516", help="Comma-separated symbols")
    parser.add_argument("--out", default="reports", help="Output root directory")
    parser.add_argument("--primary-target", default="518880", help="Primary actionable target for futures lead")
    parser.add_argument("--futures-ref", default="AU0", help="Futures reference symbol")
    parser.add_argument(
        "--merge-existing",
        action="store_true",
        help="Preserve other *_latest.json reports already in reports/latest when rebuilding SUMMARY_latest.md and manifest.json",
    )
    parser.add_argument(
        "--trading-day-only",
        action="store_true",
        help="Skip execution and exit 0 if today (Asia/Shanghai) is not a China A-share/SHFE trading day (now default behavior)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Force execution even on weekends or China A-share/SHFE market holidays",
    )
    args = parser.parse_args()

    now_cst = datetime.now(CST)
    generated_at_cst = now_cst.strftime("%Y-%m-%d %H:%M:%S")
    date_tag = now_cst.strftime("%Y-%m-%d")

    if not args.force:
        is_td, reason = check_cn_trading_day(now_cst.date())
        if not is_td:
            print(f"[scheduled_report] Skip: {date_tag} 非中国交易日（{reason}），跳过分析与输出。如需强制运行请加 --force。")
            return 0

    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    if not symbols:
        print("No symbols specified.", file=sys.stderr)
        return 1

    window_days = 5 if args.mode == "weekly_full" else 2
    print(f"[scheduled_report] Fetching high-impact macro events (next {window_days} days)...")
    macro_events = fetch_high_impact_events(days_ahead=window_days, now_cst=now_cst)
    print(f"[scheduled_report] Calendar status={macro_events['calendar_status']}, count={len(macro_events['events'])}")

    print("[scheduled_report] Fetching overnight US linked assets & breaking news...")
    try:
        us_watch_raw = fetch_us_market_watch(now_cst=now_cst)
        us_watch_clean = strip_internal_tails(us_watch_raw)
        print(
            f"[scheduled_report] US watch OK: gold=[{us_watch_clean.get('gold_summary_cn')}] "
            f"semi=[{us_watch_clean.get('semi_summary_cn')}] "
            f"news={len(us_watch_clean.get('breaking_news', {}).get('top_headlines', []))}"
        )
    except Exception as e:
        print(f"[scheduled_report] WARN: US market watch failed: {e}", file=sys.stderr)
        us_watch_raw = None
        us_watch_clean = None

    out_root = Path(args.out)
    latest_dir = out_root / "latest"
    archive_dir = out_root / "archive" / f"{date_tag}_{args.mode}"
    latest_dir.mkdir(parents=True, exist_ok=True)
    archive_dir.mkdir(parents=True, exist_ok=True)

    fresh_reports: List[Dict[str, Any]] = []
    errors: Dict[str, str] = {}

    for sym in symbols:
        print(f"[scheduled_report] Analyzing {sym} (mode={args.mode})...")
        try:
            report = analyze_symbol(
                symbol=sym,
                levels=["1d", "60m", "15m", "5m"],
                mode=args.mode,
                macro_events=macro_events,
                now_cst=now_cst,
            )
            if us_watch_clean:
                is_semi = report["symbol"] in ("159516",)
                report["us_overnight"] = {
                    "fetched_at_cst": us_watch_clean["fetched_at_cst"],
                    "relevant_quotes": us_watch_clean["semi_quotes"] if is_semi else us_watch_clean["gold_quotes"],
                    "summary_cn": us_watch_clean["semi_summary_cn"] if is_semi else us_watch_clean["gold_summary_cn"],
                    "breaking_news": (
                        us_watch_clean["breaking_news"].get("semi_headlines", [])
                        if is_semi
                        else us_watch_clean["breaking_news"].get("gold_headlines", [])
                    ),
                }
            fresh_reports.append(report)
            print(
                f"  -> OK {report['symbol']}: price={report['latest_price']} "
                f"fallback={report['fallback_used']} focus={report['if_then_plan']['focus_level']}"
            )
        except Exception as e:
            errors[sym] = f"{type(e).__name__}: {e}"
            print(f"  -> ERROR {sym}: {errors[sym]}", file=sys.stderr)

    if not fresh_reports:
        print("[scheduled_report] All symbols failed!", file=sys.stderr)
        return 1

    fresh_syms = {r["symbol"] for r in fresh_reports}
    if args.merge_existing:
        existing_reports = _load_existing_reports(latest_dir, skip_symbols=fresh_syms)
        reports = existing_reports + fresh_reports
    else:
        reports = fresh_reports

    order_pref = [args.futures_ref.strip(), args.primary_target.strip()]
    reports.sort(key=lambda r: (order_pref.index(r["symbol"]) if r["symbol"] in order_pref else len(order_pref), r["symbol"]))

    rep_map = {r["symbol"]: r for r in reports}
    primary_sym = args.primary_target.strip()
    ref_sym = args.futures_ref.strip()

    # Attach futures_reference + overnight_gap_alert BEFORE rendering MD/HTML/JSON
    if primary_sym in rep_map and ref_sym in rep_map:
        primary_rep = rep_map[primary_sym]
        ref_rep = rep_map[ref_sym]
        if (primary_sym in fresh_syms or ref_sym in fresh_syms) or not primary_rep.get("futures_reference"):
            fut_ref = compute_futures_reference(primary_rep, ref_rep, us_watch=us_watch_raw)
            primary_rep["futures_reference"] = fut_ref
            primary_rep["overnight_gap_alert"] = compute_gold_gap_alert(primary_rep, fut_ref, us_watch=us_watch_clean)
            if primary_rep["overnight_gap_alert"].get("triggered"):
                print(f"[scheduled_report] ALERT {primary_sym}: {primary_rep['overnight_gap_alert']['headline_cn']}")

    if "159516" in rep_map and us_watch_clean:
        semi_rep = rep_map["159516"]
        semi_rep["overnight_gap_alert"] = compute_semi_overnight_alert(semi_rep, us_watch=us_watch_clean)
        if semi_rep["overnight_gap_alert"].get("triggered"):
            print(f"[scheduled_report] ALERT 159516: {semi_rep['overnight_gap_alert']['headline_cn']}")

    # Evaluate event-driven + volatility-calibrated scenario probabilities BEFORE rendering
    for report in reports:
        report["scenario_evaluation"] = evaluate_event_driven_plan(report, us_watch=us_watch_clean)
        ev_p = report["scenario_evaluation"]
        vp = report.get("volatility_profile") or {}
        er = vp.get("expected_range") or {}
        print(
            f"[scheduled_report] PROBS {report['symbol']}: "
            f"{ev_p['probabilities']} (top={ev_p['primary_scenario']}, bias={ev_p['score_breakdown']['net_bias']:+.1f}, "
            f"vol={vp.get('regime', 'na')} {er.get('expected_intraday_range_pct', 0)}%)"
        )

    # Render all fresh reports now that overnight alerts, US linkage, volatility & probabilities are populated
    for report in reports:
        clean_sym = report["symbol"]
        if clean_sym not in fresh_syms and clean_sym != primary_sym:
            continue
        json_path = latest_dir / f"{clean_sym}_latest.json"
        md_path = latest_dir / f"{clean_sym}_latest.md"
        html_path = latest_dir / f"{clean_sym}_latest.html"

        json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        md_path.write_text(render_markdown_brief(report), encoding="utf-8")
        render_html(report, html_path)

    if primary_sym in rep_map and ref_sym in rep_map:
        summary_md = render_enhanced_summary(
            reports, args.mode, generated_at_cst, primary_sym, ref_sym, us_watch=us_watch_clean
        )
    else:
        summary_md = render_summary_markdown(reports, args.mode, generated_at_cst)

    (latest_dir / "SUMMARY_latest.md").write_text(summary_md, encoding="utf-8")

    manifest = {
        "mode": args.mode,
        "generated_at_cst": generated_at_cst,
        "symbols_ok": [r["symbol"] for r in reports],
        "symbols_failed": errors,
        "calendar_status": macro_events["calendar_status"],
        "event_count": len(macro_events["events"]),
        "us_watch_ok": bool(us_watch_clean),
        "breaking_news_count": len(us_watch_clean.get("breaking_news", {}).get("top_headlines", [])) if us_watch_clean else 0,
        "gap_alerts": {
            r["symbol"]: r["overnight_gap_alert"]["headline_cn"]
            for r in reports
            if r.get("overnight_gap_alert", {}).get("triggered")
        },
        "scenario_probabilities": {
            r["symbol"]: r["scenario_evaluation"]["probabilities"]
            for r in reports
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
            for r in reports
            if r.get("volatility_profile")
        },
        "files": sorted([p.name for p in latest_dir.iterdir() if p.is_file() and p.name != "manifest.json"] + ["manifest.json"]),
    }
    (latest_dir / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

    # Copy to archive snapshot
    for fp in latest_dir.iterdir():
        if fp.is_file():
            shutil.copy2(fp, archive_dir / fp.name)

    print(f"[scheduled_report] Done. latest={latest_dir} archive={archive_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
