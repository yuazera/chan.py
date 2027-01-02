#!/usr/bin/env python3
"""Event-driven scenario adjustment & probability evaluation engine.

Transforms passive macro calendars + US overnight moves + breaking news into:
  1. Calibrated probabilities (strictly summing to 100%) for scenarios A / B / C_up / C_down
     with transparent 3-pillar score breakdown (Chan structure + US/FX linkage + event catalysts).
  2. Concrete event-to-scenario mapping (which events drive or falsify each path).
  3. Active parameter adjustments (position sizing cap, target compression, overnight/holiday
     filters, and conditional probability shift rules for imminent data releases).
"""

from __future__ import annotations

import math
import re
from typing import Any, Dict, List, Optional, Tuple

from volatility_engine import (
    build_intraday_path_forecast,
    calibrate_scenarios_with_volatility,
    compute_volatility_profile,
)


def _clamp(val: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, val))


def _softmax_pcts(logits: Dict[str, float], temperature: float = 1.65) -> Dict[str, int]:
    """Convert raw scenario logits to calibrated integer percentages summing strictly to 100."""
    keys = ["A", "B", "C_up", "C_down"]
    scaled = {k: logits[k] / max(0.5, temperature) for k in keys}
    m = max(scaled[k] for k in keys)
    exps = {k: math.exp(scaled[k] - m) for k in keys}
    tot = sum(exps.values()) or 1.0
    raw = {k: (exps[k] / tot) * 100.0 for k in keys}
    # Ensure minimum 5% floor for tail visibility while preserving order
    floors = {k: max(5, int(math.floor(raw[k]))) for k in keys}
    diff = 100 - sum(floors.values())
    if diff > 0:
        order = sorted(keys, key=lambda k: raw[k] - math.floor(raw[k]), reverse=True)
        for i in range(diff):
            floors[order[i % len(order)]] += 1
    elif diff < 0:
        order = sorted(keys, key=lambda k: floors[k], reverse=True)
        for i in range(-diff):
            k = order[i % len(order)]
            if floors[k] > 5:
                floors[k] -= 1
    return floors


def _detect_catalysts(
    report: Dict[str, Any],
    us_watch: Optional[Dict[str, Any]],
) -> Dict[str, Any]:
    """Extract structured macro/news/holiday catalyst signals relevant to this symbol."""
    sym = report["symbol"]
    is_semi = sym in ("159516",)
    events = report.get("macro_events", {}).get("events", [])
    news = (report.get("us_overnight") or {}).get("breaking_news") or []
    if not news and us_watch:
        bn = us_watch.get("breaking_news", {})
        news = bn.get("semi_headlines", []) if is_semi else bn.get("gold_headlines", [])

    # Also inspect all top headlines for cross-market shocks (e.g. hawkish FOMC hits both gold & tech)
    all_headlines = list(news)
    if us_watch:
        seen_t = {x.get("title", "") for x in all_headlines}
        for x in us_watch.get("breaking_news", {}).get("top_headlines", []):
            if x.get("title", "") not in seen_t:
                all_headlines.append(x)
                seen_t.add(x.get("title", ""))

    joined_news = " | ".join(str(x.get("title", "")) for x in all_headlines).lower()

    flags: Dict[str, Any] = {
        "hawkish_fed": bool(re.search(r"(hawkish|more rate hikes|rate rises|50\s*(bp|bps|basis)|加息|鹰派|inflation stalled)", joined_news)),
        "dovish_fed": bool(re.search(r"(dovish|rate cut|pause hikes|降息|偏鸽)", joined_news)),
        "weak_bond_auction": bool(re.search(r"(7-year|10-year|30-year|auction).*(weak|tail|yield)|yield.*(above 5|climb|rise|surge)", joined_news)),
        "ceasefire": bool(re.search(r"(ceasefire|停火|peace deal)", joined_news)),
        "geo_escalation": bool(re.search(r"(airstrike|strike|attack|hormuz|cuba|空袭|导弹)", joined_news)),
        "chip_export_curb": bool(re.search(r"(export control|chip curb|chip bill|export law|出口管制|芯片法案)", joined_news)),
        "cn_state_support": bool(re.search(r"(国新|诚通|汇金|国家队|增持|两新|大基金|降准)", joined_news)),
        "semi_capex_bull": bool(re.search(r"(sk hynix.*asml|6\.9 billion|7 billion.*asml|equipment buy|order)", joined_news)),
        "fomc_released": False,
        "fomc_imminent": False,
        "pmi_imminent": False,
        "pmi_released": False,
        "us_data_imminent": False,
        "holiday_today": False,
        "holiday_upcoming": False,
        "imminent_labels": [],
        "released_labels": [],
        "holiday_labels": [],
    }

    for ev in events:
        title_up = f"{ev.get('title', '')} {ev.get('short_label', '')}".upper()
        st = ev.get("status", "upcoming")
        lbl = f"{ev.get('short_label', '')}({ev.get('time_cst', '')})"
        if st == "holiday_today":
            flags["holiday_today"] = True
            flags["holiday_labels"].append(lbl)
        elif st == "holiday_window":
            flags["holiday_upcoming"] = True
            flags["holiday_labels"].append(lbl)
        elif st == "released":
            flags["released_labels"].append(lbl)
            if "FOMC" in title_up or "FED" in title_up:
                flags["fomc_released"] = True
            if "PMI" in title_up and ev.get("country") == "CNY":
                flags["pmi_released"] = True
        elif st == "imminent":
            flags["imminent_labels"].append(lbl)
            if "FOMC" in title_up or "FED" in title_up:
                flags["fomc_imminent"] = True
            elif "PMI" in title_up and ev.get("country") == "CNY":
                flags["pmi_imminent"] = True
            elif ev.get("country") == "USD":
                flags["us_data_imminent"] = True

    return flags


def _score_chan_structure(report: Dict[str, Any]) -> Tuple[float, Dict[str, Any]]:
    """Score Chan multi-level technical structure in [-6.0, +6.0]."""
    focus_lv = report["if_then_plan"]["focus_level"]
    lv = report["levels"].get(focus_lv) or report["levels"].get("15m") or report["levels"].get("60m")
    d1 = report["levels"].get("1d", {})
    m5 = report["levels"].get("5m", {})

    zs_list = lv.get("recent_zs", [])
    pos = zs_list[-1].get("price_pos", "inside") if zs_list else "inside"
    div_h = lv.get("divergence_hint") or {}
    div_sum = str(div_h.get("summary_cn", ""))
    has_bottom_div = (div_h.get("dir") == "down" and bool(div_h.get("new_extreme")) and bool(div_h.get("is_weakening"))) or ("底背驰" in div_sum)
    has_top_div = (div_h.get("dir") == "up" and bool(div_h.get("new_extreme")) and bool(div_h.get("is_weakening"))) or ("顶背驰" in div_sum)

    score = 0.0
    reasons: List[str] = []

    if pos == "above_ZG":
        score += 2.2
        reasons.append(f"{focus_lv}位于中枢上方(+2.2)")
    elif pos == "below_ZD":
        score -= 2.2
        reasons.append(f"{focus_lv}位于中枢下方(-2.2)")
    else:
        reasons.append(f"{focus_lv}位于中枢震荡内(0.0)")

    if has_bottom_div:
        score += 1.4
        reasons.append(f"{focus_lv}底背驰警示(+1.4)")
    elif has_top_div:
        score -= 1.4
        reasons.append(f"{focus_lv}顶背驰警示(-1.4)")

    # 5m interval-nesting BSP
    bsp5 = (m5.get("recent_bsp") or [])[-1] if m5.get("recent_bsp") else None
    m5_side = None
    m5_is_sure = False
    if bsp5:
        m5_side = bsp5.get("side")
        m5_is_sure = bool(bsp5.get("is_sure"))
        wt = 1.2 if m5_is_sure else 0.7
        if m5_side == "buy":
            score += wt
            reasons.append(f"5m出现{'/'.join(bsp5.get('types', []))}买(+{wt})")
        elif m5_side == "sell":
            score -= wt
            reasons.append(f"5m出现{'/'.join(bsp5.get('types', []))}卖(-{wt})")

    # Daily Bi trend
    d1_bi = (d1.get("recent_bi") or [])[-1] if d1.get("recent_bi") else None
    if d1_bi:
        if d1_bi.get("dir") == "up":
            score += 0.8
            reasons.append("日线向上笔(+0.8)")
        elif d1_bi.get("dir") == "down":
            score -= 0.8
            reasons.append("日线向下笔(-0.8)")

    return round(_clamp(score, -6.0, 6.0), 2), {
        "focus_pos": pos,
        "has_bottom_div": has_bottom_div,
        "has_top_div": has_top_div,
        "m5_side": m5_side,
        "m5_is_sure": m5_is_sure,
        "reasons": reasons,
    }


def _score_us_linkage(
    report: Dict[str, Any],
    us_watch: Optional[Dict[str, Any]],
    flags: Dict[str, Any],
) -> Tuple[float, Dict[str, Any]]:
    """Score US overnight & FX cross-market linkage in [-5.0, +5.0]."""
    sym = report["symbol"]
    is_semi = sym in ("159516",)
    score = 0.0
    reasons: List[str] = []
    meta: Dict[str, Any] = {}

    if not is_semi:
        fut = report.get("futures_reference") or {}
        if fut.get("has_night_lead"):
            tp = float(fut.get("total_implied_pct") or 0.0)
            contrib = round(_clamp(tp * 1.6, -3.0, 3.0), 2)
            score += contrib
            reasons.append(f"沪金夜盘+盘后隐含{tp:+.2f}%({contrib:+.2f})")
            meta["gap_pct"] = tp

        if us_watch:
            gmap = {q["symbol"]: q for q in us_watch.get("gold_quotes", [])}
            gc = gmap.get("GC=F", {})
            gld = gmap.get("GLD", {})
            dxy = gmap.get("DX-Y.NYB", {})
            tnx = gmap.get("^TNX", {})
            cny = gmap.get("CNY=X", {})

            if not fut.get("has_night_lead") and gc.get("ok") and gc.get("change_pct") is not None:
                gp = float(gc["change_pct"])
                c_gc = round(_clamp(gp * 1.2, -2.0, 2.0), 2)
                score += c_gc
                reasons.append(f"COMEX金{gp:+.2f}%({c_gc:+.2f})")
            if gld.get("ok") and gld.get("change_pct") is not None:
                gld_p = float(gld["change_pct"])
                if abs(gld_p) >= 0.5:
                    c_gld = round(_clamp(gld_p * 0.5, -0.8, 0.8), 2)
                    score += c_gld
                    reasons.append(f"GLD {gld_p:+.2f}%({c_gld:+.2f})")
            if dxy.get("ok") and dxy.get("price") is not None:
                dp = float(dxy.get("change_pct") or 0.0)
                if dp >= 0.15 or float(dxy["price"]) >= 106.5:
                    score -= 0.7
                    reasons.append(f"美元强势{dxy['price']}({dp:+.2f}%)(-0.7)")
                elif dp <= -0.25:
                    score += 0.7
                    reasons.append(f"美元走弱{dxy['price']}({dp:+.2f}%)(+0.7)")
            if tnx.get("ok") and tnx.get("price") is not None:
                yp = float(tnx["price"])
                bp = float(tnx.get("change_bp") or 0.0)
                if yp >= 5.0 or bp >= 4.0:
                    score -= 0.7
                    reasons.append(f"美债10Y高位{yp}%({bp:+.1f}bp)(-0.7)")
                elif bp <= -5.0:
                    score += 0.6
                    reasons.append(f"美债10Y回落({bp:+.1f}bp)(+0.6)")
            if cny.get("ok") and cny.get("change_pct") is not None:
                cp = float(cny["change_pct"])
                if cp <= -0.35:
                    score -= 0.6
                    reasons.append(f"人民币升值USD/CNY {cp:+.2f}%压制内盘金(-0.6)")
                elif cp >= 0.35:
                    score += 0.6
                    reasons.append(f"人民币走弱USD/CNY {cp:+.2f}%支撑内盘金(+0.6)")
    else:
        if us_watch:
            eq_avg = us_watch.get("equip_avg_pct")
            sm_avg = us_watch.get("semi_avg_pct")
            smap = {q["symbol"]: q for q in us_watch.get("semi_quotes", [])}
            soxx = smap.get("SOXX", {})
            ref_pct = eq_avg if eq_avg is not None else (sm_avg if sm_avg is not None else soxx.get("change_pct"))
            if ref_pct is not None:
                rp = float(ref_pct)
                # Domestic substitution partially buffers US chip export selloffs on A-share chip equipment
                damp = 0.72 if (rp < 0 and flags.get("chip_export_curb")) else 1.0
                contrib = round(_clamp(rp * 1.15 * damp, -3.2, 3.2), 2)
                score += contrib
                damp_txt = "（国产替代对冲折减）" if damp < 1.0 else ""
                reasons.append(f"美股半导体设备均值{rp:+.2f}%{damp_txt}({contrib:+.2f})")
                meta["equip_avg_pct"] = rp
            ixic = smap.get("^IXIC", {})
            if ixic.get("ok") and ixic.get("change_pct") is not None:
                ip = float(ixic["change_pct"])
                if abs(ip) >= 0.6:
                    ci = round(_clamp(ip * 0.5, -0.8, 0.8), 2)
                    score += ci
                    reasons.append(f"纳指{ip:+.2f}%({ci:+.2f})")

    return round(_clamp(score, -5.0, 5.0), 2), {"reasons": reasons, **meta}


def _score_events_and_build_matrix(
    report: Dict[str, Any],
    flags: Dict[str, Any],
) -> Tuple[float, List[Dict[str, str]], Dict[str, Any]]:
    """Convert active events & breaking catalysts into directional scores + concrete action matrix."""
    sym = report["symbol"]
    is_semi = sym in ("159516",)
    score = 0.0
    matrix: List[Dict[str, str]] = []
    reasons: List[str] = []

    if not is_semi:
        # Gold / AU0 / 518880 event bindings
        if flags["hawkish_fed"] or flags["fomc_released"]:
            delta = -1.8 if flags["hawkish_fed"] else -0.8
            score += delta
            reasons.append(f"FOMC偏鹰纪要/加息预期({delta:+.1f})")
            matrix.append(
                {
                    "event": "US FOMC会议纪要（已落地 · 偏鹰）" if flags["fomc_released"] else "美联储鹰派加息预期发酵（突发催化）",
                    "direction": "偏空压制",
                    "affected_scenarios": "强化 B（反抽遇阻高抛）与 C下（破位下行），压缩 C上（强突破）",
                    "adjustment": "下修反抽预期：A低吸优先在第一目标落袋、不恋战缺口完全回补；严禁在无5m底分型前提前抄底。",
                }
            )
        elif flags["dovish_fed"]:
            score += 1.5
            reasons.append("美联储偏鸽预期(+1.5)")
            matrix.append(
                {
                    "event": "美联储偏鸽表态/降息预期升温",
                    "direction": "偏多催化",
                    "affected_scenarios": "强化 A（回踩低吸）与 C上（突破三买），削弱 C下",
                    "adjustment": "允许顺势上看第二目标位，高抛B仅在5m明确顶背驰时执行。",
                }
            )

        if flags["weak_bond_auction"]:
            score -= 0.9
            reasons.append("美债长端收益率高位/拍卖疲软(-0.9)")
            matrix.append(
                {
                    "event": "美债10Y收益率维持5%上方 / 标售承压",
                    "direction": "估值压制",
                    "affected_scenarios": "抬高 B（逢高遇阻）概率，限制单边向上空间",
                    "adjustment": "反抽遇阻区果断兑现，若美债盘中续涨则不加仓摊低。",
                }
            )

        if flags["ceasefire"]:
            score -= 0.5
            reasons.append("地缘阶段性停火削弱避险溢价(-0.5)")
            matrix.append(
                {
                    "event": "局部地缘临时停火消息",
                    "direction": "边际利空避险",
                    "affected_scenarios": "削弱避险脉冲，略微抬升 B / C下 权重",
                    "adjustment": "避免博弈避险情绪直线拉升，严格按技术边界高抛低吸。",
                }
            )
        elif flags["geo_escalation"]:
            # Note: under high USD/yields, geo shock boosts volatility rather than pure upside
            matrix.append(
                {
                    "event": "突发地缘军事/关税冲击（如古巴/中东动态）",
                    "direction": "高波双向（高利率下美元可能分流避险）",
                    "affected_scenarios": "放大 A/B 区间振幅与尾部破位风险",
                    "adjustment": "须观察美元是否同步走强分流资金，严守硬失效止损红线，不赌单边新闻。",
                }
            )

        if flags["pmi_imminent"]:
            matrix.append(
                {
                    "event": "09:30 CN 官方制造业PMI（即将公布）",
                    "direction": "汇率间接影响（强PMI→人民币升值→微压内盘金）",
                    "affected_scenarios": "开盘前15m放大 `518880` 波动",
                    "adjustment": "数据公布后等开盘前15m（09:45）量价消化完毕再决定是否执行A/B。",
                }
            )
    else:
        # Semiconductor Equipment ETF (159516) event bindings
        if flags["hawkish_fed"] or flags["fomc_released"]:
            score -= 0.9
            reasons.append("FOMC鹰派纪要压制全球科技估值(-0.9)")
            matrix.append(
                {
                    "event": "US FOMC会议纪要偏鹰 / 美债10Y破5%（已落地）",
                    "direction": "外盘科技估值承压",
                    "affected_scenarios": "压制早盘开盘情绪，抬升 C下（回测支撑）与 B（反抽受阻）权重",
                    "adjustment": "T+1规则下严禁早盘盲目追高开新仓，仅在支撑带企稳时动用底仓滚动。",
                }
            )

        if flags["chip_export_curb"]:
            score -= 0.4  # Negative sentiment partially hedged by domestic substitution
            reasons.append("芯片出口管制引发外盘大跌但催化国产替代(-0.4)")
            matrix.append(
                {
                    "event": "美芯片出口管制升级（外盘设备股承压 vs 国产替代博弈）",
                    "direction": "多空剧烈分化",
                    "affected_scenarios": "放大 A（急跌低吸博弈国产替代）与 C下（情绪拖累破位）双向波动",
                    "adjustment": "切忌开盘集合竞价恐慌杀跌或脉冲追涨；等5m分型确认资金承接方向后再做底仓正T/反T。",
                }
            )

        if flags["cn_state_support"]:
            score += 1.3
            reasons.append("国内长期资金/政策托底科技板块(+1.3)")
            matrix.append(
                {
                    "event": "国内政策/中长期资金支持科技板块（如国新/诚通增持、两新资金）",
                    "direction": "偏多托底",
                    "affected_scenarios": "显著抬升 A（底背驰+政策托底低吸）概率，缓冲 C下 杀跌空间",
                    "adjustment": "回踩 5m 1买/前低防守带 `[0.496~0.501]` 承接可信度提高，可依托底仓执行正T。",
                }
            )

        if flags["semi_capex_bull"]:
            score += 0.5
            reasons.append("全球存储大厂扩产设备订单催化(+0.5)")
            matrix.append(
                {
                    "event": "头部存储厂巨额设备采购订单（如SK海力士采购光刻设备）",
                    "direction": "产业链景气利多",
                    "affected_scenarios": "支撑半导体设备景气预期，助力 A 低吸后向第一目标修复",
                    "adjustment": "若早盘随外盘低开不破前低，优先看设备板块内部修复弹性。",
                }
            )

        if flags["pmi_imminent"]:
            matrix.append(
                {
                    "event": "09:30 CN 官方制造业PMI（即将公布，前值49.4/预期49.5）",
                    "direction": "关键盘中分水岭",
                    "affected_scenarios": "≥50.0强化 A/C上；≤49.2强化 C下 考验60m下沿",
                    "adjustment": "09:30–09:45 为数据消化冷静期，待首个15m K线站稳后再执行底仓做T。",
                }
            )

    # Holiday / No-night-session risk regime applies to ALL symbols
    if flags["holiday_today"] or flags["holiday_upcoming"]:
        is_today = flags["holiday_today"]
        first_hl = flags["holiday_labels"][0].split("(")[0].strip() if flags.get("holiday_labels") else "节假日"
        lbl = f"今日{first_hl} · 今晚无夜盘且节后休市" if is_today else f"临近{first_hl}/无夜盘窗口"
        matrix.append(
            {
                "event": lbl,
                "direction": "流动性收缩 · 节间外盘跳空风险",
                "affected_scenarios": "压缩 C上（单边突破）概率，强化区间收敛与节前兑现（B/防御）",
                "adjustment": "机动仓位上限压缩至常规50%（≤10%–15%）；T+0标的14:30前了结日内机动仓、严禁重仓隔节；T+1标的不留追高浮亏新仓过节。",
            }
        )

    return round(_clamp(score, -4.5, 4.5), 2), matrix, {"reasons": reasons}


def evaluate_event_driven_plan(
    report: Dict[str, Any],
    us_watch: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Evaluate scenario probabilities (sum=100%) and attach volatility + event adjustments."""
    sym = report["symbol"]
    is_semi = sym in ("159516",)
    gap_alert = report.get("overnight_gap_alert") or {}
    use_recal = bool(gap_alert.get("triggered") and gap_alert.get("recalibrated_scenarios"))

    # Preserve original pure Chan structural scenarios before intraday volatility calibration
    if "static_chan_scenarios" not in report["if_then_plan"]:
        report["if_then_plan"]["static_chan_scenarios"] = {
            k: dict(v) for k, v in report["if_then_plan"]["scenarios"].items()
        }
    base_sc = gap_alert["recalibrated_scenarios"] if use_recal else report["if_then_plan"]["static_chan_scenarios"]

    flags = _detect_catalysts(report, us_watch)
    struct_score, struct_meta = _score_chan_structure(report)
    us_score, us_meta = _score_us_linkage(report, us_watch, flags)
    event_score, event_matrix, ev_meta = _score_events_and_build_matrix(report, flags)

    net_bias = struct_score + us_score + event_score  # roughly [-15, +15]
    gap_down = gap_alert.get("direction") == "gap_down"
    gap_up = gap_alert.get("direction") == "gap_up"
    has_bdiv = struct_meta["has_bottom_div"]
    has_tdiv = struct_meta["has_top_div"]
    is_holiday = bool(flags["holiday_today"] or flags["holiday_upcoming"])

    # --- 4th Pillar: Daily/Intraday Volatility Profile & Reachability Calibration ---
    vol_profile = compute_volatility_profile(report, us_watch=us_watch, flags=flags)
    cal_sc, reach_meta = calibrate_scenarios_with_volatility(
        report,
        base_sc,
        vol_profile,
        use_recal=use_recal,
        net_bias=net_bias,
    )
    vol_regime = vol_profile["regime"]
    vol_er = vol_profile["expected_range"]
    vol_dm = vol_profile["daily_metrics"]
    vol_micro = vol_profile["intraday_micro"]
    vol_budget = vol_profile["budget"]
    vol_sizing = vol_profile["sizing"]

    # V2.1 Symmetric interpretable scenario logits (eliminating static below_ZD double-counting on B):
    # - A (low-buy / stabilization bounce): thrives on above_ZG 3-buy, bottom divergence, 5m buy, or oversold stretch
    # - B (rally-fade / high-sell at resistance): thrives on below_ZD 3-sell, top divergence, 5m sell, or overbought stretch
    # - C_up / C_down: driven by strong net directional bias + volatility expansion / breakout reachability
    logits: Dict[str, float] = {
        "A": (
            0.25
            + (0.20 if struct_meta["focus_pos"] == "above_ZG" else 0.0)
            + (0.50 if has_bdiv else 0.0)
            + (0.30 if (is_semi and flags["cn_state_support"]) else 0.0)
            + _clamp(net_bias * 0.06, -0.40, 0.45)
        ),
        "B": (
            0.25
            + (0.20 if struct_meta["focus_pos"] == "below_ZD" else 0.0)
            + (0.18 if gap_down else 0.0)
            + (0.50 if has_tdiv else 0.0)
            + (0.22 if flags["hawkish_fed"] else 0.0)
            + (0.12 if is_holiday else 0.0)
            - _clamp(net_bias * 0.05, -0.40, 0.40)
        ),
        "C_up": -0.55 + _clamp(net_bias * 0.16, -1.1, 1.2) - (0.30 if is_holiday else 0.0) - (0.35 if gap_down else 0.0) + (0.35 if gap_up else 0.0),
        "C_down": -0.40 - _clamp(net_bias * 0.14, -1.1, 1.2) + (0.25 if gap_down else 0.0) - (0.30 if has_bdiv else 0.0) - (0.25 if (is_semi and flags["cn_state_support"]) else 0.0),
    }

    # Symmetric 5m interval-nesting BSP alignment (Chan 区间套 confirmation)
    m5_side = struct_meta.get("m5_side")
    m5_sure = bool(struct_meta.get("m5_is_sure"))
    if m5_side == "buy":
        boost = 0.35 if m5_sure else 0.18
        logits["A"] += boost
        logits["B"] -= round(boost * 0.35, 3)
    elif m5_side == "sell":
        boost = 0.35 if m5_sure else 0.18
        logits["B"] += boost
        logits["A"] -= round(boost * 0.35, 3)

    # Volatility Regime, Multi-Day Stretch Mean-Reversion, & Consumed Budget Modulation
    vol_reasons: List[str] = [
        f"预期日内波幅{vol_er['expected_intraday_range_pct']:.2f}%(60日分位{vol_dm['vol_percentile_60d']}%,ATR5/20={vol_dm['atr_ratio_5_20']:.2f})"
    ]
    stretch_z = float(vol_dm.get("stretch_z", 0.0))
    if stretch_z <= -0.75:
        mr = round(_clamp((-stretch_z - 0.45) * 0.38, 0.0, 0.55), 3)
        logits["A"] += mr
        logits["B"] -= round(mr * 0.65, 3)
        vol_reasons.append(f"5日波幅偏离Z={stretch_z:+.2f}超跌·抬升A低吸反弹弹性")
    elif stretch_z >= 0.75:
        mr = round(_clamp((stretch_z - 0.45) * 0.38, 0.0, 0.55), 3)
        logits["B"] += mr
        logits["A"] -= round(mr * 0.65, 3)
        vol_reasons.append(f"5日波幅偏离Z={stretch_z:+.2f}超买·抬升B高抛回吐弹性")

    softmax_temp = 1.65
    if vol_regime == "compression":
        logits["A"] += 0.24
        logits["B"] += 0.24
        logits["C_up"] -= 0.32
        logits["C_down"] -= 0.32
        softmax_temp = 1.55
        vol_reasons.append("缩波收敛抬升箱体A/B并压缩单边C突破/破位")
    elif vol_regime == "compression_catalyst":
        logits["A"] += 0.06
        logits["B"] += 0.06
        logits["C_up"] += 0.14
        logits["C_down"] += 0.16
        softmax_temp = 1.65
        vol_reasons.append("缩波遇外部催化·小幅抬升变盘扩波尾部权重")
    elif vol_regime == "expansion":
        logits["C_up"] += 0.28 if net_bias >= 0 else 0.08
        logits["C_down"] += 0.28 if net_bias <= 0 else 0.08
        logits["A"] -= 0.08
        logits["B"] -= 0.08
        softmax_temp = 1.75
        vol_reasons.append("扩波趋势态抬升顺势C突破/破位尾部概率")
    elif vol_regime == "shock":
        logits["C_up"] += 0.36 if net_bias >= 0 else 0.12
        logits["C_down"] += 0.36 if net_bias <= 0 else 0.12
        logits["A"] -= 0.10
        logits["B"] -= 0.10
        softmax_temp = 1.80
        vol_reasons.append("高波冲击态显著放大双向极值与尾部破位风险")

    # Overnight gap volatility exhaustion modulation
    if float(vol_budget["consumed_ratio_pct"]) >= 65.0:
        if gap_down:
            logits["A"] += 0.22
            logits["C_down"] -= 0.18
            vol_reasons.append(f"跳空已耗{vol_budget['consumed_ratio_pct']:.0f}%日波幅·防空头竭尽反抽")
        elif gap_up:
            logits["B"] += 0.22
            logits["C_up"] -= 0.18
            vol_reasons.append(f"跳空已耗{vol_budget['consumed_ratio_pct']:.0f}%日波幅·防多头竭尽回吐")

    # Reachability Modulation: reward triggers inside core daily reach, penalize beyond 1.05x daily reach
    reach_map = reach_meta["reachability"]
    reach_adjustments: Dict[str, float] = {}
    for k in ("A", "B", "C_up", "C_down"):
        vr = float(reach_map.get(k, {}).get("vol_ratio", 0.0))
        if vr <= 0.75:
            r_adj = 0.18
        elif vr <= 1.05:
            r_adj = 0.05
        elif vr <= 1.50:
            r_adj = round(-0.45 * (vr - 1.05), 3)
        else:
            r_adj = round(-0.203 - 0.65 * min(1.5, vr - 1.50), 3)
        logits[k] += r_adj
        reach_adjustments[k] = r_adj

    if reach_meta.get("calibration_notes"):
        vol_reasons.extend(reach_meta["calibration_notes"][:2])

    probs = _softmax_pcts(logits, temperature=softmax_temp)
    ranked_keys = sorted(["A", "B", "C_up", "C_down"], key=lambda k: probs[k], reverse=True)
    rank_badges = {
        ranked_keys[0]: f"🥇 主概率路径 ({probs[ranked_keys[0]]}%)",
        ranked_keys[1]: f"🥈 次概率路径 ({probs[ranked_keys[1]]}%)",
        ranked_keys[2]: f"🥉 备选路径 ({probs[ranked_keys[2]]}%)",
        ranked_keys[3]: f"⚠️ 低概率尾部 ({probs[ranked_keys[3]]}%)",
    }

    # Add dedicated Volatility Regime row to event_impact_matrix
    event_matrix.append(
        {
            "event": f"当日波动率体制：{vol_profile['regime_cn']}（预期振幅 {vol_er['expected_intraday_range_pct']:.2f}% / 1×走廊 [{vol_er['normal_band'][0]}~{vol_er['normal_band'][1]}]）",
            "direction": f"ATR5/20={vol_dm['atr_ratio_5_20']:.2f} · 60日分位 {vol_dm['vol_percentile_60d']}%",
            "affected_scenarios": vol_profile["regime_behavior_cn"],
            "adjustment": f"防5m毛刺最小止损≥{vol_micro['min_noise_stop_abs']}({vol_micro['min_noise_stop_pct']:.2f}%)；{vol_sizing['vol_size_note_cn']}",
        }
    )

    # Position sizing & holiday/event + volatility-targeting modulation
    if is_holiday and (flags["hawkish_fed"] or gap_down):
        pos_cap_a = "轻仓试探 ≤10%–15%（鹰派冲击+节前无夜盘减半，仅日内做T不隔节）"
        pos_cap_b = "逢反抽减持机动/老仓 20%–30%（锁定现金规避节间跳空）"
        pos_cap_cup = "观察为主，仅放量站稳后轻仓 ≤10% 跟随"
        pos_cap_cdn = "严格防守 0% 抄底；持仓跌破失效线减仓防守"
    elif is_holiday:
        pos_cap_a = "轻仓 ≤15%（节前流动性收缩，T仓日内了结）"
        pos_cap_b = "反抽兑现 20%–30%（控制过节敞口）"
        pos_cap_cup = "轻仓 ≤15% 顺势，不追高过节"
        pos_cap_cdn = "空仓观望/底仓减防，防范节间跳空"
    else:
        pos_cap_a = "机动仓 15%–25%（须5m底分型确认）"
        pos_cap_b = "高抛兑现 20%–30% 机动/底仓"
        pos_cap_cup = "突破回踩不破介入 15%–20%"
        pos_cap_cdn = "放弃抄底，按硬失效线执行止损/减仓"

    if is_semi:
        pos_cap_a += "｜T+1优先底仓正T"
        pos_cap_b += "｜T+1优先老底仓反T"

    if float(vol_sizing["vol_size_mult"]) <= 0.72:
        v_tag = f"｜高波折仓×{vol_sizing['vol_size_mult']}"
        pos_cap_a += v_tag
        pos_cap_cup += v_tag

    # Build scenario-specific event driver, adjustment, and conditional shift strings using calibrated levels
    a_t1, a_t2 = cal_sc["A"].get("target1"), cal_sc["A"].get("target2")
    a_inv = cal_sc["A"].get("invalidation")
    b_t1 = cal_sc["B"].get("target1")
    c_up_trig = cal_sc["C_up"].get("trigger")
    c_dn_trig = cal_sc["C_down"].get("trigger")
    c_dn_tgt = cal_sc["C_down"].get("target")

    if not is_semi:
        ev_map = {
            "A": {
                "event_driver_cn": (
                    f"15m底背驰提供超跌反抽基础，但受{'FOMC偏鹰纪要+' if flags['hawkish_fed'] else ''}美元/美债高位压制，属「弱反弹修复」而非趋势反转"
                    if (flags["hawkish_fed"] or gap_down)
                    else "依托结构支撑与5m区间套承接，观察外盘企稳后的修复动能"
                ),
                "event_adjustment_cn": (
                    f"事件修正：目标收窄优先在第一目标 {a_t1} 分批兑现、不恋战 {a_t2}；{'节前无夜盘14:30前了结T仓；' if is_holiday else ''}跌破 {a_inv} 立即止损。"
                ),
                "conditional_shift_cn": (
                    "若亚欧盘美元回落至106.5下方且现货金重返$3,550 → 场景A概率上调+10%；若09:30中国PMI强推人民币大升 → 压制内盘反弹幅度。"
                ),
                "position_cap_cn": pos_cap_a,
            },
            "B": {
                "event_driver_cn": (
                    "FOMC鹰派纪要（含50bp讨论）+ 美债5%上方 + 美元高位 + 节前获利/避险兑现 → 反抽原破位线/缺口处极易遭空头二次压制"
                    if (flags["hawkish_fed"] or gap_down)
                    else "价格触及中枢/前高压力带，叠加宏观事件扰动引发逢高兑现"
                ),
                "event_adjustment_cn": (
                    f"事件修正：反抽进入压力区不必等深度顶背驰，5m红柱缩短即可先高抛减仓、回补目标看 {b_t1}；{'节前保留充足现金不恋战。' if is_holiday else ''}"
                ),
                "conditional_shift_cn": (
                    "若早盘低开后10:30前反抽无量且受阻于昨低/缺口下沿 → 场景B成为主执行路径。"
                ),
                "position_cap_cn": pos_cap_b,
            },
            "C_up": {
                "event_driver_cn": (
                    "需美元/美债突发跳水或地缘剧烈升级扭转鹰派定价，否则在节前缩量背景下强力回补缺口并站稳的概率最低"
                ),
                "event_adjustment_cn": (
                    f"事件修正：严禁提前博弈突破，仅当放量站稳 {c_up_trig} 且外盘现货金同步翻红突破时才解除偏空防守。"
                ),
                "conditional_shift_cn": (
                    "若今晚美国初请失业金爆冷大幅弱于预期 → 节后首个交易日 C上 概率将显著抬升。"
                ),
                "position_cap_cn": pos_cap_cup,
            },
            "C_down": {
                "event_driver_cn": (
                    "鹰派纪要持续发酵 + 人民币升值双重挤压 + 沪银领跌拖累贵金属情绪 → 若早盘前15m承接失败将触发二次杀跌"
                ),
                "event_adjustment_cn": (
                    f"事件修正：有效跌破 {c_dn_trig} 严禁任何左侧抄底，直接将下一防守锚下移至日线大结构支撑 {c_dn_tgt}。"
                ),
                "conditional_shift_cn": (
                    "若现货金盘中失守$3,520关口或美元突破107.1 → 场景C下概率跃升+15%成为主导。"
                ),
                "position_cap_cn": pos_cap_cdn,
            },
        }
    else:
        ev_map = {
            "A": {
                "event_driver_cn": (
                    "15m底背驰 + 5m 1买/2买共振，叠加国内长期资金（国新/诚通增持科技央企）与国产替代逻辑对冲美股设备股下跌"
                    if (flags["cn_state_support"] or flags["chip_export_curb"])
                    else "15m底背驰叠加60m中枢下沿支撑，具备超跌修复动能"
                ),
                "event_adjustment_cn": (
                    f"事件修正：09:30官方PMI落地后观察15m承接（09:45确认），不破 {a_inv} 可利用底仓做正T，第一目标先看 {a_t1}；{'节前不新增追高仓位。' if is_holiday else ''}"
                ),
                "conditional_shift_cn": (
                    "若09:30官方制造业PMI ≥ 50.0（重返扩张）→ 场景A概率上调+10%主导盘面；若PMI ≤ 49.2 → 削减A仓位改防C下。"
                ),
                "position_cap_cn": pos_cap_a,
            },
            "B": {
                "event_driver_cn": (
                    "外盘美股半导体设备大跌（SOXX/LRCX/AMAT承压）+ 美债5%压制成长股估值 + 节前兑现意愿 → 脉冲反抽至前高/压力区易遇阻回落"
                ),
                "event_adjustment_cn": (
                    f"事件修正：若早盘借国产替代消息脉冲拉升，严禁T+1追高，优先用老底仓在压力区做反T，回补看 {b_t1}。"
                ),
                "conditional_shift_cn": (
                    "若PMI符合预期(49.5左右)且成交量萎缩 → 走势大概率收敛为 A低吸—B高抛 的窄幅箱体震荡。"
                ),
                "position_cap_cn": pos_cap_b,
            },
            "C_up": {
                "event_driver_cn": (
                    "需PMI超预期回升至50上方 + 国产替代板块放量领涨，才能克服美股芯片股大跌与节前缩量的双重阻力"
                ),
                "event_adjustment_cn": (
                    f"事件修正：{'节前缩量环境突破假动作多，' if is_holiday else ''}须放量站稳 {c_up_trig} 后回踩确认再看波段延展。"
                ),
                "conditional_shift_cn": (
                    "若PMI ≥ 50.2 且科创50/半导体设备成交显著放量 → C上 概率上调+10%。"
                ),
                "position_cap_cn": pos_cap_cup,
            },
            "C_down": {
                "event_driver_cn": (
                    "美股半导体设备连续杀跌（均值约-1.8%~-2.0%）+ FOMC鹰派利空全球科技股 → 若国内PMI偏弱将触发补跌破位"
                ),
                "event_adjustment_cn": (
                    f"事件修正：有效跌破 {c_dn_trig} 停止左侧加仓，等待考验60m中枢下沿 {c_dn_tgt} 企稳再评估。"
                ),
                "conditional_shift_cn": (
                    "若09:30官方PMI ≤ 49.2 且北向/科技权重走弱 → 场景C下概率跃升+12%直指0.489。"
                ),
                "position_cap_cn": pos_cap_cdn,
            },
        }

    # Inject probability, volatility reachability, and event fields onto calibrated scenarios
    enriched_scenarios: Dict[str, Any] = {}
    for k in ("A", "B", "C_up", "C_down"):
        item = dict(cal_sc[k])
        item["prob_pct"] = probs[k]
        item["prob_rank_cn"] = rank_badges[k]
        item.update(ev_map[k])
        enriched_scenarios[k] = item

    # Build concrete intraday path archetype & session rhythm ("当日怎么走")
    intraday_path = build_intraday_path_forecast(
        report=report,
        vol_profile=vol_profile,
        scenarios=enriched_scenarios,
        probs=probs,
        net_bias=net_bias,
    )
    vol_profile["intraday_path"] = intraday_path
    vol_profile["calibration_notes"] = reach_meta.get("calibration_notes", [])
    report["volatility_profile"] = vol_profile

    # Sync volatility-calibrated + probability-enriched scenarios back onto if_then_plan & recalibrated_scenarios
    # so HTML canvas renderer and legacy readers always see calibrated levels, vol_reach & prob_pct!
    for k in ("A", "B", "C_up", "C_down"):
        if use_recal and k in gap_alert["recalibrated_scenarios"]:
            gap_alert["recalibrated_scenarios"][k] = dict(enriched_scenarios[k])
        else:
            report["if_then_plan"]["scenarios"][k] = dict(enriched_scenarios[k])

    top_k = ranked_keys[0]
    sec_k = ranked_keys[1]
    verdict_cn = (
        f"综合缠论结构({struct_score:+.1f}) + 美盘/汇率({us_score:+.1f}) + 事件催化({event_score:+.1f}) = 净偏向 {net_bias:+.1f}，"
        f"叠加当日波动率体制「{vol_profile['regime_cn']}」（预期振幅 {vol_er['expected_intraday_range_pct']:.2f}%，1×走廊 [{vol_er['normal_band'][0]}~{vol_er['normal_band'][1]}]）："
        f"主概率路径为 **{enriched_scenarios[top_k]['name']}（{probs[top_k]}%）**，"
        f"次概率路径为 **{enriched_scenarios[sec_k]['name']}（{probs[sec_k]}%）**；"
        f"预计日内演绎形态：**{intraday_path['archetype_cn']}**。"
    )

    return {
        "using_recalibrated_base": use_recal,
        "probabilities": probs,
        "ranked_order": ranked_keys,
        "primary_scenario": top_k,
        "secondary_scenario": sec_k,
        "verdict_cn": verdict_cn,
        "score_breakdown": {
            "structure_score": struct_score,
            "us_linkage_score": us_score,
            "event_score": event_score,
            "net_bias": round(net_bias, 2),
            "volatility_regime": vol_regime,
            "volatility_regime_cn": vol_profile["regime_cn"],
            "expected_intraday_range_pct": vol_er["expected_intraday_range_pct"],
            "structure_reasons": struct_meta["reasons"],
            "us_reasons": us_meta["reasons"],
            "event_reasons": ev_meta["reasons"],
            "volatility_reasons": vol_reasons,
            "reachability_adjustments": reach_adjustments,
        },
        "regime_flags": {
            "hawkish_fed": flags["hawkish_fed"],
            "holiday_window": is_holiday,
            "pmi_imminent": flags["pmi_imminent"],
            "cn_state_support": flags["cn_state_support"],
            "chip_export_curb": flags["chip_export_curb"],
            "volatility_regime": vol_regime,
        },
        "event_impact_matrix": event_matrix,
        "scenarios": enriched_scenarios,
    }
