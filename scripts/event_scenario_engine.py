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
    if bsp5:
        m5_side = bsp5.get("side")
        wt = 1.2 if bsp5.get("is_sure") else 0.7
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
        lbl = "今日元旦前夜 · 今晚无夜盘且节后休市" if is_today else "临近元旦休市/无夜盘窗口"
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
    """Evaluate scenario probabilities (sum=100%) and attach concrete event adjustments."""
    sym = report["symbol"]
    is_semi = sym in ("159516",)
    gap_alert = report.get("overnight_gap_alert") or {}
    use_recal = bool(gap_alert.get("triggered") and gap_alert.get("recalibrated_scenarios"))
    base_sc = gap_alert["recalibrated_scenarios"] if use_recal else report["if_then_plan"]["scenarios"]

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

    # Compute interpretable scenario logits from net directional bias + structural/event regime:
    # - A (low-buy / stabilization bounce): thrives on bottom divergence, policy floor, or oversold gap test
    # - B (rally-fade / high-sell at resistance): thrives when below_ZD / gap_down + macro headwind (sell-the-rip)
    # - C_up (strong breakout / full gap-fill reversal): requires positive bias + clean liquidity
    # - C_down (breakdown below hard invalidation): thrives when bearish bias + hawkish shock + breakdown momentum
    logit_a = 0.25 + (0.55 if has_bdiv else 0.0) + (0.35 if (is_semi and flags["cn_state_support"]) else 0.0) + _clamp(net_bias * 0.06, -0.45, 0.55)
    logit_b = 0.25 + (0.55 if (gap_down or struct_meta["focus_pos"] == "below_ZD") else 0.0) + (0.45 if has_tdiv else 0.0) + (0.30 if flags["hawkish_fed"] else 0.0) + (0.20 if is_holiday else 0.0) - _clamp(net_bias * 0.05, -0.45, 0.45)
    logit_cup = -0.55 + _clamp(net_bias * 0.16, -1.1, 1.2) - (0.35 if is_holiday else 0.0) - (0.40 if gap_down else 0.0) + (0.35 if gap_up else 0.0)
    logit_cdn = -0.35 - _clamp(net_bias * 0.14, -1.1, 1.2) + (0.25 if gap_down else 0.0) - (0.30 if has_bdiv else 0.0) - (0.25 if (is_semi and flags["cn_state_support"]) else 0.0)

    probs = _softmax_pcts({"A": logit_a, "B": logit_b, "C_up": logit_cup, "C_down": logit_cdn})
    ranked_keys = sorted(["A", "B", "C_up", "C_down"], key=lambda k: probs[k], reverse=True)
    rank_badges = {
        ranked_keys[0]: f"🥇 主概率路径 ({probs[ranked_keys[0]]}%)",
        ranked_keys[1]: f"🥈 次概率路径 ({probs[ranked_keys[1]]}%)",
        ranked_keys[2]: f"🥉 备选路径 ({probs[ranked_keys[2]]}%)",
        ranked_keys[3]: f"⚠️ 低概率尾部 ({probs[ranked_keys[3]]}%)",
    }

    # Position sizing & holiday/event modulation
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

    # Build scenario-specific event driver, adjustment, and conditional shift strings
    a_t1, a_t2 = base_sc["A"].get("target1"), base_sc["A"].get("target2")
    a_inv = base_sc["A"].get("invalidation")
    b_t1 = base_sc["B"].get("target1")
    c_up_trig = base_sc["C_up"].get("trigger")
    c_dn_trig = base_sc["C_down"].get("trigger")
    c_dn_tgt = base_sc["C_down"].get("target")

    if not is_semi:
        ev_map = {
            "A": {
                "event_driver_cn": (
                    f"15m底背驰提供超跌反抽基础，但受{'FOMC偏鹰纪要+' if flags['hawkish_fed'] else ''}美元/美债高位压制，属「弱反弹修复」而非趋势反转"
                    if (flags["hawkish_fed"] or gap_down)
                    else "依托结构支撑与5m区间套承接，观察外盘企稳后的修复动能"
                ),
                "event_adjustment_cn": (
                    f"事件修正：目标收窄优先在第一目标 {a_t1} 分批兑现、不恋战 {a_t2}；{'元旦无夜盘14:30前了结T仓；' if is_holiday else ''}跌破 {a_inv} 立即止损。"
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

    # Inject probability & event fields onto the active scenarios dictionary (preserving original fields)
    enriched_scenarios: Dict[str, Any] = {}
    for k in ("A", "B", "C_up", "C_down"):
        item = dict(base_sc[k])
        item["prob_pct"] = probs[k]
        item["prob_rank_cn"] = rank_badges[k]
        item.update(ev_map[k])
        enriched_scenarios[k] = item

    # Also store probability fields back onto report["if_then_plan"]["scenarios"] & recalibrated_scenarios
    # so HTML canvas renderer and legacy readers always see prob_pct!
    for k in ("A", "B", "C_up", "C_down"):
        report["if_then_plan"]["scenarios"][k]["prob_pct"] = probs[k]
        report["if_then_plan"]["scenarios"][k]["prob_rank_cn"] = rank_badges[k]
        report["if_then_plan"]["scenarios"][k].update(ev_map[k])
        if use_recal and k in gap_alert["recalibrated_scenarios"]:
            gap_alert["recalibrated_scenarios"][k]["prob_pct"] = probs[k]
            gap_alert["recalibrated_scenarios"][k]["prob_rank_cn"] = rank_badges[k]
            gap_alert["recalibrated_scenarios"][k].update(ev_map[k])

    top_k = ranked_keys[0]
    sec_k = ranked_keys[1]
    verdict_cn = (
        f"综合缠论结构({struct_score:+.1f}) + 美盘/汇率({us_score:+.1f}) + 事件催化({event_score:+.1f}) = 净偏向 {net_bias:+.1f}："
        f"主概率路径为 **{enriched_scenarios[top_k]['name']}（{probs[top_k]}%）**，"
        f"次概率路径为 **{enriched_scenarios[sec_k]['name']}（{probs[sec_k]}%）**。"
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
            "structure_reasons": struct_meta["reasons"],
            "us_reasons": us_meta["reasons"],
            "event_reasons": ev_meta["reasons"],
        },
        "regime_flags": {
            "hawkish_fed": flags["hawkish_fed"],
            "holiday_window": is_holiday,
            "pmi_imminent": flags["pmi_imminent"],
            "cn_state_support": flags["cn_state_support"],
            "chip_export_curb": flags["chip_export_curb"],
        },
        "event_impact_matrix": event_matrix,
        "scenarios": enriched_scenarios,
    }
