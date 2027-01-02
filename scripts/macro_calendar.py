#!/usr/bin/env python3
"""Fetch high-impact USD/CNY macro events (converted to UTC+8) with graceful fallback.

Uses ForexFactory public weekly JSON feed (zero API key required). Filters
strictly to impact == 'High' and country in ('USD', 'CNY'), and appends static
SHFE/China market holiday & no-night-session reminders within the target window.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

import requests

CST = timezone(timedelta(hours=8))

FF_FEEDS = [
    "https://nfs.faireconomy.media/ff_calendar_thisweek.json",
    "https://nfs.faireconomy.media/ff_calendar_nextweek.json",
]

try:
    from trading_calendar import CN_MARKET_HOLIDAYS, SHFE_NO_NIGHT_EVES
except ImportError:
    from scripts.trading_calendar import CN_MARKET_HOLIDAYS, SHFE_NO_NIGHT_EVES

# Known China / SHFE holiday & no-night-session reminders (MM-DD or YYYY-MM-DD)
KNOWN_HOLIDAYS = sorted(
    [
        (d, lbl, "流动性下降/防跳空", "轻仓过节，避免隔夜高杠杆")
        for d, lbl in SHFE_NO_NIGHT_EVES.items()
    ]
    + [
        (d, f"{lbl} · 国内期货与A股休市", "休市窗口", "关注国际金(GC=F)与海外科技股波动对节后开盘的跳空影响")
        for d, lbl in CN_MARKET_HOLIDAYS.items()
    ],
    key=lambda x: x[0],
)

# Known official China macro releases (NBS / PBOC) not always present on ForexFactory
KNOWN_CN_RELEASES = [
    (
        "2026-12-31 09:30",
        "Official Manufacturing PMI",
        "CN 官方制造业PMI",
        "高波 · 国内宏观/A股景气",
        "影响汇率(USD/CNH)与A股科技/制造板块情绪",
        "公布恰逢A股开盘集合竞价窗口，前15m观察量价承接再执行If-Then",
    ),
]

# Simple keyword heuristic for gold directional sensitivity
GOLD_HAWKISH_KW = ["FOMC", "CPI", "PCE", "Non-Farm", "Payroll", "NFP", "Unemployment", "ISM", "GDP", "Retail Sales", "Powell", "Warsh", "Fed"]
GOLD_CN_KW = ["PMI", "CPI", "LPR", "PBOC", "GDP", "MLF"]
USD_MEDIUM_CATALYST_KW = ["BOND AUCTION", "NOTE AUCTION", "TREASURY", "CONSUMER CONFIDENCE", "FOMC", "POWELL", "WARSH", "FED ", "PCE"]


def classify_event_risk(title: str, country: str) -> Dict[str, str]:
    t_up = title.upper()
    if country == "USD":
        if any(k in t_up for k in ["FOMC", "FED", "POWELL", "WARSH"]):
            return {
                "impact_tag": "高波 · 利率/鹰鸽风险",
                "gold_bias": "若偏鹰/推迟降息或加息预期升温则利空黄金，偏鸽则利多",
                "risk_action": "公布前30–60m减仓，关注国内夜盘02:30收盘后的跳空风险",
            }
        if any(k in t_up for k in ["BOND AUCTION", "NOTE AUCTION", "TREASURY"]):
            return {
                "impact_tag": "高波 · 美债标售/长端利率冲击",
                "gold_bias": "若美债拍卖需求疲软/尾部走宽推升10Y美债收益率，往往引发黄金与科技股同步急跌",
                "risk_action": "拍卖多在美东13:00（北京时间次日01:00–02:00），临近沪金夜盘尾盘须防突袭跳水",
            }
        if any(k in t_up for k in ["CPI", "PCE", "NON-FARM", "PAYROLL", "UNEMPLOYMENT", "ISM", "GDP", "RETAIL", "CONSUMER CONFIDENCE"]):
            return {
                "impact_tag": "高波 · 美元/实际利率驱动",
                "gold_bias": "数据强于预期通常利空黄金，弱于预期通常利多",
                "risk_action": "数据前不裸押方向；公布后等15m收盘站稳再执行If-Then",
            }
        return {
            "impact_tag": "高波 · 宏观数据",
            "gold_bias": "注意美元指数与美债收益率短线异动",
            "risk_action": "控制杠杆，等待脉冲收敛后操作",
        }
    return {
        "impact_tag": "高波 · 国内宏观",
        "gold_bias": "影响汇率(USD/CNH)与A股/ETF情绪",
        "risk_action": "关注开盘后15m量价承接与板块分化",
    }


def _short_label(title: str, country: str) -> str:
    prefix = "US" if country == "USD" else "CN"
    t = title.strip()
    replacements = [
        ("Federal Funds Rate", "FOMC利率决议"),
        ("FOMC Meeting Minutes", "FOMC纪要"),
        ("FOMC Statement", "FOMC声明"),
        ("FOMC Press Conference", "美联储主席发布会"),
        ("Non-Farm Employment Change", "美国非农(NFP)"),
        ("Core PCE Price Index", "核心PCE"),
        ("Core CPI", "核心CPI"),
        ("CPI", "CPI"),
        ("ISM Manufacturing PMI", "ISM制造业PMI"),
        ("ISM Services PMI", "ISM服务业PMI"),
        ("Unemployment Claims", "初请失业金"),
        ("Unemployment Rate", "失业率"),
        ("Advance GDP", "GDP初值"),
        ("Prelim GDP", "GDP修正值"),
        ("Final GDP", "GDP终值"),
        ("Retail Sales", "零售销售"),
        ("CB Consumer Confidence", "咨商会消费者信心"),
        ("10-y Bond Auction", "10Y美债拍卖"),
        ("30-y Bond Auction", "30Y美债拍卖"),
        ("7-y Bond Auction", "7Y美债拍卖"),
        ("Manufacturing PMI", "官方制造业PMI"),
    ]
    for src, dst in replacements:
        if src.lower() in t.lower():
            return f"{prefix} {dst}"
    return f"{prefix} {t[:24]}"


def fetch_high_impact_events(days_ahead: int = 5, now_cst: datetime | None = None) -> Dict[str, Any]:
    """Return dict with events list, status string, and window bounds."""
    if now_cst is None:
        now_cst = datetime.now(CST)
    end_cst = now_cst + timedelta(days=days_ahead, hours=12)

    events: List[Dict[str, Any]] = []
    errors: List[str] = []
    fetched_any = False

    headers = {
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0 Safari/537.36",
        "Accept": "application/json",
    }

    for url in FF_FEEDS:
        try:
            resp = requests.get(url, headers=headers, timeout=12)
            if resp.status_code != 200:
                if "nextweek" in url and resp.status_code == 404:
                    # ForexFactory does not publish nextweek JSON on some days/holidays
                    continue
                errors.append(f"{url}: HTTP {resp.status_code}")
                continue
            data = resp.json()
            if not isinstance(data, list):
                errors.append(f"{url}: unexpected payload")
                continue
            fetched_any = True
            for item in data:
                country = str(item.get("country", "")).upper()
                impact = str(item.get("impact", "")).capitalize()
                title = str(item.get("title", "")).strip()
                t_up = title.upper()
                is_cn_key = country == "CNY" and impact == "Medium" and any(k in t_up for k in GOLD_CN_KW)
                is_us_catalyst = country == "USD" and impact == "Medium" and any(k in t_up for k in USD_MEDIUM_CATALYST_KW)
                if country not in ("USD", "CNY") or (impact != "High" and not is_cn_key and not is_us_catalyst):
                    continue
                raw_dt = item.get("date")
                if not raw_dt:
                    continue
                try:
                    dt_utc = datetime.fromisoformat(raw_dt.replace("Z", "+00:00"))
                    dt_cst = dt_utc.astimezone(CST)
                except ValueError:
                    continue
                if dt_cst < now_cst - timedelta(hours=12) or dt_cst > end_cst:
                    continue
                delta_h = (dt_cst - now_cst).total_seconds() / 3600.0
                if delta_h < 0:
                    ev_status = "released"
                    ev_status_cn = "已落地"
                elif delta_h <= 6.0:
                    ev_status = "imminent"
                    ev_status_cn = "即将公布(≤6h)"
                else:
                    ev_status = "upcoming"
                    ev_status_cn = "未来窗口"
                risk = classify_event_risk(title, country)
                risk_action = risk["risk_action"]
                if ev_status == "released":
                    risk_action = "已落地：结合美盘与突发快讯核查鹰鸽/超预期方向，将其直接映射至今日跳空开盘与各场景概率权重"
                events.append(
                    {
                        "time_cst": dt_cst.strftime("%Y-%m-%d %H:%M"),
                        "date_cst": dt_cst.strftime("%Y-%m-%d"),
                        "weekday_cn": ["周一", "周二", "周三", "周四", "周五", "周六", "周日"][dt_cst.weekday()],
                        "country": country,
                        "impact": "High" if impact == "High" else "Medium-Catalyst",
                        "status": ev_status,
                        "status_cn": ev_status_cn,
                        "hours_from_now": round(delta_h, 2),
                        "title": title,
                        "short_label": _short_label(title, country),
                        "forecast": str(item.get("forecast", "") or ""),
                        "previous": str(item.get("previous", "") or ""),
                        "impact_tag": risk["impact_tag"],
                        "gold_bias": risk["gold_bias"],
                        "risk_action": risk_action,
                        "source": "ForexFactory",
                    }
                )
        except Exception as e:
            errors.append(f"{url}: {type(e).__name__}: {e}")

    # Append official China macro releases (e.g. NBS PMI) falling in window
    for time_str, title, short_label, impact_tag, bias_desc, action in KNOWN_CN_RELEASES:
        try:
            dt_cst = datetime.strptime(time_str, "%Y-%m-%d %H:%M").replace(tzinfo=CST)
        except ValueError:
            continue
        if now_cst - timedelta(hours=6) <= dt_cst <= end_cst:
            delta_h = (dt_cst - now_cst).total_seconds() / 3600.0
            ev_status = "released" if delta_h < 0 else ("imminent" if delta_h <= 6.0 else "upcoming")
            ev_status_cn = "已落地" if ev_status == "released" else ("即将公布(≤6h)" if ev_status == "imminent" else "未来窗口")
            events.append(
                {
                    "time_cst": time_str,
                    "date_cst": dt_cst.strftime("%Y-%m-%d"),
                    "weekday_cn": ["周一", "周二", "周三", "周四", "周五", "周六", "周日"][dt_cst.weekday()],
                    "country": "CNY",
                    "impact": "High",
                    "status": ev_status,
                    "status_cn": ev_status_cn,
                    "hours_from_now": round(delta_h, 2),
                    "title": title,
                    "short_label": short_label,
                    "forecast": "",
                    "previous": "",
                    "impact_tag": impact_tag,
                    "gold_bias": bias_desc,
                    "risk_action": "已落地：对照荣枯线50.0及预期差调整A股科技与汇率权重" if ev_status == "released" else action,
                    "source": "NBS/Official",
                }
            )

    # Append static SHFE/China holiday reminders falling in window
    for date_str, label, impact_tag, action in KNOWN_HOLIDAYS:
        try:
            d_cst = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=CST)
        except ValueError:
            continue
        if now_cst.date() <= d_cst.date() <= end_cst.date():
            is_today = d_cst.date() == now_cst.date()
            events.append(
                {
                    "time_cst": f"{date_str} 全天",
                    "date_cst": date_str,
                    "weekday_cn": ["周一", "周二", "周三", "周四", "周五", "周六", "周日"][d_cst.weekday()],
                    "country": "CNY",
                    "impact": "High",
                    "status": "holiday_today" if is_today else "holiday_window",
                    "status_cn": "当日生效" if is_today else "假期窗口",
                    "hours_from_now": round((d_cst.date() - now_cst.date()).days * 24.0, 1),
                    "title": label,
                    "short_label": label.split("·")[0].strip(),
                    "forecast": "",
                    "previous": "",
                    "impact_tag": impact_tag,
                    "gold_bias": "假期流动性变化或无夜盘跳空风险",
                    "risk_action": action,
                    "source": "SHFE/Holiday",
                }
            )

    # Deduplicate and sort
    seen = set()
    deduped = []
    for ev in events:
        key = (ev["date_cst"], ev["time_cst"], ev["title"])
        if key in seen:
            continue
        seen.add(key)
        deduped.append(ev)
    deduped.sort(key=lambda x: x["time_cst"])

    if fetched_any:
        status = "ok" if not errors else f"partial ({'; '.join(errors)})"
    else:
        status = f"degraded ({'; '.join(errors)})" if errors else "empty"

    return {
        "fetched_at_cst": now_cst.strftime("%Y-%m-%d %H:%M:%S"),
        "window_days": days_ahead,
        "calendar_status": status,
        "events": deduped,
    }


if __name__ == "__main__":
    import json
    print(json.dumps(fetch_high_impact_events(5), ensure_ascii=False, indent=2))
