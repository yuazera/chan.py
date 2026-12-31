#!/usr/bin/env python3
"""Fetch overnight US linked-asset moves and ad-hoc breaking news (RSS).

Covers the domestic market closure gap (15:00 CST -> next day 09:30 CST, and
especially the 02:30 CST SHFE night-close -> 09:00 CST vacuum) for:
  - Gold complex: GC=F (COMEX Gold), GLD, SI=F (Silver), DX-Y.NYB (DXY),
                  ^TNX (US 10Y yield), CNY=X (USD/CNY)
  - Semiconductor complex: SOXX, SMH, ASML, AMAT, LRCX, KLAC, ^IXIC, ^GSPC
  - Ad-hoc breaking news via zero-key Google News RSS feeds (last 36h)
"""

from __future__ import annotations

import email.utils
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote_plus

import requests

CST = timezone(timedelta(hours=8))

GOLD_US_TICKERS: List[Tuple[str, str, str]] = [
    ("GC=F", "COMEX黄金期货", "price"),
    ("GLD", "SPDR黄金ETF", "price"),
    ("SI=F", "COMEX白银期货", "price"),
    ("DX-Y.NYB", "美元指数(DXY)", "index"),
    ("^TNX", "美债10Y收益率(%)", "yield"),
    ("CNY=X", "美元/人民币", "fx"),
]

SEMI_US_TICKERS: List[Tuple[str, str, str]] = [
    ("SOXX", "费城半导体ETF(SOXX)", "price"),
    ("SMH", "VanEck半导体ETF(SMH)", "price"),
    ("ASML", "阿斯麦(ASML)", "price"),
    ("AMAT", "应用材料(AMAT)", "price"),
    ("LRCX", "泛林集团(LRCX)", "price"),
    ("KLAC", "科磊(KLAC)", "price"),
    ("^IXIC", "纳斯达克综指", "index"),
    ("^GSPC", "标普500指数", "index"),
]

RSS_QUERIES: List[Tuple[str, str, str, str]] = [
    (
        "gold_macro",
        "黄金/宏观",
        "(gold price OR COMEX gold OR XAU OR Treasury auction OR 10-year yield OR US dollar OR Fed minutes) when:1d",
        "hl=en-US&gl=US&ceid=US:en",
    ),
    (
        "geopolitics",
        "突发地缘",
        "(airstrike OR military strike OR ceasefire OR sanctions OR Iran OR tariff OR Strait of Hormuz) (gold OR oil OR markets OR dollar) when:1d",
        "hl=en-US&gl=US&ceid=US:en",
    ),
    (
        "semiconductor",
        "半导体/管制",
        "(semiconductor OR chip export controls OR ASML OR Applied Materials OR Lam Research OR SOXX) when:1d",
        "hl=en-US&gl=US&ceid=US:en",
    ),
    (
        "cn_policy",
        "国内政策/A股",
        "(国新 OR 诚通 OR 增持 OR 两新 OR 制造业PMI OR 半导体设备 OR 芯片管制 OR 沪金 OR 美联储纪要) when:1d",
        "hl=zh-CN&gl=CN&ceid=CN:zh-Hans",
    ),
]

HIGH_SIGNAL_PATTERNS = [
    (r"(\b(treasury|auction|yield|10-year|7-year|bond)\b|美债|国债收益率|标售)", "美债/利率"),
    (r"(\b(fed|fomc|powell|warsh|rate hike|rate cut|inflation|pce|cpi|50 bps|50 basis)\b|美联储|加息|降息|纪要|通胀)", "美联储/通胀"),
    (r"(\b(dollar|dxy|greenback)\b|美元指数|人民币)", "美元/汇率"),
    (r"(\b(strike|airstrike|war|attack|ceasefire|hormuz|iran|cuba|tariff|sanction|retaliat)\b|停火|空袭|关税|制裁|地缘)", "突发地缘"),
    (r"(\b(export control|chip bill|chip curb|asml|amat|lrcx|klac|soxx|smh|semiconductor|china chip)\b|芯片|半导体|光刻机|出口管制|国产替代)", "芯片/半导体"),
    (r"(\b(gold|silver|bullion|comex|xau|gld|spdr)\b|黄金|沪金|沪银|贵金属)", "贵金属异动"),
    (r"(国新|诚通|汇金|国家队|增持|两新|大基金|降准|LPR|官方制造业PMI|制造业PMI)", "国内政策/托底"),
]

NOISE_PATTERNS = [
    r"price prediction",
    r"should you buy",
    r"best .* etfs? for",
    r"dividend",
    r"retirement",
    r"ira\b",
    r"crypto|bitcoin|ethereum",
    r"city-wise|mumbai|delhi|chennai|bengaluru",
    r"保壳|新股申购",
]


def _round_val(v: float, kind: str) -> float:
    if kind == "fx":
        return round(v, 4)
    if kind == "yield":
        return round(v, 3)
    return round(v, 2)


def _fetch_single_ticker(symbol: str, label_cn: str, kind: str) -> Dict[str, Any]:
    """Fetch latest daily close + intraday 15m snapshot for a US ticker via yfinance."""
    import yfinance as yf  # lazy import

    rec: Dict[str, Any] = {
        "symbol": symbol,
        "label_cn": label_cn,
        "kind": kind,
        "ok": False,
        "price": None,
        "prev_close": None,
        "change": None,
        "change_pct": None,
        "change_bp": None,
        "latest_time_cst": "",
        "error": "",
    }
    try:
        tk = yf.Ticker(symbol)
        hist_d = tk.history(period="10d", interval="1d", auto_adjust=False)
        if hist_d is None or hist_d.empty:
            rec["error"] = "empty daily history"
            return rec

        hist_d = hist_d.dropna(subset=["Close"])
        if hist_d.empty:
            rec["error"] = "no valid close"
            return rec

        daily_dates = [ts.date() for ts in hist_d.index]
        closes = [float(x) for x in hist_d["Close"].tolist()]
        last_daily_date = daily_dates[-1]
        latest_price = closes[-1]
        prev_close = closes[-2] if len(closes) >= 2 else closes[-1]
        latest_dt = hist_d.index[-1]

        # Try 15m intraday bars to capture latest after-hours / Asian-session price
        intraday_bars: List[Dict[str, Any]] = []
        last_intra_local_date = None
        try:
            hist_15m = tk.history(
                period="5d",
                interval="15m",
                auto_adjust=False,
                prepost=(symbol in ("GLD", "SOXX", "SMH")),
            )
            if hist_15m is not None and not hist_15m.empty:
                daily_tz = hist_d.index.tz
                for ts, row in hist_15m.iterrows():
                    c = float(row["Close"])
                    if c != c:  # NaN
                        continue
                    dt = ts.to_pydatetime()
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    dt_cst = dt.astimezone(CST)
                    intraday_bars.append({"t_cst": dt_cst.strftime("%Y-%m-%d %H:%M"), "c": c})
                    dt_local = dt.astimezone(daily_tz) if daily_tz is not None else dt
                    last_intra_local_date = dt_local.date()
                if intraday_bars:
                    latest_price = intraday_bars[-1]["c"]
                    rec["latest_time_cst"] = intraday_bars[-1]["t_cst"]
        except Exception:
            pass

        # Align prev_close strictly to the trading day BEFORE the latest intraday bar:
        # If Yahoo daily history has not yet finalized the latest session bar (last_intra_local_date > last_daily_date),
        # then closes[-1] IS the previous session's close (not closes[-2]).
        if last_intra_local_date is not None:
            prior_closes = [c for d, c in zip(daily_dates, closes) if d < last_intra_local_date]
            if prior_closes:
                prev_close = prior_closes[-1]
        else:
            # Prefer fast_info previous close when available and daily bar might lag
            try:
                fi_prev = tk.fast_info.get("regular_market_previous_close") or tk.fast_info.get("previous_close")
                if fi_prev and float(fi_prev) > 0:
                    prev_close = float(fi_prev)
            except Exception:
                pass

        # For US regular-session equities/ETFs, cross-check fast_info.previous_close if intraday prepost rolled past midnight
        if symbol in ("GLD", "SOXX", "SMH", "ASML", "AMAT", "LRCX", "KLAC", "^IXIC", "^GSPC"):
            try:
                fi = tk.fast_info
                fi_prev = fi.get("regular_market_previous_close") or fi.get("previous_close")
                fi_last = fi.get("last_price")
                if fi_prev and float(fi_prev) > 0:
                    prev_close = float(fi_prev)
                if fi_last and float(fi_last) > 0:
                    latest_price = float(fi_last)
            except Exception:
                pass

        if not rec["latest_time_cst"]:
            try:
                dt = latest_dt.to_pydatetime()
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                rec["latest_time_cst"] = dt.astimezone(CST).strftime("%Y-%m-%d %H:%M")
            except Exception:
                rec["latest_time_cst"] = str(latest_dt)[:16]

        # Special handling for ^TNX (Yahoo sometimes reports 10x yield like 50.7 instead of 5.07, usually 5.07)
        if kind == "yield" and latest_price > 20.0:
            latest_price /= 10.0
            prev_close /= 10.0

        chg = latest_price - prev_close
        pct = ((chg / prev_close) * 100.0) if prev_close else 0.0

        rec.update(
            {
                "ok": True,
                "price": _round_val(latest_price, kind),
                "prev_close": _round_val(prev_close, kind),
                "change": round(chg, 4 if kind in ("yield", "fx") else 2),
                "change_pct": round(pct, 2),
                "change_bp": round(chg * 100.0, 1) if kind == "yield" else None,
            }
        )

        # For GC=F, also capture reference closes around 15:00 CST (A-share close) and 02:30 CST (SHFE night close)
        if symbol == "GC=F" and intraday_bars:
            rec["intraday_tail"] = intraday_bars[-120:]
    except Exception as e:
        rec["error"] = f"{type(e).__name__}: {e}"
    return rec


def compute_gc_window_drifts(
    gc_rec: Dict[str, Any],
    etf_close_time_cst: str,
    au0_night_time_cst: str,
) -> Dict[str, Any]:
    """Compute GC=F price drift from A-share close (15:00 CST) and from SHFE night close (02:30 CST)."""
    bars = gc_rec.get("intraday_tail") or []
    if not bars:
        return {}
    latest_bar = bars[-1]
    latest_c = float(latest_bar["c"])
    latest_t = latest_bar["t_cst"]

    out: Dict[str, Any] = {
        "gc_latest_price": round(latest_c, 2),
        "gc_latest_time_cst": latest_t,
    }

    if etf_close_time_cst:
        m_etf = [b for b in bars if b["t_cst"] <= etf_close_time_cst]
        if m_etf:
            c_etf = float(m_etf[-1]["c"])
            out["gc_at_etf_close"] = round(c_etf, 2)
            out["gc_at_etf_close_time"] = m_etf[-1]["t_cst"]
            out["gc_pct_since_etf_close"] = round(((latest_c - c_etf) / c_etf) * 100.0, 2) if c_etf > 0 else 0.0

    if au0_night_time_cst:
        m_au0 = [b for b in bars if b["t_cst"] <= au0_night_time_cst]
        if m_au0:
            c_au0 = float(m_au0[-1]["c"])
            out["gc_at_au0_close"] = round(c_au0, 2)
            out["gc_at_au0_close_time"] = m_au0[-1]["t_cst"]
            has_post = latest_t > au0_night_time_cst
            out["has_post_au0_drift"] = has_post
            out["gc_pct_since_au0_close"] = round(((latest_c - c_au0) / c_au0) * 100.0, 2) if (has_post and c_au0 > 0) else 0.0

    return out


def _tag_headline(title: str) -> Tuple[int, List[str]]:
    low = title.lower()
    if any(re.search(pat, low) for pat in NOISE_PATTERNS):
        return 0, []
    tags: List[str] = []
    score = 0
    for pat, cn_tag in HIGH_SIGNAL_PATTERNS:
        if re.search(pat, low):
            tags.append(cn_tag)
            score += 2
    # Bonus for urgent move words
    if re.search(r"\b(plunge|slump|sink|tumble|surge|jump|spike|record|fresh high|fresh low|weakest|tail|hawkish|ban|curb|retaliat)\b", low):
        score += 2
    return score, tags


def fetch_breaking_news(now_cst: Optional[datetime] = None, max_age_hours: int = 36) -> Dict[str, Any]:
    """Fetch recent ad-hoc breaking market news via Google News RSS (no API key)."""
    if now_cst is None:
        now_cst = datetime.now(CST)
    cutoff = now_cst - timedelta(hours=max_age_hours)

    headers = {
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0 Safari/537.36",
        "Accept": "application/rss+xml, application/xml, text/xml",
    }

    items: List[Dict[str, Any]] = []
    errors: List[str] = []
    seen_titles = set()

    for bucket, bucket_cn, query, locale_params in RSS_QUERIES:
        url = f"https://news.google.com/rss/search?q={quote_plus(query)}&{locale_params}"
        try:
            resp = requests.get(url, headers=headers, timeout=10)
            if resp.status_code != 200:
                errors.append(f"{bucket}: HTTP {resp.status_code}")
                continue
            root = ET.fromstring(resp.content)
            for el in root.findall(".//item")[:20]:
                raw_title = (el.findtext("title") or "").strip()
                pub_raw = (el.findtext("pubDate") or "").strip()
                link = (el.findtext("link") or "").strip()
                source_el = el.find("source")
                source_name = (source_el.text or "").strip() if source_el is not None else ""

                # Strip trailing " - Source" from Google News title
                clean_title = raw_title
                if source_name and clean_title.endswith(f" - {source_name}"):
                    clean_title = clean_title[: -len(f" - {source_name}")].strip()

                norm_key = re.sub(r"\W+", "", clean_title.lower())[:60]
                if not clean_title or norm_key in seen_titles:
                    continue

                dt_cst_str = ""
                dt_cst = None
                if pub_raw:
                    try:
                        parsed = email.utils.parsedate_to_datetime(pub_raw)
                        if parsed.tzinfo is None:
                            parsed = parsed.replace(tzinfo=timezone.utc)
                        dt_cst = parsed.astimezone(CST)
                        if dt_cst < cutoff:
                            continue
                        dt_cst_str = dt_cst.strftime("%Y-%m-%d %H:%M")
                    except Exception:
                        pass

                score, tags = _tag_headline(clean_title)
                if score < 2:
                    continue

                seen_titles.add(norm_key)
                items.append(
                    {
                        "bucket": bucket,
                        "bucket_cn": bucket_cn,
                        "tags": tags[:3],
                        "score": score,
                        "time_cst": dt_cst_str,
                        "title": clean_title,
                        "source": source_name or "NewsRSS",
                        "url": link,
                    }
                )
        except Exception as e:
            errors.append(f"{bucket}: {type(e).__name__}: {e}")

    # Sort by score desc, then time_cst desc
    items.sort(key=lambda x: (x["score"], x["time_cst"]), reverse=True)

    gold_news = [
        x for x in items
        if x["bucket"] in ("gold_macro", "geopolitics")
        or (x["bucket"] == "cn_policy" and any(t in ("贵金属异动", "美联储/通胀", "美元/汇率", "美债/利率", "突发地缘") for t in x["tags"]))
    ][:6]
    semi_news = [
        x for x in items
        if x["bucket"] in ("semiconductor", "geopolitics")
        or (x["bucket"] == "cn_policy" and any(t in ("芯片/半导体", "国内政策/托底", "美联储/通胀") for t in x["tags"]))
    ][:6]
    # Keep balanced top_headlines across buckets (not 100% dominated by gold)
    top_news: List[Dict[str, Any]] = []
    seen_top = set()
    for grp in (gold_news[:4], semi_news[:3], items[:8]):
        for x in grp:
            k = x["title"]
            if k not in seen_top and len(top_news) < 8:
                seen_top.add(k)
                top_news.append(x)

    status = "ok" if items else (f"degraded ({'; '.join(errors)})" if errors else "empty")
    return {
        "fetched_at_cst": now_cst.strftime("%Y-%m-%d %H:%M:%S"),
        "status": status,
        "errors": errors,
        "top_headlines": top_news,
        "gold_headlines": gold_news,
        "semi_headlines": semi_news,
    }


def fetch_us_market_watch(now_cst: Optional[datetime] = None) -> Dict[str, Any]:
    """Fetch complete US overnight linked-asset snapshot + breaking news."""
    if now_cst is None:
        now_cst = datetime.now(CST)

    gold_quotes = [_fetch_single_ticker(sym, lbl, kind) for sym, lbl, kind in GOLD_US_TICKERS]
    semi_quotes = [_fetch_single_ticker(sym, lbl, kind) for sym, lbl, kind in SEMI_US_TICKERS]
    news = fetch_breaking_news(now_cst=now_cst)

    gold_map = {q["symbol"]: q for q in gold_quotes}
    semi_map = {q["symbol"]: q for q in semi_quotes}

    # Summarize gold overnight drivers
    gold_signals: List[str] = []
    gc = gold_map.get("GC=F", {})
    gld = gold_map.get("GLD", {})
    dxy = gold_map.get("DX-Y.NYB", {})
    tnx = gold_map.get("^TNX", {})
    if gc.get("ok"):
        gold_signals.append(f"COMEX金(GC=F) {gc['price']} ({gc['change_pct']:+.2f}%)")
    if gld.get("ok"):
        gold_signals.append(f"GLD {gld['price']} ({gld['change_pct']:+.2f}%)")
    if dxy.get("ok"):
        gold_signals.append(f"DXY {dxy['price']} ({dxy['change_pct']:+.2f}%)")
    if tnx.get("ok"):
        bp = tnx.get("change_bp")
        bp_s = f"{bp:+.1f}bp" if bp is not None else f"{tnx['change_pct']:+.2f}%"
        gold_signals.append(f"US10Y {tnx['price']}% ({bp_s})")

    # Summarize semiconductor overnight drivers & average peer move
    semi_signals: List[str] = []
    peer_pcts: List[float] = []
    equip_pcts: List[float] = []
    for sym in ("SOXX", "SMH", "ASML", "AMAT", "LRCX", "KLAC"):
        q = semi_map.get(sym, {})
        if q.get("ok") and q.get("change_pct") is not None:
            pct = float(q["change_pct"])
            semi_signals.append(f"{sym} {pct:+.2f}%")
            peer_pcts.append(pct)
            if sym in ("ASML", "AMAT", "LRCX", "KLAC"):
                equip_pcts.append(pct)
    ixic = semi_map.get("^IXIC", {})
    if ixic.get("ok"):
        semi_signals.append(f"纳指 {ixic['change_pct']:+.2f}%")

    semi_avg_pct = round(sum(peer_pcts) / len(peer_pcts), 2) if peer_pcts else None
    equip_avg_pct = round(sum(equip_pcts) / len(equip_pcts), 2) if equip_pcts else None

    # Strip large intraday_tail before exposing clean public summaries (keep in internal field)
    return {
        "fetched_at_cst": now_cst.strftime("%Y-%m-%d %H:%M:%S"),
        "gold_quotes": gold_quotes,
        "semi_quotes": semi_quotes,
        "gold_summary_cn": " ｜ ".join(gold_signals) if gold_signals else "美盘黄金联动行情暂不可用",
        "semi_summary_cn": " ｜ ".join(semi_signals) if semi_signals else "美盘半导体联动行情暂不可用",
        "semi_avg_pct": semi_avg_pct,
        "equip_avg_pct": equip_avg_pct,
        "breaking_news": news,
    }


def strip_internal_tails(us_watch: Dict[str, Any]) -> Dict[str, Any]:
    """Return JSON-compact copy of us_watch without verbose intraday arrays."""
    out = dict(us_watch)
    for k in ("gold_quotes", "semi_quotes"):
        cleaned = []
        for q in out.get(k, []):
            cq = {fk: fv for fk, fv in q.items() if fk != "intraday_tail"}
            cleaned.append(cq)
        out[k] = cleaned
    return out


if __name__ == "__main__":
    import json

    w = fetch_us_market_watch()
    print(json.dumps(strip_internal_tails(w), ensure_ascii=False, indent=2))
