#!/usr/bin/env python3
"""Multi-level Chan theory analyzer built on yuazera/chan.py.

Instantiates CChan independently per timeframe (1d, 60m, 15m, 5m) to avoid
cross-day alignment failures on futures night sessions.

Data sources (domestic first, graceful proxy fallback with loud warning):
- Futures (e.g. AU0):
    1d: akshare.futures_zh_daily_sina -> futures_main_sina -> yfinance GC=F
    min: akshare.futures_zh_min_sina (fixes Mon 00:00 weekend timestamp bug) -> yfinance GC=F
- ETF / A-share (e.g. 518880):
    1d: akshare.fund_etf_hist_sina -> fund_etf_hist_em -> stock_zh_a_hist -> yfinance
    min: Sina CN_MarketData.getKLineData JSON -> akshare.fund_etf_hist_min_em -> yfinance
"""

from __future__ import annotations

import argparse
import ast
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import requests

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

LEVEL_MAP = {
    "1d": KL_TYPE.K_DAY,
    "60m": KL_TYPE.K_60M,
    "15m": KL_TYPE.K_15M,
    "5m": KL_TYPE.K_5M,
}

PERIOD_NUM = {
    "60m": "60",
    "15m": "15",
    "5m": "5",
}

DISPLAY_NAMES = {
    "AU0": "沪金主力 (AU0)",
    "518880": "黄金ETF (518880)",
    "159516": "半导体设备ETF (159516)",
    "GC=F": "COMEX国际金 (GC=F)",
}

# Domestic commodity / gold / cross-border / bond ETFs that support T+0.
# Domestic A-share equity ETFs (e.g. 159516) follow T+1 (need base position for intraday T).
T0_ETFS = {
    "518880", "518800", "159934", "159937", "518660", "518680", "518850",
    "513050", "513100", "513500", "159941", "513180", "513330",
    "511010", "511260", "511360", "511380",
}

_SINA_QFQ_CACHE: Dict[str, Optional[pd.DataFrame]] = {}


def is_t0_symbol(clean_sym: str, asset_type: str) -> bool:
    if asset_type in ("future", "intl_future"):
        return True
    if asset_type == "etf":
        return clean_sym in T0_ETFS
    return False


def classify_symbol(raw: str) -> Tuple[str, str, str]:
    """Return (clean_symbol, asset_type, market_prefixed_symbol)."""
    s = raw.strip()
    su = s.upper()
    if "=" in su or su.endswith(".SS") or su.endswith(".SZ"):
        return su, "intl_future" if "=" in su else "etf", su
    if su.startswith(("SH", "SZ")) and su[2:].isdigit():
        num = su[2:]
        prefix = su[:2].lower()
        asset = "etf" if num.startswith(("51", "15", "56", "58")) else "stock"
        return num, asset, f"{prefix}{num}"
    if s.isdigit() and len(s) == 6:
        if s.startswith(("5", "6")):
            prefix = "sh"
        else:
            prefix = "sz"
        asset = "etf" if s.startswith(("51", "15", "56", "58")) else "stock"
        return s, asset, f"{prefix}{s}"
    return su, "future", su


def _normalize_df(df: pd.DataFrame, time_col: str, col_map: Dict[str, str], is_intraday: bool, fix_shfe_weekend: bool = False) -> pd.DataFrame:
    out = pd.DataFrame()
    out["dt"] = pd.to_datetime(df[time_col])
    for std_col, src_col in col_map.items():
        if src_col in df.columns:
            out[std_col] = pd.to_numeric(df[src_col], errors="coerce")
        else:
            out[std_col] = 0.0
    out = out.dropna(subset=["dt", "open", "high", "low", "close"])

    if is_intraday and fix_shfe_weekend:
        # Sina SHFE bug: Friday night 00:00 bar is stamped as next Monday 00:00:00.
        mask = (out["dt"].dt.weekday == 0) & (out["dt"].dt.hour == 0) & (out["dt"].dt.minute == 0)
        if mask.any():
            out.loc[mask, "dt"] = out.loc[mask, "dt"] - pd.Timedelta(days=2)

    out = out.sort_values("dt").drop_duplicates(subset=["dt"], keep="last").reset_index(drop=True)
    return out


def _fetch_yf(yf_sym: str, level: str) -> pd.DataFrame:
    import yfinance as yf

    params = {
        "1d": ("2y", "1d"),
        "60m": ("60d", "60m"),
        "15m": ("30d", "15m"),
        "5m": ("10d", "5m"),
    }[level]
    df = yf.download(yf_sym, period=params[0], interval=params[1], progress=False, auto_adjust=False)
    if df is None or df.empty:
        raise RuntimeError(f"yfinance returned empty for {yf_sym} {level}")
    if isinstance(df.columns, pd.MultiIndex):
        df.columns = [c[0] for c in df.columns]
    df = df.reset_index()
    tcol = "Datetime" if "Datetime" in df.columns else "Date"
    dt = pd.to_datetime(df[tcol])
    if getattr(dt.dt, "tz", None) is not None:
        dt = dt.dt.tz_convert(CST).dt.tz_localize(None)
    df[tcol] = dt
    return _normalize_df(
        df,
        tcol,
        {"open": "Open", "high": "High", "low": "Low", "close": "Close", "volume": "Volume"},
        is_intraday=(level != "1d"),
    )


def _fetch_sina_qfq_factors(market_sym: str) -> Optional[pd.DataFrame]:
    """Fetch and cache Sina forward-adjustment (qfq) factor table for an ETF or A-share stock."""
    if market_sym in _SINA_QFQ_CACHE:
        return _SINA_QFQ_CACHE[market_sym]
    url = f"https://finance.sina.com.cn/realstock/company/{market_sym}/qfq.js"
    try:
        resp = requests.get(
            url,
            headers={"Referer": "https://finance.sina.com.cn", "User-Agent": "Mozilla/5.0"},
            timeout=10,
        )
        if resp.status_code != 200 or "=" not in resp.text:
            _SINA_QFQ_CACHE[market_sym] = None
            return None
        payload_str = resp.text.split("=", 1)[1].split("\n", 1)[0].strip().rstrip(";")
        payload = ast.literal_eval(payload_str)
        rows = payload.get("data", []) if isinstance(payload, dict) else []
        if not rows:
            _SINA_QFQ_CACHE[market_sym] = None
            return None
        fdf = pd.DataFrame(rows)
        if "d" not in fdf.columns:
            _SINA_QFQ_CACHE[market_sym] = None
            return None
        fdf["d"] = pd.to_datetime(fdf["d"], errors="coerce")
        fdf = fdf.dropna(subset=["d"]).sort_values("d").drop_duplicates(subset=["d"], keep="last").reset_index(drop=True)
        for col in ("s", "u", "f"):
            if col in fdf.columns:
                fdf[col] = pd.to_numeric(fdf[col], errors="coerce")
        _SINA_QFQ_CACHE[market_sym] = fdf
        return fdf
    except Exception:
        _SINA_QFQ_CACHE[market_sym] = None
        return None


def _apply_sina_qfq(df: pd.DataFrame, market_sym: str) -> Tuple[pd.DataFrame, bool]:
    """Apply Sina forward-adjustment factors (qfq) to OHLC columns for splits/dividends."""
    if df.empty or not market_sym.startswith(("sh", "sz")):
        return df, False
    fdf = _fetch_sina_qfq_factors(market_sym)
    if fdf is None or fdf.empty:
        return df, False

    out = df.copy()
    out["_d"] = out["dt"].dt.normalize().astype("datetime64[ns]")
    is_fund = {"s", "u"}.issubset(fdf.columns) and fdf["s"].notna().all() and fdf["u"].notna().all()
    if is_fund:
        # Check if factor is trivial (all s==1, u==0)
        if (fdf["s"] == 1.0).all() and (fdf["u"] == 0.0).all():
            return df, False
        fdf_sub = fdf[["d", "s", "u"]].copy()
        fdf_sub["d"] = fdf_sub["d"].astype("datetime64[ns]")
        merged = pd.merge_asof(out, fdf_sub, left_on="_d", right_on="d", direction="backward")
        s_val = merged["s"].fillna(1.0).replace(0.0, 1.0)
        u_val = merged["u"].fillna(0.0)
        for col in ("open", "high", "low", "close"):
            out[col] = out[col].values / s_val.values - u_val.values
        return out.drop(columns=["_d"]), True

    if "f" in fdf.columns and fdf["f"].notna().all():
        if (fdf["f"] == 1.0).all():
            return df, False
        fdf_sub = fdf[["d", "f"]].copy()
        fdf_sub["d"] = fdf_sub["d"].astype("datetime64[ns]")
        merged = pd.merge_asof(out, fdf_sub, left_on="_d", right_on="d", direction="backward")
        f_val = merged["f"].fillna(1.0).replace(0.0, 1.0)
        for col in ("open", "high", "low", "close"):
            out[col] = out[col].values / f_val.values
        return out.drop(columns=["_d"]), True

    return df, False


def _fetch_sina_json_min(market_sym: str, period: str, datalen: int = 800) -> pd.DataFrame:
    url = (
        "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/"
        f"CN_MarketData.getKLineData?symbol={market_sym}&scale={period}&ma=no&datalen={datalen}"
    )
    resp = requests.get(
        url,
        headers={"Referer": "https://finance.sina.com.cn", "User-Agent": "Mozilla/5.0"},
        timeout=15,
    )
    resp.raise_for_status()
    data = resp.json()
    if not isinstance(data, list) or not data:
        raise RuntimeError(f"Sina JSON returned empty for {market_sym} {period}m")
    df = pd.DataFrame(data)
    return _normalize_df(
        df,
        "day",
        {"open": "open", "high": "high", "low": "low", "close": "close", "volume": "volume"},
        is_intraday=True,
    )


def fetch_bars(clean_sym: str, asset_type: str, market_sym: str, level: str) -> Tuple[pd.DataFrame, str, str, bool]:
    """Return (df, source_name, actual_symbol, fallback_used)."""
    import akshare as ak

    errors: List[str] = []

    if asset_type == "future":
        if level == "1d":
            for label, fn in [
                ("akshare.futures_zh_daily_sina", lambda: ak.futures_zh_daily_sina(symbol=clean_sym)),
                ("akshare.futures_main_sina", lambda: ak.futures_main_sina(symbol=clean_sym)),
            ]:
                try:
                    raw = fn()
                    if raw is not None and not raw.empty:
                        tcol = "date" if "date" in raw.columns else "日期"
                        cmap = (
                            {"open": "open", "high": "high", "low": "low", "close": "close", "volume": "volume"}
                            if "open" in raw.columns
                            else {"open": "开盘价", "high": "最高价", "low": "最低价", "close": "收盘价", "volume": "成交量"}
                        )
                        df = _normalize_df(raw, tcol, cmap, is_intraday=False)
                        return df.tail(600).reset_index(drop=True), label, clean_sym, False
                except Exception as e:
                    errors.append(f"{label}: {type(e).__name__}: {e}")
        else:
            pnum = PERIOD_NUM[level]
            fn = getattr(ak, "futures_zh_min_sina", None) or getattr(ak, "futures_zh_minute_sina", None)
            if fn is not None:
                try:
                    raw = fn(symbol=clean_sym, period=pnum)
                    if raw is not None and not raw.empty:
                        tcol = "datetime" if "datetime" in raw.columns else raw.columns[0]
                        df = _normalize_df(
                            raw,
                            tcol,
                            {"open": "open", "high": "high", "low": "low", "close": "close", "volume": "volume"},
                            is_intraday=True,
                            fix_shfe_weekend=True,
                        )
                        return df.tail(900).reset_index(drop=True), f"akshare.{fn.__name__}", clean_sym, False
                except Exception as e:
                    errors.append(f"akshare.futures_min: {type(e).__name__}: {e}")

        # Proxy fallback for gold futures
        if clean_sym.startswith("AU"):
            try:
                df = _fetch_yf("GC=F", level)
                return df.tail(600).reset_index(drop=True), "yfinance(proxy)", "GC=F", True
            except Exception as e:
                errors.append(f"yfinance(GC=F): {type(e).__name__}: {e}")

    elif asset_type in ("etf", "stock"):
        yf_sym = clean_sym if "." in clean_sym else (f"{clean_sym}.SS" if market_sym.startswith("sh") else f"{clean_sym}.SZ")
        if level == "1d":
            candidates = []
            if asset_type == "etf":
                candidates.append(("akshare.fund_etf_hist_sina", lambda: ak.fund_etf_hist_sina(symbol=market_sym), "date", {"open": "open", "high": "high", "low": "low", "close": "close", "volume": "volume"}, False, True))
                candidates.append(("akshare.fund_etf_hist_em", lambda: ak.fund_etf_hist_em(symbol=clean_sym, period="daily", adjust="qfq"), "日期", {"open": "开盘", "high": "最高", "low": "最低", "close": "收盘", "volume": "成交量"}, False, False))
            else:
                candidates.append(("akshare.stock_zh_a_hist", lambda: ak.stock_zh_a_hist(symbol=clean_sym, period="daily", adjust="qfq"), "日期", {"open": "开盘", "high": "最高", "low": "最低", "close": "收盘", "volume": "成交量"}, False, False))
            for label, fn, tcol, cmap, is_fb, needs_qfq in candidates:
                try:
                    raw = fn()
                    if raw is not None and not raw.empty:
                        df = _normalize_df(raw, tcol, cmap, is_intraday=False)
                        if needs_qfq:
                            df, applied = _apply_sina_qfq(df, market_sym)
                            if applied:
                                label = f"{label}(qfq)"
                        return df.tail(600).reset_index(drop=True), label, market_sym, is_fb
                except Exception as e:
                    errors.append(f"{label}: {type(e).__name__}: {e}")
            try:
                df = _fetch_yf(yf_sym, level)
                return df.tail(600).reset_index(drop=True), "yfinance", yf_sym, False
            except Exception as e:
                errors.append(f"yfinance({yf_sym}): {type(e).__name__}: {e}")
        else:
            pnum = PERIOD_NUM[level]
            try:
                df = _fetch_sina_json_min(market_sym, pnum, datalen=900)
                df, applied = _apply_sina_qfq(df, market_sym)
                src_label = "sina.CN_MarketData(qfq)" if applied else "sina.CN_MarketData"
                return df.tail(900).reset_index(drop=True), src_label, market_sym, False
            except Exception as e:
                errors.append(f"sina.CN_MarketData: {type(e).__name__}: {e}")
            try:
                raw = ak.fund_etf_hist_min_em(symbol=clean_sym, period=pnum, adjust="qfq")
                if raw is not None and not raw.empty:
                    df = _normalize_df(raw, "时间", {"open": "开盘", "high": "最高", "low": "最低", "close": "收盘", "volume": "成交量"}, is_intraday=True)
                    return df.tail(900).reset_index(drop=True), "akshare.fund_etf_hist_min_em", clean_sym, False
            except Exception as e:
                errors.append(f"akshare.fund_etf_hist_min_em: {type(e).__name__}: {e}")
            try:
                df = _fetch_yf(yf_sym, level)
                return df.tail(600).reset_index(drop=True), "yfinance", yf_sym, True
            except Exception as e:
                errors.append(f"yfinance({yf_sym}): {type(e).__name__}: {e}")

    else:
        try:
            df = _fetch_yf(clean_sym, level)
            return df.tail(600).reset_index(drop=True), "yfinance", clean_sym, False
        except Exception as e:
            errors.append(f"yfinance({clean_sym}): {type(e).__name__}: {e}")

    raise RuntimeError(f"All data sources failed for {clean_sym} {level}: {' | '.join(errors)}")


def _fmt_dt(ct: CTime, is_intraday: bool) -> str:
    if is_intraday:
        return f"{ct.year:04d}-{ct.month:02d}-{ct.day:02d} {ct.hour:02d}:{ct.minute:02d}"
    return f"{ct.year:04d}-{ct.month:02d}-{ct.day:02d}"


def _round_p(v: float, sym: str) -> float:
    return round(float(v), 3 if abs(float(v)) < 20 else 2)


def run_chan_for_level(df: pd.DataFrame, clean_sym: str, level: str) -> Dict[str, Any]:
    kl_type = LEVEL_MAP[level]
    is_intraday = level != "1d"

    klu_list: List[CKLine_Unit] = []
    for idx, row in df.iterrows():
        ts = row["dt"]
        ct = CTime(int(ts.year), int(ts.month), int(ts.day), int(ts.hour if is_intraday else 0), int(ts.minute if is_intraday else 0), auto=not is_intraday)
        kl_dict = {
            DATA_FIELD.FIELD_TIME: ct,
            DATA_FIELD.FIELD_OPEN: float(row["open"]),
            DATA_FIELD.FIELD_HIGH: float(row["high"]),
            DATA_FIELD.FIELD_LOW: float(row["low"]),
            DATA_FIELD.FIELD_CLOSE: float(row["close"]),
            DATA_FIELD.FIELD_VOLUME: float(row["volume"]) if pd.notna(row["volume"]) else 0.0,
        }
        klu = CKLine_Unit(kl_dict, autofix=True)
        klu.set_idx(idx)
        klu_list.append(klu)

    conf = CChanConfig({
        "trigger_step": True,
        "bi_strict": True,
        "print_warning": False,
        "zs_combine": True,
    })
    chan = CChan(code=clean_sym, data_src=DATA_SRC.CSV, lv_list=[kl_type], config=conf)
    chan.conf.trigger_step = False
    chan.trigger_load({kl_type: klu_list})

    kl_data = chan.kl_datas[kl_type]
    all_klus: List[CKLine_Unit] = []
    for klc in kl_data.lst:
        all_klus.extend(klc.lst)

    latest_klu = all_klus[-1]
    latest_price = _round_p(latest_klu.close, clean_sym)
    latest_time = _fmt_dt(latest_klu.time, is_intraday)

    # Recent Bi
    recent_bi = []
    for bi in list(kl_data.bi_list)[-14:]:
        b_price = _round_p(bi.get_begin_val(), clean_sym)
        e_price = _round_p(bi.get_end_val(), clean_sym)
        amp_pct = round(((e_price - b_price) / b_price) * 100, 2) if b_price else 0.0
        try:
            macd_area = round(float(bi.Cal_MACD_area()), 4)
        except Exception:
            macd_area = 0.0
        try:
            macd_peak = round(float(bi.Cal_MACD_peak()), 4)
        except Exception:
            macd_peak = 0.0
        recent_bi.append({
            "idx": int(bi.idx),
            "dir": "up" if bi.is_up() else "down",
            "begin_time": _fmt_dt(bi.get_begin_klu().time, is_intraday),
            "begin_price": b_price,
            "end_time": _fmt_dt(bi.get_end_klu().time, is_intraday),
            "end_price": e_price,
            "amp_pct": amp_pct,
            "macd_area": macd_area,
            "macd_peak": macd_peak,
            "is_sure": bool(bi.is_sure),
        })

    # Recent Seg
    recent_seg = []
    for sg in list(kl_data.seg_list)[-6:]:
        recent_seg.append({
            "idx": int(sg.idx),
            "dir": "up" if sg.is_up() else "down",
            "begin_time": _fmt_dt(sg.get_begin_klu().time, is_intraday),
            "begin_price": _round_p(sg.get_begin_val(), clean_sym),
            "end_time": _fmt_dt(sg.get_end_klu().time, is_intraday),
            "end_price": _round_p(sg.get_end_val(), clean_sym),
            "bi_count": int(sg.cal_bi_cnt()),
            "is_sure": bool(sg.is_sure),
        })

    # Recent ZS
    recent_zs = []
    for z in list(kl_data.zs_list)[-4:]:
        zd = _round_p(z.low, clean_sym)
        zg = _round_p(z.high, clean_sym)
        mid = _round_p(z.mid, clean_sym)
        dd = _round_p(z.peak_low, clean_sym)
        gg = _round_p(z.peak_high, clean_sym)
        pos = "above_ZG" if latest_price > zg else ("below_ZD" if latest_price < zd else "inside")
        recent_zs.append({
            "begin_time": _fmt_dt(z.begin.time, is_intraday),
            "end_time": _fmt_dt(z.end.time, is_intraday),
            "zd": zd,
            "zg": zg,
            "mid": mid,
            "dd": dd,
            "gg": gg,
            "is_sure": bool(z.is_sure),
            "price_pos": pos,
        })

    # Recent BSP
    bsp_all = sorted(kl_data.bs_point_lst.getSortedBspList(), key=lambda bp: bp.klu.idx)
    recent_bsp = []
    for bp in bsp_all[-6:]:
        recent_bsp.append({
            "types": [t.value for t in bp.type],
            "side": "buy" if bp.is_buy else "sell",
            "price": _round_p(bp.bi.get_end_val(), clean_sym),
            "time": _fmt_dt(bp.klu.time, is_intraday),
            "is_sure": bool(bp.bi.is_sure),
        })

    # Divergence hint comparing last two same-direction Bi
    div_hint = {"dir": None, "new_extreme": False, "is_weakening": False, "summary_cn": "笔数量不足"}
    if recent_bi:
        last_bi = recent_bi[-1]
        same_dir = [b for b in recent_bi[:-1] if b["dir"] == last_bi["dir"]]
        if same_dir:
            prev_bi = same_dir[-1]
            if last_bi["dir"] == "up":
                new_ext = last_bi["end_price"] > prev_bi["end_price"]
            else:
                new_ext = last_bi["end_price"] < prev_bi["end_price"]
            weak = (last_bi["macd_area"] < prev_bi["macd_area"]) or (last_bi["macd_peak"] < prev_bi["macd_peak"])
            if new_ext and weak:
                desc = f"{'顶' if last_bi['dir'] == 'up' else '底'}背驰警示（创新极值但MACD力度减弱）"
            elif new_ext:
                desc = f"顺向创新{'高' if last_bi['dir'] == 'up' else '低'}，动能未明显衰减"
            else:
                desc = f"未破前{'高' if last_bi['dir'] == 'up' else '低'}，关注内部结构转折"
            div_hint = {
                "dir": last_bi["dir"],
                "new_extreme": bool(new_ext),
                "is_weakening": bool(weak),
                "summary_cn": desc,
            }

    # Chart bars (last 130)
    chart_klus = all_klus[-130:]
    bars_for_chart = []
    for k in chart_klus:
        m = getattr(k, "macd", None)
        bars_for_chart.append({
            "t": _fmt_dt(k.time, is_intraday),
            "o": _round_p(k.open, clean_sym),
            "h": _round_p(k.high, clean_sym),
            "l": _round_p(k.low, clean_sym),
            "c": _round_p(k.close, clean_sym),
            "v": round(float(k.trade_info.metric.get(DATA_FIELD.FIELD_VOLUME, 0.0) or 0.0), 2),
            "dif": round(float(m.DIF), 4) if m else 0.0,
            "dea": round(float(m.DEA), 4) if m else 0.0,
            "macd": round(float(m.macd), 4) if m else 0.0,
        })

    lm = getattr(latest_klu, "macd", None)
    return {
        "level": level,
        "bar_count": len(all_klus),
        "latest_time": latest_time,
        "latest_price": latest_price,
        "latest_bar": {
            "open": _round_p(latest_klu.open, clean_sym),
            "high": _round_p(latest_klu.high, clean_sym),
            "low": _round_p(latest_klu.low, clean_sym),
            "close": latest_price,
            "macd": {
                "dif": round(float(lm.DIF), 4) if lm else 0.0,
                "dea": round(float(lm.DEA), 4) if lm else 0.0,
                "hist": round(float(lm.macd), 4) if lm else 0.0,
            },
        },
        "recent_bi": recent_bi,
        "recent_seg": recent_seg,
        "recent_zs": recent_zs,
        "recent_bsp": recent_bsp,
        "divergence_hint": div_hint,
        "bars_for_chart": bars_for_chart,
    }


def build_if_then_plan(levels_data: Dict[str, Any], clean_sym: str, asset_type: str, mode: str) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    focus_lv = "15m" if mode == "daily_15m" and "15m" in levels_data else ("60m" if "60m" in levels_data else next(iter(levels_data)))
    lv = levels_data[focus_lv]
    price = lv["latest_price"]
    zs_list = lv.get("recent_zs", [])
    bi_list = lv.get("recent_bi", [])

    if zs_list:
        z = zs_list[-1]
        zd, zg, mid, dd, gg = z["zd"], z["zg"], z["mid"], z["dd"], z["gg"]
        pos = z["price_pos"]
    else:
        # Fallback to recent bi high/low envelope
        highs = [max(b["begin_price"], b["end_price"]) for b in bi_list[-5:]] or [price * 1.01]
        lows = [min(b["begin_price"], b["end_price"]) for b in bi_list[-5:]] or [price * 0.99]
        gg, dd = max(highs), min(lows)
        zg = _round_p(dd + (gg - dd) * 0.7, clean_sym)
        zd = _round_p(dd + (gg - dd) * 0.3, clean_sym)
        mid = _round_p((zg + zd) / 2, clean_sym)
        pos = "above_ZG" if price > zg else ("below_ZD" if price < zd else "inside")

    min_tick = 0.001 if abs(price) < 20 else 0.01
    buf = max(_round_p(max((zg - zd) * 0.12, price * 0.0018), clean_sym), min_tick)
    pos_cn = {"above_ZG": "中枢上方", "below_ZD": "中枢下方", "inside": "中枢震荡区"}[pos]

    d_info = levels_data.get("1d")
    m60_info = levels_data.get("60m")
    m5_info = levels_data.get("5m")
    d_seg = d_info["recent_seg"][-1] if (d_info and d_info["recent_seg"]) else (d_info["recent_bi"][-1] if (d_info and d_info["recent_bi"]) else None)
    d_dir_cn = ("向上段" if d_seg["dir"] == "up" else "向下段") if d_seg else "震荡"
    d_sure = "" if (d_seg and d_seg.get("is_sure")) else "（待确认）"

    sub_hint = ""
    if m5_info and m5_info.get("recent_bsp"):
        bp5 = m5_info["recent_bsp"][-1]
        sub_hint = f"；5m最近出现{'/'.join(bp5['types'])}{'买' if bp5['side'] == 'buy' else '卖'}({bp5['price']}{'' if bp5['is_sure'] else '?'})供区间套参考"

    if pos == "above_ZG":
        bias_label = "偏强震荡 / 留意回踩三买承接"
        alignment = "bullish"
    elif pos == "below_ZD":
        bias_label = "偏弱防守 / 警惕反抽三卖压制"
        alignment = "bearish"
    else:
        bias_label = "中枢内震荡 / 高抛低吸为主"
        alignment = "neutral"

    # Build concrete, exact-level scenarios from measured ZS/Bi boundaries
    recent_bi_lows = [min(b["begin_price"], b["end_price"]) for b in bi_list[-4:]]
    recent_bi_highs = [max(b["begin_price"], b["end_price"]) for b in bi_list[-4:]]
    recent_low = min(recent_bi_lows + [price])
    recent_high = max(recent_bi_highs + [price])
    deep_below = (pos == "below_ZD") and (zd > price * 1.035)

    if deep_below:
        # Departure leg well below old focus-level ZS: anchor to actual swing low + nearby 5m/60m structural resistance
        res_candidates: List[float] = [zd]
        if m5_info:
            for b in m5_info.get("recent_bi", [])[-5:]:
                res_candidates.extend([b["begin_price"], b["end_price"]])
            for z5 in m5_info.get("recent_zs", [])[-2:]:
                res_candidates.extend([z5["zd"], z5["zg"]])
        if m60_info:
            for z60 in m60_info.get("recent_zs", [])[-2:]:
                res_candidates.extend([z60["zd"], z60["mid"], z60["zg"]])
        res_above = sorted({ _round_p(v, clean_sym) for v in res_candidates if v > price + buf * 2 })
        near_res = next((v for v in res_above if v >= price * 1.015), _round_p(min(zd, price * 1.025), clean_sym))
        next_res = next((v for v in res_above if v >= near_res * 1.02), _round_p(min(zd, near_res + max(buf * 4, price * 0.03)), clean_sym))
        near_res2 = next((v for v in res_above if near_res < v <= near_res + max(buf * 3, price * 0.015)), _round_p(near_res + buf, clean_sym))

        # Support anchor: actual recent 15m/5m swing low (e.g. 15m 1-buy) and nearby 5m 2-buy
        sup_buf = max(_round_p(price * 0.008, clean_sym), min_tick * 2)
        a_trig_low = _round_p(recent_low, clean_sym)
        a_trig_high = _round_p(min(price, recent_low + sup_buf), clean_sym)
        if a_trig_high <= a_trig_low:
            a_trig_high = _round_p(a_trig_low + min_tick * 2, clean_sym)
        a_tgt1 = near_res
        a_tgt2 = next_res
        a_inv = _round_p(recent_low - max(buf, min_tick * 2), clean_sym)

        b_trig_low = near_res
        b_trig_high = max(near_res2, _round_p(near_res + min_tick * 2, clean_sym))
        b_tgt1 = _round_p(max(a_trig_high, price - min_tick * 2), clean_sym)
        b_tgt2 = _round_p(recent_low, clean_sym)
        b_inv = _round_p(b_trig_high + max(buf, min_tick * 2), clean_sym)

        c_up_trig = b_trig_high
        c_up_tgt = next_res if next_res > c_up_trig else _round_p(c_up_trig + max(buf * 4, price * 0.03), clean_sym)
        c_up_inv = near_res

        sup_below = []
        if m60_info:
            for z60 in m60_info.get("recent_zs", [])[-2:]:
                if z60["zd"] < recent_low:
                    sup_below.append(z60["zd"])
                if z60["dd"] < recent_low:
                    sup_below.append(z60["dd"])
        c_dn_trig = _round_p(recent_low, clean_sym)
        c_dn_inv = _round_p(recent_low + max(buf, min_tick * 2), clean_sym)
        default_dn_tgt = _round_p(recent_low - max((near_res - recent_low), price * 0.025), clean_sym)
        c_dn_tgt = _round_p(max(sup_below), clean_sym) if sup_below and max(sup_below) <= recent_low - min_tick * 4 else default_dn_tgt
    else:
        a_trig_low = _round_p(min(zd, price - buf), clean_sym) if pos == "below_ZD" else _round_p(zd, clean_sym)
        a_trig_high = _round_p(a_trig_low + buf, clean_sym)
        if pos == "above_ZG":
            a_trig_low = _round_p(zg - buf * 0.4, clean_sym)
            a_trig_high = _round_p(zg + buf * 0.6, clean_sym)
            a_tgt1 = _round_p(max(gg, zg + (zg - zd) * 0.6), clean_sym)
            a_tgt2 = _round_p(max(gg + (zg - zd) * 0.5, a_tgt1 * 1.005), clean_sym)
            a_inv = _round_p(mid, clean_sym)
        else:
            a_tgt1 = _round_p(mid if mid > a_trig_high else zg, clean_sym)
            a_tgt2 = _round_p(max(zg, gg), clean_sym)
            a_inv = _round_p(min(dd, recent_low, a_trig_low - buf * 1.5), clean_sym)

        b_trig_high = _round_p(max(gg, zg + buf), clean_sym)
        b_trig_low = _round_p(zg - buf * 0.4, clean_sym)
        if pos == "above_ZG":
            b_trig_low = _round_p(max(gg - buf * 0.8, price + buf * 0.3), clean_sym)
            b_trig_high = _round_p(max(gg + buf * 0.5, b_trig_low + buf), clean_sym)
            b_tgt1 = _round_p(zg, clean_sym)
            b_tgt2 = _round_p(mid, clean_sym)
            b_inv = _round_p(b_trig_high + buf * 1.2, clean_sym)
        else:
            b_tgt1 = _round_p(mid if mid < b_trig_low else zd, clean_sym)
            b_tgt2 = _round_p(zd, clean_sym)
            b_inv = _round_p(max(gg, b_trig_high) + buf * 0.8, clean_sym)

        c_up_trig = _round_p(max(zg, gg, recent_high if pos == "above_ZG" else zg), clean_sym)
        c_up_tgt = _round_p(c_up_trig + max(zg - zd, price * 0.006), clean_sym)
        c_up_inv = _round_p(zg, clean_sym)

        c_dn_trig = _round_p(min(zd, dd, recent_low) if pos == "below_ZD" else min(zd, dd), clean_sym)
        c_dn_tgt = _round_p(c_dn_trig - max(zg - zd, price * 0.006), clean_sym)
        c_dn_inv = _round_p(zd if zd > c_dn_trig and zd <= c_dn_trig + (zg - zd) * 1.2 else c_dn_trig + buf * 1.5, clean_sym)

    is_t0 = is_t0_symbol(clean_sym, asset_type)
    t_rule = "T+0" if is_t0 else "T+1（需底仓正T/反T）"
    if mode == "daily_15m":
        bg_60 = ""
        if m60_info and m60_info["recent_zs"]:
            z60 = m60_info["recent_zs"][-1]
            bg_60 = f"60m中枢[{z60['zd']}~{z60['zg']}]为日内边界，"
        summary_cn = f"{bg_60}15m当前位于{pos_cn}[{zd}~{zg}]，{lv['divergence_hint']['summary_cn']}{sub_hint}。"
        if is_t0:
            discipline = [
                f"当日15m主控：{t_rule}执行，开盘前15分钟先观察缺口与量价是否站稳 {zg}/{zd}。",
                "5m区间套确认：价格进入A/B触发带后，须待5m底/顶分型或MACD柱缩短再动手，不提前接飞刀。",
                "高波动事件前30–60分钟若无浮盈缓冲，优先兑现日内做T仓位，数据公布后等15m收盘确认方向。",
            ]
        else:
            discipline = [
                f"当日15m主控：{t_rule}；开盘前15分钟先观察缺口与量能是否站稳 {zg}/{zd}，无底仓不盲目追高。",
                "5m区间套确认：价格进入A/B触发带后，须待5m底/顶分型或MACD柱缩短再动手，严禁提前接飞刀。",
                "T+1风控：当日新买份额需次日方可卖出，优先利用已有底仓高抛低吸；有效跌破硬失效位按纪律止损。",
            ]
    else:
        summary_cn = f"日线处于{d_dir_cn}{d_sure}，60m位于{pos_cn}[{zd}~{zg}]，{lv['divergence_hint']['summary_cn']}{sub_hint}。"
        if is_t0:
            discipline = [
                f"交易机制：{t_rule}；仅在60m关键边界与15m/5m共振区执行，中枢中部尽量少折腾。",
                "高影响事件（如FOMC纪要/非农/CPI）公布前30–60分钟降杠杆/兑现日内机动仓，禁止裸押单边。",
                "上期所夜盘与节假日前无夜盘窗口须防范跳空缺口，所有策略以硬失效位收盘确认作为止损红线。",
            ]
        else:
            discipline = [
                f"交易机制：{t_rule}；仅在60m关键边界与15m/5m共振区执行波段/底仓做T，中枢中部尽量少折腾。",
                "宏观与板块风控：高影响数据（如官方PMI/FOMC纪要）及节假日前后控制仓位，防早盘跳空与科技板块高弹性分化。",
                "所有低吸/波段仓位均以硬失效位收盘确认作为止损红线，严禁在向下破位未企稳前持续加仓摊低。",
            ]

    if_then_plan = {
        "focus_level": focus_lv,
        "bias_label": bias_label,
        "t_rule": t_rule,
        "scenarios": {
            "A": {
                "name": "场景A · 回踩低吸",
                "trigger_low": a_trig_low,
                "trigger_high": a_trig_high,
                "trigger_text": f"回踩 [{a_trig_low} ~ {a_trig_high}] 出现5m底分型/绿柱缩短",
                "action_text": "低吸底仓的20%–30%机动仓",
                "target1": a_tgt1,
                "target2": a_tgt2,
                "invalidation": a_inv,
                "invalidation_text": f"有效跌破 {a_inv} 止损退出",
            },
            "B": {
                "name": "场景B · 冲高高抛",
                "trigger_low": b_trig_low,
                "trigger_high": b_trig_high,
                "trigger_text": f"冲高 [{b_trig_low} ~ {b_trig_high}] 出现5m顶分型/红柱缩短",
                "action_text": "高抛兑现做T仓位/减持机动仓",
                "target1": b_tgt1,
                "target2": b_tgt2,
                "invalidation": b_inv,
                "invalidation_text": f"放量站稳 {b_inv} 上方取消防守/切换顺势",
            },
            "C_up": {
                "name": "场景C上 · 突破三买",
                "trigger": c_up_trig,
                "target": c_up_tgt,
                "invalidation": c_up_inv,
                "text": f"放量突破 {c_up_trig} 后回踩不破 {c_up_inv} → 顺势跟随，目标 {c_up_tgt}",
            },
            "C_down": {
                "name": "场景C下 · 破位防守",
                "trigger": c_dn_trig,
                "target": c_dn_tgt,
                "invalidation": c_dn_inv,
                "text": f"有效跌破 {c_dn_trig} 且反抽不过 {c_dn_inv} → 放弃抄底，下看 {c_dn_tgt}",
            },
        },
        "discipline": discipline,
    }

    resonance = {
        "alignment": alignment,
        "primary_level": focus_lv,
        "key_levels": {
            "nearest_support": zd,
            "nearest_resistance": zg,
            "dd": dd,
            "gg": gg,
            "zd": zd,
            "zg": zg,
            "mid": mid,
        },
        "summary_cn": summary_cn,
    }
    return resonance, if_then_plan


def analyze_symbol(
    symbol: str,
    levels: List[str],
    mode: str = "weekly_full",
    macro_events: Optional[Dict[str, Any]] = None,
    now_cst: Optional[datetime] = None,
) -> Dict[str, Any]:
    if now_cst is None:
        now_cst = datetime.now(CST)
    clean_sym, asset_type, market_sym = classify_symbol(symbol)
    display_name = DISPLAY_NAMES.get(clean_sym, f"{clean_sym}")

    levels_data: Dict[str, Any] = {}
    any_fallback = False
    fallback_notes: List[str] = []

    for lv in levels:
        if lv not in LEVEL_MAP:
            continue
        df, source, actual_sym, fb = fetch_bars(clean_sym, asset_type, market_sym, lv)
        info = run_chan_for_level(df, clean_sym, lv)
        info["source"] = source
        info["actual_symbol"] = actual_sym
        info["fallback_used"] = fb
        levels_data[lv] = info
        if fb:
            any_fallback = True
            fallback_notes.append(f"{lv}使用了备用代理源 {source}({actual_sym})")

    # Pick latest intraday price/time from finest level available
    finest_lv = next((lv for lv in ["5m", "15m", "60m", "1d"] if lv in levels_data), next(iter(levels_data)))
    latest_price = levels_data[finest_lv]["latest_price"]
    latest_time = levels_data[finest_lv]["latest_time"]

    resonance, if_then_plan = build_if_then_plan(levels_data, clean_sym, asset_type, mode)

    return {
        "symbol": clean_sym,
        "display_name": display_name,
        "asset_type": asset_type,
        "mode": mode,
        "generated_at_cst": now_cst.strftime("%Y-%m-%d %H:%M:%S"),
        "fallback_used": any_fallback,
        "fallback_warning": ("；".join(fallback_notes) + "，不可直接作为国内合约挂单价！") if any_fallback else "",
        "latest_price": latest_price,
        "latest_time": latest_time,
        "latest_level": finest_lv,
        "levels": levels_data,
        "resonance_summary": resonance,
        "if_then_plan": if_then_plan,
        "macro_events": macro_events or {"fetched_at_cst": now_cst.strftime("%Y-%m-%d %H:%M:%S"), "calendar_status": "skipped", "events": []},
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Multi-level Chan theory analyzer")
    parser.add_argument("symbol", help="Ticker symbol (e.g. AU0, 518880, GC=F)")
    parser.add_argument("--levels", default="1d,60m,15m,5m", help="Comma-separated timeframes")
    parser.add_argument("--mode", choices=["weekly_full", "daily_15m"], default="weekly_full")
    parser.add_argument("--out-json", default="", help="Optional output JSON path")
    args = parser.parse_args()

    lv_list = [x.strip() for x in args.levels.split(",") if x.strip()]
    result = analyze_symbol(args.symbol, lv_list, mode=args.mode)
    payload = json.dumps(result, ensure_ascii=False, indent=2)
    if args.out_json:
        Path(args.out_json).write_text(payload, encoding="utf-8")
        print(f"Saved JSON to {args.out_json}")
    else:
        print(payload)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
