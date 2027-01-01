#!/usr/bin/env python3
"""Theme Investment Universe & Multiplicative Total-Return Daily Data Fetcher.

Covers 12 major A-share investment themes across 4 macro archetypes:
- Risk-Off / Defensive: 国债现金, 黄金商品, 银行红利
- Core Narratives: 国产替代(半导体), AI算力与通信, 双碳新能源, 国防安全(军工)
- Cyclicals / Resources: 能源煤炭红利, 有色资源通胀
- Macro Beta / Domestic Demand: 券商非银, 内需消费白酒, 医药创新药

All ETF daily bars use multiplicative dividend/split adjustment (hfq / multiplicative qfq)
so 6-year total-return comparisons against CSI 300 ETF (510300) and CSI 300 Index (sh000300)
are strictly apples-to-apples with zero unadjusted split artifacts.
"""

from __future__ import annotations

import ast
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
import requests


@dataclass(frozen=True)
class ThemeSpec:
    theme_id: str
    name_cn: str
    short_cn: str
    category: str          # "risk_off" | "narrative" | "cyclical" | "core_beta"
    category_cn: str
    thesis_cn: str
    etfs: Tuple[Tuple[str, str], ...]   # ((clean_code, etf_name_cn), ...)
    is_cash_like: bool = False          # True for treasury bond / cash defensive hub
    color: str = "#38bdf8"


THEMES: List[ThemeSpec] = [
    # --- 1. Risk-Off / Defensive (避险防御板块) ---
    ThemeSpec(
        theme_id="defensive_cash_bond",
        name_cn="避险-国债现金",
        short_cn="国债现金",
        category="risk_off",
        category_cn="避险防御",
        thesis_cn="权益熊市与高波剧震期的资金避风港，利率下行享债牛+低波保本",
        etfs=(("511010", "国债ETF"),),
        is_cash_like=True,
        color="#64748b",
    ),
    ThemeSpec(
        theme_id="defensive_gold",
        name_cn="避险-黄金商品",
        short_cn="黄金避险",
        category="risk_off",
        category_cn="避险防御",
        thesis_cn="地缘冲突、全球央行购金、降息预期与去美元化硬通货对冲",
        etfs=(("518880", "黄金ETF"),),
        color="#eab308",
    ),
    ThemeSpec(
        theme_id="defensive_bank_div",
        name_cn="避险-银行红利",
        short_cn="银行红利",
        category="risk_off",
        category_cn="避险防御",
        thesis_cn="低估值高股息类债防御资产，弱市资金抱团与中特估红利逻辑",
        etfs=(("512800", "银行ETF"), ("510880", "红利ETF")),
        color="#0ea5e9",
    ),
    # --- 2. Core Narratives (主线叙事板块) ---
    ThemeSpec(
        theme_id="narrative_domestic_semi",
        name_cn="叙事-国产替代(半导体)",
        short_cn="国产替代",
        category="narrative",
        category_cn="核心叙事",
        thesis_cn="自主可控、先进制程设备国产化与全球半导体周期复苏",
        etfs=(("512480", "半导体ETF"), ("159516", "半导体设备ETF")),
        color="#8b5cf6",
    ),
    ThemeSpec(
        theme_id="narrative_ai_digital",
        name_cn="叙事-AI算力与通信",
        short_cn="AI算力",
        category="narrative",
        category_cn="核心叙事",
        thesis_cn="大模型算力基础设施、光模块通信与数字经济产业浪潮",
        etfs=(("515880", "通信ETF"), ("159819", "人工智能ETF")),
        color="#ec4899",
    ),
    ThemeSpec(
        theme_id="narrative_energy_trans",
        name_cn="叙事-双碳新能源",
        short_cn="双碳新能源",
        category="narrative",
        category_cn="核心叙事",
        thesis_cn="新能源车渗透率爆发、风光储全球装机与出海周期",
        etfs=(("515030", "新能源车ETF"), ("515790", "光伏ETF")),
        color="#22c55e",
    ),
    ThemeSpec(
        theme_id="narrative_defense",
        name_cn="叙事-国防安全(军工)",
        short_cn="国防军工",
        category="narrative",
        category_cn="核心叙事",
        thesis_cn="国防现代化列装、地缘摩擦催化与商业航天/低空经济",
        etfs=(("512660", "军工ETF"),),
        color="#14b8a6",
    ),
    # --- 3. Cyclicals & Resources (资源周期板块) ---
    ThemeSpec(
        theme_id="cyclical_coal_energy",
        name_cn="周期-能源煤炭红利",
        short_cn="煤炭红利",
        category="cyclical",
        category_cn="资源周期",
        thesis_cn="能源安全供给约束、高现金流高分红与通胀周期共振",
        etfs=(("515220", "煤炭ETF"),),
        color="#f97316",
    ),
    ThemeSpec(
        theme_id="cyclical_metals",
        name_cn="周期-有色资源通胀",
        short_cn="有色资源",
        category="cyclical",
        category_cn="资源周期",
        thesis_cn="全球再通胀、铜铝稀土供给刚性与新能源/AI电网金属需求",
        etfs=(("512400", "有色金属ETF"),),
        color="#d97706",
    ),
    # --- 4. Macro Beta & Domestic Demand (顺周期/内需核心) ---
    ThemeSpec(
        theme_id="core_broker_beta",
        name_cn="旗手-券商非银",
        short_cn="券商旗手",
        category="core_beta",
        category_cn="顺周期Beta",
        thesis_cn="政策底与流动性反转、成交放量与并购重组驱动的高Beta行情",
        etfs=(("512880", "证券ETF"),),
        color="#ef4444",
    ),
    ThemeSpec(
        theme_id="core_consumer",
        name_cn="内需-消费白酒",
        short_cn="内需消费",
        category="core_beta",
        category_cn="顺周期Beta",
        thesis_cn="扩内需促消费政策预期、疫后修复与核心蓝筹估值均值回归",
        etfs=(("159928", "消费ETF"), ("512690", "酒ETF")),
        color="#f43f5e",
    ),
    ThemeSpec(
        theme_id="core_pharma",
        name_cn="医药-创新药与医疗",
        short_cn="医药创新",
        category="core_beta",
        category_cn="顺周期Beta",
        thesis_cn="老龄化长期刚需、集采出清后的估值修复与创新药出海",
        etfs=(("512010", "医药ETF"),),
        color="#06b6d4",
    ),
]

THEME_MAP: Dict[str, ThemeSpec] = {t.theme_id: t for t in THEMES}
BENCHMARK_ETF_CODE = "510300"
BENCHMARK_ETF_NAME = "沪深300ETF (510300)"
BENCHMARK_INDEX_CODE = "sh000300"
BENCHMARK_INDEX_NAME = "沪深300指数 (000300)"


def market_prefix(code: str) -> str:
    c = code.strip()
    if c.lower().startswith(("sh", "sz")):
        return c.lower()
    return f"sh{c}" if c.startswith(("5", "6")) else f"sz{c}"


def _normalize_ohlcv(df: pd.DataFrame, tcol: str, cmap: Dict[str, str]) -> pd.DataFrame:
    out = pd.DataFrame()
    out["dt"] = pd.to_datetime(df[tcol], errors="coerce")
    for k, src in cmap.items():
        if src in df.columns:
            out[k] = pd.to_numeric(df[src], errors="coerce")
        else:
            out[k] = 0.0
    out = out.dropna(subset=["dt", "open", "high", "low", "close"])
    out = out[out["close"] > 0]
    out = out.sort_values("dt").drop_duplicates(subset=["dt"], keep="last").reset_index(drop=True)
    return out


def _fetch_sina_factor_table(market_sym: str, kind: str = "hfq") -> Optional[pd.DataFrame]:
    """Fetch Sina hfq.js or qfq.js adjustment factor table."""
    url = f"https://finance.sina.com.cn/realstock/company/{market_sym}/{kind}.js"
    try:
        resp = requests.get(
            url,
            headers={"Referer": "https://finance.sina.com.cn", "User-Agent": "Mozilla/5.0"},
            timeout=12,
        )
        if resp.status_code != 200 or "=" not in resp.text:
            return None
        payload_str = resp.text.split("=", 1)[1].split("\n", 1)[0].strip().rstrip(";")
        payload = ast.literal_eval(payload_str)
        rows = payload.get("data", []) if isinstance(payload, dict) else []
        if not rows:
            return None
        fdf = pd.DataFrame(rows)
        if "d" not in fdf.columns:
            return None
        fdf["d"] = pd.to_datetime(fdf["d"], errors="coerce")
        fdf = fdf.dropna(subset=["d"]).sort_values("d").drop_duplicates(subset=["d"], keep="last").reset_index(drop=True)
        for col in ("s", "u", "f"):
            if col in fdf.columns:
                fdf[col] = pd.to_numeric(fdf[col], errors="coerce")
        return fdf
    except Exception:
        return None


def _apply_sina_multiplicative_adj(df: pd.DataFrame, market_sym: str) -> Tuple[pd.DataFrame, str]:
    """Convert Sina raw ETF/stock OHLC to strictly positive multiplicative total-return series.

    Note: On Sina, ETF hfq.js often returns a dummy identity table (f=1 or s=1,u=0),
    whereas qfq.js carries the real split (s) and cash dividend (u) table!
    Always inspect qfq.js first, and never early-return on an identity table before checking both.
    """
    if df.empty:
        return df, "none"

    saw_identity: Optional[str] = None
    for kind in ("qfq", "hfq"):
        fdf = _fetch_sina_factor_table(market_sym, kind=kind)
        if fdf is None or fdf.empty:
            continue

        # Case A: Sina fund factor format (s = split ratio, u = cumulative dividend offset)
        if {"s", "u"}.issubset(fdf.columns) and fdf["s"].notna().all() and fdf["u"].notna().all():
            if (fdf["s"] == 1.0).all() and (fdf["u"] == 0.0).all():
                saw_identity = saw_identity or f"sina_{kind}_identity"
                continue
            out = df.copy()
            out["_d"] = out["dt"].dt.normalize().astype("datetime64[ns]")
            sub = fdf[["d", "s", "u"]].copy()
            sub["d"] = sub["d"].astype("datetime64[ns]")
            merged = pd.merge_asof(out, sub, left_on="_d", right_on="d", direction="backward")
            s_arr = merged["s"].fillna(1.0).replace(0.0, 1.0).values.astype(float)
            u_arr = merged["u"].fillna(0.0).values.astype(float)
            raw_c = out["close"].values.astype(float)
            mult = [1.0] * len(out)
            cum_m = 1.0
            for i in range(1, len(out)):
                if abs(s_arr[i] - s_arr[i - 1]) > 1e-9 or abs(u_arr[i] - u_arr[i - 1]) > 1e-9:
                    prev_raw = raw_c[i - 1]
                    if prev_raw > 0:
                        if kind == "hfq":
                            p_ex = (prev_raw * s_arr[i - 1] + u_arr[i - 1] - u_arr[i]) / s_arr[i]
                        else:
                            # P_qfq = P_raw / s - u -> P_ex_raw(i-1) = s_i * (prev_raw / s_{i-1} + u_i - u_{i-1})
                            p_ex = s_arr[i] * (prev_raw / s_arr[i - 1] + u_arr[i] - u_arr[i - 1])
                        if p_ex > 0:
                            step_m = prev_raw / p_ex
                            if 0.20 <= step_m <= 5.0:
                                cum_m *= step_m
                mult[i] = cum_m
            end_m = mult[-1] if mult else 1.0
            if end_m > 0:
                import numpy as np
                m_arr = np.array(mult, dtype=float) / end_m
                for col in ("open", "high", "low", "close"):
                    out[col] = out[col].values * m_arr
                if (out["close"] > 0).all():
                    return out.drop(columns=["_d"]), f"sina_{kind}_fund_mult"

        # Case B: clean multiplicative factor column `f`
        if "f" in fdf.columns and fdf["f"].notna().all():
            if (fdf["f"] == 1.0).all():
                saw_identity = saw_identity or f"sina_{kind}_identity"
                continue
            out = df.copy()
            out["_d"] = out["dt"].dt.normalize().astype("datetime64[ns]")
            sub = fdf[["d", "f"]].copy()
            sub["d"] = sub["d"].astype("datetime64[ns]")
            merged = pd.merge_asof(out, sub, left_on="_d", right_on="d", direction="backward")
            f_val = merged["f"].fillna(1.0).replace(0.0, 1.0).values
            mult = f_val if kind == "hfq" else (1.0 / f_val)
            for col in ("open", "high", "low", "close"):
                out[col] = out[col].values * mult
            if (out["close"] > 0).all():
                return out.drop(columns=["_d"]), f"sina_{kind}_mult"

    return df, (saw_identity or "raw_unadjusted")


def _validate_series(df: pd.DataFrame, start_date: str) -> Tuple[bool, str]:
    if df is None or df.empty:
        return False, "empty"
    sub = df[df["dt"] >= pd.Timestamp(start_date)]
    if len(sub) < 60:
        return False, f"too_short({len(sub)})"
    if (sub["close"] <= 0).any() or (sub["open"] <= 0).any():
        return False, "non_positive_price"
    rets = sub["close"].pct_change().dropna().abs()
    max_jump = float(rets.max()) if not rets.empty else 0.0
    # Unadjusted ETF splits show up as -50% or +100% single-day jumps
    if max_jump > 0.28:
        return False, f"suspect_unadjusted_jump({max_jump:.2%})"
    return True, f"ok(max_1d={max_jump:.2%})"


def fetch_etf_daily_history(
    code: str,
    start_date: str = "2019-06-01",
    end_date: str = "2027-01-05",
    cache_dir: Optional[Path] = None,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """Fetch full daily total-return (multiplicatively adjusted) history for an A-share ETF."""
    import akshare as ak

    clean = code.strip()
    msym = market_prefix(clean)

    if cache_dir is not None:
        cache_dir.mkdir(parents=True, exist_ok=True)
        cpath = cache_dir / f"{clean}_1d.csv"
        mpath = cache_dir / f"{clean}_meta.json"
        if cpath.exists() and mpath.exists():
            import json
            df = pd.read_csv(cpath, parse_dates=["dt"])
            meta = json.loads(mpath.read_text(encoding="utf-8"))
            return df, meta

    errors: List[str] = []
    start_compact = start_date.replace("-", "")
    end_compact = end_date.replace("-", "")

    # 1. Try Sina first (most stable on GitHub Actions overseas runners) + multiplicative total-return adj
    try:
        raw = ak.fund_etf_hist_sina(symbol=msym)
        if raw is not None and not raw.empty:
            df = _normalize_ohlcv(
                raw,
                "date",
                {"open": "open", "high": "high", "low": "low", "close": "close", "volume": "volume"},
            )
            df, adj_mode = _apply_sina_multiplicative_adj(df, msym)
            df = df[(df["dt"] >= pd.Timestamp(start_date)) & (df["dt"] <= pd.Timestamp(end_date))].reset_index(drop=True)
            ok, reason = _validate_series(df, start_date)
            if ok:
                meta = _build_meta(clean, msym, f"akshare.fund_etf_hist_sina({adj_mode})", adj_mode != "raw_unadjusted", df, reason)
                _save_cache(cache_dir, clean, df, meta)
                return df, meta
            errors.append(f"sina({adj_mode}): {reason}")
    except Exception as e:
        errors.append(f"sina: {type(e).__name__}: {e}")

    # 2. Try EastMoney hfq (exact multiplicative total return)
    for attempt in range(2):
        try:
            raw = ak.fund_etf_hist_em(
                symbol=clean,
                period="daily",
                start_date=start_compact,
                end_date=end_compact,
                adjust="hfq",
            )
            if raw is not None and not raw.empty:
                df = _normalize_ohlcv(
                    raw,
                    "日期",
                    {"open": "开盘", "high": "最高", "low": "最低", "close": "收盘", "volume": "成交量"},
                )
                ok, reason = _validate_series(df, start_date)
                if ok:
                    meta = _build_meta(clean, msym, "akshare.fund_etf_hist_em(hfq)", True, df, reason)
                    _save_cache(cache_dir, clean, df, meta)
                    return df, meta
                errors.append(f"em_hfq: {reason}")
        except Exception as e:
            errors.append(f"em_hfq(try{attempt+1}): {type(e).__name__}: {e}")
            time.sleep(1.0)

    # 3. Fallback yfinance auto_adjust=True
    try:
        import yfinance as yf
        yf_sym = f"{clean}.SS" if msym.startswith("sh") else f"{clean}.SZ"
        raw = yf.download(yf_sym, start=start_date, end=end_date, interval="1d", progress=False, auto_adjust=True)
        if raw is not None and not raw.empty:
            if isinstance(raw.columns, pd.MultiIndex):
                raw.columns = [c[0] for c in raw.columns]
            raw = raw.reset_index()
            tcol = "Date" if "Date" in raw.columns else raw.columns[0]
            df = _normalize_ohlcv(
                raw,
                tcol,
                {"open": "Open", "high": "High", "low": "Low", "close": "Close", "volume": "Volume"},
            )
            ok, reason = _validate_series(df, start_date)
            if ok:
                meta = _build_meta(clean, yf_sym, "yfinance(auto_adjust)", True, df, reason)
                _save_cache(cache_dir, clean, df, meta)
                return df, meta
            errors.append(f"yfinance({yf_sym}): {reason}")
    except Exception as e:
        errors.append(f"yfinance: {type(e).__name__}: {e}")

    raise RuntimeError(f"Failed to fetch daily history for ETF {clean}: {' | '.join(errors)}")


def fetch_index_daily_history(
    index_sym: str = BENCHMARK_INDEX_CODE,
    start_date: str = "2019-06-01",
    end_date: str = "2027-01-05",
    cache_dir: Optional[Path] = None,
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """Fetch CSI 300 price index daily OHLCV."""
    import akshare as ak

    if cache_dir is not None:
        cache_dir.mkdir(parents=True, exist_ok=True)
        cpath = cache_dir / f"{index_sym}_1d.csv"
        mpath = cache_dir / f"{index_sym}_meta.json"
        if cpath.exists() and mpath.exists():
            import json
            df = pd.read_csv(cpath, parse_dates=["dt"])
            meta = json.loads(mpath.read_text(encoding="utf-8"))
            return df, meta

    errors: List[str] = []
    idx_candidates = []
    if hasattr(ak, "index_zh_daily_sina"):
        idx_candidates.append(("akshare.index_zh_daily_sina", lambda: ak.index_zh_daily_sina(symbol=index_sym)))
    if hasattr(ak, "stock_zh_index_daily"):
        idx_candidates.append(("akshare.stock_zh_index_daily", lambda: ak.stock_zh_index_daily(symbol=index_sym)))
    if hasattr(ak, "index_zh_daily_em"):
        idx_candidates.append(("akshare.index_zh_daily_em", lambda: ak.index_zh_daily_em(symbol=index_sym)))

    for label, fn in idx_candidates:
        try:
            raw = fn()
            if raw is not None and not raw.empty:
                tcol = "date" if "date" in raw.columns else ("日期" if "日期" in raw.columns else raw.columns[0])
                cmap = (
                    {"open": "open", "high": "high", "low": "low", "close": "close", "volume": "volume"}
                    if "close" in raw.columns
                    else {"open": "开盘", "high": "最高", "low": "最低", "close": "收盘", "volume": "成交量"}
                )
                df = _normalize_ohlcv(raw, tcol, cmap)
                df = df[(df["dt"] >= pd.Timestamp(start_date)) & (df["dt"] <= pd.Timestamp(end_date))].reset_index(drop=True)
                ok, reason = _validate_series(df, start_date)
                if ok:
                    meta = _build_meta(index_sym, index_sym, label, False, df, reason)
                    _save_cache(cache_dir, index_sym, df, meta)
                    return df, meta
                errors.append(f"{label}: {reason}")
        except Exception as e:
            errors.append(f"{label}: {type(e).__name__}: {e}")

    # Fallback yfinance 000300.SS
    try:
        import yfinance as yf
        raw = yf.download("000300.SS", start=start_date, end=end_date, interval="1d", progress=False, auto_adjust=False)
        if raw is not None and not raw.empty:
            if isinstance(raw.columns, pd.MultiIndex):
                raw.columns = [c[0] for c in raw.columns]
            raw = raw.reset_index()
            tcol = "Date" if "Date" in raw.columns else raw.columns[0]
            df = _normalize_ohlcv(
                raw,
                tcol,
                {"open": "Open", "high": "High", "low": "Low", "close": "Close", "volume": "Volume"},
            )
            ok, reason = _validate_series(df, start_date)
            if ok:
                meta = _build_meta(index_sym, "000300.SS", "yfinance", False, df, reason)
                _save_cache(cache_dir, index_sym, df, meta)
                return df, meta
            errors.append(f"yfinance(000300.SS): {reason}")
    except Exception as e:
        errors.append(f"yfinance: {type(e).__name__}: {e}")

    raise RuntimeError(f"Failed to fetch index {index_sym}: {' | '.join(errors)}")


def _build_meta(clean: str, sym: str, source: str, adjusted: bool, df: pd.DataFrame, note: str) -> Dict[str, Any]:
    return {
        "code": clean,
        "symbol": sym,
        "source": source,
        "adjusted": adjusted,
        "first_date": str(df["dt"].iloc[0].date()),
        "last_date": str(df["dt"].iloc[-1].date()),
        "bars": int(len(df)),
        "validation": note,
    }


def _save_cache(cache_dir: Optional[Path], key: str, df: pd.DataFrame, meta: Dict[str, Any]) -> None:
    if cache_dir is None:
        return
    import json
    df.to_csv(cache_dir / f"{key}_1d.csv", index=False)
    (cache_dir / f"{key}_meta.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")


def list_all_etf_codes() -> List[Tuple[str, str]]:
    seen = set()
    out: List[Tuple[str, str]] = []
    for t in THEMES:
        for code, name in t.etfs:
            if code not in seen:
                seen.add(code)
                out.append((code, name))
    if BENCHMARK_ETF_CODE not in seen:
        out.append((BENCHMARK_ETF_CODE, BENCHMARK_ETF_NAME))
    return out
