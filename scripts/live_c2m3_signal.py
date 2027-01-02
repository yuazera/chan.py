#!/usr/bin/env python3
"""Production Live Signal & WeChat Push Engine: C2 + M3(0.06) on V3_Clean + Reverse Repo.

Designed for A-share late-session workflow (CST):
  - 14:53-14:55  `--mode intraday --notify`: Tencent batch snapshot (EM fallback),
                 computes exact causal C2 + M3(0.06) signals, pushes WeChat ONLY if actionable.
                 Does NOT overwrite EOD CSV cache or EOD state.
  - 14:55-14:57  Execute sells first (proceeds immediately reusable for ETFs), then buys.
  - 14:57-15:25  Lend idle cash (>= min_idle_weight) via 1-day Reverse Repo (GC001 204001 / R-001 131810).
  - 15:15        `--mode eod`: fetches finalized EOD bars via Sina qfq-mult sequentially,
                 advances & commits `state/c2m3_live_state.json`.

Zero hardcoded secrets. Read push credentials strictly from environment variables:
  SERVERCHAN_SENDKEY / PUSHPLUS_TOKEN / WECOM_WEBHOOK / FEISHU_WEBHOOK (+ FEISHU_SECRET)
Optional capital sizing:
  ETF_CAPITAL (or --capital)
"""

from __future__ import annotations

import argparse
import base64
import faulthandler
import hashlib
import hmac
import json
import os
import re
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

faulthandler.enable()

os.environ.setdefault("OPENBLAS_NUM_THREADS", "1")
os.environ.setdefault("OMP_NUM_THREADS", "1")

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
from etf_c1c2_acceptance_and_v3_pool import compute_cont_sig_p  # noqa: E402
from etf_chan_fusion_backtest import START_DATE, _backward_adjust  # noqa: E402
from etf_continuous_env_study import build_comp_with_latch_mats  # noqa: E402
from etf_overfit_forensics import assemble_world, extend_superset  # noqa: E402
from etf_pool_audit_and_v2_study import precompute_superset  # noqa: E402
from theme_universe import _apply_sina_multiplicative_adj, market_prefix  # noqa: E402

CST = timezone(timedelta(hours=8))
CSV_COLS = ["date", "code", "open", "high", "low", "close", "vol", "amount", "pct_chg"]
ZS_LABEL = {1: "中枢上", 0: "中枢内", -1: "中枢下", 2: "无中枢"}
MODE_CN = {"prod": "常规连续", "growth": "成长进攻", "defense": "D6防御", "cash": "M9a2空仓"}


# ---------------------------------------------------------------------------
# Authoritative 3-Tier Trading Calendar
# ---------------------------------------------------------------------------

def _extend_weekdays(cal: List[str], target_end: str) -> List[str]:
    out = list(cal)
    last = pd.Timestamp(out[-1]) if out else pd.Timestamp("2020-01-01")
    end_ts = pd.Timestamp(target_end)
    while last < end_ts:
        last += pd.Timedelta(days=1)
        if last.weekday() < 5:
            out.append(last.strftime("%Y-%m-%d"))
    # Always append at least 5 extra weekday slots for next_td / repo_interest_days safety
    extra = 0
    while extra < 5:
        last += pd.Timedelta(days=1)
        if last.weekday() < 5:
            out.append(last.strftime("%Y-%m-%d"))
            extra += 1
    return out


def load_trading_calendar(
    cal_cache_path: Path,
    bootstrap_snapshot: Optional[Path],
    signal_date: str,
    skip_fetch: bool = False,
) -> Tuple[List[str], str]:
    cal: List[str] = []
    src = "none"
    sig_yr = signal_date[:4]

    if cal_cache_path.exists():
        try:
            obj = json.loads(cal_cache_path.read_text(encoding="utf-8"))
            cached = [str(d) for d in obj.get("dates", [])]
            if cached and cached[-1] >= f"{sig_yr}-12-31":
                cal = sorted(set(cached))
                src = obj.get("source", "cache")
        except Exception:
            pass

    if not cal and not skip_fetch:
        try:
            import akshare as ak  # type: ignore

            cal_fn = getattr(ak, "calendar_trade_date_hist_sina", None) or getattr(ak, "tool_trade_date_hist_sina")
            raw = cal_fn()
            if raw is not None and not raw.empty:
                col = "trade_date" if "trade_date" in raw.columns else raw.columns[0]
                ds = sorted({pd.to_datetime(x).strftime("%Y-%m-%d") for x in raw[col].dropna()})
                if len(ds) >= 500:
                    cal = ds
                    src = "sina_calendar"
                    cal_cache_path.parent.mkdir(parents=True, exist_ok=True)
                    cal_cache_path.write_text(
                        json.dumps({"source": src, "updated_at": datetime.now(CST).isoformat(), "dates": cal}, ensure_ascii=False),
                        encoding="utf-8",
                    )
        except Exception as exc:
            print(f"WARN  Sina trading calendar failed: {exc}", file=sys.stderr, flush=True)

    if not cal and bootstrap_snapshot and bootstrap_snapshot.exists():
        try:
            with tarfile.open(bootstrap_snapshot, "r:gz") as tf:
                member = tf.extractfile("data/processed/exchange_trading_calendar.csv")
                if member is not None:
                    cdf = pd.read_csv(member)
                    cal = sorted({str(d) for d in cdf.loc[cdf.is_trading_day.eq(1), "calendar_date"]})
                    src = "snapshot_calendar"
        except Exception as exc:
            print(f"WARN  Snapshot calendar load failed: {exc}", file=sys.stderr, flush=True)

    if not cal:
        cur = pd.Timestamp("2015-01-01")
        end_t = pd.Timestamp(f"{int(sig_yr) + 1}-01-31")
        while cur <= end_t:
            if cur.weekday() < 5:
                cal.append(cur.strftime("%Y-%m-%d"))
            cur += pd.Timedelta(days=1)
        src = "weekday_fallback"

    if cal[-1] <= signal_date:
        cal = _extend_weekdays(cal, signal_date)
    else:
        cal = _extend_weekdays(cal, cal[-1])
    return cal, src


def repo_settlement_info(signal_date: str, calendar: List[str]) -> Tuple[str, int]:
    """Compute next trading day and exact A-share 1-day reverse repo interest days.

    In A-share 1-day reverse repo (GC001/R-001):
      - Lend on T -> settle T+1 -> cash available T+2
      - Interest days = (T+2 - T+1).days (Thu -> 3 days over Fri/Sat/Sun; Fri -> 1 day!)
    """
    if signal_date in calendar:
        k = calendar.index(signal_date)
    else:
        k = int(np.searchsorted(calendar, signal_date, side="left")) - 1
    next_td = calendar[k + 1] if 0 <= k + 1 < len(calendar) else signal_date
    if 0 <= k + 2 < len(calendar):
        int_days = max(1, int((pd.Timestamp(calendar[k + 2]) - pd.Timestamp(calendar[k + 1])).days))
    else:
        int_days = 1
    return next_td, int_days


# ---------------------------------------------------------------------------
# Data Fetching & Cache Management (Strictly Sequential Akshare)
# ---------------------------------------------------------------------------

def _fetch_one_sina_full(code: str, end_date: str) -> Tuple[Optional[pd.DataFrame], str]:
    import akshare as ak  # type: ignore

    msym = market_prefix(code)
    for attempt in range(2):
        try:
            sraw = ak.fund_etf_hist_sina(symbol=msym)
            if sraw is not None and not sraw.empty:
                sdf = pd.DataFrame()
                sdf["dt"] = pd.to_datetime(sraw["date"], errors="coerce")
                for k in ("open", "high", "low", "close"):
                    sdf[k] = pd.to_numeric(sraw[k], errors="coerce")
                sdf["vol"] = pd.to_numeric(sraw["volume"], errors="coerce").fillna(0.0) if "volume" in sraw.columns else 0.0
                if "amount" in sraw.columns:
                    amt_s = pd.to_numeric(sraw["amount"], errors="coerce")
                    sdf["amount"] = amt_s.where(amt_s.notna() & (amt_s > 0), sdf["close"] * sdf["vol"])
                else:
                    sdf["amount"] = sdf["close"] * sdf["vol"]
                sdf = sdf.dropna(subset=["dt", "open", "high", "low", "close"])
                sdf = sdf[sdf["close"] > 0].sort_values("dt").drop_duplicates("dt", keep="last").reset_index(drop=True)
                if not sdf.empty:
                    adj_df, adj_mode = _apply_sina_multiplicative_adj(
                        sdf[["dt", "open", "high", "low", "close"]].assign(volume=sdf["vol"]), msym
                    )
                    out = pd.DataFrame({
                        "date": sdf["dt"].dt.strftime("%Y-%m-%d"),
                        "code": code,
                        "open": sdf["open"].astype(float),
                        "high": sdf["high"].astype(float),
                        "low": sdf["low"].astype(float),
                        "close": sdf["close"].astype(float),
                        "vol": sdf["vol"].astype(float),
                        "amount": sdf["amount"].astype(float),
                        "pct_chg": adj_df["close"].pct_change() * 100.0,
                    })
                    out = out[out["date"] <= end_date].reset_index(drop=True)
                    if not out.empty:
                        return out[CSV_COLS], f"sina({adj_mode})"
        except Exception:
            time.sleep(0.5 * (attempt + 1))

    # Fallback: Eastmoney unadjusted
    try:
        eraw = ak.fund_etf_hist_em(
            symbol=code, period="daily", start_date="20150101", end_date=end_date.replace("-", ""), adjust=""
        )
        if eraw is not None and not eraw.empty:
            out = pd.DataFrame({
                "date": pd.to_datetime(eraw["日期"], errors="coerce").dt.strftime("%Y-%m-%d"),
                "code": code,
                "open": pd.to_numeric(eraw["开盘"], errors="coerce"),
                "high": pd.to_numeric(eraw["最高"], errors="coerce"),
                "low": pd.to_numeric(eraw["最低"], errors="coerce"),
                "close": pd.to_numeric(eraw["收盘"], errors="coerce"),
                "vol": pd.to_numeric(eraw["成交量"], errors="coerce").fillna(0.0) * 100.0,
                "amount": pd.to_numeric(eraw["成交额"], errors="coerce").fillna(0.0),
                "pct_chg": pd.to_numeric(eraw["涨跌幅"], errors="coerce"),
            })
            out = out.dropna(subset=["date", "open", "high", "low", "close"])
            out = out[(out["close"] > 0) & (out["date"] <= end_date)].sort_values("date").drop_duplicates("date", keep="last").reset_index(drop=True)
            if not out.empty:
                return out[CSV_COLS], "eastmoney(raw)"
    except Exception:
        pass
    return None, "failed"


def _fetch_realtime_tencent(codes: Set[str], signal_date: str) -> Dict[str, Dict[str, Any]]:
    symbols = ",".join(market_prefix(c) for c in sorted(codes))
    req = urllib.request.Request(f"https://qt.gtimg.cn/q={symbols}", headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=20) as resp:
        text = resp.read().decode("gbk", errors="ignore")
    out: Dict[str, Dict[str, Any]] = {}
    for line in text.split(";"):
        if '="' not in line:
            continue
        vals = line.split('="', 1)[1].rstrip('\r\n"').split("~")
        if len(vals) < 38 or vals[2] not in codes:
            continue
        try:
            close = float(vals[3])
            pre_close = float(vals[4])
            op = float(vals[5])
            hi = float(vals[33])
            lo = float(vals[34])
            vol = float(vals[36]) * 100.0
            amt = float(vals[37]) * 10_000.0
        except (ValueError, IndexError):
            continue
        if close <= 0 or pre_close <= 0:
            continue
        out[vals[2]] = {
            "date": signal_date,
            "code": vals[2],
            "open": op if op > 0 else close,
            "high": hi if hi > 0 else max(op, close),
            "low": lo if lo > 0 else min(op, close),
            "close": close,
            "vol": vol,
            "amount": amt,
            "pct_chg": (close / pre_close - 1.0) * 100.0,
        }
    return out


def _fetch_realtime_em(codes: Set[str], signal_date: str) -> Dict[str, Dict[str, Any]]:
    import akshare as ak  # type: ignore

    raw = ak.fund_etf_spot_em()
    if raw is None or raw.empty:
        return {}
    out: Dict[str, Dict[str, Any]] = {}
    for _, r in raw.iterrows():
        c = str(r.get("代码", "")).zfill(6)
        if c not in codes:
            continue
        try:
            close = float(r["最新价"])
            pre_c = float(r["昨收"])
            if not (close > 0 and pre_c > 0):
                continue
            out[c] = {
                "date": signal_date,
                "code": c,
                "open": float(r.get("今开") or close),
                "high": float(r.get("最高") or close),
                "low": float(r.get("最低") or close),
                "close": close,
                "vol": float(r.get("成交量") or 0.0) * 100.0,
                "amount": float(r.get("成交额") or 0.0),
                "pct_chg": float(r.get("涨跌幅") if pd.notna(r.get("涨跌幅")) else (close / pre_c - 1.0) * 100.0),
            }
        except Exception:
            continue
    return out


def ensure_and_load_cache(
    codes: List[str],
    cache_dir: Path,
    bootstrap_snapshot: Optional[Path],
    mode: str,
    signal_date: str,
    skip_fetch: bool,
    prev_td: Optional[str] = None,
    force_refresh_eod: bool = False,
) -> Tuple[Dict[str, pd.DataFrame], Dict[str, Any]]:
    cache_dir.mkdir(parents=True, exist_ok=True)
    missing = [c for c in codes if not (cache_dir / f"{c}.csv").exists()]

    # Bootstrap from read-only snapshot if cache incomplete
    if missing and bootstrap_snapshot and bootstrap_snapshot.exists():
        print(f"[Cache] Bootstrapping {len(missing)} missing ETFs from {bootstrap_snapshot}...", flush=True)
        want = set(missing)
        frames = []
        with tarfile.open(bootstrap_snapshot, "r:gz") as tf:
            names = set(tf.getnames())
            for yr in range(2015, 2028):
                mem = f"data/processed/etf/etf_{yr}_ohlcva.csv"
                if mem not in names:
                    continue
                df = pd.read_csv(tf.extractfile(mem), dtype={"code": str})
                sub = df[df["code"].isin(want)].copy()
                if not sub.empty:
                    if "pct_chg" not in sub.columns:
                        sub["pct_chg"] = np.nan
                    frames.append(sub[CSV_COLS])
        if frames:
            comb = pd.concat(frames, ignore_index=True).sort_values(["code", "date"]).drop_duplicates(["code", "date"], keep="last")
            for c, grp in comb.groupby("code"):
                grp[CSV_COLS].to_csv(cache_dir / f"{c}.csv", index=False)

    # Fetch any still-missing codes sequentially from Sina
    still_missing = [c for c in codes if not (cache_dir / f"{c}.csv").exists()]
    if still_missing and not skip_fetch:
        print(f"[Cache] Fetching {len(still_missing)} non-snapshot ETFs sequentially via Sina...", flush=True)
        for c in still_missing:
            df, src = _fetch_one_sina_full(c, signal_date)
            if df is not None and not df.empty:
                df.to_csv(cache_dir / f"{c}.csv", index=False)
                print(f"  OK {c} ({df['date'].min()}..{df['date'].max()}) via {src}", flush=True)
            else:
                print(f"  WARN {c} fetch failed", file=sys.stderr, flush=True)
            time.sleep(0.10)

    # EOD refresh (sequential Sina, updates CSV on disk; skips when already current)
    eod_src_cnt: Dict[str, int] = {}
    if mode == "eod" and not skip_fetch:
        print(f"[EOD] Refreshing {len(codes)} ETFs sequentially through {signal_date} (force={force_refresh_eod})...", flush=True)
        last_src = "cached_current"
        for idx, c in enumerate(codes, 1):
            p = cache_dir / f"{c}.csv"
            old: Optional[pd.DataFrame] = None
            old_max = ""
            if p.exists():
                old = pd.read_csv(p, dtype={"code": str})
                if not old.empty:
                    old["date"] = old["date"].astype(str)
                    old_max = str(old["date"].max())
            if (not force_refresh_eod) and old_max >= signal_date:
                eod_src_cnt["cached_current"] = eod_src_cnt.get("cached_current", 0) + 1
                last_src = "cached_current"
                if idx % 16 == 0 or idx == len(codes):
                    print(f"  [{idx:2d}/{len(codes)}] checked (last={last_src})", flush=True)
                continue

            df_new, src = _fetch_one_sina_full(c, signal_date)
            last_src = src
            if df_new is not None and not df_new.empty:
                if old is not None and old_max:
                    if force_refresh_eod and old_max >= signal_date:
                        keep_old = old[old["date"] < signal_date][CSV_COLS]
                        add = df_new[df_new["date"] >= signal_date][CSV_COLS]
                        merged = pd.concat([keep_old, add], ignore_index=True)
                        merged = merged.sort_values("date").drop_duplicates("date", keep="last")
                        merged.to_csv(p, index=False)
                    else:
                        add = df_new[df_new["date"] > old_max][CSV_COLS]
                        if not add.empty:
                            merged = pd.concat([old[CSV_COLS], add], ignore_index=True)
                            merged = merged.sort_values("date").drop_duplicates("date", keep="last")
                            merged.to_csv(p, index=False)
                else:
                    df_new.to_csv(p, index=False)
                eod_src_cnt[src] = eod_src_cnt.get(src, 0) + 1
            if idx % 16 == 0 or idx == len(codes):
                print(f"  [{idx:2d}/{len(codes)}] refreshed (last={last_src})", flush=True)
            time.sleep(0.08)

    # Load all cached CSVs up to signal_date (intraday strictly < signal_date)
    raw_frames: Dict[str, pd.DataFrame] = {}
    for c in codes:
        p = cache_dir / f"{c}.csv"
        if not p.exists():
            continue
        df = pd.read_csv(p, dtype={"code": str})
        df["date"] = df["date"].astype(str)
        if mode == "intraday":
            df = df[df["date"] < signal_date]
        else:
            df = df[df["date"] <= signal_date]
        df = df.sort_values("date").drop_duplicates("date", keep="last").reset_index(drop=True)
        if not df.empty:
            raw_frames[c] = df[CSV_COLS]

    # Intraday auto-catchup up to prev_td IN MEMORY ONLY (never mutates EOD CSVs!)
    catchup_cnt = 0
    if mode == "intraday" and not skip_fetch and prev_td:
        lagging = [c for c in codes if (c not in raw_frames) or (str(raw_frames[c]["date"].max()) < prev_td)]
        if lagging:
            print(f"[Intraday] Catching up {len(lagging)} lagging ETFs in memory through {prev_td}...", flush=True)
            for c in lagging:
                df_new, src = _fetch_one_sina_full(c, prev_td)
                if df_new is not None and not df_new.empty:
                    df_sub = df_new[df_new["date"] <= prev_td][CSV_COLS]
                    if c in raw_frames and not raw_frames[c].empty:
                        old_max = str(raw_frames[c]["date"].max())
                        add = df_sub[df_sub["date"] > old_max]
                        if not add.empty:
                            merged = pd.concat([raw_frames[c], add], ignore_index=True)
                            raw_frames[c] = merged.sort_values("date").drop_duplicates("date", keep="last").reset_index(drop=True)
                            catchup_cnt += 1
                    elif not df_sub.empty:
                        raw_frames[c] = df_sub.sort_values("date").drop_duplicates("date", keep="last").reset_index(drop=True)
                        catchup_cnt += 1
                time.sleep(0.08)

    # Intraday live snapshot appended IN MEMORY ONLY (never mutates EOD CSVs!)
    rt_source = "eod_cache"
    if mode == "intraday" and not skip_fetch:
        code_set = set(codes)
        rt_map: Dict[str, Dict[str, Any]] = {}
        try:
            rt_map = _fetch_realtime_tencent(code_set, signal_date)
            rt_source = "tencent_rt"
        except Exception as exc:
            print(f"WARN  Tencent RT failed ({exc}), falling back to Eastmoney...", file=sys.stderr, flush=True)
            try:
                rt_map = _fetch_realtime_em(code_set, signal_date)
                rt_source = "eastmoney_rt"
            except Exception as exc2:
                raise RuntimeError(f"Both Tencent & Eastmoney RT failed: {exc} | {exc2}")
        for c, row in rt_map.items():
            if c in raw_frames:
                raw_frames[c] = pd.concat([raw_frames[c], pd.DataFrame([row])[CSV_COLS]], ignore_index=True)
            else:
                raw_frames[c] = pd.DataFrame([row])[CSV_COLS]
    elif mode == "eod" and not skip_fetch:
        rt_source = ",".join(f"{k}:{v}" for k, v in sorted(eod_src_cnt.items())) or "eod_cache"

    # Forward-adjust via _backward_adjust (exact parity with backtest)
    prices: Dict[str, pd.DataFrame] = {}
    fresh_c, stale_c, miss_c = 0, 0, 0
    for c in codes:
        df = raw_frames.get(c)
        if df is None or df.empty:
            miss_c += 1
            continue
        last_d = str(df["date"].max())
        if last_d == signal_date:
            fresh_c += 1
        else:
            stale_c += 1
        df_a = df.copy()
        df_a["date"] = pd.to_datetime(df_a["date"])
        prices[c] = _backward_adjust(df_a.set_index("date").sort_index())

    dq = {
        "source": rt_source,
        "total": len(codes),
        "fresh_count": fresh_c,
        "stale_count": stale_c,
        "missing_count": miss_c,
    }
    return prices, dq


# ---------------------------------------------------------------------------
# Signal Selection & Historical Replay State Bootstrap
# ---------------------------------------------------------------------------

def _select_c2m3_target(
    i: int,
    world: Dict[str, Any],
    cs: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    w_chan: float,
    top_n: int,
) -> Dict[str, float]:
    mode = cs["modes_wide"][i]
    if mode == "cash":
        return {}
    codes = world["codes"]
    fv = world["first_valid"]
    pit = world["pit"]
    sleeve_mask = world["sleeve_mask"]
    e = world["ewm_rank"][i]
    d = world["def_rank"][i]
    cscore = chan["chan_score"][i]
    eligible = (fv >= 0) & (i >= fv + pit)

    if mode == "growth":
        score = e.copy()
        eligible = eligible & (~sleeve_mask) & np.isfinite(e)
        k_lim = top_n
    elif mode == "defense":
        score = d.copy()
        eligible = eligible & sleeve_mask & np.isfinite(d)
        k_lim = 3
    else:
        blend = float(cs["exp_c"][i])
        score = blend * e + (1.0 - blend) * d
        eligible = eligible & np.isfinite(e) & np.isfinite(d)
        k_lim = top_n

    if w_chan > 0.0 and mode in ("prod", "growth"):
        score = score + w_chan * cscore

    cand = np.flatnonzero(eligible & np.isfinite(score))
    if len(cand) == 0:
        return {}
    order = cand[np.argsort(-score[cand], kind="mergesort")][:k_lim]
    w_each = 1.0 / len(order)
    res = {codes[int(j)]: w_each for j in order}
    if mode != "defense":
        hs = float(cs["heat_scale"][i])
        res = {c: wt * hs for c, wt in res.items()}
    return res


def replay_state_until(
    world: Dict[str, Any],
    cs: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    c2_cfg: dict,
    end_excl_idx: int,
    calendar: Optional[List[str]] = None,
) -> Dict[str, Any]:
    dates = world["dates"]
    codes = world["codes"]
    close = world["close"]
    low = world["low"]
    weekly = world["weekly"]
    modes = cs["modes_wide"]
    ci = {c: j for j, c in enumerate(codes)}
    w_chan = float(c2_cfg["w_chan"])
    top_n = int(c2_cfg["top_n"])
    stop_pct = float(c2_cfg["stop_pct"])
    cd_days = int(c2_cfg["stop_cooldown_days"])

    s_idx = int(np.searchsorted(dates, START_DATE, side="left"))
    prev_w: Dict[str, float] = {}
    peaks: Dict[str, float] = {}
    cooldown_idx: Dict[str, int] = {}
    prev_mode = "prod"
    ever = False

    for i in range(s_idx, end_excl_idx):
        mode = modes[i]
        cash_on = (mode == "cash")
        prev_cash_on = (i > s_idx and prev_mode == "cash")
        due = bool(weekly[i]) or (i == s_idx) or (prev_cash_on and not cash_on)
        if due:
            t = _select_c2m3_target(i, world, cs, chan, w_chan, top_n)
            t = {c: wt for c, wt in t.items() if i >= cooldown_idx.get(c, -1)}
        else:
            t = dict(prev_w)
        if cash_on:
            t = {}
        if due:
            peaks = {c: v for c, v in peaks.items() if c in t}
            for c in t:
                cl = close[i, ci[c]]
                if np.isfinite(cl):
                    peaks[c] = max(peaks.get(c, cl), cl)
        exits = []
        for c in list(t):
            j = ci[c]
            cl = close[i, j]
            if np.isfinite(cl):
                peaks[c] = max(peaks.get(c, cl), cl)
            pk = peaks.get(c)
            lo = low[i, j]
            if c in prev_w and pk is not None and np.isfinite(lo) and lo < pk * (1.0 - stop_pct):
                exits.append(c)
        for c in exits:
            t.pop(c, None)
            peaks.pop(c, None)
            cooldown_idx[c] = i + cd_days
        peaks = {c: v for c, v in peaks.items() if c in t}
        if t:
            ever = True
        prev_w = dict(t)
        prev_mode = mode

    # Convert cooldown indices to YYYY-MM-DD dates (resilient across restarts & past live edge)
    cd_dates: Dict[str, str] = {}
    base_d = dates[end_excl_idx - 1] if end_excl_idx > 0 else dates[0]
    cal_pos = {d: k for k, d in enumerate(calendar)} if calendar else {}
    for c, ci_idx in cooldown_idx.items():
        if ci_idx >= end_excl_idx:
            if ci_idx < len(dates):
                cd_dates[c] = dates[ci_idx]
            elif calendar and base_d in cal_pos:
                target_k = cal_pos[base_d] + (ci_idx - (end_excl_idx - 1))
                cd_dates[c] = calendar[min(target_k, len(calendar) - 1)]
            else:
                cd_dates[c] = dates[-1]
    return {
        "last_eod_date": dates[end_excl_idx - 1] if end_excl_idx > 0 else "",
        "prev_weights": prev_w,
        "peaks": peaks,
        "cooldown_until": cd_dates,
        "prev_mode": prev_mode,
        "ever": ever,
    }


# ---------------------------------------------------------------------------
# Notification Formatting & Multi-Channel Push (Zero Hardcoded Secrets)
# ---------------------------------------------------------------------------

def has_action(payload: Dict[str, Any]) -> bool:
    reg = payload.get("regime") or {}
    if reg.get("cash_switch") or reg.get("cash_recover"):
        return True
    if payload.get("stop_exits"):
        return True
    trades = payload.get("trades") or {}
    return any(trades.get(k) for k in ("sell", "buy", "adjust"))


def compute_structural_levels(
    code: str,
    df_price: pd.DataFrame,
    signal_date: str,
    px: float,
    atr14_pct: float,
) -> Dict[str, Any]:
    """Compute causal Chan structural overhead resistance (ZD/ZG/GG/bi high) for one held ETF."""
    if df_price is None or df_price.empty or not (np.isfinite(px) and px > 0.0):
        fallback = round(px * 1.04, 4) if (np.isfinite(px) and px > 0.0) else None
        return {"resistance_price": fallback, "resistance_label": "新高参考", "zs_low": None, "zs_high": None}

    df_sub = df_price[(df_price.index >= pd.Timestamp("2020-01-01")) & (df_price.index <= pd.Timestamp(signal_date))]
    if df_sub.empty:
        return {"resistance_price": round(px * 1.04, 4), "resistance_label": "新高参考", "zs_low": None, "zs_high": None}

    conf = CChanConfig({
        "trigger_step": True,
        "bi_strict": True,
        "print_warning": False,
        "zs_combine": True,
    })
    chan = CChan(code=code, data_src=DATA_SRC.CSV, lv_list=[KL_TYPE.K_DAY], config=conf)
    for idx, (dt, row) in enumerate(df_sub.iterrows()):
        o = float(row["open"])
        c = float(row["close"])
        h = max(float(row["high"]), o, c)
        l = min(float(row["low"]), o, c)
        v = float(row["vol"]) if ("vol" in df_sub.columns and np.isfinite(row["vol"])) else 0.0
        klu = CKLine_Unit(
            {
                DATA_FIELD.FIELD_TIME: CTime(dt.year, dt.month, dt.day, 0, 0, auto=True),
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

    kd = chan.kl_datas[KL_TYPE.K_DAY]
    zs_list = kd.zs_list
    bi_list = kd.bi_list
    zs_low: Optional[float] = None
    zs_high: Optional[float] = None
    candidates: List[Tuple[float, str]] = []
    thr = px * 1.005

    if zs_list:
        zs_low = float(zs_list[-1].low)
        zs_high = float(zs_list[-1].high)
        for z in zs_list[-3:]:
            for val, lbl in ((float(z.low), "中枢ZD"), (float(z.high), "中枢ZG"), (float(z.peak_high), "中枢GG")):
                if np.isfinite(val) and val > thr:
                    candidates.append((val, lbl))

    for b in bi_list[-12:]:
        try:
            bh = float(b._high())
            if np.isfinite(bh) and bh > thr:
                candidates.append((bh, "前笔高"))
        except Exception:
            continue

    if candidates:
        res_px, res_lbl = min(candidates, key=lambda x: x[0])
    else:
        hi250 = float(df_sub["high"].tail(250).max())
        if np.isfinite(hi250) and hi250 > thr:
            res_px, res_lbl = hi250, "年高"
        else:
            step = px * atr14_pct if (np.isfinite(atr14_pct) and atr14_pct > 0.0) else px * 0.02
            res_px, res_lbl = px + 2.0 * step, "新高参考"

    return {
        "resistance_price": round(float(res_px), 4),
        "resistance_label": res_lbl,
        "zs_low": round(zs_low, 4) if (zs_low is not None and np.isfinite(zs_low)) else None,
        "zs_high": round(zs_high, 4) if (zs_high is not None and np.isfinite(zs_high)) else None,
    }


def _event_summary(payload: Dict[str, Any]) -> Tuple[str, str]:
    sig_d = payload["signal_date"]
    reg = payload.get("regime") or {}
    trades = payload.get("trades") or {}
    if payload.get("stop_exits"):
        return "⚠️ 触发止损", f"ETF止损 {sig_d}"
    if reg.get("cash_switch"):
        return "⚠️ 风控空仓", f"ETF空仓 {sig_d}"
    if reg.get("cash_recover"):
        return "空仓恢复建仓", f"ETF建仓 {sig_d}"
    if trades.get("sell") or trades.get("buy"):
        return "调仓换股", f"ETF调仓 {sig_d}"
    if trades.get("adjust"):
        return "仓位调整", f"ETF调仓 {sig_d}"
    return "无交易", f"ETF持仓 {sig_d}"


def build_wechat_markdown(payload: Dict[str, Any]) -> str:
    tag, title = _event_summary(payload)
    action = has_action(payload)
    cap = float(payload.get("capital_cny") or 0.0)
    trades = payload.get("trades") or {}
    repo = payload["reverse_repo_plan"]
    inv = sum(payload["target_weights"].values())
    idle = float(repo["idle_weight"])
    days = int(repo.get("interest_days") or 1)
    day_txt = f"⭐计息{days}天" if days >= 2 else "计息1天"

    lines = [f"**{title}**（{tag}）"]

    if action:
        sell_parts: List[str] = []
        buy_parts: List[str] = []

        for it in trades.get("sell") or []:
            nm = it["name"]
            amt_s = f" ≈¥{it['delta_cny']:,.0f}" if (cap > 0 and it.get("delta_cny")) else ""
            reason = "5%止损清仓" if it.get("stop_exit") else "清仓"
            sell_parts.append(f"`{it['code']}` {nm}（{reason}）{amt_s}")
        for it in trades.get("adjust") or []:
            amt_s = f" ≈¥{it['delta_cny']:,.0f}" if (cap > 0 and it.get("delta_cny")) else ""
            if float(it["delta_weight"]) < 0:
                sell_parts.append(f"`{it['code']}` {it['name']}（减至`{it['weight']:.1%}`）{amt_s}")
            else:
                buy_parts.append(f"`{it['code']}` {it['name']}（加至`{it['weight']:.1%}`）{amt_s}")
        for it in trades.get("buy") or []:
            amt_s = f" ≈¥{it['delta_cny']:,.0f}" if (cap > 0 and it.get("delta_cny")) else ""
            buy_parts.append(f"`{it['code']}` {it['name']} `{it['weight']:.1%}`{amt_s}")

        lines += ["", "**一、操作顺序（14:55先卖后买）**"]
        if sell_parts:
            lines.append("- **先卖**：" + "、".join(sell_parts))
        if buy_parts:
            lines.append("- **再买**：" + "、".join(buy_parts))
        if repo["enabled"]:
            r_amt = f" ≈¥{repo['amount_cny']:,.0f}" if (cap > 0 and repo.get("amount_cny")) else ""
            lines.append(
                f"- **逆回购**：`{idle:.1%}`{r_amt} → `{repo['sh_code']}`/`{repo['sz_code']}`（{repo['window_cst']}，{day_txt}）"
            )

    idle_lbl = "逆回购" if repo["enabled"] else "现金"
    lines += ["", f"**二、目标仓位（权益 {inv:.1%} + {idle_lbl} {idle:.1%}）**"]
    chans = payload.get("chan_details") or {}
    exits = payload.get("exit_levels") or {}
    for c, wt in sorted(payload["target_weights"].items(), key=lambda x: -x[1]):
        ex = exits.get(c) or {}
        cd = chans.get(c) or {}
        nm = cd.get("name", c)
        px_s = f"`{cd['price']:.3f}`" if cd.get("price") else "—"
        st_s = f"`{ex['stop_level']:.3f}`" if ex.get("stop_level") else "—"
        if ex.get("resistance_price"):
            rl = f"({ex['resistance_label']})" if ex.get("resistance_label") else ""
            rs_s = f"`{ex['resistance_price']:.3f}`{rl}"
        else:
            rs_s = "—"
        lines.append(f"- `{c}` {nm} **`{wt:.1%}`** | 现 {px_s} | 止损 {st_s} | 压力 {rs_s}")

    if repo["enabled"]:
        lines.append(f"- 逆回购 `{repo['sh_code']}`/`{repo['sz_code']}` **`{idle:.1%}`**（{day_txt}）")
    elif idle > 0.001:
        lines.append(f"- 现金 **`{idle:.1%}`**")

    dq = payload["data_quality"]
    if dq.get("stale_count") or dq.get("missing_count"):
        lines.append(f"\n⚠️ 数据异常：滞后 {dq['stale_count']} / 缺失 {dq['missing_count']}")
    return "\n".join(lines)


def _http_post_json(url: str, body: dict, timeout: int = 15) -> Tuple[int, str]:
    data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, resp.read().decode("utf-8", errors="ignore")


def send_notifications(title: str, markdown: str) -> List[str]:
    sent: List[str] = []
    # 1. Server酱 (WeChat)
    sc_key = os.environ.get("SERVERCHAN_SENDKEY", "").strip()
    if sc_key:
        m = re.match(r"^sctp(\d+)t", sc_key, re.IGNORECASE)
        url = f"https://{m.group(1)}.push.ft07.com/send/{sc_key}.send" if m else f"https://sctapi.ftqq.com/{sc_key}.send"
        form = urllib.parse.urlencode({"title": title[:32], "desp": markdown}).encode("utf-8")
        req = urllib.request.Request(url, data=form, method="POST")
        with urllib.request.urlopen(req, timeout=15) as resp:
            txt = resp.read().decode("utf-8", errors="ignore")
        sent.append(f"serverchan({resp.status}:{txt[:60]})")

    # 2. PushPlus (WeChat)
    pp_tok = os.environ.get("PUSHPLUS_TOKEN", "").strip()
    if pp_tok:
        st, txt = _http_post_json("https://www.pushplus.plus/send", {
            "token": pp_tok, "title": title, "content": markdown, "template": "markdown",
        })
        sent.append(f"pushplus({st}:{txt[:60]})")

    # 3. WeCom Bot (企业微信)
    wc_url = os.environ.get("WECOM_WEBHOOK", "").strip()
    if wc_url:
        st, txt = _http_post_json(wc_url, {"msgtype": "markdown", "markdown": {"content": markdown}})
        sent.append(f"wecom({st}:{txt[:60]})")

    # 4. Feishu Bot (飞书)
    fs_url = os.environ.get("FEISHU_WEBHOOK", "").strip()
    if fs_url:
        body: Dict[str, Any] = {
            "msg_type": "interactive",
            "card": {
                "header": {"title": {"tag": "plain_text", "content": title}},
                "elements": [{"tag": "markdown", "content": markdown}],
            },
        }
        fs_sec = os.environ.get("FEISHU_SECRET", "").strip()
        if fs_sec:
            ts = str(int(time.time()))
            sign_str = f"{ts}\n{fs_sec}".encode("utf-8")
            body["timestamp"] = ts
            body["sign"] = base64.b64encode(hmac.new(sign_str, b"", hashlib.sha256).digest()).decode("utf-8")
        st, txt = _http_post_json(fs_url, body)
        sent.append(f"feishu({st}:{txt[:60]})")

    return sent


# ---------------------------------------------------------------------------
# Main CLI
# ---------------------------------------------------------------------------

def main() -> None:
    ap = argparse.ArgumentParser(description="Live C2+M3(0.06) V3_Clean + Reverse Repo Signal Engine")
    ap.add_argument("--config", default="config/c2m3_v3_clean_production.json")
    ap.add_argument("--mode", choices=("intraday", "eod"), default="intraday")
    ap.add_argument("--date", default=datetime.now(CST).strftime("%Y-%m-%d"))
    ap.add_argument("--cache-dir", default="data/live_c2m3_ohlcva")
    ap.add_argument("--bootstrap-snapshot", default="data/etf_main_snapshot.tar.gz")
    ap.add_argument("--state-file", default="state/c2m3_live_state.json")
    ap.add_argument("--out-dir", default="results/c2m3_live")
    ap.add_argument("--cal-cache", default="state/trade_calendar.json")
    ap.add_argument("--capital", type=float, default=float(os.environ.get("ETF_CAPITAL") or 0.0))
    ap.add_argument("--workers", type=int, default=max(1, min(os.cpu_count() or 2, 4)))
    ap.add_argument("--init-state-from-replay", action="store_true")
    ap.add_argument("--skip-fetch", action="store_true")
    ap.add_argument("--force", action="store_true", help="Run even if --date is not a trading day")
    ap.add_argument("--force-refresh-eod", action="store_true", help="Re-fetch EOD bar from Sina even if CSV already reaches --date")
    ap.add_argument("--commit-state", action="store_true", help="Allow intraday mode to persist state")
    ap.add_argument("--notify", action="store_true")
    ap.add_argument("--notify-always", action="store_true")
    ap.add_argument("--dry-run-notify", action="store_true")
    args = ap.parse_args()

    cfg = json.loads(Path(args.config).read_text(encoding="utf-8"))
    universe = cfg["universe"]
    codes = [str(u["code"]) for u in universe]
    name_map = {str(u["code"]): str(u["name"]) for u in universe}
    c2_cfg = cfg["c2_m3"]
    rr_cfg = cfg["reverse_repo"]
    signal_date = str(args.date)
    snap_p = Path(args.bootstrap_snapshot) if args.bootstrap_snapshot else None

    calendar, cal_src = load_trading_calendar(Path(args.cal_cache), snap_p, signal_date, skip_fetch=args.skip_fetch)
    if (not args.force) and (signal_date not in calendar):
        print(f"SKIP  {signal_date} is not an A-share trading day (calendar={cal_src}).", flush=True)
        return

    next_td, repo_int_days = repo_settlement_info(signal_date, calendar)
    cal_k = calendar.index(signal_date) if signal_date in calendar else int(np.searchsorted(calendar, signal_date, side="left")) - 1
    prev_td = calendar[cal_k - 1] if 0 < cal_k < len(calendar) else None

    # Sequential data fetch & forward adjustment
    prices, dq = ensure_and_load_cache(
        codes, Path(args.cache_dir), snap_p, args.mode, signal_date, args.skip_fetch,
        prev_td=prev_td, force_refresh_eod=args.force_refresh_eod,
    )
    dq["calendar_source"] = cal_src
    all_dates = sorted({d.strftime("%Y-%m-%d") for f in prices.values() for d in f.index})
    if signal_date not in all_dates:
        raise RuntimeError(f"Signal date {signal_date} missing from loaded prices (max={all_dates[-1] if all_dates else 'none'})")
    i_sig = all_dates.index(signal_date)

    # Ensure calendar extends strictly beyond all_dates[-1]
    if calendar[-1] <= all_dates[-1]:
        calendar = _extend_weekdays(calendar, all_dates[-1])

    # Precompute exact causal wavelet + z + CChan + C2 signals
    superset = precompute_superset(prices, all_dates, workers=args.workers)
    sup_ext = extend_superset(superset, cfg, calendar)
    comp, med20, incr = build_comp_with_latch_mats(universe, cfg, sup_ext)
    world = assemble_world(comp)
    cs = compute_cont_sig_p(
        comp, med20, incr,
        ramp_lo=float(c2_cfg["ramp_lo"]),
        ramp_hi=float(c2_cfg["ramp_hi"]),
        ema_span=int(c2_cfg["ema_span"]),
        heat_decay=float(c2_cfg["heat_decay"]),
        heat_floor=float(c2_cfg["heat_floor"]),
    )
    chan = comp["chan"]
    ci = {c: j for j, c in enumerate(world["codes"])}

    # Load or replay previous state (strictly < signal_date), self-healing if last_eod_date mismatches
    state_p = Path(args.state_file)
    expected_prev_d = all_dates[i_sig - 1] if i_sig > 0 else ""
    if args.init_state_from_replay or not state_p.exists():
        print(f"[State] Initializing state via exact replay strictly before {signal_date}...", flush=True)
        st_obj = replay_state_until(world, cs, chan, c2_cfg, i_sig, calendar=calendar)
        st_obj["last_intraday_notify_hash"] = ""
        st_obj["last_eod_notify_hash"] = ""
        st_obj["last_notified_action_hash"] = ""
    else:
        st_obj = json.loads(state_p.read_text(encoding="utf-8"))
        saved_last_d = str(st_obj.get("last_eod_date") or "")
        if saved_last_d != expected_prev_d:
            print(
                f"[State] Self-healing state (saved last_eod_date={saved_last_d!r} != expected {expected_prev_d!r}) "
                f"via exact replay before {signal_date}...",
                flush=True,
            )
            old_intra_h = str(st_obj.get("last_intraday_notify_hash") or "")
            old_eod_h = str(st_obj.get("last_eod_notify_hash") or "")
            old_act_h = str(st_obj.get("last_notified_action_hash") or "")
            st_obj = replay_state_until(world, cs, chan, c2_cfg, i_sig, calendar=calendar)
            st_obj["last_intraday_notify_hash"] = old_intra_h
            st_obj["last_eod_notify_hash"] = old_eod_h
            st_obj["last_notified_action_hash"] = old_act_h

    prev_w: Dict[str, float] = {str(k): float(v) for k, v in (st_obj.get("prev_weights") or {}).items()}
    peaks: Dict[str, float] = {str(k): float(v) for k, v in (st_obj.get("peaks") or {}).items()}
    cd_dates: Dict[str, str] = {str(k): str(v) for k, v in (st_obj.get("cooldown_until") or {}).items()}
    prev_mode = str(st_obj.get("prev_mode") or "prod")

    # Decide today's signal
    mode = cs["modes_wide"][i_sig]
    state = world["states"][i_sig]
    cash_on = (mode == "cash")
    prev_cash_on = (prev_mode == "cash")
    cash_switch = (not prev_cash_on) and cash_on
    cash_recover = prev_cash_on and (not cash_on)
    due = bool(world["weekly"][i_sig]) or cash_recover

    w_chan = float(c2_cfg["w_chan"])
    top_n = int(c2_cfg["top_n"])
    stop_pct = float(c2_cfg["stop_pct"])
    cd_days = int(c2_cfg["stop_cooldown_days"])

    if due:
        target = _select_c2m3_target(i_sig, world, cs, chan, w_chan, top_n)
        target = {c: wt for c, wt in target.items() if signal_date >= cd_dates.get(c, "0000-00-00")}
    else:
        target = dict(prev_w)
    if cash_on:
        target = {}

    if due:
        peaks = {c: v for c, v in peaks.items() if c in target}
        for c in target:
            cl = world["close"][i_sig, ci[c]]
            if np.isfinite(cl):
                peaks[c] = max(peaks.get(c, float(cl)), float(cl))

    stop_exits: List[str] = []
    for c in list(target):
        j = ci[c]
        cl = world["close"][i_sig, j]
        if np.isfinite(cl):
            peaks[c] = max(peaks.get(c, float(cl)), float(cl))
        pk = peaks.get(c)
        lo = world["low"][i_sig, j]
        if c in prev_w and pk is not None and np.isfinite(lo) and float(lo) < pk * (1.0 - stop_pct):
            stop_exits.append(c)
    for c in stop_exits:
        target.pop(c, None)
        peaks.pop(c, None)
        cd_idx_end = min(i_sig + cd_days, len(calendar) - 1)
        cd_dates[c] = calendar[calendar.index(signal_date) + cd_days] if (signal_date in calendar and calendar.index(signal_date) + cd_days < len(calendar)) else all_dates[min(cd_idx_end, len(all_dates) - 1)]
    peaks = {c: v for c, v in peaks.items() if c in target}

    # Prune expired cooldowns
    cd_dates = {c: d_end for c, d_end in cd_dates.items() if d_end > signal_date}

    # Build trades (sell / buy / adjust)
    def _last_px(c: str) -> Optional[float]:
        v = world["close"][i_sig, ci[c]]
        return round(float(v), 4) if np.isfinite(v) else None

    trades: Dict[str, List[Dict[str, Any]]] = {"sell": [], "buy": [], "adjust": []}
    for c in sorted(set(prev_w) | set(target)):
        pw = prev_w.get(c, 0.0)
        tw = target.get(c, 0.0)
        dw = tw - pw
        is_stop = c in stop_exits
        if (not is_stop) and abs(dw) < 0.005:
            continue
        item = {
            "code": c,
            "name": name_map.get(c, c),
            "prev_weight": round(pw, 4),
            "weight": round(tw, 4),
            "delta_weight": round(dw, 4),
            "delta_cny": round(abs(dw) * args.capital, 0) if args.capital > 0 else None,
            "price": _last_px(c),
            "stop_exit": bool(is_stop),
        }
        if tw <= 1e-6:
            trades["sell"].append(item)
        elif pw <= 1e-6:
            trades["buy"].append(item)
        else:
            trades["adjust"].append(item)

    # Reverse repo idle-cash plan
    inv_w = sum(target.values())
    idle_w = max(0.0, 1.0 - inv_w)
    rr_on = bool(rr_cfg["enabled"]) and idle_w >= float(rr_cfg["min_idle_weight"])
    repo_plan = {
        "enabled": rr_on,
        "idle_weight": round(idle_w, 4),
        "sh_code": str(rr_cfg["sh_code"]),
        "sz_code": str(rr_cfg["sz_code"]),
        "window_cst": str(rr_cfg["window_cst"]),
        "next_trading_day": next_td,
        "interest_days": int(repo_int_days),
        "amount_cny": round(idle_w * args.capital, 0) if (args.capital > 0 and rr_on) else None,
    }

    # Exit levels (trailing stop + Chan structural resistance) & Chan details
    exit_levels: Dict[str, Dict[str, Any]] = {}
    chan_details: Dict[str, Dict[str, Any]] = {}
    for c, wt in target.items():
        j = ci[c]
        pk = peaks.get(c)
        px_val = _last_px(c)
        res_info = compute_structural_levels(
            c,
            prices.get(c),
            signal_date,
            float(px_val) if px_val is not None else float("nan"),
            float(chan["atr14_pct"][i_sig, j]),
        )
        exit_levels[c] = {
            "peak": round(pk, 4) if pk is not None else None,
            "stop_level": round(pk * (1.0 - stop_pct), 4) if pk is not None else None,
            "stop_enabled": True,
            "resistance_price": res_info["resistance_price"],
            "resistance_label": res_info["resistance_label"],
            "zs_low": res_info["zs_low"],
            "zs_high": res_info["zs_high"],
        }
        zp = int(chan["zs_pos"][i_sig, j])
        chan_details[c] = {
            "name": name_map.get(c, c),
            "price": px_val,
            "chan_score": round(float(chan["chan_score"][i_sig, j]), 3),
            "zs_pos": zp,
            "zs_label": ZS_LABEL.get(zp, ""),
            "ewm_rank": round(float(world["ewm_rank"][i_sig, j]), 3) if np.isfinite(world["ewm_rank"][i_sig, j]) else None,
            "def_rank": round(float(world["def_rank"][i_sig, j]), 3) if np.isfinite(world["def_rank"][i_sig, j]) else None,
        }

    action_digest = hashlib.sha256(
        json.dumps(
            {
                "d": signal_date,
                "dm": mode,
                "se": sorted(stop_exits),
                "s": sorted(x["code"] for x in trades["sell"]),
                "b": sorted(x["code"] for x in trades["buy"]),
                "tw": {k: round(v, 2) for k, v in sorted(target.items())},
            },
            sort_keys=True, ensure_ascii=False,
        ).encode("utf-8")
    ).hexdigest()[:16]

    payload: Dict[str, Any] = {
        "strategy": cfg["strategy"],
        "version": cfg["version"],
        "generated_at_cst": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
        "signal_date": signal_date,
        "effective_date": signal_date,
        "mode": args.mode,
        "capital_cny": args.capital,
        "regime": {
            "state": state,
            "dual_mode": mode,
            "prod_latch": bool(comp["prod_latch"][i_sig]),
            "score_pct": round(float(comp["score_pct"][i_sig]), 4) if np.isfinite(comp["score_pct"][i_sig]) else 0.5,
            "breadth_hist_rank": round(float(comp["breadth_rank"][i_sig]), 4) if np.isfinite(comp["breadth_rank"][i_sig]) else 0.5,
            "exp_c": round(float(cs["exp_c"][i_sig]), 4),
            "heat_scale": round(float(cs["heat_scale"][i_sig]), 4),
            "rebalance_due": due,
            "cash_switch": cash_switch,
            "cash_recover": cash_recover,
        },
        "previous_weights": {k: round(v, 4) for k, v in prev_w.items()},
        "target_weights": {k: round(v, 4) for k, v in target.items()},
        "trades": trades,
        "stop_exits": stop_exits,
        "exit_levels": exit_levels,
        "chan_details": chan_details,
        "reverse_repo_plan": repo_plan,
        "data_quality": dq,
    }
    act_flag = has_action(payload)
    payload["has_action"] = act_flag
    payload["action_digest"] = action_digest
    md = build_wechat_markdown(payload)
    payload["wechat_markdown"] = md

    # Save portfolio JSON
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / f"portfolio_c2m3_{signal_date}.json"
    out_file.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"OK  Saved signal -> {out_file}", flush=True)

    # Notification (cross-mode dedup via last_notified_action_hash so 15:15 EOD catches late-session stops!)
    hash_key = "last_intraday_notify_hash" if args.mode == "intraday" else "last_eod_notify_hash"
    prev_act_hash = str(st_obj.get("last_notified_action_hash") or "")
    should_push = (act_flag or args.notify_always) and (prev_act_hash != action_digest or args.notify_always)
    _, title = _event_summary(payload)

    if args.dry_run_notify:
        print("\n===== WECHAT PUSH PREVIEW =====")
        print(md)
        print("===============================\n", flush=True)
    elif args.notify and should_push:
        sent = send_notifications(title, md)
        if sent:
            print(f"OK  Notifications sent: {sent}", flush=True)
            st_obj[hash_key] = action_digest
            st_obj["last_notified_action_hash"] = action_digest
        else:
            print("WARN  --notify set but no push env vars configured (SERVERCHAN_SENDKEY / PUSHPLUS_TOKEN / WECOM_WEBHOOK / FEISHU_WEBHOOK).", file=sys.stderr, flush=True)
    else:
        print(f"INFO  Notify skipped (actionable={act_flag}, digest_changed={prev_act_hash != action_digest}).", flush=True)

    # Persist state cleanly (intraday only saves notify hash unless --commit-state)
    if args.mode == "eod" or args.commit_state:
        st_obj.update({
            "last_eod_date": signal_date,
            "prev_weights": {k: round(v, 6) for k, v in target.items()},
            "peaks": {k: round(v, 6) for k, v in peaks.items()},
            "cooldown_until": cd_dates,
            "prev_mode": mode,
            "ever": bool(st_obj.get("ever") or bool(target)),
        })
    state_p.parent.mkdir(parents=True, exist_ok=True)
    state_p.write_text(json.dumps(st_obj, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
