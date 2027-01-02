#!/usr/bin/env python3
"""China A-share (SSE/SZSE) & SHFE trading-day calendar helper (stdlib-only).

Has zero third-party imports at module load so it can run in offline/minimal
environments and in GitHub Actions before pip install.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import json
import sys
from typing import Dict, Optional, Set, Tuple

CST = timezone(timedelta(hours=8))
WEEKDAY_CN = ["周一", "周二", "周三", "周四", "周五", "周六", "周日"]
COVERED_STATIC_YEARS = {2027}

# Official 2027 SSE/SZSE/SHFE full-day closed dates (note: Chinese markets are
# always closed on weekends, including 调休补班 weekend workdays).
CN_MARKET_HOLIDAYS: Dict[str, str] = {
    # 元旦 (Jan 1 - Jan 3)
    "2027-01-01": "元旦休市",
    "2027-01-02": "元旦休市",
    "2027-01-03": "元旦休市",
    # 春节 (Feb 5 - Feb 13)
    "2027-02-05": "春节休市",
    "2027-02-06": "春节休市",
    "2027-02-07": "春节休市",
    "2027-02-08": "春节休市",
    "2027-02-09": "春节休市",
    "2027-02-10": "春节休市",
    "2027-02-11": "春节休市",
    "2027-02-12": "春节休市",
    "2027-02-13": "春节休市",
    # 清明节 (Apr 3 - Apr 5)
    "2027-04-03": "清明节休市",
    "2027-04-04": "清明节休市",
    "2027-04-05": "清明节休市",
    # 劳动节 (May 1 - May 5)
    "2027-05-01": "劳动节休市",
    "2027-05-02": "劳动节休市",
    "2027-05-03": "劳动节休市",
    "2027-05-04": "劳动节休市",
    "2027-05-05": "劳动节休市",
    # 端午节 (Jun 9)
    "2027-06-09": "端午节休市",
    # 中秋节 (Sep 15)
    "2027-09-15": "中秋节休市",
    # 国庆节 (Oct 1 - Oct 7)
    "2027-10-01": "国庆节休市",
    "2027-10-02": "国庆节休市",
    "2027-10-03": "国庆节休市",
    "2027-10-04": "国庆节休市",
    "2027-10-05": "国庆节休市",
    "2027-10-06": "国庆节休市",
    "2027-10-07": "国庆节休市",
}

# Pre-holiday trading days when SHFE cancels the evening night session.
SHFE_NO_NIGHT_EVES: Dict[str, str] = {
    "2026-12-31": "元旦前夜 · 上期所无夜盘提醒",
    "2027-02-04": "春节前夜 · 上期所无夜盘提醒",
    "2027-04-02": "清明前夜 · 上期所无夜盘提醒",
    "2027-04-30": "劳动节前夜 · 上期所无夜盘提醒",
    "2027-06-08": "端午前夜 · 上期所无夜盘提醒",
    "2027-09-14": "中秋前夜 · 上期所无夜盘提醒",
    "2027-09-30": "国庆前夜 · 上期所无夜盘提醒",
}

_ONLINE_TRADE_DATES_CACHE: Optional[Set[date]] = None
_ONLINE_FETCH_ATTEMPTED: bool = False


def _fetch_online_trade_dates() -> Optional[Set[date]]:
    """Lazily fetch historical/future Sina A-share trade calendar via akshare."""
    global _ONLINE_TRADE_DATES_CACHE, _ONLINE_FETCH_ATTEMPTED
    if _ONLINE_FETCH_ATTEMPTED:
        return _ONLINE_TRADE_DATES_CACHE
    _ONLINE_FETCH_ATTEMPTED = True
    try:
        import akshare as ak  # type: ignore[import-untyped]

        df = ak.tool_trade_date_hist_sina()
        if df is None or "trade_date" not in df.columns:
            return None
        parsed: Set[date] = set()
        for val in df["trade_date"]:
            if isinstance(val, datetime):
                parsed.add(val.date())
            elif isinstance(val, date):
                parsed.add(val)
            else:
                s = str(val).strip()[:10]
                if s:
                    parsed.add(date.fromisoformat(s))
        if parsed:
            _ONLINE_TRADE_DATES_CACHE = parsed
        return _ONLINE_TRADE_DATES_CACHE
    except Exception:
        return None


def check_cn_trading_day(
    target_date: Optional[date] = None,
    use_online: bool = True,
) -> Tuple[bool, str]:
    """Return (is_trading_day, reason_cn) for China A-share & SHFE markets."""
    if target_date is None:
        target_date = datetime.now(CST).date()
    ds = target_date.isoformat()
    if ds in CN_MARKET_HOLIDAYS:
        return (False, CN_MARKET_HOLIDAYS[ds])
    if target_date.weekday() >= 5:
        return (False, "周末休市")
    if target_date.year in COVERED_STATIC_YEARS:
        return (True, "交易日")
    if use_online:
        dates = _fetch_online_trade_dates()
        if dates and min(dates) <= target_date <= max(dates):
            return (True, "交易日") if target_date in dates else (False, "法定节假日休市")
    return (True, "工作日（默认交易日，静态节假日表待更新）")


def is_cn_trading_day(
    target_date: Optional[date] = None,
    use_online: bool = True,
) -> bool:
    """Return True if target_date is a China A-share/SHFE trading day."""
    return check_cn_trading_day(target_date, use_online=use_online)[0]


def is_first_trading_day_of_week(
    target_date: Optional[date] = None,
    use_online: bool = True,
) -> bool:
    """Return True if target_date is the first trading day of its Mon-Fri week."""
    if target_date is None:
        target_date = datetime.now(CST).date()
    if not is_cn_trading_day(target_date, use_online=use_online):
        return False
    monday = target_date - timedelta(days=target_date.weekday())
    for offset in range(target_date.weekday()):
        earlier = monday + timedelta(days=offset)
        if is_cn_trading_day(earlier, use_online=use_online):
            return False
    return True


def suggest_report_mode(
    target_date: Optional[date] = None,
    use_online: bool = True,
) -> Optional[str]:
    """Return 'weekly_full', 'daily_15m', or None if non-trading day."""
    if target_date is None:
        target_date = datetime.now(CST).date()
    if not is_cn_trading_day(target_date, use_online=use_online):
        return None
    if is_first_trading_day_of_week(target_date, use_online=use_online):
        return "weekly_full"
    return "daily_15m"


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Check China A-share/SHFE trading day calendar")
    parser.add_argument("--date", help="Date in YYYY-MM-DD (default: today UTC+8)")
    parser.add_argument("--offline", action="store_true", help="Disable online akshare fallback")
    parser.add_argument("--json", action="store_true", help="Print result as JSON")
    parser.add_argument("--print-mode", action="store_true", help="Print weekly_full, daily_15m, or skip")
    parser.add_argument("--check", action="store_true", help="Exit 0 if trading day else 2")
    args = parser.parse_args(argv)

    if args.date:
        target_date = date.fromisoformat(args.date)
    else:
        target_date = datetime.now(CST).date()

    use_online = not args.offline
    ok, reason = check_cn_trading_day(target_date, use_online=use_online)
    first_td = is_first_trading_day_of_week(target_date, use_online=use_online) if ok else False
    mode = "weekly_full" if first_td else ("daily_15m" if ok else None)

    if args.json:
        payload = {
            "date": target_date.isoformat(),
            "weekday_cn": WEEKDAY_CN[target_date.weekday()],
            "is_trading_day": ok,
            "reason": reason,
            "is_first_trading_day_of_week": first_td,
            "suggested_mode": mode,
        }
        print(json.dumps(payload, ensure_ascii=False))
    elif args.print_mode:
        print(mode if mode else "skip")
    else:
        print(
            f"{target_date.isoformat()} ({WEEKDAY_CN[target_date.weekday()]}): "
            f"trading_day={ok} reason={reason} mode={mode or 'skip'}"
        )

    if args.check:
        return 0 if ok else 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
