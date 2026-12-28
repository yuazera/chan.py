#!/usr/bin/env python3
"""Scheduled entry point for chan.py multi-level reports.

Usage:
  python3 scripts/scheduled_report.py --mode weekly_full --symbols AU0,518880 --out reports
  python3 scripts/scheduled_report.py --mode daily_15m --symbols AU0,518880 --out reports
"""

from __future__ import annotations

import argparse
import json
import shutil
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from chan_tool import analyze_symbol  # noqa: E402
from macro_calendar import fetch_high_impact_events  # noqa: E402
from render_report import render_html, render_markdown_brief, render_summary_markdown  # noqa: E402

CST = timezone(timedelta(hours=8))


def compute_futures_reference(primary_rep: Dict[str, Any], ref_rep: Dict[str, Any]) -> Dict[str, Any]:
    etf_time = primary_rep.get("latest_time", "")
    etf_price = float(primary_rep.get("latest_price", 0.0))
    bars = ref_rep.get("levels", {}).get("15m", {}).get("bars_for_chart", [])
    matching = [b for b in bars if b.get("t", "") <= etf_time]
    ref_close = float(matching[-1]["c"]) if matching else float(ref_rep.get("latest_price", 0.0))
    ref_bar_tag = f"15m:{matching[-1]['t']}" if matching else "unknown"

    au0_price = float(ref_rep.get("latest_price", 0.0))
    au0_time = ref_rep.get("latest_time", "")
    has_night = au0_time > etf_time
    pct = round(((au0_price - ref_close) / ref_close) * 100, 2) if ref_close > 0 else 0.0
    implied_open = round(etf_price * (1 + pct / 100.0), 3) if etf_price > 0 else 0.0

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

    guidance = (
        f"AU0 盘后较 518880 收盘{'上涨' if pct >= 0 else '下跌'} {pct:+0.2f}%（隐含开盘参考约 {implied_open}），"
        f"但 AU0 仍处弱势压制或 5m 现卖点，早盘切忌追高，谨防高开回落；关注 518880 近端中枢 15m{z15_str} / 5m{z5_str}。"
    )

    return {
        "ref_symbol": ref_rep.get("symbol", "AU0"),
        "ref_latest_price": au0_price,
        "ref_latest_time": au0_time,
        "ref_fallback_used": ref_rep.get("fallback_used", False),
        "ref_close_at_etf_time": ref_close,
        "ref_bar_tag": ref_bar_tag,
        "has_night_lead": has_night,
        "au0_post_etf_pct": pct,
        "implied_etf_open": implied_open,
        "au0_focus_level": ref_rep.get("if_then_plan", {}).get("focus_level", "60m"),
        "au0_bias_label": ref_rep.get("if_then_plan", {}).get("bias_label", ""),
        "au0_latest_5m_bsp": bsp5_str,
        "etf_short_term_zs": {
            "15m": z15,
            "5m": z5,
        },
        "guidance_cn": guidance,
    }


def render_enhanced_summary(
    reports: List[Dict[str, Any]],
    mode: str,
    generated_at_cst: str,
    primary_sym: str = "518880",
    ref_sym: str = "AU0",
) -> str:
    mode_cn = "当日 15m 走势预测（周二–周日 08:00）" if mode == "daily_15m" else "周度完整多级别分析（周一 08:00）"
    rep_map = {r["symbol"]: r for r in reports}
    if primary_sym not in rep_map or ref_sym not in rep_map:
        return render_summary_markdown(reports, mode, generated_at_cst)

    etf = rep_map[primary_sym]
    au0 = rep_map[ref_sym]
    fut = etf.get("futures_reference", {})
    sc_etf = etf["if_then_plan"]["scenarios"]
    sc_au0 = au0["if_then_plan"]["scenarios"]
    z15 = fut.get("etf_short_term_zs", {}).get("15m", {})
    z5 = fut.get("etf_short_term_zs", {}).get("5m", {})

    lines = [
        f"# 缠论定时分析总览 · {mode_cn}",
        "",
        f"- **更新时间（UTC+8）**：{generated_at_cst}",
        f"- **最终操作建议标的**：`{primary_sym}`（先导参考：`{ref_sym}`）",
        f"- **覆盖标的**：{', '.join(r['symbol'] for r in reports)}",
        "",
        "---",
        "",
        f"## 一、最终操作建议标的：{etf['display_name']}（融合沪金期货 `{ref_sym}` 先导参考）",
        f"- **最新价**：`{etf['latest_price']}`（{etf['latest_time']}）｜ **主级别**：`{etf['if_then_plan']['focus_level']}` ｜ **偏向**：{etf['if_then_plan']['bias_label']}",
        f"- **期货先导联动（`{ref_sym}`）**：最新 `{fut.get('ref_latest_price')}`（{fut.get('ref_latest_time')}），较 `{primary_sym}` 收盘后变动 `{fut.get('au0_post_etf_pct'):+0.2f}%`，隐含开盘参考约 **`{fut.get('implied_etf_open')}`**｜5m信号：{fut.get('au0_latest_5m_bsp')}",
        f"- **执行指引**：{fut.get('guidance_cn')}",
        f"- **近端中枢边界**：`15m` [{z15.get('zd')} ~ {z15.get('zg')}] ({z15.get('price_pos')}) ｜ `5m` [{z5.get('zd')} ~ {z5.get('zg')}] ({z5.get('price_pos')})",
        f"- **结构导读**：{etf['resonance_summary']['summary_cn']}",
        f"- **A 低吸**：{sc_etf['A']['trigger_text']} → 目标 `{sc_etf['A']['target1']}` / `{sc_etf['A']['target2']}` ｜ **硬失效**：`{sc_etf['A']['invalidation']}`",
        f"- **B 高抛**：{sc_etf['B']['trigger_text']} → 回补 `{sc_etf['B']['target1']}` ｜ **硬失效**：`{sc_etf['B']['invalidation']}`",
        f"- **C 突破/破位**：向上 `{sc_etf['C_up']['trigger']}` → `{sc_etf['C_up']['target']}` ｜ 向下 `{sc_etf['C_down']['trigger']}` → `{sc_etf['C_down']['target']}`",
        "- **交易纪律**：T+0 灵活滚动，严守硬失效止损红线，仅在关键边界+5m确认后出手。",
        f"- **配套文件**：`{primary_sym}_latest.html`（交互式大图）、`{primary_sym}_latest.json`、`{primary_sym}_latest.md`",
        "",
        f"## 二、期货先导参考：{au0['display_name']}（仅作方向与夜盘参考，非操作标的）",
        f"- **最新价**：`{au0['latest_price']}`（{au0['latest_time']}）｜ **主级别**：`{au0['if_then_plan']['focus_level']}` ｜ **偏向**：{au0['if_then_plan']['bias_label']}",
        f"- **结构导读**：{au0['resonance_summary']['summary_cn']}",
        f"- **参考边界（用于印证 `{primary_sym}`）**：A区间 `[{sc_au0['A']['trigger_low']} ~ {sc_au0['A']['trigger_high']}]`（失效 `{sc_au0['A']['invalidation']}`）｜ B区间 `[{sc_au0['B']['trigger_low']} ~ {sc_au0['B']['trigger_high']}]`（失效 `{sc_au0['B']['invalidation']}`）｜ 突破 `{sc_au0['C_up']['trigger']}` / 破位 `{sc_au0['C_down']['trigger']}`",
        f"- **配套文件**：`{ref_sym}_latest.html`、`{ref_sym}_latest.json`、`{ref_sym}_latest.md`",
        "",
    ]

    evs = reports[0].get("macro_events", {}).get("events", [])
    lines.append("## 近期高影响事件窗口（UTC+8）")
    if evs:
        for e in evs[:6]:
            lines.append(f"- **{e['time_cst']}** {e['short_label']}（{e['impact_tag']}）— {e['risk_action']}")
    else:
        lines.append("- 窗口内暂无高影响 USD/CNY 事件。")
    lines += [
        "",
        "> 免责声明：以上内容仅基于公开行情与缠论算法进行技术推演，不构成任何投资建议。",
        "",
    ]
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate scheduled chan.py reports")
    parser.add_argument("--mode", choices=["weekly_full", "daily_15m"], default="daily_15m")
    parser.add_argument("--symbols", default="AU0,518880", help="Comma-separated symbols")
    parser.add_argument("--out", default="reports", help="Output root directory")
    parser.add_argument("--primary-target", default="518880", help="Primary actionable target")
    parser.add_argument("--futures-ref", default="AU0", help="Futures reference symbol")
    args = parser.parse_args()

    now_cst = datetime.now(CST)
    generated_at_cst = now_cst.strftime("%Y-%m-%d %H:%M:%S")
    date_tag = now_cst.strftime("%Y-%m-%d")

    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    if not symbols:
        print("No symbols specified.", file=sys.stderr)
        return 1

    window_days = 5 if args.mode == "weekly_full" else 2
    print(f"[scheduled_report] Fetching high-impact macro events (next {window_days} days)...")
    macro_events = fetch_high_impact_events(days_ahead=window_days, now_cst=now_cst)
    print(f"[scheduled_report] Calendar status={macro_events['calendar_status']}, count={len(macro_events['events'])}")

    out_root = Path(args.out)
    latest_dir = out_root / "latest"
    archive_dir = out_root / "archive" / f"{date_tag}_{args.mode}"
    latest_dir.mkdir(parents=True, exist_ok=True)
    archive_dir.mkdir(parents=True, exist_ok=True)

    reports: List[Dict[str, Any]] = []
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
            reports.append(report)
            clean_sym = report["symbol"]

            json_path = latest_dir / f"{clean_sym}_latest.json"
            md_path = latest_dir / f"{clean_sym}_latest.md"
            html_path = latest_dir / f"{clean_sym}_latest.html"

            json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
            md_path.write_text(render_markdown_brief(report), encoding="utf-8")
            render_html(report, html_path)

            print(
                f"  -> OK {clean_sym}: price={report['latest_price']} "
                f"fallback={report['fallback_used']} focus={report['if_then_plan']['focus_level']}"
            )
        except Exception as e:
            errors[sym] = f"{type(e).__name__}: {e}"
            print(f"  -> ERROR {sym}: {errors[sym]}", file=sys.stderr)

    if not reports:
        print("[scheduled_report] All symbols failed!", file=sys.stderr)
        return 1

    rep_map = {r["symbol"]: r for r in reports}
    primary_sym = args.primary_target.strip()
    ref_sym = args.futures_ref.strip()
    if primary_sym in rep_map and ref_sym in rep_map:
        primary_rep = rep_map[primary_sym]
        ref_rep = rep_map[ref_sym]
        fut_ref = compute_futures_reference(primary_rep, ref_rep)
        primary_rep["futures_reference"] = fut_ref
        (latest_dir / f"{primary_sym}_latest.json").write_text(
            json.dumps(primary_rep, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        summary_md = render_enhanced_summary(reports, args.mode, generated_at_cst, primary_sym, ref_sym)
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
