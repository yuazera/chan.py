#!/usr/bin/env python3
"""LLM × Broker Research & Financial News Theme Discovery Engine.

Solves the fundamental separation between:
1. Historical Backtest (2021-2026): MUST stay 100% causal quantitative (zero LLM memory
   hindsight leakage, because modern LLMs already know which sectors won in 2021-2026).
2. Live Forward Decision (2027Q1 / 2027-01 onward): Combines REAL-TIME broker strategy
   research reports (Eastmoney/券商策略研报/行业研报) + financial news wires (CLS/Sina) +
   quantitative Chan Theory (CChan) structural & volatility telemetry, and invokes an
   LLM Investment Committee to select **1 to 3** high-conviction themes (NEVER padding to 3).

Usage:
    # Mode A: Full automated LLM call (OpenAI / DeepSeek / Qwen / Gemini-compat)
    LLM_API_KEY=... LLM_BASE_URL=https://api.deepseek.com/v1 LLM_MODEL=deepseek-chat \\
        python3 scripts/theme_narrative_llm.py --period 2027Q1 --horizon Q --out reports/theme_research

    # Mode B: Evidence-pack mode (no API key required — collects live reports/news + Chan
    # states into llm_evidence_pack.json & llm_prompt_ready.md for Agent or offline review)
    python3 scripts/theme_narrative_llm.py --period 2027Q1 --horizon Q --out reports/theme_research
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(Path(__file__).resolve().parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

from theme_universe import THEME_MAP, THEMES

CST = timezone(timedelta(hours=8))

# Keyword map for tagging raw broker reports & news wires onto our 12 macro themes
THEME_KEYWORDS: Dict[str, Tuple[str, ...]] = {
    "defensive_cash_bond": ("国债", "利率债", "降息", "降准", "资产荒", "十年期国债", "债市", "货币宽松", "避险"),
    "defensive_gold": ("黄金", "沪金", "央行购金", "美联储", "地缘", "金价", "COMEX", "避险资产"),
    "defensive_bank_div": ("银行", "红利", "高股息", "险资", "中特估", "低波", "央企回购", "分红", "股息率"),
    "narrative_domestic_semi": ("半导体", "国产替代", "自主可控", "光刻机", "芯片", "集成电路", "晶圆", "存储", "设备材料"),
    "narrative_ai_digital": ("人工智能", "AI", "算力", "光模块", "大模型", "通信", "数据中心", "六张网", "机器人", "智算"),
    "narrative_energy_trans": ("新能源", "光伏", "锂电", "储能", "电动车", "电网", "特高压", "反内卷", "风电"),
    "narrative_defense": ("军工", "国防", "商业航天", "低空经济", "航空航天", "军贸", "卫星"),
    "cyclical_coal_energy": ("煤炭", "火电", "公用事业", "能源安全", "原油", "电力改革", "石油"),
    "cyclical_metals": ("有色", "铜", "铝", "稀土", "小金属", "锂矿", "再通胀", "大宗商品"),
    "core_broker_beta": ("券商", "非银", "并购重组", "稳市机制", "资本市场", "做市商", "成交额", "牛市"),
    "core_consumer": ("内需", "消费", "食品饮料", "白酒", "家电", "以旧换新", "消费税", "服务消费", "社零"),
    "core_pharma": ("医药", "创新药", "医疗", "集采", "CXO", "生物制药", "老龄化", "出海药"),
}


def tag_themes_for_text(text: str) -> List[str]:
    """Match a news/report headline against our 12 macro theme taxonomy."""
    hits: List[str] = []
    for tid, kws in THEME_KEYWORDS.items():
        if any(kw.lower() in text.lower() for kw in kws):
            hits.append(tid)
    return hits


# ---------------------------------------------------------------------------
# 1. Live Broker Research Reports & Financial News Collectors
# ---------------------------------------------------------------------------

def fetch_eastmoney_research_reports(
    q_type: int = 3,
    page_size: int = 35,
    lookback_days: int = 30,
) -> List[Dict[str, Any]]:
    """Fetch real broker research reports from Eastmoney public JSON API.

    q_type:
      1 = 行业研报 (Industry Research)
      3 = 宏观/策略研报 (Macro & Strategy Research, e.g. 券商月度/季度策略 & 金股)
    """
    end_dt = datetime.now(CST)
    begin_dt = end_dt - timedelta(days=lookback_days)
    url = "https://reportapi.eastmoney.com/report/list"
    params = {
        "industryCode": "*",
        "pageSize": page_size,
        "industry": "*",
        "rating": "*",
        "ratingChange": "*",
        "beginTime": begin_dt.strftime("%Y-%m-%d"),
        "endTime": end_dt.strftime("%Y-%m-%d"),
        "pageNo": 1,
        "fields": "",
        "qType": q_type,
        "orgCode": "",
        "rcode": "",
    }
    headers = {
        "Referer": "https://data.eastmoney.com/report/",
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36",
    }
    try:
        resp = requests.get(url, params=params, headers=headers, timeout=12)
        if resp.status_code != 200:
            return []
        data = resp.json().get("data") or []
    except Exception:
        return []

    out: List[Dict[str, Any]] = []
    for idx, row in enumerate(data):
        title = str(row.get("title") or "").strip()
        if not title:
            continue
        org = str(row.get("orgSName") or row.get("orgName") or "券商").strip()
        pub = str(row.get("publishDate") or "")[:10]
        ind = str(row.get("industryName") or "").strip()
        rating = str(row.get("emRatingName") or "").strip()
        info_code = str(row.get("infoCode") or "")
        kind = "strategy_macro" if q_type == 3 else "industry"
        text_for_tag = f"{title} {ind}"
        out.append({
            "id": f"EM-{kind[:3].upper()}-{idx + 1:02d}",
            "source": f"东财研报/{org}",
            "kind": kind,
            "date": pub,
            "org": org,
            "industry": ind,
            "rating": rating,
            "title": title,
            "url": f"https://data.eastmoney.com/report/zw_industry.jshtml?infocode={info_code}" if info_code else "",
            "matched_themes": tag_themes_for_text(text_for_tag),
        })
    return out


def fetch_cls_telegraph_news(limit: int = 40) -> List[Dict[str, Any]]:
    """Fetch recent CLS (财联社) financial telegraph wires via Akshare or fallback API."""
    items: List[Dict[str, Any]] = []
    try:
        import akshare as ak  # type: ignore

        df = ak.stock_info_global_cls(symbol="全部")
        if df is not None and not df.empty:
            for idx, r in df.head(limit).iterrows():
                title = str(r.get("标题") or r.get("title") or "").strip()
                content = str(r.get("内容") or r.get("content") or "").strip()
                pub_d = str(r.get("发布日期") or "")
                pub_t = str(r.get("发布时间") or "")
                summary = title if title else content[:80]
                if not summary:
                    continue
                matched = tag_themes_for_text(f"{title} {content[:200]}")
                if not matched:
                    continue
                items.append({
                    "id": f"CLS-{len(items) + 1:02d}",
                    "source": "财联社电报",
                    "kind": "news_wire",
                    "date": f"{pub_d} {pub_t}".strip(),
                    "title": summary,
                    "snippet": content[:220],
                    "matched_themes": matched,
                })
    except Exception:
        pass
    return items


def fetch_sina_macro_news(limit: int = 30) -> List[Dict[str, Any]]:
    """Fetch Sina Finance A-share & macro strategy headlines."""
    url = "https://feed.mix.sina.com.cn/api/roll/get"
    params = {"pageid": "153", "lid": "2516", "k": "", "num": limit, "page": 1}
    try:
        resp = requests.get(
            url,
            params=params,
            headers={"Referer": "https://finance.sina.com.cn/", "User-Agent": "Mozilla/5.0"},
            timeout=10,
        )
        if resp.status_code != 200:
            return []
        rows = resp.json().get("result", {}).get("data", [])
    except Exception:
        return []

    out: List[Dict[str, Any]] = []
    for row in rows:
        title = str(row.get("title") or "").strip()
        intro = str(row.get("intro") or "").strip()
        if not title:
            continue
        matched = tag_themes_for_text(f"{title} {intro}")
        if not matched:
            continue
        ctime = row.get("ctime")
        date_str = ""
        if ctime:
            try:
                date_str = datetime.fromtimestamp(int(ctime), tz=CST).strftime("%Y-%m-%d %H:%M")
            except Exception:
                date_str = ""
        out.append({
            "id": f"SINA-{len(out) + 1:02d}",
            "source": f"新浪财经/{row.get('media_name', '快讯')}",
            "kind": "news_wire",
            "date": date_str,
            "title": title,
            "snippet": intro[:200],
            "url": str(row.get("url") or ""),
            "matched_themes": matched,
        })
    return out


def load_quant_chan_snapshot(backtest_json_path: Path) -> Dict[str, Any]:
    """Load latest causal quantitative regime & Chan structural telemetry from backtest JSON."""
    if not backtest_json_path.exists():
        return {}
    try:
        data = json.loads(backtest_json_path.read_text(encoding="utf-8"))
        return {
            "as_of_date": data.get("end_date"),
            "live_2027_q": data.get("live_2027_q"),
            "live_2027_m": data.get("live_2027_m"),
            "slot_distribution": data.get("slot_distribution"),
        }
    except Exception:
        return {}


def collect_live_evidence(
    out_dir: Path,
    lookback_days: int = 30,
) -> Dict[str, Any]:
    """Aggregate live broker strategy reports, industry reports, news wires, and Chan telemetry."""
    strat_reports = fetch_eastmoney_research_reports(q_type=3, page_size=35, lookback_days=lookback_days)
    ind_reports = fetch_eastmoney_research_reports(q_type=1, page_size=35, lookback_days=lookback_days)
    cls_news = fetch_cls_telegraph_news(limit=40)
    sina_news = fetch_sina_macro_news(limit=30)

    all_items = strat_reports + ind_reports + cls_news + sina_news
    theme_mention_counts: Dict[str, int] = {t.theme_id: 0 for t in THEMES}
    for it in all_items:
        for tid in it.get("matched_themes", []):
            if tid in theme_mention_counts:
                theme_mention_counts[tid] += 1

    quant_snap = load_quant_chan_snapshot(out_dir / "theme_backtest_data.json")
    return {
        "collected_at_cst": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
        "lookback_days": lookback_days,
        "source_counts": {
            "eastmoney_strategy_reports": len(strat_reports),
            "eastmoney_industry_reports": len(ind_reports),
            "cls_telegraph": len(cls_news),
            "sina_macro": len(sina_news),
        },
        "theme_heat_mentions": dict(sorted(theme_mention_counts.items(), key=lambda x: x[1], reverse=True)),
        "strategy_reports": strat_reports[:25],
        "industry_reports": ind_reports[:25],
        "news_wires": (cls_news + sina_news)[:30],
        "quant_chan_snapshot": quant_snap,
    }


# ---------------------------------------------------------------------------
# 2. LLM Investment Committee Prompt & Schema Validator
# ---------------------------------------------------------------------------

SYSTEM_PROMPT = """你是一位服务于顶级 A 股宏观多资产基金的「首席策略官 + 缠论结构交易总监」。
你的任务是：基于最新券商策略/行业研报、宏观政策新闻电报，叠加各板块 ETF 的实时缠论日线结构与波动率状态，为目标周期选出 **1 到 3 个**高置信度投资主题。

必须严格遵守以下五条铁律：
1. 【动态 1–3 主题，绝不硬凑】：A 股绝大多数时间真正具备主升/防御价值的主题只有 1~2 个！严禁为了填满 3 个名额而硬凑弱势或无边际催化的主题。如果市场处于系统性避险态且无独立强主线，可以只选 1 个（如银行红利或国债现金 `511010`）。
2. 【研报与新闻强证据绑定】：每条入选主题必须引用输入证据包中的具体研报机构/标题/政策事件 ID（禁止空泛编造），说清“边际变化是什么”以及“为什么不是已 Price-in 的旧故事”。
3. 【缠论结构 + 波动率一票否决】：再动听的研报叙事，如果对应 ETF 当前处于缠论日线中枢下沿破位（`below_ZD`）且无底背驰/买点确认，严禁放入 `active_themes`（当前可买主线）！必须降级放入 `watchlist_catalysts`（右侧预备池），并写明具体的缠论右侧触发条件。
4. 【ETF 精确映射与仓位纪律】：只能使用给定候选池中的 `theme_id` 与对应 `etf_codes`；给出建议仓位区间（总风险资产仓位需匹配宏观体制，剩余现金默认由国债 ETF `511010` 压舱）。
5. 【证伪条款】：每个入选主题必须写明清晰的「基本面/政策证伪条件 + 缠论结构止损条件」。

仅输出合法的 JSON 对象（不要输出额外 Markdown 包裹以外的闲聊文字），Schema 如下：
{
  "effective_period": "2027Q1 或 2027-01",
  "horizon": "Q 或 M",
  "market_regime_assessment": "宏观流动性/政策定调/风险偏好一句话总结",
  "selected_theme_count": 2,
  "selection_rationale_summary": "为何本期只选 N 个而不是凑满 3 个的核心理由",
  "active_themes": [
    {
      "rank": 1,
      "theme_id": "必须来自候选 theme_id",
      "theme_name_cn": "主题中文名",
      "etf_codes": ["512800"],
      "conviction": "HIGH | MEDIUM",
      "suggested_weight_range_pct": "35%~45%",
      "narrative_thesis": "核心逻辑",
      "marginal_catalyst": "最新边际增量催化",
      "cited_evidence": ["证据ID或具体券商研报/政策会议出处"],
      "chan_structure_check": "结合当前缠论中枢/买卖点/波动率的执行结论",
      "invalidation_rule": "逻辑证伪与缠论硬止损位"
    }
  ],
  "watchlist_catalysts": [
    {
      "theme_id": "预备观察主题ID",
      "theme_name_cn": "名称",
      "etf_codes": ["159516"],
      "catalyst_window": "催化时间窗口（如春节后至两会）",
      "why_not_active_yet": "为何当前暂不纳入 active（例如缩量/缠论未突破）",
      "right_side_trigger": "右侧切入的缠论/量能条件"
    }
  ],
  "rejected_themes_brief": [
    {"theme_id": "...", "reason": "一句话淘汰原因"}
  ]
}
"""


def build_user_prompt(evidence: Dict[str, Any], period: str, horizon: str) -> str:
    """Format universe taxonomy, live research/news evidence, and Chan telemetry for the LLM."""
    universe_lines = [
        f"- `{t.theme_id}` | {t.name_cn} ({t.category_cn}) | ETF: {', '.join(f'{c}({n})' for c, n in t.etfs)} | 逻辑: {t.thesis_cn}"
        for t in THEMES
    ]
    strat_lines = [
        f"- [{r['id']}] ({r['date']}) {r['org']}：《{r['title']}》 [行业:{r['industry'] or '策略'}] -> 关联:{','.join(r['matched_themes']) or '宏观'}"
        for r in evidence.get("strategy_reports", [])
    ]
    ind_lines = [
        f"- [{r['id']}] ({r['date']}) {r['org']}：《{r['title']}》 [行业:{r['industry']}] -> 关联:{','.join(r['matched_themes']) or '其他'}"
        for r in evidence.get("industry_reports", [])
    ]
    news_lines = [
        f"- [{n['id']}] ({n['date']}) {n['source']}：{n['title']} | {n.get('snippet', '')[:100]}"
        for n in evidence.get("news_wires", [])
    ]

    quant_block = json.dumps(evidence.get("quant_chan_snapshot", {}), ensure_ascii=False, indent=2)
    heat_block = json.dumps(evidence.get("theme_heat_mentions", {}), ensure_ascii=False)

    return "\n".join([
        f"## 决策任务：为 `{period}`（周期层级：`{'季度战略主线 Q' if horizon == 'Q' else '月度战术精选 M'}`）筛选 1~3 个高置信投资主题",
        f"证据采集时间（CST）：{evidence.get('collected_at_cst')}",
        "",
        "### 一、候选主题与 ETF 映射池（12 大主题 / 18 只 ETF）",
        *universe_lines,
        "",
        f"### 二、近 {evidence.get('lookback_days', 30)} 天研报/电报主题提及热度统计",
        heat_block,
        "",
        "### 三、最新券商策略/宏观研报（Eastmoney 实时抓取）",
        *(strat_lines or ["（当前环境网络不可达或无抓取条目，请结合附带研报摘要）"]),
        "",
        "### 四、最新券商行业研报",
        *(ind_lines or ["（无抓取条目）"]),
        "",
        "### 五、近期财联社/新浪财经高相关电报",
        *(news_lines or ["（无抓取条目）"]),
        "",
        "### 六、量化缠论日线结构与波动率实时状态（零未来函数）",
        "```json",
        quant_block,
        "```",
        "",
        "请严格按照 System Prompt 的 5 条铁律与 JSON Schema 输出本期 1~3 主题投委会决议。",
    ])


def validate_llm_decision(decision: Dict[str, Any]) -> Tuple[bool, List[str]]:
    """Validate LLM JSON decision against strict schema & non-padding rules."""
    errors: List[str] = []
    active = decision.get("active_themes")
    if not isinstance(active, list) or not (1 <= len(active) <= 3):
        errors.append("active_themes must contain 1 to 3 items")
        return False, errors
    if decision.get("selected_theme_count") != len(active):
        decision["selected_theme_count"] = len(active)

    seen_ids = set()
    for item in active:
        tid = item.get("theme_id")
        if tid not in THEME_MAP:
            errors.append(f"Unknown theme_id: {tid}")
            continue
        if tid in seen_ids:
            errors.append(f"Duplicate theme_id: {tid}")
        seen_ids.add(tid)
        valid_codes = {c for c, _ in THEME_MAP[tid].etfs}
        etf_codes = item.get("etf_codes") or []
        if not etf_codes or not all(c in valid_codes for c in etf_codes):
            errors.append(f"Invalid etf_codes {etf_codes} for theme {tid} (expected subset of {sorted(valid_codes)})")
        if not item.get("cited_evidence"):
            errors.append(f"Theme {tid} missing cited_evidence")
        if not item.get("invalidation_rule"):
            errors.append(f"Theme {tid} missing invalidation_rule")
    return len(errors) == 0, errors


def call_llm_committee(
    system_prompt: str,
    user_prompt: str,
    api_key: str,
    base_url: str,
    model: str,
    timeout: int = 90,
) -> Dict[str, Any]:
    """Call an OpenAI-compatible Chat Completions API and extract validated JSON."""
    endpoint = base_url.rstrip("/") + "/chat/completions"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    body = {
        "model": model,
        "temperature": 0.2,
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ],
    }
    resp = requests.post(endpoint, headers=headers, json=body, timeout=timeout)
    resp.raise_for_status()
    content = resp.json()["choices"][0]["message"]["content"].strip()

    # Strip optional markdown code fences
    fence_m = re.search(r"```(?:json)?\s*(\{.*\})\s*```", content, re.DOTALL)
    raw_json = fence_m.group(1) if fence_m else content
    parsed = json.loads(raw_json)
    ok, errs = validate_llm_decision(parsed)
    if not ok:
        raise ValueError(f"LLM decision failed schema validation: {errs}")
    return parsed


def render_decision_markdown(decision: Dict[str, Any], evidence: Dict[str, Any], model_name: str) -> str:
    """Render a validated LLM Investment Committee decision as Markdown."""
    lines = [
        f"# LLM 研报与新闻主题投委会决议 — `{decision.get('effective_period')}`（{decision.get('horizon')}）",
        "",
        f"- **生成模型**：`{model_name}` · **生成时间（CST）**：{datetime.now(CST).strftime('%Y-%m-%d %H:%M:%S')}",
        f"- **证据来源统计**：策略研报 {evidence['source_counts']['eastmoney_strategy_reports']} 篇 / 行业研报 {evidence['source_counts']['eastmoney_industry_reports']} 篇 / 财联社电报 {evidence['source_counts']['cls_telegraph']} 条 / 新浪宏观 {evidence['source_counts']['sina_macro']} 条",
        f"- **宏观体制研判**：{decision.get('market_regime_assessment')}",
        f"- **本期入选主题数**：**{decision.get('selected_theme_count')} 个**（宁缺毋滥，不凑数） — {decision.get('selection_rationale_summary')}",
        "",
        "## 一、当期可执行主线（Active Themes）",
        "",
    ]
    for it in decision.get("active_themes", []):
        codes = ", ".join(f"`{c}`" for c in it.get("etf_codes", []))
        ev_str = "；".join(str(e) for e in it.get("cited_evidence", []))
        lines += [
            f"### {it.get('rank')}. {it.get('theme_name_cn')}（`{it.get('theme_id')}` · ETF: {codes} · 置信度: `{it.get('conviction')}` · 建议仓位: `{it.get('suggested_weight_range_pct')}`）",
            f"- **核心叙事**：{it.get('narrative_thesis')}",
            f"- **边际催化**：{it.get('marginal_catalyst')}",
            f"- **研报/新闻出处**：{ev_str}",
            f"- **缠论与波动率校验**：{it.get('chan_structure_check')}",
            f"- **证伪与硬止损**：{it.get('invalidation_rule')}",
            "",
        ]
    watch = decision.get("watchlist_catalysts") or []
    if watch:
        lines += ["## 二、右侧预备观察池（Watchlist Catalysts · 暂不提前重仓）", ""]
        for w in watch:
            lines += [
                f"- **{w.get('theme_name_cn')}**（`{', '.join(w.get('etf_codes', []))}` | 窗口：{w.get('catalyst_window')}）：暂未入选原因——{w.get('why_not_active_yet')}；**右侧切入条件**——{w.get('right_side_trigger')}",
            ]
        lines.append("")
    rej = decision.get("rejected_themes_brief") or []
    if rej:
        lines += ["## 三、其余主题淘汰摘要", ""]
        for r in rej:
            lines.append(f"- `{r.get('theme_id')}`：{r.get('reason')}")
        lines.append("")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="LLM × Broker Research & News Theme Investment Committee")
    parser.add_argument("--period", default="2027Q1", help="Effective period label, e.g. 2027Q1 or 2027-01")
    parser.add_argument("--horizon", choices=["Q", "M"], default="Q")
    parser.add_argument("--lookback-days", type=int, default=30)
    parser.add_argument("--out", default="reports/theme_research")
    args = parser.parse_args()

    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    print(f"[1/3] Collecting live broker research reports, financial news wires & Chan telemetry ({args.period})...", flush=True)
    evidence = collect_live_evidence(out_dir=out_dir, lookback_days=args.lookback_days)
    (out_dir / "llm_evidence_pack.json").write_text(
        json.dumps(evidence, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(f"  Evidence counts: {evidence['source_counts']}", flush=True)

    user_prompt = build_user_prompt(evidence, period=args.period, horizon=args.horizon)
    (out_dir / f"llm_prompt_{args.period}.md").write_text(
        f"# System Prompt\n\n{SYSTEM_PROMPT}\n\n---\n\n# User Prompt\n\n{user_prompt}\n",
        encoding="utf-8",
    )

    api_key = os.getenv("LLM_API_KEY", "").strip()
    base_url = os.getenv("LLM_BASE_URL", "https://api.openai.com/v1").strip()
    model = os.getenv("LLM_MODEL", "gpt-4o").strip()

    if not api_key:
        print(
            "[2/3] LLM_API_KEY is not set -> Saved live evidence pack (`llm_evidence_pack.json`) "
            f"and Agent-ready prompt (`llm_prompt_{args.period}.md`). Skipping external LLM API call.",
            flush=True,
        )
        return

    print(f"[2/3] Calling LLM Investment Committee ({model} @ {base_url})...", flush=True)
    decision = call_llm_committee(SYSTEM_PROMPT, user_prompt, api_key=api_key, base_url=base_url, model=model)
    (out_dir / f"llm_theme_decision_{args.period}.json").write_text(
        json.dumps(decision, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    md = render_decision_markdown(decision, evidence, model_name=model)
    (out_dir / f"llm_theme_decision_{args.period}.md").write_text(md, encoding="utf-8")
    print(f"[3/3] Saved validated {decision['selected_theme_count']}-theme LLM decision to {out_dir}/llm_theme_decision_{args.period}.md", flush=True)


if __name__ == "__main__":
    main()
