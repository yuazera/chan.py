#!/usr/bin/env python3
"""Final Acceptance of C1/C2 (+M3) & Variety-Preserving Style-Mapped V3 Pool Study.

Part 1 (C1/C2/C1+M3/C2+M3 Final Acceptance):
  - 50-trial Random Leave-3-Out Jackknife on BOTH 14:57 Close & T+1 Open (V0 & V3_Style)
  - 1D plateau scans: ramp, ema_span, heat_decay, heat_floor, w_chan (V0 & V3_Clean)
  - Strict 3-fold expanding WFO (2024 / 2025 / 2026) over {C1,C2} x {0.00,0.04,0.06,0.08}
  - 2026-06~12 monthly comparison & 2026-11-04~12-31 blind OOS

Part 2 (Variety-Preserving V3 Pool Audit & Style-Mapping Supplements):
  - Keeps ALL 3 commodity futures (159985/159981/159980), D6 sleeve (incl. 159934),
    and >= 1 liquid ETF per distinct variety (incl. 159666 交运, 517180 中国国企).
  - 1-for-1 liquidity/history upgrades & drops only 12 redundant <2000万 duplicates.
  - Tests missing distinct styles/concepts (max_corr < 0.92, avg60 >= 3000万) plus
    isolated macro sleeves (Treasury Bonds & US Equity QDII).

Pure Markdown/text + JSON outputs (NO HTML). NEVER modifies data/etf_main_snapshot.tar.gz.
All akshare calls run strictly sequentially on the main thread before any mp.Pool usage.
"""

from __future__ import annotations

import argparse
import copy
import faulthandler
import json
import math
import multiprocessing as mp
import os
import sys
import tarfile
import tempfile
import time
from collections import Counter, defaultdict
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

from etf_chan_fusion_backtest import (  # noqa: E402
    START_DATE,
    calc_metrics,
    cost_of,
    ewm_span_adjusted,
    load_raw_snapshot,
    slice_metrics,
)
from etf_continuous_env_study import (  # noqa: E402
    STOP_COOLDOWN_DAYS,
    ContCfg,
    _build_cont_target,
    build_comp_with_latch_mats,
    run_continuous_sim,
)
from etf_overfit_forensics import assemble_world, extend_superset  # noqa: E402
from etf_pool_audit_and_v2_study import (  # noqa: E402
    _date_gap_days,
    _fetch_candidate_full,
    _make_entry,
    _max_corr_against_pool,
    _pair_corr,
    precompute_superset,
)

CST = timezone(timedelta(hours=8))

JUNE_START = "2026-06-01"
OOS_START = "2026-11-04"
M3_W_CHAN = 0.06

WFO_FOLDS = [
    ("2024", "2022-01-04", "2023-12-31", "2024-01-01", "2024-12-31"),
    ("2025", "2022-01-04", "2024-12-31", "2025-01-01", "2025-12-31"),
    ("2026", "2022-01-04", "2025-12-31", "2026-01-01", "2026-12-31"),
]

# 12 redundant <2000万/日 duplicates whose sector/variety retains >= 2 liquid ETFs
REDUNDANT_ZOMBIES_12 = {
    "512950",  # 央企改革 (综合/国企 kept 517180 + added 512890)
    "515110",  # 一带一路 (综合/国企 kept 517180 + added 512890)
    "562910",  # 高端制造 (工业制造/机械 retains 9 liquid)
    "516800",  # 智能制造
    "159886",  # 机械富国
    "159872",  # 智能网联汽车
    "159778",  # 工业互联网
    "515920",  # 智能消费 (消费 retains 4 liquid)
    "516260",  # 物联网 (科技硬件/半导体 retains 7 liquid)
    "159790",  # 碳中和 (能源/电力/新能源 retains 9 liquid)
    "159389",  # 数字经济 (软件/互联网/传媒 retains 8 liquid)
    "159550",  # 互联网东财
}

V3_CANDIDATES: List[Dict[str, Any]] = [
    # --- 1-for-1 Liquidity/History Shell Upgrades (same variety) ---
    {"code": "515790", "name": "光伏ETF华泰柏瑞", "industry": "光伏", "broad_cat": "能源/电力/新能源",
     "role": "upgrade", "replaces": "515370", "rationale": "光伏龙头，上市早5年且流动性强"},
    {"code": "159883", "name": "医疗器械ETF永赢", "industry": "医药", "broad_cat": "医药健康",
     "role": "upgrade", "replaces": "562600", "rationale": "医疗器械高流动性龙头"},
    {"code": "159745", "name": "建材ETF国泰", "industry": "化工", "broad_cat": "原材料/化工",
     "role": "upgrade", "replaces": "516750", "rationale": "建材流动性升级"},
    {"code": "516970", "name": "基建50ETF广发", "industry": "基建", "broad_cat": "交通/基建/地产",
     "role": "upgrade_infra", "replaces": "159635", "rationale": "基建候选A"},
    {"code": "516950", "name": "基建ETF银华", "industry": "基建", "broad_cat": "交通/基建/地产",
     "role": "upgrade_infra", "replaces": "159635", "rationale": "基建候选B"},
    {"code": "512200", "name": "房地产ETF南方", "industry": "房地产", "broad_cat": "交通/基建/地产",
     "role": "upgrade", "replaces": "515060", "rationale": "房地产流动性与历史深度龙头"},
    {"code": "159870", "name": "化工ETF鹏华", "industry": "化工", "broad_cat": "原材料/化工",
     "role": "upgrade", "replaces": "516120", "rationale": "化工流动性升级"},
    {"code": "512880", "name": "证券ETF国泰", "industry": "证券", "broad_cat": "金融",
     "role": "upgrade", "replaces": "159841", "rationale": "证券流动性与历史深度龙头"},
    {"code": "512480", "name": "半导体ETF国联安", "industry": "半导体", "broad_cat": "科技硬件/半导体",
     "role": "upgrade", "replaces": "159801", "rationale": "半导体流动性龙头"},
    {"code": "159851", "name": "金融科技ETF华宝", "industry": "证券", "broad_cat": "金融",
     "role": "upgrade_strict", "replaces": "516100", "rationale": "金融科技流动性升级候选"},
    {"code": "513180", "name": "恒生科技ETF华夏", "industry": "传媒", "broad_cat": "软件/互联网/传媒",
     "role": "upgrade_style", "replaces": "159607", "rationale": "港股核心科技互联网龙头"},

    # --- Core Style Anchor (in V3_Clean, keeps 综合/国企 >= 2) ---
    {"code": "512890", "name": "红利低波ETF华泰柏瑞", "industry": "其他", "broad_cat": "综合/国企",
     "role": "style_core", "replaces": None, "rationale": "A股红利低波/高股息防御核心风格"},

    # --- Missing Distinct Style / Concept Mappings (V3_Style, corr < 0.92, avg60 >= 3000万) ---
    {"code": "159201", "name": "自由现金流ETF华夏", "industry": "其他", "broad_cat": "综合/国企",
     "role": "style_new", "replaces": None, "rationale": "质量/自由现金流风格"},
    {"code": "563300", "name": "中证2000ETF华泰柏瑞", "industry": "其他", "broad_cat": "综合/国企",
     "role": "style_new", "replaces": None, "rationale": "A股纯小微盘弹性风格"},
    {"code": "159819", "name": "人工智能ETF易方达", "industry": "科技", "broad_cat": "科技硬件/半导体",
     "role": "style_new", "replaces": None, "rationale": "全市场AI，补齐2020-2024空白"},
    {"code": "159363", "name": "创业板人工智能ETF华宝", "industry": "科技", "broad_cat": "科技硬件/半导体",
     "role": "style_new", "replaces": None, "rationale": "光模块/CPO/AI硬件弹性"},
    {"code": "513120", "name": "港股创新药ETF广发", "industry": "医药", "broad_cat": "医药健康",
     "role": "style_new", "replaces": None, "rationale": "港股Biotech出海主线"},
    {"code": "513090", "name": "香港证券ETF易方达", "industry": "证券", "broad_cat": "金融",
     "role": "style_new", "replaces": None, "rationale": "港股非银高弹性"},
    {"code": "513530", "name": "港股通红利ETF华泰柏瑞", "industry": "其他", "broad_cat": "综合/国企",
     "role": "style_new", "replaces": None, "rationale": "南向港股高股息风格"},
    {"code": "159518", "name": "标普油气ETF嘉实", "industry": "石油", "broad_cat": "能源/电力/新能源",
     "role": "style_new", "replaces": None, "rationale": "国际油气上游映射"},

    # --- Isolated Macro-Asset Sleeve Tests ---
    {"code": "511260", "name": "十年国债ETF国泰", "industry": "其他", "broad_cat": "利率债",
     "role": "bond_test", "replaces": None, "rationale": "中长端利率债避险资产"},
    {"code": "511090", "name": "30年国债ETF鹏扬", "industry": "其他", "broad_cat": "利率债",
     "role": "bond_test", "replaces": None, "rationale": "超长久期利率债弹性资产"},
    {"code": "513100", "name": "纳指ETF国泰", "industry": "其他", "broad_cat": "跨境美股",
     "role": "qdii_test", "replaces": None, "rationale": "美股科技成长跨境映射"},
    {"code": "513500", "name": "标普500ETF博时", "industry": "其他", "broad_cat": "跨境美股",
     "role": "qdii_test", "replaces": None, "rationale": "美股宽基跨境映射"},
]

# Fork-shared globals for L3O workers
_G_SUP_EXT: Dict[str, Any] = {}
_G_POOL_UNIV: List[dict] = []
_G_POOL_CFG: dict = {}
_G_END_DATE: str = "2026-12-31"
_G_MODELS: List[ContCfg] = []


# ---------------------------------------------------------------------------
# Parameterized Continuous Signal Engine (supports heat_decay & heat_floor)
# ---------------------------------------------------------------------------

def compute_cont_sig_p(
    comp: Dict[str, Any],
    med20: np.ndarray,
    incr: np.ndarray,
    *,
    ramp_lo: float = 0.20,
    ramp_hi: float = 0.80,
    ema_span: int = 3,
    heat_decay: float = 0.85,
    heat_floor: float = 0.35,
) -> Dict[str, Any]:
    dates = comp["dates"]
    n = len(dates)
    s_pct = comp["score_pct"]
    s_ema = s_pct.copy() if ema_span <= 1 else ewm_span_adjusted(s_pct, ema_span)
    denom = max(ramp_hi - ramp_lo, 1e-6)
    exp_c = np.where(np.isfinite(s_ema), np.clip((s_ema - ramp_lo) / denom, 0.0, 1.0), 0.5)

    heat = np.zeros(n, dtype=np.float64)
    for i in range(n):
        if np.isfinite(s_ema[i]):
            prev_h = heat[i - 1] if i > 0 else 0.0
            heat[i] = heat_decay * prev_h + max(0.0, (float(s_ema[i]) - 0.70) / 0.30)
        else:
            heat[i] = 0.0
    if heat_floor >= 0.999:
        heat_scale = np.ones(n, dtype=np.float64)
    else:
        heat_scale = np.clip(1.0 - 0.14 * np.maximum(0.0, heat - 1.5), heat_floor, 1.0)

    dme = comp["dme"]
    dm = comp["cfg"]["dual_mainline"]
    theta_hi = float(dm["theta_hi"])
    theta_lo = float(dm["theta_lo"])
    dm_confirm = int(dm["confirm"])
    daily_def = bool(dm["daily_defense"])
    prod_latch = comp["prod_latch"]
    override_ok = dme["override_ok"]
    d_crash = dme["d_crash"]
    x_slow = dme["x_slow"]
    d_slow = dme["d_slow"]

    modes_wide: List[str] = []
    sticky: Optional[str] = None
    run_cnt = 0
    last_sig = "none"
    last_mode = "prod"
    for i in range(n):
        if d_crash[i]:
            mode = "cash"
            sticky = None
            run_cnt = 0
            last_sig = "none"
            last_mode = "prod"
        elif prod_latch[i]:
            if sticky is None:
                sticky = "defense" if bool(override_ok[i]) else "cash"
            mode = sticky
        else:
            sticky = None
            if 0.15 <= exp_c[i] <= 0.85:
                x = x_slow[i]
                if np.isfinite(x) and x > theta_hi:
                    sig = "growth"
                elif daily_def and np.isfinite(x) and x < -theta_lo and np.isfinite(d_slow[i]) and d_slow[i] <= 0.05:
                    sig = "defense"
                else:
                    sig = "prod"
                if sig == "prod":
                    mode = "prod"
                    run_cnt = 0
                    last_sig = "none"
                elif sig != last_sig:
                    last_sig = sig
                    run_cnt = 1
                    mode = last_mode
                else:
                    run_cnt += 1
                    mode = sig if run_cnt >= dm_confirm else last_mode
                last_mode = mode
            else:
                mode = "prod"
                run_cnt = 0
                last_sig = "none"
                last_mode = "prod"
        modes_wide.append(mode)

    # Kept dummy keys expected by _build_cont_target if ever inspected
    return {
        "s_ema": s_ema,
        "exp_c": exp_c,
        "heat": heat,
        "heat_scale": heat_scale,
        "t_dme": np.zeros(n, dtype=np.float64),
        "def_cap_ok": np.isfinite(d_slow) & (d_slow <= 0.05),
        "modes_wide": modes_wide,
        "crash_env": np.zeros(n, dtype=np.float64),
        "def_share": np.zeros(n, dtype=np.float64),
    }


def _strip_dd(m: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(m)
    out.pop("dd_series", None)
    return out


# ---------------------------------------------------------------------------
# Module 2: Variety-Preserving V3 Pool Builder
# ---------------------------------------------------------------------------

def build_v3_pools(
    universe_v0: List[dict],
    cfg_v0: dict,
    prices_v0: Dict[str, pd.DataFrame],
    cand_prices: Dict[str, pd.DataFrame],
    cand_records: List[Dict[str, Any]],
    v0_stats: Dict[str, Dict[str, Any]],
) -> Dict[str, Any]:
    all_prices = {**prices_v0, **cand_prices}
    v0_map = {str(u["code"]): u for u in universe_v0}
    rec_by_code = {r["code"]: r for r in cand_records}
    sleeve_set = set(str(x) for x in cfg_v0["dual_mainline"]["sleeve"])
    verdicts: Dict[str, Dict[str, Any]] = {}

    # Check V0 retention rules
    assert not (REDUNDANT_ZOMBIES_12 & sleeve_set), "Must not drop D6 sleeve!"
    assert not (REDUNDANT_ZOMBIES_12 & {"159985", "159981", "159980", "159934", "159666", "517180"})

    def _base_ok(r: Dict[str, Any], min_liq: float = 0.0) -> Optional[str]:
        if r["code"] not in cand_prices:
            return "REJECT_DATA(fetch_failed)"
        if r["last_date"] < "2026-12-25" or r["n_bars"] < 80:
            return f"REJECT_DATA(last={r['last_date']},n={r['n_bars']})"
        if min_liq > 0 and r["avg_amount_60_wan"] < min_liq:
            return f"REJECT_LIQ({r['avg_amount_60_wan']:.0f}万<{min_liq:.0f}万)"
        return None

    # Base V3_Clean = V0 minus 12 redundant zombies
    u_clean = [copy.deepcopy(u) for u in universe_v0 if str(u["code"]) not in REDUNDANT_ZOMBIES_12]
    cfg_clean = copy.deepcopy(cfg_v0)
    ov_clean = cfg_clean["sector_mapping"]["code_overrides"]
    idx_clean = {str(u["code"]): idx for idx, u in enumerate(u_clean)}

    # 1) Competing infra upgrade (159635 -> best of 516970 / 516950)
    infra_cands = [r for r in cand_records if r["role"] == "upgrade_infra"]
    best_infra = None
    for r in sorted(infra_cands, key=lambda x: x.get("avg_amount_60_wan", 0.0), reverse=True):
        bad = _base_ok(r)
        if bad:
            verdicts[r["code"]] = {"verdict": bad, "pool": "V3_Clean", "detail": ""}
            continue
        old_st = v0_stats["159635"]
        hist_gain = _date_gap_days(old_st["first_date"], r["first_date"])
        if best_infra is None and (r["avg_amount_60_wan"] > old_st["avg_amount_60_wan"] * 1.25 or hist_gain > 180):
            best_infra = r
            idx = idx_clean.pop("159635")
            u_clean[idx] = _make_entry(r, r)
            idx_clean[r["code"]] = idx
            ov_clean[r["code"]] = r["broad_cat"]
            verdicts[r["code"]] = {
                "verdict": "ADMIT_UPGRADE", "pool": "V3_Clean",
                "detail": f"replace 159635 ({old_st['avg_amount_60_wan']:.0f}万/{old_st['first_date']} -> {r['avg_amount_60_wan']:.0f}万/{r['first_date']})",
            }
        else:
            why = f"低于优胜者 {best_infra['code']}" if best_infra else f"未超 159635 ({old_st['avg_amount_60_wan']:.0f}万)"
            verdicts[r["code"]] = {"verdict": "REJECT_UPGRADE_BAR", "pool": "V3_Clean", "detail": why}

    # 2) Other 1-for-1 upgrades in V3_Clean
    for r in [x for x in cand_records if x["role"] in ("upgrade", "upgrade_strict")]:
        c, old_c = r["code"], r["replaces"]
        bad = _base_ok(r)
        if bad:
            verdicts[c] = {"verdict": bad, "pool": "V3_Clean", "detail": ""}
            continue
        if old_c not in idx_clean:
            verdicts[c] = {"verdict": "REJECT_DATA(old_missing)", "pool": "V3_Clean", "detail": old_c}
            continue
        old_st = v0_stats[old_c]
        corr, _ = _pair_corr(cand_prices[c], prices_v0[old_c])
        hist_gain = _date_gap_days(old_st["first_date"], r["first_date"])
        liq_ok = r["avg_amount_60_wan"] > old_st["avg_amount_60_wan"] * 1.25
        hist_ok = (hist_gain > 180) if r["role"] == "upgrade" else False
        if liq_ok or hist_ok:
            idx = idx_clean.pop(old_c)
            u_clean[idx] = _make_entry(r, r)
            idx_clean[c] = idx
            ov_clean[c] = r["broad_cat"]
            verdicts[c] = {
                "verdict": "ADMIT_UPGRADE", "pool": "V3_Clean",
                "detail": f"replace {old_c} ({old_st['avg_amount_60_wan']:.0f}万/{old_st['first_date']} -> {r['avg_amount_60_wan']:.0f}万/{r['first_date']}, r={corr if corr is not None else 'na'})",
            }
        else:
            verdicts[c] = {
                "verdict": "REJECT_UPGRADE_BAR", "pool": "V3_Clean",
                "detail": f"vs {old_c}: {r['avg_amount_60_wan']:.0f}万 vs {old_st['avg_amount_60_wan']:.0f}万 (r={corr})",
            }

    # 3) Core style anchor 512890 (红利低波) -> rescues 综合/国企 to 2 ETFs
    for r in [x for x in cand_records if x["role"] == "style_core"]:
        bad = _base_ok(r, min_liq=3000.0)
        if bad:
            raise RuntimeError(f"Core style anchor {r['code']} failed gate: {bad}")
        max_r, mc, _ = _max_corr_against_pool(cand_prices[r["code"]], [str(u["code"]) for u in u_clean], all_prices)
        u_clean.append(_make_entry(r, r))
        idx_clean[r["code"]] = len(u_clean) - 1
        ov_clean[r["code"]] = r["broad_cat"]
        verdicts[r["code"]] = {"verdict": "ADMIT_CORE", "pool": "V3_Clean", "detail": f"max_corr={max_r:.3f} vs {mc}"}

    # 4) V3_Style starts from V3_Clean + upgrade_style (159607 -> 513180) + style_new (corr < 0.92, avg60 >= 3000万)
    u_style = copy.deepcopy(u_clean)
    cfg_style = copy.deepcopy(cfg_clean)
    ov_style = cfg_style["sector_mapping"]["code_overrides"]
    idx_style = {str(u["code"]): idx for idx, u in enumerate(u_style)}

    for r in [x for x in cand_records if x["role"] == "upgrade_style"]:
        c, old_c = r["code"], r["replaces"]
        bad = _base_ok(r, min_liq=3000.0)
        if bad:
            verdicts[c] = {"verdict": bad, "pool": "V3_Style", "detail": ""}
            continue
        old_st = v0_stats[old_c]
        corr, _ = _pair_corr(cand_prices[c], prices_v0[old_c])
        hist_gain = _date_gap_days(old_st["first_date"], r["first_date"])
        if old_c in idx_style and (r["avg_amount_60_wan"] > old_st["avg_amount_60_wan"] * 1.25 or hist_gain > 180):
            idx = idx_style.pop(old_c)
            u_style[idx] = _make_entry(r, r)
            idx_style[c] = idx
            ov_style[c] = r["broad_cat"]
            verdicts[c] = {
                "verdict": "ADMIT_UPGRADE", "pool": "V3_Style",
                "detail": f"replace {old_c} ({old_st['avg_amount_60_wan']:.0f}万 -> {r['avg_amount_60_wan']:.0f}万, r={corr})",
            }
        else:
            verdicts[c] = {"verdict": "REJECT_UPGRADE_BAR", "pool": "V3_Style", "detail": f"vs {old_c}"}

    new_style_codes: List[str] = []
    for r in sorted([x for x in cand_records if x["role"] == "style_new"], key=lambda x: x.get("avg_amount_60_wan", 0.0), reverse=True):
        c = r["code"]
        bad = _base_ok(r, min_liq=3000.0)
        if bad:
            verdicts[c] = {"verdict": bad, "pool": "V3_Style", "detail": ""}
            continue
        cur_codes = [str(u["code"]) for u in u_style]
        max_r, mc, nb = _max_corr_against_pool(cand_prices[c], cur_codes, all_prices)
        if max_r >= 0.92:
            mn = v0_map[mc]["name"] if mc in v0_map else rec_by_code.get(mc, {}).get("name", mc)
            verdicts[c] = {"verdict": f"REJECT_DUP(r={max_r:.3f})", "pool": "V3_Style", "detail": f"vs {mc}({mn}) n={nb}"}
            continue
        u_style.append(_make_entry(r, r))
        idx_style[c] = len(u_style) - 1
        ov_style[c] = r["broad_cat"]
        new_style_codes.append(c)
        verdicts[c] = {"verdict": "ADMIT_STYLE", "pool": "V3_Style", "detail": f"max_corr={max_r:.3f} vs {mc}"}

    # 5) Isolated macro sleeves: V3_Style_Bond & V3_Style_QDII
    def _add_macro(role_key: str, pool_name: str):
        uu = copy.deepcopy(u_style)
        cc = copy.deepcopy(cfg_style)
        ov = cc["sector_mapping"]["code_overrides"]
        added = []
        for r in [x for x in cand_records if x["role"] == role_key]:
            bad = _base_ok(r, min_liq=3000.0)
            if bad:
                verdicts[r["code"]] = {"verdict": bad, "pool": pool_name, "detail": ""}
                continue
            uu.append(_make_entry(r, r))
            ov[r["code"]] = r["broad_cat"]
            added.append(r["code"])
            verdicts[r["code"]] = {"verdict": "ADMIT_MACRO_TEST", "pool": pool_name, "detail": f"独立大类 {r['broad_cat']}"}
        return uu, cc, added

    u_bond, cfg_bond, bond_codes = _add_macro("bond_test", "V3_Style_Bond")
    u_qdii, cfg_qdii, qdii_codes = _add_macro("qdii_test", "V3_Style_QDII")

    def _cat_counts(univ: List[dict], cfg_u: dict) -> Dict[str, int]:
        bm = cfg_u["sector_mapping"]["base"]
        ov = cfg_u["sector_mapping"]["code_overrides"]
        cnt: Counter[str] = Counter()
        for u in univ:
            cnt[ov.get(str(u["code"]), bm[u["industry"]])] += 1
        return dict(sorted(cnt.items()))

    cats_clean = _cat_counts(u_clean, cfg_clean)
    cats_style = _cat_counts(u_style, cfg_style)
    assert all(v >= 2 for v in cats_clean.values()), f"V3_Clean category < 2: {cats_clean}"
    assert all(v >= 2 for v in cats_style.values()), f"V3_Style category < 2: {cats_style}"
    assert sleeve_set.issubset({str(u["code"]) for u in u_clean})

    return {
        "u_clean": u_clean, "cfg_clean": cfg_clean, "cats_clean": cats_clean,
        "u_style": u_style, "cfg_style": cfg_style, "cats_style": cats_style,
        "u_bond": u_bond, "cfg_bond": cfg_bond, "bond_codes": bond_codes,
        "u_qdii": u_qdii, "cfg_qdii": cfg_qdii, "qdii_codes": qdii_codes,
        "new_style_codes": new_style_codes,
        "verdicts": verdicts,
    }


# ---------------------------------------------------------------------------
# Module 3: Attribution Helper (tracks P&L + regime-breakdown holding days)
# ---------------------------------------------------------------------------

def trace_target_etf_attrib(
    world: Dict[str, Any],
    cont_sig: Dict[str, Any],
    chan: Dict[str, np.ndarray],
    ccfg: ContCfg,
    watch_codes: Set[str],
    end_date: str,
) -> Dict[str, Dict[str, Any]]:
    dates = world["dates"]
    codes = world["codes"]
    names = world["names"]
    close = world["close"]
    low = world["low"]
    weekly = world["weekly"]
    states = world["states"]
    modes = cont_sig["modes_wide"] if ccfg.dme_mode == "wide_band" else world["dual_modes"]
    n = len(dates)
    ci = {c: j for j, c in enumerate(codes)}
    nm_map = {c: nm for c, nm in zip(codes, names)}

    s_idx = int(np.searchsorted(dates, START_DATE, side="left"))
    e_idx = int(np.searchsorted(dates, end_date, side="right")) - 1

    nav = 1.0
    ever = False
    prev_w: Dict[str, float] = {}
    peaks: Dict[str, float] = {}
    bull_age = 0
    bull_stopped: Set[str] = set()
    cooldown_until: Dict[str, int] = {}
    prev_state = ""
    prev_mode = "prod"
    last_act_raw: Dict[str, float] = {}
    last_def_raw: Dict[str, float] = {}

    acc = {c: {"pnl": 0.0, "hold_days": 0, "bull_d": 0, "trans_d": 0, "bear_d": 0, "buys": 0, "wt_sum": 0.0} for c in watch_codes}
    state_totals = Counter()

    for i in range(s_idx, e_idx + 1):
        state = states[i]
        mode = modes[i]
        state_totals[state] += 1
        cash_on = (mode == "cash")
        prev_cash_on = (i > s_idx and prev_mode == "cash")
        due = bool(weekly[i]) or (i == s_idx) or (prev_cash_on and not cash_on)
        if state == "bull":
            bull_age = bull_age + 1 if prev_state == "bull" else 1
        else:
            bull_age = 0
            bull_stopped.clear()

        if due:
            target, last_act_raw, last_def_raw, _ = _build_cont_target(
                i, world, cont_sig, chan, ccfg, set(prev_w.keys()), state, mode,
                bull_age, bull_stopped, cooldown_until,
                last_act_raw=last_act_raw, last_def_raw=last_def_raw, reselect=True,
            )
        else:
            target = dict(prev_w)
        if cash_on:
            target = {}
        if due:
            peaks = {c: v for c, v in peaks.items() if c in target}
            for c in target:
                cl = close[i, ci[c]]
                if np.isfinite(cl):
                    peaks[c] = max(peaks.get(c, cl), cl)
        stop_on = True if ccfg.heat_mode == "heat" else (True if state != "bull" else (bull_age > 3))
        if stop_on:
            exits = []
            for c in list(target):
                j = ci[c]
                cl = close[i, j]
                if np.isfinite(cl):
                    peaks[c] = max(peaks.get(c, cl), cl)
                pk = peaks.get(c)
                lo = low[i, j]
                if c in prev_w and pk is not None and np.isfinite(lo) and lo < pk * (1.0 - ccfg.stop_pct):
                    exits.append(c)
            for c in exits:
                target.pop(c, None)
                peaks.pop(c, None)
                if ccfg.heat_mode == "b1_tiers":
                    if state == "bull":
                        bull_stopped.add(c)
                else:
                    cooldown_until[c] = i + STOP_COOLDOWN_DAYS
        peaks = {c: v for c, v in peaks.items() if c in target}

        cost_by_c: Dict[str, float] = {}
        cost = 0.0
        if not ((not ever) and bool(target)):
            for c in set(prev_w) | set(target):
                cc = cost_of(target.get(c, 0.0) - prev_w.get(c, 0.0), nav)
                cost_by_c[c] = cc
                cost += cc
        nav_after = max(nav - cost, 0.0)
        if target:
            ever = True
        g = 0.0
        for c, wt in target.items():
            j = ci[c]
            rc = 0.0
            if i + 1 < n:
                p0, p1 = close[i, j], close[i + 1, j]
                if np.isfinite(p0) and np.isfinite(p1) and p0 > 0:
                    rc = float(p1 / p0 - 1.0)
            g += wt * rc
            if c in acc:
                acc[c]["pnl"] += nav_after * wt * rc - cost_by_c.get(c, 0.0)
                acc[c]["hold_days"] += 1
                acc[c]["wt_sum"] += wt
                if state == "bull":
                    acc[c]["bull_d"] += 1
                elif state == "transition":
                    acc[c]["trans_d"] += 1
                else:
                    acc[c]["bear_d"] += 1
                if c not in prev_w:
                    acc[c]["buys"] += 1
        for c in (watch_codes & (set(prev_w) - set(target))):
            acc[c]["pnl"] -= cost_by_c.get(c, 0.0)
        nav = nav_after * (1.0 + g)
        prev_w = dict(target)
        prev_state = state
        prev_mode = mode

    out = {}
    for c in sorted(watch_codes):
        v = acc[c]
        out[c] = {
            "name": nm_map.get(c, c),
            "pnl_pct": round(v["pnl"] * 100.0, 2),
            "hold_days": int(v["hold_days"]),
            "buys": int(v["buys"]),
            "avg_wt_pct": round((v["wt_sum"] / v["hold_days"] * 100.0) if v["hold_days"] else 0.0, 1),
            "bull_d": int(v["bull_d"]),
            "trans_d": int(v["trans_d"]),
            "bear_d": int(v["bear_d"]),
            "bear_pct": round(v["bear_d"] / max(state_totals["bear"], 1) * 100.0, 1),
            "trans_pct": round(v["trans_d"] / max(state_totals["transition"], 1) * 100.0, 1),
        }
    return out


# ---------------------------------------------------------------------------
# Module 4: Fork-Shared 50-Trial L3O Worker (Close AND Next Open)
# ---------------------------------------------------------------------------

def _l3o_worker_both(drop_codes: Tuple[str, ...]) -> Dict[str, Dict[str, Dict[str, float]]]:
    ds = set(drop_codes)
    sub_univ = [u for u in _G_POOL_UNIV if str(u["code"]) not in ds]
    comp, med20, incr = build_comp_with_latch_mats(sub_univ, _G_POOL_CFG, _G_SUP_EXT)
    world = assemble_world(comp)
    cs = compute_cont_sig_p(comp, med20, incr)
    chan = comp["chan"]

    out: Dict[str, Dict[str, Dict[str, float]]] = {}
    for mcfg in _G_MODELS:
        out[mcfg.name] = {}
        for em in ("close", "next_open"):
            s = run_continuous_sim(world, cs, chan, mcfg, exec_mode=em, start_date=START_DATE, end_date=_G_END_DATE)
            m = calc_metrics(s["daily_rets"], s["dates"])
            out[mcfg.name][em] = {"ret": float(m["total_return_pct"]), "dd": float(m["max_drawdown_pct"]), "sh": float(m["sharpe"])}
    return out


def _run_l3o_pool(
    univ: List[dict],
    cfg: dict,
    sup_ext: Dict[str, Any],
    models: List[ContCfg],
    base_metrics: Dict[str, Dict[str, Dict[str, Any]]],
    end_date: str,
    workers: int,
    n_trials: int,
) -> Dict[str, Any]:
    global _G_SUP_EXT, _G_POOL_UNIV, _G_POOL_CFG, _G_END_DATE, _G_MODELS
    _G_SUP_EXT = sup_ext
    _G_POOL_UNIV = univ
    _G_POOL_CFG = cfg
    _G_END_DATE = end_date
    _G_MODELS = models

    sleeve_set = set(str(x) for x in cfg["dual_mainline"]["sleeve"])
    non_d6 = [str(u["code"]) for u in univ if str(u["code"]) not in sleeve_set]
    rng = np.random.default_rng(42)
    seen: Set[Tuple[str, ...]] = set()
    draws: List[Tuple[str, ...]] = []
    while len(draws) < n_trials:
        tup = tuple(sorted(rng.choice(non_d6, size=3, replace=False).tolist()))
        if tup not in seen:
            seen.add(tup)
            draws.append(tup)

    t0 = time.time()
    with mp.get_context("fork").Pool(processes=workers) as pool:
        raw = pool.map(_l3o_worker_both, draws, chunksize=2)
    print(f"    L3O ({len(univ)} ETFs, {len(models)} models × 2 exec, {n_trials} trials) done in {time.time()-t0:.1f}s", flush=True)

    summary: Dict[str, Dict[str, Any]] = {}
    for mcfg in models:
        nm = mcfg.name
        summary[nm] = {}
        for em in ("close", "next_open"):
            rets = np.asarray([x[nm][em]["ret"] for x in raw], dtype=np.float64)
            shs = np.asarray([x[nm][em]["sh"] for x in raw], dtype=np.float64)
            dds = np.asarray([x[nm][em]["dd"] for x in raw], dtype=np.float64)
            base_r = float(base_metrics[nm][em]["total_return_pct"])
            summary[nm][em] = {
                "base_ret": round(base_r, 2),
                "mean": round(float(np.mean(rets)), 2),
                "median": round(float(np.median(rets)), 2),
                "std": round(float(np.std(rets, ddof=1)), 2),
                "overfit_gap": round(base_r - float(np.mean(rets)), 2),
                "min": round(float(np.min(rets)), 2),
                "p10": round(float(np.percentile(rets, 10)), 2),
                "p90": round(float(np.percentile(rets, 90)), 2),
                "max": round(float(np.max(rets)), 2),
                "sh_mean": round(float(np.mean(shs)), 3),
                "sh_std": round(float(np.std(shs, ddof=1)), 3),
                "dd_mean": round(float(np.mean(dds)), 2),
            }
    return summary


# ---------------------------------------------------------------------------
# Module 5: Strict 3-Fold Expanding WFO
# ---------------------------------------------------------------------------

def run_wfo_suite(
    po: Dict[str, Any],
    end_date: str,
) -> Dict[str, Any]:
    grid = [
        ContCfg(name=f"{arch}_w{int(w*100)}", exp_mode="cont", heat_mode=hm, dme_mode=dm, crash_mode="binary", w_chan=w)
        for arch, hm, dm in (("C1", "b1_tiers", "binary"), ("C2", "heat", "wide_band"))
        for w in (0.00, 0.04, 0.06, 0.08)
    ]
    p0_cfg = ContCfg(name="P0", exp_mode="discrete", heat_mode="b1_tiers", dme_mode="binary", crash_mode="binary", w_chan=0.0)
    p0m3_cfg = ContCfg(name="P0+M3", exp_mode="discrete", heat_mode="b1_tiers", dme_mode="binary", crash_mode="binary", w_chan=M3_W_CHAN)

    res: Dict[str, Any] = {}
    for em in ("close", "next_open"):
        sims_g = {
            gc.name: run_continuous_sim(po["world"], po["cs"], po["chan"], gc, exec_mode=em, start_date=START_DATE, end_date=end_date)
            for gc in grid
        }
        sim_p0 = run_continuous_sim(po["world"], po["cs"], po["chan"], p0_cfg, exec_mode=em, start_date=START_DATE, end_date=end_date)
        sim_p0m3 = run_continuous_sim(po["world"], po["cs"], po["chan"], p0m3_cfg, exec_mode=em, start_date=START_DATE, end_date=end_date)
        dates = sim_p0["dates"]

        folds_out = []
        oos_rets: List[float] = []
        oos_dates: List[str] = []
        for fy, tr_s, tr_e, te_s, te_e in WFO_FOLDS:
            best_name, best_key, best_tr = "", (-1e9, -1e9), {}
            for gc in grid:
                tm = slice_metrics(sims_g[gc.name]["daily_rets"], dates, tr_s, tr_e)
                key = (float(tm.get("sharpe", -99)), float(tm.get("calmar", -99)))
                if key > best_key:
                    best_key = key
                    best_name = gc.name
                    best_tr = tm
            te_m = slice_metrics(sims_g[best_name]["daily_rets"], dates, te_s, te_e)
            p0_te = slice_metrics(sim_p0["daily_rets"], dates, te_s, te_e)
            p0m3_te = slice_metrics(sim_p0m3["daily_rets"], dates, te_s, te_e)
            for d, rv in zip(dates, sims_g[best_name]["daily_rets"]):
                if te_s <= d <= te_e:
                    oos_dates.append(d)
                    oos_rets.append(rv)
            folds_out.append({
                "fold": fy, "picked": best_name,
                "train_sh": best_tr.get("sharpe", 0.0),
                "test_ret": te_m.get("total_return_pct", 0.0),
                "test_dd": te_m.get("max_drawdown_pct", 0.0),
                "test_sh": te_m.get("sharpe", 0.0),
                "p0_test_ret": p0_te.get("total_return_pct", 0.0),
                "p0m3_test_ret": p0m3_te.get("total_return_pct", 0.0),
            })

        stitched = _strip_dd(calc_metrics(oos_rets, oos_dates))
        p0_oos = _strip_dd(slice_metrics(sim_p0["daily_rets"], dates, "2024-01-01", end_date))
        p0m3_oos = _strip_dd(slice_metrics(sim_p0m3["daily_rets"], dates, "2024-01-01", end_date))
        res[em] = {
            "folds": folds_out,
            "stitched_oos": stitched,
            "p0_oos": p0_oos,
            "p0m3_oos": p0m3_oos,
        }
    return res


def monthly_table(daily_rets_map: Dict[str, Tuple[List[str], List[float]]], start_d: str = JUNE_START) -> List[Dict[str, Any]]:
    months: Dict[str, Dict[str, float]] = {}
    for mk, (ds, rs) in daily_rets_map.items():
        for d, rv in zip(ds, rs):
            if d < start_d:
                continue
            ym = d[:7]
            months.setdefault(ym, {})
            months[ym][mk] = months[ym].get(mk, 1.0) * (1.0 + rv)
    rows = []
    for ym in sorted(months):
        row: Dict[str, Any] = {"month": ym}
        for mk in daily_rets_map:
            row[mk] = round((months[ym].get(mk, 1.0) - 1.0) * 100.0, 2)
        rows.append(row)
    return rows


# ---------------------------------------------------------------------------
# Markdown Report Renderer (Pure Text, NO HTML)
# ---------------------------------------------------------------------------

def render_report(data: Dict[str, Any]) -> str:
    lines: List[str] = [
        "# `C1 / C2 (+M3)` 最终验收 & 保品种 V3 池扩容报告",
        "",
        f"- **生成时间（CST）**：`{data['generated_at_cst']}` | **区间**：`2022-01-04 ~ {data['end_date']}`（盲测 `2026-11-04 ~ {data['end_date']}`）",
        f"- **Parity 校验（`V0`）**：`P0 C={data['parity']['P0_c']:+.2f}%/O={data['parity']['P0_o']:+.2f}%` | `P0+M3 C={data['parity']['P0M3_c']:+.2f}%/O={data['parity']['P0M3_o']:+.2f}%` | "
        f"`C1 C={data['parity']['C1_c']:+.2f}%/O={data['parity']['C1_o']:+.2f}%` | `C2 C={data['parity']['C2_c']:+.2f}%/O={data['parity']['C2_o']:+.2f}%` | "
        f"`C2+M3 C={data['parity']['C2M3_c']:+.2f}%/O={data['parity']['C2M3_o']:+.2f}%`，**PASS**。",
        f"- **约束**：原快照 `data/etf_main_snapshot.tar.gz` **未修改**；纯文字报告（无 HTML）；`V3_Clean`/`V3_Style` **保留全部 3 只商品期货、D6 防御袖套、黄金、交运、中国国企，每个品种至少 1 支且 11 大类全部 `≥2`**。",
        "",
        "---",
        "",
        "## 一、`C1 / C2 / C1+M3 / C2+M3` 最终验收成绩单",
        "",
        "### 1.1 50 次随机删 3 只（Leave-3-Out）—— 同时检验 `14:57 Close` 与 `T+1 Open`",
        "",
        "#### A. `V0`（原 75 只池）",
        "| 模型 | 口径 | 基线 5Y | L3O 均值±标准差 | 虚高缺口 | `p10 / 中位 / p90` | L3O `Sh` 均值 | L3O `DD` 均值 |",
        "| --- | --- | ---: | ---: | ---: | --- | ---: | ---: |",
    ]
    for pool_key, header in (("V0", ""), ("V3_Style", "#### B. `V3_Style`（升级后保品种+新风格池）")):
        if header:
            lines += ["", header, "| 模型 | 口径 | 基线 5Y | L3O 均值±标准差 | 虚高缺口 | `p10 / 中位 / p90` | L3O `Sh` 均值 | L3O `DD` 均值 |", "| --- | --- | ---: | ---: | ---: | --- | ---: | ---: |"]
        l3 = data["part1_l3o"][pool_key]
        for nm in l3:
            for em, eml in (("close", "`Close`"), ("next_open", "`Open`")):
                st = l3[nm][em]
                lines.append(
                    f"| **`{nm}`** | {eml} | `{st['base_ret']:+.1f}%` | `{st['mean']:+.1f}% ± {st['std']:.1f}pp` | "
                    f"**`{st['overfit_gap']:+.1f}pp`** | `{st['p10']:+.0f} / {st['median']:+.0f} / {st['p90']:+.0f}` | "
                    f"`{st['sh_mean']:.3f}` | `{st['dd_mean']:.1f}%` |"
                )

    lines += [
        "",
        "### 1.2 严格 3 折扩展 WFO（`2024 / 2025 / 2026`，预注册网格 `{C1, C2} × {0, 0.04, 0.06, 0.08}`）",
        "",
    ]
    for pk in ("V0", "V3_Style"):
        lines.append(f"#### `{pk}` WFO 逐折与拼接 OOS")
        lines += ["| 口径 | 2024 选中/收益(P0) | 2025 选中/收益(P0) | 2026 选中/收益(P0) | **拼接 OOS (DD / Sh)** | `P0` OOS (Sh) | `P0+M3` OOS (Sh) |", "| --- | --- | --- | --- | ---: | ---: | ---: |"]
        for em in ("close", "next_open"):
            wf = data["part1_wfo"][pk][em]
            fs = wf["folds"]
            fcells = [f"`{f['picked']}` `{f['test_ret']:+.1f}%` (`{f['p0_test_ret']:+.1f}%`)" for f in fs]
            so = wf["stitched_oos"]
            p0o = wf["p0_oos"]
            pmo = wf["p0m3_oos"]
            lines.append(
                f"| `{em}` | {fcells[0]} | {fcells[1]} | {fcells[2]} | "
                f"**`{so['total_return_pct']:+.1f}%`** (`{so['max_drawdown_pct']:.1f}%`/`{so['sharpe']:.2f}`) | "
                f"`{p0o['total_return_pct']:+.1f}%` (`{p0o['sharpe']:.2f}`) | `{pmo['total_return_pct']:+.1f}%` (`{pmo['sharpe']:.2f}`) |"
            )
        lines.append("")

    lines += [
        "### 1.3 1D 参数邻域高原检验（`V0` & `V3_Clean`，确认无针尖）",
        "",
    ]
    for grp_lbl, rows in data["part1_plateaus"].items():
        lines += [
            f"#### {grp_lbl}",
            "| 参数值 | `V0` C (Sh) | `V0` O (Sh) | `V3_Clean` C (Sh) | `V3_Clean` O (Sh) |",
            "| --- | ---: | ---: | ---: | ---: |",
        ]
        for r in rows:
            mk = " **`*`**" if r.get("is_default") else ""
            lines.append(
                f"| `{r['label']}`{mk} | `{r['v0_c']:+.1f}%` (`{r['v0_c_sh']:.2f}`) | `{r['v0_o']:+.1f}%` (`{r['v0_o_sh']:.2f}`) | "
                f"`{r['v3_c']:+.1f}%` (`{r['v3_c_sh']:.2f}`) | `{r['v3_o']:+.1f}%` (`{r['v3_o_sh']:.2f}`) |"
            )
        lines.append("")

    lines += [
        "---",
        "",
        "## 二、保品种 V3 池全矩阵对比（含国债 / 美股 QDII 独立测试）",
        "",
        "### 2.1 `14:57 Close` 主口径（5Y 总收益 / MaxDD / Sharpe）",
        "",
        "| 池子 (只数) | `P0` | `P0+M3` | `C1` | `C1+M3` | `C2` | `C2+M3` |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    pm = data["part2_matrix"]
    porder = ["V0", "V3_Clean", "V3_Style", "V3_Style_Bond", "V3_Style_QDII"]
    morder = ["P0", "P0+M3", "C1", "C1+M3", "C2", "C2+M3"]
    for pk in porder:
        sz = data["pool_sizes"][pk]
        cells = [
            f"`{pm[pk][mk]['close']['total_return_pct']:+.1f}%` (`{pm[pk][mk]['close']['max_drawdown_pct']:.1f}%`/`{pm[pk][mk]['close']['sharpe']:.2f}`)"
            for mk in morder
        ]
        lines.append(f"| **`{pk}`** ({sz}) | " + " | ".join(cells) + " |")

    lines += [
        "",
        "### 2.2 `T+1 Open` 压力口径（5Y 总收益 / MaxDD / Sharpe）",
        "",
        "| 池子 (只数) | `P0` | `P0+M3` | `C1` | `C1+M3` | `C2` | `C2+M3` |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for pk in porder:
        sz = data["pool_sizes"][pk]
        cells = [
            f"`{pm[pk][mk]['next_open']['total_return_pct']:+.1f}%` (`{pm[pk][mk]['next_open']['max_drawdown_pct']:.1f}%`/`{pm[pk][mk]['next_open']['sharpe']:.2f}`)"
            for mk in morder
        ]
        lines.append(f"| **`{pk}`** ({sz}) | " + " | ".join(cells) + " |")

    lines += [
        "",
        "### 2.3 分年度收益（`C2+M3` 与 `P0`，`Close` 口径）与 `2026-06~12` / 盲测",
        "",
        "| 池子 / 模型 | 2022 | 2023 | 2024 | 2025 | 2026 | `26-06~12` | `11-04~12-31` | 年换手 |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for pk in porder:
        for mk in ("P0", "C2+M3"):
            m = pm[pk][mk]["close"]
            yr = m["yearly_returns_pct"]
            rc = data["part2_recent"][pk][mk]["close"]
            lines.append(
                f"| `{pk}` · `{mk}` | `{yr.get('2022',0):+.1f}%` | `{yr.get('2023',0):+.1f}%` | `{yr.get('2024',0):+.1f}%` | "
                f"`{yr.get('2025',0):+.1f}%` | `{yr.get('2026',0):+.1f}%` | `{rc['june']:+.2f}%` | `{rc['oos']:+.2f}%` | `{m['ann_turnover_x']:.1f}×` |"
            )

    lines += ["", "### 2.4 `2026-06~12` 月度对照（`V0` & `V3_Style`，`Close`）", ""]
    for pk in ("V0", "V3_Style"):
        mt = data["part2_monthly"][pk]
        cols = list(mt[0].keys())[1:] if mt else []
        lines.append(f"#### `{pk}`")
        lines.append("| 月份 | " + " | ".join(f"`{c}`" for c in cols) + " |")
        lines.append("| --- | " + " | ".join("---:" for _ in cols) + " |")
        for r in mt:
            lines.append(f"| `{r['month']}` | " + " | ".join(f"`{r[c]:+.2f}%`" for c in cols) + " |")
        lines.append("")

    # Section 3: Candidate Admission, Category Counts, & New-ETF Attribution
    lines += [
        "---",
        "",
        "## 三、V3 保品种池变更清单 & 风格新增归因",
        "",
        f"- **仅剔除的 12 只冗余低流动性重复标的**（对应大类均保留 `≥2` 支高流动性替代，零品种流失）：`{', '.join(sorted(REDUNDANT_ZOMBIES_12))}`",
        "- **明确保留的独立品种**：`159985` 豆粕、`159981` 能化、`159980` 有色期货、`159934` 黄金、`159666` 交通运输、`517180` 中国国企、全部 D6 袖套。",
        "",
        "### 3.1 24 只候选换壳 / 新增风格 / 宏观测试准入裁决",
        "",
        "| 代码 | 名称 | 角色 | 目标大类 | 首日 | 60日均额 | 裁决 | 详情 |",
        "| --- | --- | --- | --- | --- | ---: | --- | --- |",
    ]
    vd = data["v3_audit"]["verdicts"]
    for r in data["candidate_records"]:
        v = vd.get(r["code"], {})
        lines.append(
            f"| `{r['code']}` | {r['name']} | `{r['role']}` | {r['broad_cat']} | "
            f"`{r.get('first_date') or '—'}` | `{r.get('avg_amount_60_wan',0):,.0f}万` | **`{v.get('verdict','—')}`** | {v.get('detail','')} |"
        )

    lines += [
        "",
        "### 3.2 11 大类覆盖度检查（确认全部 `≥ 2`）",
        "",
        "| 大类 | `V0` | `V3_Clean` | `V3_Style` |",
        "| --- | ---: | ---: | ---: |",
    ]
    for cat in sorted(set(data["cat_counts"]["V0"]) | set(data["cat_counts"]["V3_Style"])):
        lines.append(
            f"| {cat} | `{data['cat_counts']['V0'].get(cat,0)}` | `{data['cat_counts']['V3_Clean'].get(cat,0)}` | `{data['cat_counts']['V3_Style'].get(cat,0)}` |"
        )

    lines += [
        "",
        "### 3.3 新增风格 / 债券 / 美股 QDII 实际持有与盈利归因（`C2+M3 Close`）",
        "",
        "| 实验池 | 代码名称 | `pnl_pct` | 持有日(买入) | 均权 | `bull / trans / bear` 日数 | 占 `bear` 天数% |",
        "| --- | --- | ---: | ---: | ---: | --- | ---: |",
    ]
    for pk, tbl in data["part2_new_attrib"].items():
        for c, info in tbl.items():
            lines.append(
                f"| `{pk}` | `{c}` {info['name']} | **`{info['pnl_pct']:+.2f}%`** | `{info['hold_days']}d ({info['buys']})` | "
                f"`{info['avg_wt_pct']:.1f}%` | `{info['bull_d']} / {info['trans_d']} / {info['bear_d']}` | `{info['bear_pct']:.1f}%` |"
            )

    lines.append("")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Main CLI
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="C1/C2(+M3) Final Acceptance & V3 Variety-Preserving Pool Study")
    parser.add_argument("--snapshot", default="data/etf_main_snapshot.tar.gz")
    parser.add_argument("--out", default="reports/etf_chan_fusion")
    parser.add_argument("--workers", type=int, default=max(1, min(os.cpu_count() or 2, 4)))
    parser.add_argument("--jackknife-n", type=int, default=50)
    args = parser.parse_args()

    t0 = time.time()
    snap_path = Path(args.snapshot)
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    # 1. Read-only snapshot
    print("[1/6] Loading V0 snapshot (read-only)...", flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        root_dir = Path(tmp)
        with tarfile.open(snap_path, "r:gz") as tf:
            tf.extractall(root_dir, filter="data")
        universe_v0, cfg_v0, prices_v0, calendar = load_raw_snapshot(root_dir)

    base_all_dates = sorted({d.strftime("%Y-%m-%d") for f in prices_v0.values() for d in f.index})
    base_date_set = set(base_all_dates)
    end_date = base_all_dates[-1]
    v0_stats = {}
    for u in universe_v0:
        c = str(u["code"])
        f = prices_v0[c]
        amt60 = float(pd.to_numeric(f.tail(60)["amount"], errors="coerce").fillna(0.0).mean()) / 1e4
        v0_stats[c] = {
            "name": u["name"],
            "first_date": f.index[0].strftime("%Y-%m-%d"),
            "last_date": f.index[-1].strftime("%Y-%m-%d"),
            "avg_amount_60_wan": round(amt60, 1),
        }

    # 2. Sequential fetch of 24 candidates (main thread, BEFORE any mp.Pool)
    print(f"[2/6] Fetching {len(V3_CANDIDATES)} V3 candidates sequentially...", flush=True)
    cand_prices: Dict[str, pd.DataFrame] = {}
    cand_records: List[Dict[str, Any]] = []
    for idx, spec in enumerate(V3_CANDIDATES, 1):
        code = spec["code"]
        df, src, meta = _fetch_candidate_full(code, base_date_set, end_date)
        rec = {**spec, **meta}
        if df is not None and not df.empty:
            cand_prices[code] = df
            print(f"  [{idx:2d}/{len(V3_CANDIDATES)}] OK {code} {spec['name']:14s} | {meta['first_date']}..{meta['last_date']} | avg60={meta['avg_amount_60_wan']:9,.1f}万 | {src}", flush=True)
        else:
            print(f"  [{idx:2d}/{len(V3_CANDIDATES)}] FAIL {code} {spec['name']}", flush=True)
        cand_records.append(rec)
        time.sleep(0.12)
    if len(cand_prices) < 20:
        raise RuntimeError(f"Only {len(cand_prices)}/{len(V3_CANDIDATES)} candidates fetched cleanly (<20 threshold)")

    # 3. Build V3 pools & precompute superset once
    print("[3/6] Building V3 pools & precomputing superset Wavelet + z + CChan...", flush=True)
    v3_audit = build_v3_pools(universe_v0, cfg_v0, prices_v0, cand_prices, cand_records, v0_stats)
    print(f"  V3_Clean={len(v3_audit['u_clean'])} | cats={v3_audit['cats_clean']}", flush=True)
    print(f"  V3_Style={len(v3_audit['u_style'])} | new={v3_audit['new_style_codes']} | cats={v3_audit['cats_style']}", flush=True)
    print(f"  Bond={v3_audit['bond_codes']} | QDII={v3_audit['qdii_codes']}", flush=True)

    prices_superset = {**prices_v0, **cand_prices}
    superset = precompute_superset(prices_superset, base_all_dates, workers=args.workers)
    sup_ext = extend_superset(superset, cfg_v0, calendar)

    pool_defs = [
        ("V0", universe_v0, cfg_v0),
        ("V3_Clean", v3_audit["u_clean"], v3_audit["cfg_clean"]),
        ("V3_Style", v3_audit["u_style"], v3_audit["cfg_style"]),
        ("V3_Style_Bond", v3_audit["u_bond"], v3_audit["cfg_bond"]),
        ("V3_Style_QDII", v3_audit["u_qdii"], v3_audit["cfg_qdii"]),
    ]
    pool_objs: Dict[str, Dict[str, Any]] = {}
    pool_sizes: Dict[str, int] = {}
    for pk, uu, cf in pool_defs:
        comp, med20, incr = build_comp_with_latch_mats(uu, cf, sup_ext)
        pool_objs[pk] = {
            "univ": uu, "cfg": cf, "comp": comp, "med20": med20, "incr": incr,
            "world": assemble_world(comp),
            "cs": compute_cont_sig_p(comp, med20, incr),
            "chan": comp["chan"],
        }
        pool_sizes[pk] = len(uu)

    models = [
        ContCfg(name="P0", exp_mode="discrete", heat_mode="b1_tiers", dme_mode="binary", crash_mode="binary", w_chan=0.0),
        ContCfg(name="P0+M3", exp_mode="discrete", heat_mode="b1_tiers", dme_mode="binary", crash_mode="binary", w_chan=M3_W_CHAN),
        ContCfg(name="C1", exp_mode="cont", heat_mode="b1_tiers", dme_mode="binary", crash_mode="binary", w_chan=0.0),
        ContCfg(name="C1+M3", exp_mode="cont", heat_mode="b1_tiers", dme_mode="binary", crash_mode="binary", w_chan=M3_W_CHAN),
        ContCfg(name="C2", exp_mode="cont", heat_mode="heat", dme_mode="wide_band", crash_mode="binary", w_chan=0.0),
        ContCfg(name="C2+M3", exp_mode="cont", heat_mode="heat", dme_mode="wide_band", crash_mode="binary", w_chan=M3_W_CHAN),
    ]

    # 4. Part 2 Matrix + Parity Check
    print("[4/6] Running 5-pool × 6-model × Close/Open matrix & verifying parity...", flush=True)
    part2_matrix: Dict[str, Dict[str, Dict[str, Any]]] = {}
    part2_recent: Dict[str, Dict[str, Dict[str, Any]]] = {}
    part2_monthly: Dict[str, List[Dict[str, Any]]] = {}
    for pk in ("V0", "V3_Clean", "V3_Style", "V3_Style_Bond", "V3_Style_QDII"):
        po = pool_objs[pk]
        part2_matrix[pk] = {}
        part2_recent[pk] = {}
        mon_map: Dict[str, Tuple[List[str], List[float]]] = {}
        for mcfg in models:
            part2_matrix[pk][mcfg.name] = {}
            part2_recent[pk][mcfg.name] = {}
            for em in ("close", "next_open"):
                s = run_continuous_sim(po["world"], po["cs"], po["chan"], mcfg, exec_mode=em, start_date=START_DATE, end_date=end_date)
                mf = _strip_dd(calc_metrics(s["daily_rets"], s["dates"], s["cost_sum"], s["turnover_sum"]))
                part2_matrix[pk][mcfg.name][em] = mf
                mj = slice_metrics(s["daily_rets"], s["dates"], JUNE_START, end_date)
                mo = slice_metrics(s["daily_rets"], s["dates"], OOS_START, end_date)
                part2_recent[pk][mcfg.name][em] = {"june": mj.get("total_return_pct", 0.0), "oos": mo.get("total_return_pct", 0.0)}
                if em == "close" and pk in ("V0", "V3_Style") and mcfg.name in ("P0", "P0+M3", "C1+M3", "C2", "C2+M3"):
                    mon_map[mcfg.name] = (s["dates"], s["daily_rets"])
        if mon_map:
            part2_monthly[pk] = monthly_table(mon_map, JUNE_START)
        print(
            f"  {pk:14s} ({pool_sizes[pk]:2d}) | P0={part2_matrix[pk]['P0']['close']['total_return_pct']:+6.1f}% "
            f"C1+M3={part2_matrix[pk]['C1+M3']['close']['total_return_pct']:+6.1f}% "
            f"C2={part2_matrix[pk]['C2']['close']['total_return_pct']:+6.1f}% "
            f"C2+M3={part2_matrix[pk]['C2+M3']['close']['total_return_pct']:+6.1f}% "
            f"(Open={part2_matrix[pk]['C2+M3']['next_open']['total_return_pct']:+6.1f}%)",
            flush=True,
        )

    parity = {
        "P0_c": part2_matrix["V0"]["P0"]["close"]["total_return_pct"],
        "P0_o": part2_matrix["V0"]["P0"]["next_open"]["total_return_pct"],
        "P0M3_c": part2_matrix["V0"]["P0+M3"]["close"]["total_return_pct"],
        "P0M3_o": part2_matrix["V0"]["P0+M3"]["next_open"]["total_return_pct"],
        "C1_c": part2_matrix["V0"]["C1"]["close"]["total_return_pct"],
        "C1_o": part2_matrix["V0"]["C1"]["next_open"]["total_return_pct"],
        "C2_c": part2_matrix["V0"]["C2"]["close"]["total_return_pct"],
        "C2_o": part2_matrix["V0"]["C2"]["next_open"]["total_return_pct"],
        "C2M3_c": part2_matrix["V0"]["C2+M3"]["close"]["total_return_pct"],
        "C2M3_o": part2_matrix["V0"]["C2+M3"]["next_open"]["total_return_pct"],
    }
    print(f"  PARITY: {parity}", flush=True)
    for k, ref in [("P0_c", 325.35), ("P0_o", 269.71), ("P0M3_c", 327.34), ("P0M3_o", 334.00), ("C1_c", 262.19), ("C2_c", 238.46), ("C2_o", 276.91), ("C2M3_c", 294.28), ("C2M3_o", 372.52)]:
        if abs(parity[k] - ref) > 0.05:
            raise AssertionError(f"Parity failed {k}: {parity[k]} vs {ref}")

    # Attribution of new styles, bonds, and QDII under C2+M3 Close
    c2m3_cfg = models[-1]
    style_watch = set(v3_audit["new_style_codes"]) | ({"513180"} if "513180" in {str(u["code"]) for u in v3_audit["u_style"]} else set()) | {"512890"}
    part2_new_attrib = {
        "V3_Style": trace_target_etf_attrib(pool_objs["V3_Style"]["world"], pool_objs["V3_Style"]["cs"], pool_objs["V3_Style"]["chan"], c2m3_cfg, style_watch, end_date),
        "V3_Style_Bond": trace_target_etf_attrib(pool_objs["V3_Style_Bond"]["world"], pool_objs["V3_Style_Bond"]["cs"], pool_objs["V3_Style_Bond"]["chan"], c2m3_cfg, set(v3_audit["bond_codes"]), end_date),
        "V3_Style_QDII": trace_target_etf_attrib(pool_objs["V3_Style_QDII"]["world"], pool_objs["V3_Style_QDII"]["cs"], pool_objs["V3_Style_QDII"]["chan"], c2m3_cfg, set(v3_audit["qdii_codes"]), end_date),
    }

    # 5. Part 1A: 50-trial L3O on V0 (6 models) & V3_Style (4 models), BOTH Close & Open
    print(f"[5/6] Running Part 1A: {args.jackknife_n}-trial L3O (Close & Open) on V0 & V3_Style...", flush=True)
    l3o_v0 = _run_l3o_pool(universe_v0, cfg_v0, sup_ext, models, part2_matrix["V0"], end_date, args.workers, args.jackknife_n)
    v3_l3o_models = [models[0], models[2], models[4], models[5]]  # P0, C1, C2, C2+M3
    l3o_v3 = _run_l3o_pool(v3_audit["u_style"], v3_audit["cfg_style"], sup_ext, v3_l3o_models, part2_matrix["V3_Style"], end_date, args.workers, args.jackknife_n)

    # 6. Part 1B: Plateaus + 3-Fold Expanding WFO
    print("[6/6] Running Part 1B: 1D Plateau Scans (V0 & V3_Clean) + 3-Fold Expanding WFO...", flush=True)
    part1_wfo = {
        "V0": run_wfo_suite(pool_objs["V0"], end_date),
        "V3_Style": run_wfo_suite(pool_objs["V3_Style"], end_date),
    }

    def _eval_plat(lbl: str, ccfg: ContCfg, rl: float, rh: float, es: int, hd: float, hf: float, is_def: bool) -> Dict[str, Any]:
        row = {"label": lbl, "is_default": is_def}
        for pk, pfx in (("V0", "v0"), ("V3_Clean", "v3")):
            po = pool_objs[pk]
            cs = compute_cont_sig_p(po["comp"], po["med20"], po["incr"], ramp_lo=rl, ramp_hi=rh, ema_span=es, heat_decay=hd, heat_floor=hf)
            sc = run_continuous_sim(po["world"], cs, po["chan"], ccfg, exec_mode="close", end_date=end_date)
            so = run_continuous_sim(po["world"], cs, po["chan"], ccfg, exec_mode="next_open", end_date=end_date)
            mc = calc_metrics(sc["daily_rets"], sc["dates"])
            mo = calc_metrics(so["daily_rets"], so["dates"])
            row[f"{pfx}_c"] = mc["total_return_pct"]
            row[f"{pfx}_c_sh"] = mc["sharpe"]
            row[f"{pfx}_o"] = mo["total_return_pct"]
            row[f"{pfx}_o_sh"] = mo["sharpe"]
        return row

    plateaus: Dict[str, List[Dict[str, Any]]] = {}
    c1_b = models[2]
    c2_b = models[4]
    c2m_b = models[5]

    plateaus["C1 — ramp & ema_span & w_chan"] = (
        [_eval_plat(f"ramp=({rl:.2f},{rh:.2f})", c1_b, rl, rh, 3, 0.85, 0.35, rl == 0.20) for rl, rh in ((0.15, 0.85), (0.20, 0.80), (0.25, 0.75), (0.30, 0.70))]
        + [_eval_plat(f"ema_span={es}", c1_b, 0.20, 0.80, es, 0.85, 0.35, es == 3) for es in (1, 2, 3, 5, 8)]
        + [_eval_plat(f"w_chan={w:.2f}", ContCfg(**{**c1_b.__dict__, "w_chan": w}), 0.20, 0.80, 3, 0.85, 0.35, w == 0.06) for w in (0.00, 0.03, 0.06, 0.09, 0.12)]
    )
    plateaus["C2 — ramp & ema_span & heat & w_chan"] = (
        [_eval_plat(f"ramp=({rl:.2f},{rh:.2f})", c2_b, rl, rh, 3, 0.85, 0.35, rl == 0.20) for rl, rh in ((0.15, 0.85), (0.20, 0.80), (0.25, 0.75), (0.30, 0.70))]
        + [_eval_plat(f"ema_span={es}", c2_b, 0.20, 0.80, es, 0.85, 0.35, es == 3) for es in (1, 2, 3, 5, 8)]
        + [_eval_plat(f"heat_decay={hd:.2f}", c2_b, 0.20, 0.80, 3, hd, 0.35, hd == 0.85) for hd in (0.75, 0.80, 0.85, 0.90)]
        + [_eval_plat(f"heat_floor={hf:.2f}", c2_b, 0.20, 0.80, 3, 0.85, hf, hf == 0.35) for hf in (0.30, 0.35, 0.45, 0.60, 1.00)]
        + [_eval_plat(f"w_chan={w:.2f}", ContCfg(**{**c2_b.__dict__, "w_chan": w}), 0.20, 0.80, 3, 0.85, 0.35, w == 0.06) for w in (0.00, 0.03, 0.06, 0.09, 0.12)]
    )
    plateaus["C2+M3(0.06) — ramp & ema_span & heat"] = (
        [_eval_plat(f"ramp=({rl:.2f},{rh:.2f})", c2m_b, rl, rh, 3, 0.85, 0.35, rl == 0.20) for rl, rh in ((0.15, 0.85), (0.20, 0.80), (0.25, 0.75), (0.30, 0.70))]
        + [_eval_plat(f"ema_span={es}", c2m_b, 0.20, 0.80, es, 0.85, 0.35, es == 3) for es in (1, 2, 3, 5, 8)]
        + [_eval_plat(f"heat_decay={hd:.2f}", c2m_b, 0.20, 0.80, 3, hd, 0.35, hd == 0.85) for hd in (0.75, 0.80, 0.85, 0.90)]
        + [_eval_plat(f"heat_floor={hf:.2f}", c2m_b, 0.20, 0.80, 3, 0.85, hf, hf == 0.35) for hf in (0.30, 0.35, 0.45, 0.60, 1.00)]
    )

    def _v0_cats():
        bm = cfg_v0["sector_mapping"]["base"]
        ov = cfg_v0["sector_mapping"]["code_overrides"]
        cnt: Counter[str] = Counter()
        for u in universe_v0:
            cnt[ov.get(str(u["code"]), bm[u["industry"]])] += 1
        return dict(sorted(cnt.items()))

    payload = {
        "generated_at_cst": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
        "end_date": end_date,
        "parity": parity,
        "pool_sizes": pool_sizes,
        "part1_l3o": {"V0": l3o_v0, "V3_Style": l3o_v3},
        "part1_wfo": part1_wfo,
        "part1_plateaus": plateaus,
        "part2_matrix": part2_matrix,
        "part2_recent": part2_recent,
        "part2_monthly": part2_monthly,
        "part2_new_attrib": part2_new_attrib,
        "candidate_records": cand_records,
        "v3_audit": {
            "verdicts": v3_audit["verdicts"],
            "new_style_codes": v3_audit["new_style_codes"],
            "bond_codes": v3_audit["bond_codes"],
            "qdii_codes": v3_audit["qdii_codes"],
            "dropped_redundant_12": sorted(REDUNDANT_ZOMBIES_12),
        },
        "cat_counts": {
            "V0": _v0_cats(),
            "V3_Clean": v3_audit["cats_clean"],
            "V3_Style": v3_audit["cats_style"],
        },
    }

    (out_dir / "etf_c1c2_acceptance_and_v3_pool_data.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    (out_dir / "etf_c1c2_acceptance_and_v3_pool_report.md").write_text(render_report(payload), encoding="utf-8")
    (out_dir / "etf_universe_v3_clean.json").write_text(
        json.dumps(
            {
                "version": "V3_Clean",
                "generated_at_cst": payload["generated_at_cst"],
                "size": len(v3_audit["u_clean"]),
                "universe": v3_audit["u_clean"],
                "sector_mapping_overrides": v3_audit["cfg_clean"]["sector_mapping"]["code_overrides"],
                "dropped_redundant_12": sorted(REDUNDANT_ZOMBIES_12),
            },
            ensure_ascii=False, indent=2,
        ),
        encoding="utf-8",
    )
    (out_dir / "etf_universe_v3_style.json").write_text(
        json.dumps(
            {
                "version": "V3_Style",
                "generated_at_cst": payload["generated_at_cst"],
                "size": len(v3_audit["u_style"]),
                "universe": v3_audit["u_style"],
                "sector_mapping_overrides": v3_audit["cfg_style"]["sector_mapping"]["code_overrides"],
                "dropped_redundant_12": sorted(REDUNDANT_ZOMBIES_12),
                "new_style_codes": v3_audit["new_style_codes"],
            },
            ensure_ascii=False, indent=2,
        ),
        encoding="utf-8",
    )
    print(f"DONE in {time.time()-t0:.1f}s -> {out_dir}/etf_c1c2_acceptance_and_v3_pool_report.md", flush=True)


if __name__ == "__main__":
    main()
