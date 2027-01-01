#!/usr/bin/env python3
"""Render self-contained interactive HTML big K-line chart + concise Markdown briefs.

Pure HTML/CSS/Canvas + vanilla JS (zero external CDN dependencies) so reports
render reliably in browsers, offline viewers, Google Drive previews, and Muse.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List


HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>__PAGE_TITLE__</title>
<style>
  :root {
    color-scheme: light dark;
    --bg: #f6f7f9;
    --card: #ffffff;
    --panel: #f1f3f6;
    --text: #161b22;
    --muted: #5c6675;
    --border: #dfe3ea;
    --grid: rgba(92, 102, 117, 0.14);
    --up: #d9363e;
    --down: #1f9d55;
    --zs-fill: rgba(59, 130, 246, 0.12);
    --zs-line: #2563eb;
    --bi-up: #b45309;
    --bi-down: #0f766e;
    --seg-color: #7c3aed;
    --future-bg: rgba(99, 102, 241, 0.045);
    --scen-a: #2563eb;
    --scen-b: #059669;
    --scen-c-up: #7c3aed;
    --scen-c-dn: #64748b;
    --inv-red: #dc2626;
    --inv-org: #d97706;
    --ev-flag: #dc2626;
    --ev-holiday: #d97706;
    --warn-bg: #fef2f2;
    --warn-border: #fca5a5;
    --warn-text: #991b1b;
    --accent: #2563eb;
  }
  @media (prefers-color-scheme: dark) {
    :root:not([data-theme="light"]) {
      --bg: #0d1117;
      --card: #161b22;
      --panel: #1f2630;
      --text: #e6edf3;
      --muted: #9198a1;
      --border: #30363d;
      --grid: rgba(145, 152, 161, 0.14);
      --up: #f85149;
      --down: #3fb950;
      --zs-fill: rgba(88, 166, 255, 0.14);
      --zs-line: #58a6ff;
      --bi-up: #f59e0b;
      --bi-down: #2dd4bf;
      --seg-color: #a78bfa;
      --future-bg: rgba(129, 140, 248, 0.06);
      --scen-a: #60a5fa;
      --scen-b: #34d399;
      --scen-c-up: #c084fc;
      --scen-c-dn: #94a3b8;
      --inv-red: #f87171;
      --inv-org: #fbbf24;
      --ev-flag: #f87171;
      --ev-holiday: #fbbf24;
      --warn-bg: rgba(248, 81, 73, 0.14);
      --warn-border: rgba(248, 81, 73, 0.45);
      --warn-text: #ffb4ae;
      --accent: #58a6ff;
    }
  }
  :root[data-theme="dark"] {
    --bg: #0d1117;
    --card: #161b22;
    --panel: #1f2630;
    --text: #e6edf3;
    --muted: #9198a1;
    --border: #30363d;
    --grid: rgba(145, 152, 161, 0.14);
    --up: #f85149;
    --down: #3fb950;
    --zs-fill: rgba(88, 166, 255, 0.14);
    --zs-line: #58a6ff;
    --bi-up: #f59e0b;
    --bi-down: #2dd4bf;
    --seg-color: #a78bfa;
    --future-bg: rgba(129, 140, 248, 0.06);
    --scen-a: #60a5fa;
    --scen-b: #34d399;
    --scen-c-up: #c084fc;
    --scen-c-dn: #94a3b8;
    --inv-red: #f87171;
    --inv-org: #fbbf24;
    --ev-flag: #f87171;
    --ev-holiday: #fbbf24;
    --warn-bg: rgba(248, 81, 73, 0.14);
    --warn-border: rgba(248, 81, 73, 0.45);
    --warn-text: #ffb4ae;
    --accent: #58a6ff;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    padding: 12px 16px 24px;
    background: var(--bg);
    color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Microsoft YaHei", sans-serif;
    line-height: 1.45;
  }
  .wrap { max-width: 1520px; margin: 0 auto; }
  .warn-banner {
    background: var(--warn-bg);
    border: 1px solid var(--warn-border);
    color: var(--warn-text);
    padding: 10px 14px;
    border-radius: 10px;
    font-size: 13px;
    font-weight: 600;
    margin-bottom: 10px;
  }
  .header {
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: center;
    gap: 10px;
    padding: 12px 16px;
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    margin-bottom: 10px;
  }
  .title-block h1 {
    margin: 0;
    font-size: 19px;
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
  }
  .badge {
    font-size: 11px;
    padding: 2px 8px;
    border-radius: 999px;
    background: var(--panel);
    color: var(--muted);
    border: 1px solid var(--border);
    font-weight: 600;
  }
  .badge.accent { color: var(--accent); border-color: var(--accent); }
  .subtitle { font-size: 12px; color: var(--muted); margin-top: 3px; }
  .controls {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
    align-items: center;
  }
  .tabs, .scen-btns {
    display: flex;
    flex-wrap: wrap;
    gap: 4px;
    background: var(--panel);
    padding: 3px;
    border-radius: 8px;
    border: 1px solid var(--border);
  }
  button {
    appearance: none;
    border: 0;
    background: transparent;
    color: var(--muted);
    font-size: 12px;
    font-weight: 600;
    padding: 5px 10px;
    border-radius: 6px;
    cursor: pointer;
    transition: background .15s, color .15s;
  }
  button:hover { color: var(--text); }
  button.active {
    background: var(--card);
    color: var(--text);
    box-shadow: 0 1px 2px rgba(0,0,0,.1);
  }
  .toolbar {
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: center;
    gap: 8px;
    margin-bottom: 10px;
  }
  .chart-card {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 12px;
    padding: 10px 12px 8px;
    margin-bottom: 10px;
  }
  .chart-head {
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: center;
    gap: 8px;
    margin-bottom: 6px;
    font-size: 12px;
  }
  .chart-title { font-weight: 700; font-size: 13px; color: var(--text); }
  .readout {
    font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    font-size: 12px;
    color: var(--muted);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
    max-width: 100%;
  }
  .canvas-box { position: relative; width: 100%; }
  canvas { display: block; width: 100%; cursor: crosshair; touch-action: pan-y; }
  .info-strip {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(260px, 1fr));
    gap: 8px;
    margin-top: 8px;
  }
  .mini-card {
    background: var(--card);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 10px 12px;
    font-size: 12px;
  }
  .mini-card h3 {
    margin: 0 0 6px;
    font-size: 12px;
    color: var(--muted);
    text-transform: uppercase;
    letter-spacing: 0.02em;
  }
  .scen-line { margin: 4px 0; }
  .dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; margin-right: 6px; vertical-align: middle; }
  .footer { font-size: 11px; color: var(--muted); text-align: center; margin-top: 12px; }
  .hidden { display: none !important; }
  @media (max-width: 720px) {
    body { padding: 8px; }
    .readout { font-size: 11px; white-space: normal; }
  }
</style>
</head>
<body>
<div class="wrap">
  <div id="warnBanner" class="warn-banner hidden"></div>

  <div class="header">
    <div class="title-block">
      <h1 id="pageTitle"></h1>
      <div class="subtitle" id="pageSub"></div>
    </div>
    <div class="controls">
      <button id="themeBtn" style="border:1px solid var(--border);background:var(--panel);color:var(--text);">切换主题</button>
    </div>
  </div>

  <div class="toolbar">
    <div class="tabs" id="viewTabs"></div>
    <div class="scen-btns" id="scenBtns">
      <button data-scen="all" class="active">全部场景</button>
      <button data-scen="A">场景A · 低吸</button>
      <button data-scen="B">场景B · 高抛</button>
      <button data-scen="C">场景C · 突破破位</button>
      <button id="volConeBtn" class="active" style="border-left:1px solid var(--border);margin-left:2px;">波动率包络</button>
    </div>
  </div>

  <div class="chart-card" id="cardTop">
    <div class="chart-head">
      <div class="chart-title" id="titleTop"></div>
      <div class="readout" id="readoutTop"></div>
    </div>
    <div class="canvas-box"><canvas id="canvasTop"></canvas></div>
  </div>

  <div class="chart-card" id="cardMain">
    <div class="chart-head">
      <div class="chart-title" id="titleMain"></div>
      <div class="readout" id="readoutMain"></div>
    </div>
    <div class="canvas-box"><canvas id="canvasMain"></canvas></div>
  </div>

  <div class="info-strip" id="infoStrip"></div>
  <div class="footer">免责声明：本报告仅基于公开行情与缠论算法进行结构推演，不构成任何投资建议；衍生品及杠杆交易请严格执行硬失效止损。虚线表示 is_sure=false（待确认/可能漂移）。</div>
</div>

<script>
const DATA = __REPORT_JSON__;

(function () {
  const isDaily15m = DATA.mode === 'daily_15m';
  let activeView = 'overview';
  let activeScen = 'all';
  let showVolCone = true;
  const hoverState = { top: null, main: null };

  const warnEl = document.getElementById('warnBanner');
  const warnMsgs = [];
  if (DATA.fallback_used) {
    warnMsgs.push('⚠ ' + (DATA.fallback_warning || '当前部分数据来自备用代理源，不可直接作为国内挂单价。'));
  }
  if (DATA.overnight_gap_alert && DATA.overnight_gap_alert.triggered && DATA.overnight_gap_alert.headline_cn) {
    warnMsgs.push(DATA.overnight_gap_alert.headline_cn);
  }
  if (warnMsgs.length) {
    warnEl.classList.remove('hidden');
    warnEl.innerHTML = warnMsgs.map(m => `<div>${m}</div>`).join('');
  }

  const modeBadge = isDaily15m ? '当日15m走势预测' : '周度完整多级别分析';
  const primaryLv = DATA.if_then_plan.focus_level || (isDaily15m ? '15m' : '60m');
  const tBadge = DATA.if_then_plan.t_rule ? ` <span class="badge">${DATA.if_then_plan.t_rule}</span>` : '';
  const vpHead = DATA.volatility_profile || null;
  const volBadge = (vpHead && vpHead.expected_range)
    ? ` <span class="badge" style="color:var(--inv-org);border-color:var(--inv-org);">预期日波幅 ${vpHead.expected_range.expected_intraday_range_pct}% · ${vpHead.regime_cn}</span>`
    : '';
  document.getElementById('pageTitle').innerHTML =
    `${DATA.display_name} <span class="badge accent">${modeBadge}</span> <span class="badge">最新 ${DATA.latest_price}</span>${tBadge}${volBadge}`;
  document.getElementById('pageSub').textContent =
    `生成时间(UTC+8)：${DATA.generated_at_cst} ｜ 主操作级别：${primaryLv} ｜ 数据截至：${DATA.latest_time} ｜ ${DATA.resonance_summary.summary_cn}`;

  const viewDefs = isDaily15m ? [
    { id: 'overview', label: '当日全景：60m背景 + 15m预测' },
    { id: '15m', label: '① 15m · 当日预测' },
    { id: '5m', label: '② 5m · 区间套' },
    { id: '60m', label: '③ 60m · 背景中枢' },
    { id: '1d', label: '④ 日线 · 大势与事件' },
  ] : [
    { id: 'overview', label: '全景：日线事件 + 60m If-Then' },
    { id: '1d', label: '① 日线 · 大势与事件' },
    { id: '60m', label: '② 60m · 中枢与If-Then' },
    { id: '15m', label: '③ 15m · 次级别' },
    { id: '5m', label: '④ 5m · 区间套' },
  ];

  const tabsEl = document.getElementById('viewTabs');
  viewDefs.forEach(v => {
    const btn = document.createElement('button');
    btn.textContent = v.label;
    btn.dataset.view = v.id;
    if (v.id === activeView) btn.classList.add('active');
    btn.onclick = () => {
      activeView = v.id;
      Array.from(tabsEl.children).forEach(b => b.classList.toggle('active', b.dataset.view === activeView));
      renderAll();
    };
    tabsEl.appendChild(btn);
  });

  document.querySelectorAll('#scenBtns button[data-scen]').forEach(btn => {
    btn.onclick = () => {
      activeScen = btn.dataset.scen;
      document.querySelectorAll('#scenBtns button[data-scen]').forEach(b => b.classList.toggle('active', b === btn));
      renderAll();
    };
  });

  const volConeBtn = document.getElementById('volConeBtn');
  if (volConeBtn) {
    volConeBtn.onclick = () => {
      showVolCone = !showVolCone;
      volConeBtn.classList.toggle('active', showVolCone);
      renderAll();
    };
  }

  document.getElementById('themeBtn').onclick = () => {
    const root = document.documentElement;
    const cur = root.getAttribute('data-theme');
    const sysDark = window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches;
    const next = cur ? (cur === 'dark' ? 'light' : 'dark') : (sysDark ? 'light' : 'dark');
    root.setAttribute('data-theme', next);
    renderAll();
  };

  if (window.matchMedia) {
    window.matchMedia('(prefers-color-scheme: dark)').addEventListener('change', renderAll);
  }
  window.addEventListener('themechange', renderAll);
  window.addEventListener('resize', renderAll);

  function css(name) {
    return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  }

  function fmtPrice(v) {
    if (v === null || v === undefined || Number.isNaN(v)) return '-';
    return Math.abs(v) < 20 ? Number(v).toFixed(3) : Number(v).toFixed(2);
  }

  function fmtTimeShort(t) {
    if (!t) return '';
    return t.replace(/^20\d\d-/, '').replace(':00', '').slice(0, 11);
  }

  function findBarIdxByTime(bars, targetTime) {
    if (!bars.length || !targetTime) return -1;
    let exact = bars.findIndex(b => b.t === targetTime);
    if (exact >= 0) return exact;
    const prefix = targetTime.slice(0, 10);
    let best = -1;
    for (let i = 0; i < bars.length; i++) {
      if (bars[i].t <= targetTime) best = i;
      else if (best === -1 && bars[i].t.slice(0, 10) >= prefix) { best = i; break; }
    }
    return best;
  }

  function drawArrow(ctx, x1, y1, x2, y2, color, dashed, width) {
    ctx.save();
    ctx.strokeStyle = color;
    ctx.fillStyle = color;
    ctx.lineWidth = width || 2.1;
    if (dashed) ctx.setLineDash([5, 4]);
    ctx.beginPath();
    ctx.moveTo(x1, y1);
    ctx.lineTo(x2, y2);
    ctx.stroke();
    ctx.setLineDash([]);
    const ang = Math.atan2(y2 - y1, x2 - x1);
    const len = 7.5;
    ctx.beginPath();
    ctx.moveTo(x2, y2);
    ctx.lineTo(x2 - len * Math.cos(ang - Math.PI / 6), y2 - len * Math.sin(ang - Math.PI / 6));
    ctx.lineTo(x2 - len * Math.cos(ang + Math.PI / 6), y2 - len * Math.sin(ang + Math.PI / 6));
    ctx.closePath();
    ctx.fill();
    ctx.restore();
  }

  function drawPill(ctx, text, x, y, bg, fg, align) {
    ctx.save();
    ctx.font = '600 10.5px -apple-system, BlinkMacSystemFont, "PingFang SC", sans-serif';
    const w = ctx.measureText(text).width + 10;
    const h = 17;
    let rx = x;
    if (align === 'right') rx = x - w;
    else if (align === 'center') rx = x - w / 2;
    ctx.fillStyle = bg;
    ctx.beginPath();
    const r = 4;
    ctx.moveTo(rx + r, y);
    ctx.arcTo(rx + w, y, rx + w, y + h, r);
    ctx.arcTo(rx + w, y + h, rx, y + h, r);
    ctx.arcTo(rx, y + h, rx, y, r);
    ctx.arcTo(rx, y, rx + w, y, r);
    ctx.closePath();
    ctx.fill();
    ctx.fillStyle = fg;
    ctx.textBaseline = 'middle';
    ctx.fillText(text, rx + 5, y + h / 2 + 0.5);
    ctx.restore();
  }

  function renderChart(canvasId, readoutId, titleId, lvKey, opts) {
    const lv = DATA.levels[lvKey];
    const canvas = document.getElementById(canvasId);
    const readoutEl = document.getElementById(readoutId);
    const titleEl = document.getElementById(titleId);
    if (!lv || !lv.bars_for_chart || !lv.bars_for_chart.length) {
      titleEl.textContent = `${lvKey} 暂无数据`;
      readoutEl.textContent = '';
      return;
    }

    const bars = lv.bars_for_chart;
    const futureSlots = opts.showEvents ? 16 : (opts.showIfThen ? 28 : 8);
    const totalSlots = bars.length + futureSlots;

    const dpr = Math.max(1, window.devicePixelRatio || 1);
    const width = Math.max(320, canvas.parentElement.clientWidth);
    const height = opts.height || 380;
    canvas.width = Math.round(width * dpr);
    canvas.height = Math.round(height * dpr);
    canvas.style.height = height + 'px';

    const ctx = canvas.getContext('2d');
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, width, height);

    const pad = { l: 10, r: 64, t: 18, b: 22 };
    const plotW = width - pad.l - pad.r;
    const mainH = Math.round((height - pad.t - pad.b) * 0.72);
    const gapH = 12;
    const macdTop = pad.t + mainH + gapH;
    const macdH = height - pad.b - macdTop;
    const stepX = plotW / totalSlots;
    const barW = Math.max(1.8, Math.min(8, stepX * 0.66));

    // Compute Y range including visible bars, latest ZS, and If-Then targets/invalidations
    let yMin = Infinity, yMax = -Infinity;
    for (const b of bars) {
      if (b.l < yMin) yMin = b.l;
      if (b.h > yMax) yMax = b.h;
    }
    const visZs = (lv.recent_zs || []).slice(-2);
    for (const z of visZs) {
      yMin = Math.min(yMin, z.zd);
      yMax = Math.max(yMax, z.zg);
    }
    const gapAlert = DATA.overnight_gap_alert || {};
    const evalPlan = DATA.scenario_evaluation || null;
    const volProf = DATA.volatility_profile || null;
    const activeScMap = (evalPlan && evalPlan.scenarios)
      || (gapAlert.triggered && gapAlert.recalibrated_scenarios)
      || (DATA.if_then_plan && DATA.if_then_plan.scenarios)
      || null;
    if (opts.showIfThen && activeScMap) {
      const sc = activeScMap;
      const nb = (showVolCone && volProf && volProf.expected_range && volProf.expected_range.normal_band) || [];
      const vals = [
        gapAlert.triggered ? gapAlert.implied_open : null,
        nb[0], nb[1],
        sc.A?.trigger_low, sc.A?.target2, sc.A?.invalidation,
        sc.B?.trigger_high, sc.B?.target2, sc.B?.invalidation,
        sc.C_up?.target, sc.C_down?.target,
      ].filter(v => typeof v === 'number' && Number.isFinite(v));
      const spanOrig = Math.max(yMax - yMin, 1e-6);
      for (const v of vals) {
        if (Math.abs(v - bars[bars.length - 1].c) <= spanOrig * 1.1) {
          yMin = Math.min(yMin, v);
          yMax = Math.max(yMax, v);
        }
      }
    }
    const yPad = (yMax - yMin || 1) * 0.08;
    yMin -= yPad;
    yMax += yPad;

    let mAbs = 0.0001;
    for (const b of bars) {
      mAbs = Math.max(mAbs, Math.abs(b.dif || 0), Math.abs(b.dea || 0), Math.abs(b.macd || 0));
    }
    mAbs *= 1.15;

    const xOf = idx => pad.l + (idx + 0.5) * stepX;
    const yOf = val => pad.t + ((yMax - val) / (yMax - yMin)) * mainH;
    const ymOf = val => macdTop + macdH / 2 - (val / mAbs) * (macdH / 2);

    // Background & future zone
    const futureX = pad.l + bars.length * stepX;
    ctx.fillStyle = css('--future-bg');
    ctx.fillRect(futureX, pad.t, width - pad.r - futureX, height - pad.t - pad.b);

    // Horizontal grid & price axis
    ctx.strokeStyle = css('--grid');
    ctx.lineWidth = 1;
    ctx.font = '10.5px ui-monospace, SFMono-Regular, Menlo, monospace';
    ctx.fillStyle = css('--muted');
    ctx.textBaseline = 'middle';
    const yTicks = 5;
    for (let i = 0; i <= yTicks; i++) {
      const val = yMin + (i / yTicks) * (yMax - yMin);
      const y = yOf(val);
      ctx.beginPath();
      ctx.moveTo(pad.l, y);
      ctx.lineTo(width - pad.r, y);
      ctx.stroke();
      ctx.fillText(fmtPrice(val), width - pad.r + 6, y);
    }

    // Future divider line
    ctx.save();
    ctx.setLineDash([4, 4]);
    ctx.strokeStyle = css('--border');
    ctx.beginPath();
    ctx.moveTo(futureX, pad.t);
    ctx.lineTo(futureX, height - pad.b);
    ctx.stroke();
    ctx.restore();

    // ZS boxes
    const zsFill = css('--zs-fill');
    const zsLine = css('--zs-line');
    for (const z of (lv.recent_zs || [])) {
      const bi = findBarIdxByTime(bars, z.begin_time);
      const ei = findBarIdxByTime(bars, z.end_time);
      if (bi < 0 && ei < 0) continue;
      const x1 = xOf(Math.max(0, bi));
      const x2 = xOf(Math.min(bars.length - 1, ei >= 0 ? ei : bars.length - 1));
      const yt = yOf(z.zg);
      const yb = yOf(z.zd);
      ctx.fillStyle = zsFill;
      ctx.fillRect(x1, yt, Math.max(4, x2 - x1), Math.max(2, yb - yt));
      ctx.save();
      ctx.strokeStyle = zsLine;
      ctx.lineWidth = 1.2;
      if (!z.is_sure) ctx.setLineDash([4, 3]);
      ctx.strokeRect(x1, yt, Math.max(4, x2 - x1), Math.max(2, yb - yt));
      ctx.restore();
    }
    // Extend latest ZS ZG/ZD to future area
    const latestZs = lv.recent_zs && lv.recent_zs.length ? lv.recent_zs[lv.recent_zs.length - 1] : null;
    if (latestZs) {
      const sx = xOf(Math.max(0, findBarIdxByTime(bars, latestZs.end_time)));
      ctx.save();
      ctx.setLineDash([3, 3]);
      ctx.strokeStyle = zsLine;
      ctx.globalAlpha = 0.7;
      ctx.beginPath();
      ctx.moveTo(sx, yOf(latestZs.zg));
      ctx.lineTo(width - pad.r, yOf(latestZs.zg));
      ctx.moveTo(sx, yOf(latestZs.zd));
      ctx.lineTo(width - pad.r, yOf(latestZs.zd));
      ctx.stroke();
      ctx.globalAlpha = 1;
      ctx.restore();
      drawPill(ctx, `ZG ${fmtPrice(latestZs.zg)}`, width - pad.r - 2, yOf(latestZs.zg) - 18, zsLine, '#fff', 'right');
      drawPill(ctx, `ZD ${fmtPrice(latestZs.zd)}`, width - pad.r - 2, yOf(latestZs.zd) + 2, zsLine, '#fff', 'right');
    }

    // Candlesticks
    const upC = css('--up');
    const dnC = css('--down');
    for (let i = 0; i < bars.length; i++) {
      const b = bars[i];
      const x = xOf(i);
      const col = b.c >= b.o ? upC : dnC;
      ctx.strokeStyle = col;
      ctx.fillStyle = col;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(x, yOf(b.h));
      ctx.lineTo(x, yOf(b.l));
      ctx.stroke();
      const top = yOf(Math.max(b.o, b.c));
      const bot = yOf(Math.min(b.o, b.c));
      ctx.fillRect(x - barW / 2, top, barW, Math.max(1.2, bot - top));
    }

    // Bi lines
    for (const bi of (lv.recent_bi || [])) {
      const i1 = findBarIdxByTime(bars, bi.begin_time);
      const i2 = findBarIdxByTime(bars, bi.end_time);
      if (i1 < 0 && i2 < 0) continue;
      if (i2 < 0 || i1 >= bars.length) continue;
      const x1 = xOf(Math.max(0, i1));
      const x2 = xOf(Math.min(bars.length - 1, i2));
      const y1 = yOf(bi.begin_price);
      const y2 = yOf(bi.end_price);
      ctx.save();
      ctx.strokeStyle = bi.dir === 'up' ? css('--bi-up') : css('--bi-down');
      ctx.lineWidth = bi.is_sure ? 1.8 : 1.5;
      if (!bi.is_sure) ctx.setLineDash([5, 4]);
      ctx.beginPath();
      ctx.moveTo(x1, y1);
      ctx.lineTo(x2, y2);
      ctx.stroke();
      ctx.restore();
    }

    // Seg lines (subtle thicker line)
    for (const sg of (lv.recent_seg || [])) {
      const i1 = findBarIdxByTime(bars, sg.begin_time);
      const i2 = findBarIdxByTime(bars, sg.end_time);
      if (i1 < 0 || i2 < 0) continue;
      ctx.save();
      ctx.strokeStyle = css('--seg-color');
      ctx.globalAlpha = 0.72;
      ctx.lineWidth = sg.is_sure ? 2.4 : 1.8;
      if (!sg.is_sure) ctx.setLineDash([7, 4]);
      ctx.beginPath();
      ctx.moveTo(xOf(i1), yOf(sg.begin_price));
      ctx.lineTo(xOf(i2), yOf(sg.end_price));
      ctx.stroke();
      ctx.restore();
    }

    // Buy/Sell Point badges
    for (const bp of (lv.recent_bsp || [])) {
      const idx = findBarIdxByTime(bars, bp.time);
      if (idx < 0) continue;
      const x = xOf(idx);
      const isBuy = bp.side === 'buy';
      const y = yOf(bp.price) + (isBuy ? 8 : -25);
      const lbl = (bp.types || []).join('/') + (isBuy ? '买' : '卖') + (bp.is_sure ? '' : '?');
      drawPill(ctx, lbl, x, Math.max(pad.t, Math.min(pad.t + mainH - 18, y)), isBuy ? '#2563eb' : '#d9363e', '#fff', 'center');
    }

    // Future macro event flags on 1d chart
    if (opts.showEvents) {
      const evs = (DATA.macro_events && DATA.macro_events.events) || [];
      drawPill(ctx, '未来5日高影响事件 →', futureX + 6, pad.t + 2, css('--panel'), css('--muted'), 'left');
      if (!evs.length) {
        drawPill(ctx, '窗口内无高影响USD/CNY事件', futureX + 8, pad.t + 28, css('--panel'), css('--muted'), 'left');
      } else {
        const usableW = (width - pad.r) - futureX - 16;
        evs.slice(0, 5).forEach((ev, i) => {
          const ex = futureX + 12 + (usableW * (i + 0.5)) / Math.max(1, Math.min(evs.length, 5));
          const isHol = ev.source === 'SHFE/Holiday';
          const col = isHol ? css('--ev-holiday') : css('--ev-flag');
          ctx.save();
          ctx.strokeStyle = col;
          ctx.setLineDash([3, 3]);
          ctx.lineWidth = 1.2;
          ctx.beginPath();
          ctx.moveTo(ex, pad.t + 22);
          ctx.lineTo(ex, pad.t + mainH);
          ctx.stroke();
          ctx.restore();
          const labelY = pad.t + 26 + (i % 3) * 26;
          drawPill(ctx, `${ev.short_label} (${ev.time_cst.slice(5, 10)})`, ex, labelY, col, '#fff', 'center');
        });
      }
    }

    // Future If-Then path arrows on primary level chart (with probability weights & overnight gap anchor)
    if (opts.showIfThen && activeScMap) {
      const sc = activeScMap;
      const lastBar = bars[bars.length - 1];
      const hasGapOpen = Boolean(gapAlert.triggered && typeof gapAlert.implied_open === 'number');
      const x0 = hasGapOpen ? (futureX + 6) : xOf(bars.length - 1);
      const y0 = hasGapOpen ? yOf(gapAlert.implied_open) : yOf(lastBar.c);
      const fw = (width - pad.r) - futureX;
      const xMid1 = futureX + fw * 0.30;
      const xMid2 = futureX + fw * 0.63;
      const xEnd = futureX + fw * 0.92;
      const topKey = evalPlan?.primary_scenario || '';
      const pTag = (k) => (sc[k]?.prob_pct !== undefined ? ` ${sc[k].prob_pct}%` : '');
      const wOf = (k) => (k === topKey ? 3.1 : ((sc[k]?.prob_pct || 0) >= 22 ? 2.2 : 1.5));

      drawPill(ctx, hasGapOpen ? '跳空+波动修正推演 →' : (isDaily15m ? '当日15m波动+概率推演 →' : 'If-Then 波动+概率推演 →'), futureX + 6, pad.t + 2, css('--panel'), css('--muted'), 'left');

      // Daily Volatility Envelope Cone (sqrt-of-time diffusion fan: 68% core + 1x normal daily reach)
      if (showVolCone && volProf && volProf.expected_range) {
        const er = volProf.expected_range;
        const anc = Number(volProf.anchor_price || lastBar.c);
        const coreLo = Number(er.core_band?.[0]);
        const coreHi = Number(er.core_band?.[1]);
        const normLo = Number(er.normal_band?.[0]);
        const normHi = Number(er.normal_band?.[1]);
        if (Number.isFinite(normLo) && Number.isFinite(normHi) && Number.isFinite(anc)) {
          const steps = 16;
          const coneSpan = Math.max(12, xEnd - x0);
          const drawConePoly = (hiV, loV, fillCol, strokeCol) => {
            ctx.save();
            ctx.beginPath();
            for (let s = 0; s <= steps; s++) {
              const u = s / steps;
              const px = x0 + coneSpan * u;
              const py = yOf(anc + (hiV - anc) * Math.sqrt(u));
              if (s === 0) ctx.moveTo(px, py); else ctx.lineTo(px, py);
            }
            for (let s = steps; s >= 0; s--) {
              const u = s / steps;
              const px = x0 + coneSpan * u;
              const py = yOf(anc + (loV - anc) * Math.sqrt(u));
              ctx.lineTo(px, py);
            }
            ctx.closePath();
            ctx.fillStyle = fillCol;
            ctx.fill();
            if (strokeCol) {
              ctx.strokeStyle = strokeCol;
              ctx.lineWidth = 1.1;
              ctx.setLineDash([4, 3]);
              ctx.beginPath();
              for (let s = 0; s <= steps; s++) {
                const u = s / steps;
                const px = x0 + coneSpan * u;
                const py = yOf(anc + (hiV - anc) * Math.sqrt(u));
                if (s === 0) ctx.moveTo(px, py); else ctx.lineTo(px, py);
              }
              ctx.stroke();
              ctx.beginPath();
              for (let s = 0; s <= steps; s++) {
                const u = s / steps;
                const px = x0 + coneSpan * u;
                const py = yOf(anc + (loV - anc) * Math.sqrt(u));
                if (s === 0) ctx.moveTo(px, py); else ctx.lineTo(px, py);
              }
              ctx.stroke();
            }
            ctx.restore();
          };
          drawConePoly(normHi, normLo, 'rgba(245, 158, 11, 0.09)', 'rgba(245, 158, 11, 0.65)');
          if (Number.isFinite(coreLo) && Number.isFinite(coreHi)) {
            drawConePoly(coreHi, coreLo, 'rgba(59, 130, 246, 0.09)', null);
          }
          drawPill(ctx, `波幅+1× ${fmtPrice(normHi)}`, xEnd, Math.max(pad.t + 20, yOf(normHi) - 18), 'rgba(217, 119, 6, 0.88)', '#fff', 'right');
          drawPill(ctx, `波幅-1× ${fmtPrice(normLo)}`, xEnd, Math.min(pad.t + mainH - 18, yOf(normLo) + 2), 'rgba(217, 119, 6, 0.88)', '#fff', 'right');
        }
      }

      if (hasGapOpen) {
        ctx.save();
        ctx.setLineDash([3, 3]);
        ctx.strokeStyle = css('--inv-red');
        ctx.lineWidth = 1.4;
        ctx.beginPath();
        ctx.moveTo(xOf(bars.length - 1), yOf(lastBar.c));
        ctx.lineTo(x0, y0);
        ctx.stroke();
        ctx.restore();
        drawPill(ctx, `隐含开盘 ${fmtPrice(gapAlert.implied_open)}`, x0, Math.min(pad.t + mainH - 18, y0 - 18), css('--inv-red'), '#fff', 'left');
      }

      // Scenario A: pullback buy
      if ((activeScen === 'all' || activeScen === 'A') && sc.A) {
        const colA = css('--scen-a');
        const yTrig = yOf((sc.A.trigger_low + sc.A.trigger_high) / 2);
        const yTgt = yOf(sc.A.target1);
        const wa = wOf('A');
        drawArrow(ctx, x0, y0, xMid1, yTrig, colA, true, Math.max(1.6, wa - 0.4));
        drawArrow(ctx, xMid1, yTrig, xEnd, yTgt, colA, false, wa);
        drawPill(ctx, `A低吸 ${fmtPrice(sc.A.trigger_high)}${pTag('A')}`, xMid1, Math.min(pad.t + mainH - 18, yTrig + 4), colA, '#fff', 'center');
        const yInv = yOf(sc.A.invalidation);
        ctx.save();
        ctx.setLineDash([4, 3]);
        ctx.strokeStyle = css('--inv-red');
        ctx.lineWidth = 1.4;
        ctx.beginPath();
        ctx.moveTo(futureX, yInv);
        ctx.lineTo(width - pad.r, yInv);
        ctx.stroke();
        ctx.restore();
        drawPill(ctx, `✕ A失效 ${fmtPrice(sc.A.invalidation)}`, width - pad.r - 4, Math.min(pad.t + mainH - 18, yInv + 2), css('--inv-red'), '#fff', 'right');
      }

      // Scenario B: rally sell
      if ((activeScen === 'all' || activeScen === 'B') && sc.B) {
        const colB = css('--scen-b');
        const yTrig = yOf((sc.B.trigger_low + sc.B.trigger_high) / 2);
        const yTgt = yOf(sc.B.target1);
        const wb = wOf('B');
        drawArrow(ctx, x0, y0, xMid1, yTrig, colB, true, Math.max(1.6, wb - 0.4));
        drawArrow(ctx, xMid1, yTrig, xEnd, yTgt, colB, false, wb);
        drawPill(ctx, `B高抛 ${fmtPrice(sc.B.trigger_low)}${pTag('B')}`, xMid1, Math.max(pad.t + 20, yTrig - 21), colB, '#fff', 'center');
        const yInv = yOf(sc.B.invalidation);
        ctx.save();
        ctx.setLineDash([4, 3]);
        ctx.strokeStyle = css('--inv-org');
        ctx.lineWidth = 1.4;
        ctx.beginPath();
        ctx.moveTo(futureX, yInv);
        ctx.lineTo(width - pad.r, yInv);
        ctx.stroke();
        ctx.restore();
        drawPill(ctx, `✕ B失效 ${fmtPrice(sc.B.invalidation)}`, width - pad.r - 4, Math.max(pad.t + 2, yInv - 19), css('--inv-org'), '#fff', 'right');
      }

      // Scenario C: breakout / breakdown
      if ((activeScen === 'all' || activeScen === 'C') && sc.C_up && sc.C_down) {
        const colCu = css('--scen-c-up');
        const colCd = css('--scen-c-dn');
        const wcu = wOf('C_up');
        const wcd = wOf('C_down');
        const yUpTrig = yOf(sc.C_up.trigger);
        const yUpTgt = yOf(sc.C_up.target);
        drawArrow(ctx, x0, y0, xMid2, yUpTrig, colCu, true, Math.max(1.4, wcu - 0.3));
        drawArrow(ctx, xMid2, yUpTrig, xEnd, yUpTgt, colCu, false, wcu);
        drawPill(ctx, `C↑突破 ${fmtPrice(sc.C_up.trigger)}${pTag('C_up')}`, xMid2, Math.max(pad.t + 20, yUpTrig - 20), colCu, '#fff', 'center');

        const yDnTrig = yOf(sc.C_down.trigger);
        const yDnTgt = yOf(sc.C_down.target);
        drawArrow(ctx, x0, y0, xMid2, yDnTrig, colCd, true, Math.max(1.4, wcd - 0.3));
        drawArrow(ctx, xMid2, yDnTrig, xEnd, yDnTgt, colCd, false, wcd);
        drawPill(ctx, `C↓破位 ${fmtPrice(sc.C_down.trigger)}${pTag('C_down')}`, xMid2, Math.min(pad.t + mainH - 18, yDnTrig + 4), colCd, '#fff', 'center');
      }
    }

    // Current price line
    const lastP = bars[bars.length - 1].c;
    const yLast = yOf(lastP);
    ctx.save();
    ctx.setLineDash([2, 2]);
    ctx.strokeStyle = css('--muted');
    ctx.beginPath();
    ctx.moveTo(pad.l, yLast);
    ctx.lineTo(width - pad.r, yLast);
    ctx.stroke();
    ctx.restore();
    drawPill(ctx, fmtPrice(lastP), width - pad.r + 3, yLast - 8.5, css('--accent'), '#fff', 'left');

    // MACD sub-panel
    const yZero = ymOf(0);
    ctx.strokeStyle = css('--border');
    ctx.beginPath();
    ctx.moveTo(pad.l, macdTop);
    ctx.lineTo(width - pad.r, macdTop);
    ctx.moveTo(pad.l, yZero);
    ctx.lineTo(width - pad.r, yZero);
    ctx.stroke();

    for (let i = 0; i < bars.length; i++) {
      const m = bars[i].macd || 0;
      const x = xOf(i);
      const y = ymOf(m);
      ctx.fillStyle = m >= 0 ? upC : dnC;
      ctx.fillRect(x - barW * 0.4, Math.min(yZero, y), Math.max(1.2, barW * 0.8), Math.max(1, Math.abs(y - yZero)));
    }
    // DIF / DEA lines
    ctx.save();
    ctx.lineWidth = 1.2;
    ctx.strokeStyle = '#f59e0b';
    ctx.beginPath();
    bars.forEach((b, i) => {
      const x = xOf(i), y = ymOf(b.dif || 0);
      if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
    });
    ctx.stroke();
    ctx.strokeStyle = '#3b82f6';
    ctx.beginPath();
    bars.forEach((b, i) => {
      const x = xOf(i), y = ymOf(b.dea || 0);
      if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
    });
    ctx.stroke();
    ctx.restore();

    ctx.fillStyle = css('--muted');
    ctx.font = '10px -apple-system, sans-serif';
    ctx.fillText('MACD(12,26,9)', pad.l + 4, macdTop + 9);

    // X-axis labels
    const xTickStep = Math.max(1, Math.round(bars.length / 7));
    ctx.fillStyle = css('--muted');
    ctx.textAlign = 'center';
    ctx.font = '10px ui-monospace, SFMono-Regular, Menlo, monospace';
    for (let i = 0; i < bars.length; i += xTickStep) {
      ctx.fillText(fmtTimeShort(bars[i].t), xOf(i), height - 9);
    }
    ctx.textAlign = 'left';

    // Hover crosshair
    const hKey = canvasId === 'canvasTop' ? 'top' : 'main';
    const hIdx = hoverState[hKey];
    const activeBar = (hIdx !== null && hIdx >= 0 && hIdx < bars.length) ? bars[hIdx] : bars[bars.length - 1];
    if (hIdx !== null && hIdx >= 0 && hIdx < bars.length) {
      const hx = xOf(hIdx);
      ctx.save();
      ctx.setLineDash([3, 3]);
      ctx.strokeStyle = css('--muted');
      ctx.beginPath();
      ctx.moveTo(hx, pad.t);
      ctx.lineTo(hx, height - pad.b);
      ctx.stroke();
      ctx.restore();
    }

    titleEl.textContent = opts.title + (lv.fallback_used ? ' [代理源]' : '');
    const mDec = Math.abs(activeBar.c || 0) < 2 ? 4 : 3;
    readoutEl.textContent = `${activeBar.t}  O:${fmtPrice(activeBar.o)} H:${fmtPrice(activeBar.h)} L:${fmtPrice(activeBar.l)} C:${fmtPrice(activeBar.c)}  DIF:${(activeBar.dif || 0).toFixed(mDec)} DEA:${(activeBar.dea || 0).toFixed(mDec)} MACD:${(activeBar.macd || 0).toFixed(mDec)}`;

    // Bind pointer events once per canvas
    if (!canvas.dataset.bound) {
      canvas.dataset.bound = '1';
      canvas.addEventListener('pointermove', e => {
        const rect = canvas.getBoundingClientRect();
        const x = e.clientX - rect.left;
        const curLv = canvasId === 'canvasTop' ? canvas.dataset.lv : canvas.dataset.lv;
        const bList = DATA.levels[curLv]?.bars_for_chart || [];
        const fSlots = canvas.dataset.fslots ? Number(canvas.dataset.fslots) : 12;
        const pW = rect.width - 74;
        const idx = Math.floor((x - 10) / (pW / (bList.length + fSlots)));
        hoverState[hKey] = (idx >= 0 && idx < bList.length) ? idx : null;
        renderAll();
      });
      canvas.addEventListener('pointerleave', () => {
        hoverState[hKey] = null;
        renderAll();
      });
    }
    canvas.dataset.lv = lvKey;
    canvas.dataset.fslots = String(futureSlots);
  }

  function renderInfoCards() {
    const strip = document.getElementById('infoStrip');
    const gap = DATA.overnight_gap_alert || {};
    const evPlan = DATA.scenario_evaluation || null;
    const vp = DATA.volatility_profile || null;
    const useRecal = Boolean(gap.triggered && gap.recalibrated_scenarios);
    const sc = (evPlan && evPlan.scenarios)
      || (useRecal ? gap.recalibrated_scenarios : ((DATA.if_then_plan && DATA.if_then_plan.scenarios) || {}));
    const evs = (DATA.macro_events && DATA.macro_events.events) || [];
    const disc = (DATA.if_then_plan && DATA.if_then_plan.discipline) || [];
    const us = DATA.us_overnight || null;

    const order = (evPlan && evPlan.ranked_order) || ['A', 'B', 'C_up', 'C_down'];
    const colorMap = { A: 'var(--scen-a)', B: 'var(--scen-b)', C_up: 'var(--scen-c-up)', C_down: 'var(--scen-c-dn)' };
    const scenHtml = order.map(k => {
      const item = sc[k];
      if (!item) return '';
      const pct = item.prob_pct !== undefined ? `${item.prob_pct}%` : '';
      const badge = item.prob_rank_cn ? `<span class="badge" style="margin-left:4px;border-color:${colorMap[k]};color:${colorMap[k]};">${item.prob_rank_cn}</span>` : '';
      const vr = item.vol_reach || null;
      const reachBadge = vr ? `<span class="badge" style="margin-left:4px;">${vr.vol_ratio}×日波幅·${vr.tier_cn}</span>` : '';
      let body = '';
      if (k === 'A') {
        body = `${item.trigger_text || ''} → 目标 ${fmtPrice(item.target1)} / ${fmtPrice(item.target2)} ｜ 失效 ${fmtPrice(item.invalidation)}`;
      } else if (k === 'B') {
        body = `${item.trigger_text || ''} → 回补 ${fmtPrice(item.target1)} ｜ 失效 ${fmtPrice(item.invalidation)}`;
      } else {
        body = item.text || '';
      }
      const bar = pct ? `<div style="height:4px;background:var(--panel);border-radius:3px;margin:3px 0 4px;overflow:hidden;"><div style="height:100%;width:${item.prob_pct}%;background:${colorMap[k]};"></div></div>` : '';
      const calLine = item.vol_calibration_cn ? `<div style="color:var(--inv-org);font-size:11px;margin-left:14px;">↳ ${item.vol_calibration_cn}</div>` : '';
      const adj = item.event_adjustment_cn ? `<div style="color:var(--muted);font-size:11px;margin-left:14px;">↳ ${item.event_adjustment_cn}</div>` : '';
      const cap = item.position_cap_cn ? `<div style="color:var(--muted);font-size:11px;margin-left:14px;">↳ 仓位：${item.position_cap_cn}</div>` : '';
      return `<div class="scen-line"><span class="dot" style="background:${colorMap[k]}"></span><b>${item.name || k}</b>${badge}${reachBadge}：${body}${bar}${calLine}${adj}${cap}</div>`;
    }).join('');

    const scoreHtml = evPlan && evPlan.score_breakdown
      ? `<div class="scen-line" style="font-size:11px;color:var(--muted);margin-bottom:6px;">四因子模型：缠论结构 <b>${evPlan.score_breakdown.structure_score >= 0 ? '+' : ''}${evPlan.score_breakdown.structure_score}</b> ｜ 美盘/汇率 <b>${evPlan.score_breakdown.us_linkage_score >= 0 ? '+' : ''}${evPlan.score_breakdown.us_linkage_score}</b> ｜ 事件催化 <b>${evPlan.score_breakdown.event_score >= 0 ? '+' : ''}${evPlan.score_breakdown.event_score}</b> ｜ 波动率体制 <b>${evPlan.score_breakdown.volatility_regime_cn || '常态'}</b></div>`
      : '';

    let volCardHtml = '';
    if (vp && vp.expected_range) {
      const dm = vp.daily_metrics || {};
      const micro = vp.intraday_micro || {};
      const er = vp.expected_range || {};
      const bud = vp.budget || {};
      const ip = vp.intraday_path || {};
      volCardHtml = `
        <div class="mini-card" style="grid-column: span 2;">
          <h3>📈 当日波动率画像与演绎路径（回答“怎么走”）</h3>
          <div class="scen-line">• <b>波动体制</b>：<b>${vp.regime_cn}</b> ｜ 日ATR(5/14/20)：<b>${dm.atr5_pct}% / ${dm.atr14_pct}% / ${dm.atr20_pct}%</b>（比率 ${dm.atr_ratio_5_20} · 60日分位 ${dm.vol_percentile_60d}%）｜ 防5m毛刺止损≥<b>${fmtPrice(micro.min_noise_stop_abs)}</b>（${micro.min_noise_stop_pct}%）</div>
          <div class="scen-line">• <b>预期日内波幅走廊</b>（锚点 ${fmtPrice(vp.anchor_price)}）：预期振幅 <b>${er.expected_intraday_range_pct}%</b> ｜ 68%核心带 <b>[${fmtPrice(er.core_band?.[0])} ~ ${fmtPrice(er.core_band?.[1])}]</b> ｜ 1×常态极值 <b>[${fmtPrice(er.normal_band?.[0])} ~ ${fmtPrice(er.normal_band?.[1])}]</b> ｜ 1.5×扩波尾带 [${fmtPrice(er.extreme_band?.[0])} ~ ${fmtPrice(er.extreme_band?.[1])}]</div>
          <div class="scen-line">• <b>波幅预算与节律</b>：${bud.budget_note_cn || '-'}</div>
          ${ip.archetype_cn ? `<div class="scen-line">• <b>🧭 预期演绎形态</b>：<b>${ip.archetype_cn}</b><div style="color:var(--muted);font-size:11px;margin-left:10px;">→ ${ip.expected_sequence_cn || ''}<br>→ ${ip.regime_shift_trigger_cn || ''}</div></div>` : ''}
        </div>
      `;
    }

    const matrix = (evPlan && evPlan.event_impact_matrix) || [];
    const matrixHtml = matrix.length
      ? matrix.slice(0, 6).map(m =>
          `<div class="scen-line">• <b>${m.event}</b>（${m.direction}）<div style="color:var(--muted);font-size:11px;margin-left:10px;">→ 对应走势：${m.affected_scenarios}<br>→ 策略调整：${m.adjustment}</div></div>`
        ).join('')
      : (evs.length
          ? evs.slice(0, 5).map(e => `<div class="scen-line">• <b>${e.time_cst}</b> [${e.status_cn || '窗口'}] ${e.short_label}（${e.impact_tag}）</div>`).join('')
          : `<div class="scen-line">未来窗口内暂无高影响 USD/CNY 事件</div>`);

    let usCardHtml = '';
    if (us) {
      const qList = (us.relevant_quotes || []).filter(q => q.ok).slice(0, 6);
      const qHtml = qList.map(q => {
        const chg = q.kind === 'yield' && q.change_bp !== null && q.change_bp !== undefined
          ? `${q.change_bp >= 0 ? '+' : ''}${q.change_bp}bp`
          : `${q.change_pct >= 0 ? '+' : ''}${q.change_pct}%`;
        const pVal = q.kind === 'yield' ? `${q.price}%` : `${q.price}`;
        return `<div class="scen-line">• <b>${q.label_cn}</b>：${pVal}（${chg}）</div>`;
      }).join('');
      const newsHtml = (us.breaking_news || []).slice(0, 3).map(n =>
        `<div class="scen-line">• <b>[${(n.tags || []).join('/') || n.bucket_cn || '快讯'}]</b> ${n.title}</div>`
      ).join('');
      usCardHtml = `
        <div class="mini-card">
          <h3>闭市期间美盘联动 & 突发快讯</h3>
          ${qHtml || '<div class="scen-line">暂无可用美盘报价</div>'}
          ${newsHtml ? `<hr style="border:0;border-top:1px solid var(--border);margin:6px 0;">${newsHtml}` : ''}
        </div>
      `;
    }

    const planTitle = useRecal
      ? `🔥 跳空+波动修正 If-Then · 概率排序（总和100%）`
      : `If-Then 波动校准+概率排序（${DATA.if_then_plan.focus_level} · 总和100%）`;

    strip.innerHTML = `
      ${volCardHtml}
      <div class="mini-card" style="grid-column: span 2;">
        <h3>${planTitle}</h3>
        ${scoreHtml}
        ${scenHtml}
      </div>
      <div class="mini-card">
        <h3>事件 & 波动率 → 走势映射与策略调整</h3>
        ${matrixHtml}
      </div>
      ${usCardHtml}
      <div class="mini-card">
        <h3>风控纪律</h3>
        ${disc.map(d => `<div class="scen-line">• ${d}</div>`).join('')}
      </div>
    `;
  }

  function renderAll() {
    const cardTop = document.getElementById('cardTop');
    const cardMain = document.getElementById('cardMain');
    if (activeView === 'overview') {
      cardTop.classList.remove('hidden');
      cardMain.classList.remove('hidden');
      if (isDaily15m) {
        renderChart('canvasTop', 'readoutTop', 'titleTop', '60m', { height: 270, showEvents: false, showIfThen: false, title: '③ 60m 背景中枢与压力/支撑边界' });
        renderChart('canvasMain', 'readoutMain', 'titleMain', '15m', { height: 420, showEvents: false, showIfThen: true, title: '① 15m 当日走势预测 + 概率加权 If-Then 路径' });
      } else {
        renderChart('canvasTop', 'readoutTop', 'titleTop', '1d', { height: 290, showEvents: true, showIfThen: false, title: '① 日线 · 大势与未来5日高影响事件' });
        renderChart('canvasMain', 'readoutMain', 'titleMain', '60m', { height: 430, showEvents: false, showIfThen: true, title: '② 60m · 核心中枢与概率加权 If-Then 路径' });
      }
    } else {
      cardTop.classList.add('hidden');
      cardMain.classList.remove('hidden');
      const lv = activeView;
      const showEv = lv === '1d';
      const showIt = lv === (isDaily15m ? '15m' : '60m');
      const label = viewDefs.find(v => v.id === lv)?.label || lv;
      renderChart('canvasMain', 'readoutMain', 'titleMain', lv, { height: 520, showEvents: showEv, showIfThen: showIt, title: label });
    }
    renderInfoCards();
  }

  renderAll();
})();
</script>
</body>
</html>
"""


def _fmt(v: Any) -> str:
    if v is None:
        return "-"
    try:
        fv = float(v)
        return f"{fv:.3f}" if abs(fv) < 20 else f"{fv:.2f}"
    except Exception:
        return str(v)


def render_html(report: Dict[str, Any], out_path: Path) -> None:
    title = f"{report['display_name']} | {'当日15m预测' if report['mode'] == 'daily_15m' else '周度完整分析'}"
    data_json = json.dumps(report, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
    html = HTML_TEMPLATE.replace("__PAGE_TITLE__", title).replace("__REPORT_JSON__", data_json)
    out_path.write_text(html, encoding="utf-8")


def render_markdown_brief(report: Dict[str, Any]) -> str:
    mode_cn = "当日 15m 走势预测" if report["mode"] == "daily_15m" else "周度完整多级别分析"
    plan = report["if_then_plan"]
    sc_static = plan.get("static_chan_scenarios") or plan["scenarios"]
    gap = report.get("overnight_gap_alert", {})
    ev_plan = report.get("scenario_evaluation", {})
    vp = report.get("volatility_profile") or {}
    us = report.get("us_overnight", {})
    evs = report.get("macro_events", {}).get("events", [])
    sources = [f"{lv}: {info['source']}({info['actual_symbol']})" for lv, info in report["levels"].items()]

    lines: List[str] = [
        f"# {report['display_name']} · {mode_cn}",
        "",
    ]
    if report.get("fallback_used"):
        lines += [f"> **⚠️ 数据代理警告**：{report['fallback_warning']}", ""]
    if gap.get("triggered"):
        lines += [f"> **{gap['headline_cn']}**", ""]

    lines += [
        "## 1. 数据来源与状态",
        f"- **生成时间（UTC+8）**：{report['generated_at_cst']}",
        f"- **最新价格 / 时间**：`{_fmt(report['latest_price'])}`（{report['latest_time']}）",
        f"- **数据源**：{'；'.join(sources)}",
        "",
    ]

    if us:
        lines += [
            "## 2. 闭市期间美盘联动与突发事件",
            f"- **联动摘要**：{us.get('summary_cn', '-')}",
        ]
        for n in (us.get("breaking_news") or [])[:4]:
            tag_s = "/".join(n.get("tags", [])) or n.get("bucket_cn", "快讯")
            lines.append(f"- **[{tag_s}]** {n['title']}（{n.get('source', '')} · {n.get('time_cst', '')}）")
        lines.append("")

    lines += [
        "## 3. 自上而下结构、当日波动率与概率综合判定",
        f"- {report['resonance_summary']['summary_cn']}",
        f"- **当前偏向（{plan['focus_level']}）**：{plan['bias_label']}",
    ]
    if vp and vp.get("expected_range"):
        dm = vp.get("daily_metrics", {})
        micro = vp.get("intraday_micro", {})
        er = vp.get("expected_range", {})
        bud = vp.get("budget", {})
        ip = vp.get("intraday_path", {})
        lines += [
            f"- **当日波动率画像**：`{vp.get('regime_cn', '')}` ｜ 日ATR(5/14/20) `{dm.get('atr5_pct')}% / {dm.get('atr14_pct')}% / {dm.get('atr20_pct')}%`（比率 `{dm.get('atr_ratio_5_20')}` · 60日分位 `{dm.get('vol_percentile_60d')}%`）｜ 15m/5m ATR `{_fmt(micro.get('atr_15m_14'))} / {_fmt(micro.get('atr_5m_14'))}` ｜ **防毛刺止损下限**：`{_fmt(micro.get('min_noise_stop_abs'))}`（`{micro.get('min_noise_stop_pct')}%`）",
            f"- **当日波动率走廊（锚点 `{_fmt(vp.get('anchor_price'))}`）**：预期日内振幅 **`{er.get('expected_intraday_range_pct')}%`** ｜ 68%核心带 `[{_fmt(er['core_band'][0])} ~ {_fmt(er['core_band'][1])}]` ｜ 1×常态极限带 `[{_fmt(er['normal_band'][0])} ~ {_fmt(er['normal_band'][1])}]` ｜ 1.5×扩波尾带 `[{_fmt(er['extreme_band'][0])} ~ {_fmt(er['extreme_band'][1])}]`",
            f"- **波幅预算与节律**：{bud.get('budget_note_cn', '')}",
        ]
        if ip:
            lines += [
                f"- **🧭 当日怎么走（演绎形态）**：**{ip.get('archetype_cn', '')}**",
                f"  - *分时段节奏*：{ip.get('expected_sequence_cn', '')}",
                f"  - *变盘扩波临界*：{ip.get('regime_shift_trigger_cn', '')}",
            ]
    if ev_plan:
        sb = ev_plan.get("score_breakdown", {})
        vol_r = "、".join(sb.get("volatility_reasons", [])) or sb.get("volatility_regime_cn", "常态")
        lines += [
            f"- **综合结论**：{ev_plan.get('verdict_cn', '')}",
            f"- **四因子依据**：缠论结构 `{sb.get('structure_score', 0):+.1f}`（{'、'.join(sb.get('structure_reasons', []))}）｜ 美盘/汇率 `{sb.get('us_linkage_score', 0):+.1f}`（{'、'.join(sb.get('us_reasons', [])) or '中性'}）｜ 事件催化 `{sb.get('event_score', 0):+.1f}`（{'、'.join(sb.get('event_reasons', [])) or '中性'}）｜ 波动率与可达性 `{sb.get('volatility_regime_cn', '常态')}`（{vol_r}）",
        ]
    lines += [
        "",
        "## 4. 按概率排序的 If-Then 执行路径（总和 100%，已结合波动率与事件修正）",
    ]

    active_sc = ev_plan.get("scenarios") or (gap.get("recalibrated_scenarios") if gap.get("triggered") else sc_static)
    ranked = ev_plan.get("ranked_order") or ["A", "B", "C_up", "C_down"]
    for k in ranked:
        item = active_sc.get(k)
        if not item:
            continue
        rank_lbl = item.get("prob_rank_cn") or item.get("name", k)
        if k == "A":
            core = f"{item['trigger_text']} → 目标 `{_fmt(item['target1'])}` / `{_fmt(item['target2'])}` ｜ **硬失效**：`{_fmt(item['invalidation'])}`"
        elif k == "B":
            core = f"{item['trigger_text']} → 回补 `{_fmt(item['target1'])}` ｜ **硬失效**：`{_fmt(item['invalidation'])}`"
        else:
            core = item.get("text", "")
        lines.append(f"- **{rank_lbl} · {item['name']}**：{core}")
        vr = item.get("vol_reach") or {}
        if vr.get("tag_cn"):
            cal_txt = f" ｜ *{item['vol_calibration_cn']}*" if item.get("vol_calibration_cn") else ""
            lines.append(f"  - *波动可达性*：{vr['tag_cn']}{cal_txt}")
        if item.get("event_driver_cn"):
            lines.append(f"  - *事件对应*：{item['event_driver_cn']}")
        if item.get("event_adjustment_cn"):
            lines.append(f"  - *事件调整*：{item['event_adjustment_cn']}")
        if item.get("position_cap_cn"):
            lines.append(f"  - *建议仓位*：{item['position_cap_cn']}")
        if item.get("conditional_shift_cn"):
            lines.append(f"  - *概率切换*：{item['conditional_shift_cn']}")

    if gap.get("triggered") and gap.get("recalibrated_scenarios"):
        lines.append(
            f"- *前收盘静态参考（已因跳空偏离）*：A低吸 `[{_fmt(sc_static['A']['trigger_low'])}~{_fmt(sc_static['A']['trigger_high'])}]`（失效 `{_fmt(sc_static['A']['invalidation'])}`）｜ B高抛 `[{_fmt(sc_static['B']['trigger_low'])}~{_fmt(sc_static['B']['trigger_high'])}]`"
        )

    lines += ["", "## 5. 事件 & 波动率 → 走势映射与参数调整矩阵"]
    matrix = ev_plan.get("event_impact_matrix", [])
    if matrix:
        lines += [
            "| 事件/波动率体制 | 影响定性 | 对应受影响走势 | 具体策略调整 |",
            "| --- | --- | --- | --- |",
        ]
        for m in matrix:
            lines.append(f"| {m['event']} | {m['direction']} | {m['affected_scenarios']} | {m['adjustment']} |")
    elif evs:
        for e in evs[:6]:
            lines.append(f"- **{e['time_cst']}** [{e.get('status_cn', '窗口')}] {e['short_label']}（{e['impact_tag']}）—— {e['risk_action']}")
    else:
        lines.append(f"- 窗口内无高影响 USD/CNY 事件（日历状态：{report.get('macro_events', {}).get('calendar_status', 'unknown')}）")

    lines += ["", "## 6. 硬风控纪律"]
    for d in plan.get("discipline", []):
        lines.append(f"- {d}")
    lines += [
        "",
        "> 免责声明：以上内容仅基于公开行情与缠论结构进行技术推演，不构成任何投资建议；衍生品及杠杆交易请严格执行止损。",
        "",
    ]
    return "\n".join(lines)


def render_summary_markdown(reports: List[Dict[str, Any]], mode: str, generated_at_cst: str) -> str:
    mode_cn = "当日 15m 走势预测（周二–周日 08:00）" if mode == "daily_15m" else "周度完整多级别分析（周一 08:00）"
    lines = [
        f"# 缠论定时分析总览 · {mode_cn}",
        "",
        f"- **更新时间（UTC+8）**：{generated_at_cst}",
        f"- **覆盖标的**：{', '.join(r['symbol'] for r in reports)}",
        "",
        "---",
        "",
    ]
    for r in reports:
        sc = r["if_then_plan"]["scenarios"]
        warn = " ⚠️*[含备用代理源]*" if r.get("fallback_used") else ""
        lines += [
            f"## {r['display_name']}{warn}",
            f"- **最新价**：`{_fmt(r['latest_price'])}`（{r['latest_time']}）｜ **主级别**：`{r['if_then_plan']['focus_level']}` ｜ **偏向**：{r['if_then_plan']['bias_label']}",
            f"- **结构导读**：{r['resonance_summary']['summary_cn']}",
            f"- **A 低吸**：{sc['A']['trigger_text']} → 目标 `{_fmt(sc['A']['target1'])}` ｜ 硬失效 `{_fmt(sc['A']['invalidation'])}`",
            f"- **B 高抛**：{sc['B']['trigger_text']} → 回补 `{_fmt(sc['B']['target1'])}` ｜ 硬失效 `{_fmt(sc['B']['invalidation'])}`",
            f"- **C 突破/破位**：向上 `{_fmt(sc['C_up']['trigger'])}` → `{_fmt(sc['C_up']['target'])}` ｜ 向下 `{_fmt(sc['C_down']['trigger'])}` → `{_fmt(sc['C_down']['target'])}`",
            f"- **配套文件**：`{r['symbol']}_latest.html`（交互式大图）、`{r['symbol']}_latest.json`（完整结构数据）、`{r['symbol']}_latest.md`（单标的简报）",
            "",
        ]
    # Shared macro events from first report
    if reports:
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
