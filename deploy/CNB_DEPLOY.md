# CNB.cool 开箱即用部署指南（`C2 + M3(0.06)` · `V3_Clean` · 逆回购版）

> **策略冻结版本**：`2027-01-C2M3-V3Clean-ReverseRepo-v1`
> **已为你全部就绪并提交入库的内容**（均在分支 `feat/theme-rotation-chan`）：
> - 生产配置：[config/c2m3_v3_clean_production.json](../config/c2m3_v3_clean_production.json)（64 只 `V3_Clean` ETF + `D6` 防御袖 + `GC001`/`R-001`）
> - 实盘引擎：[scripts/live_c2m3_signal.py](../scripts/live_c2m3_signal.py)（含 `prev_td` 盘中内存自动补齐、状态自愈、无交易静默去重）
> - CNB 流水线：[`.cnb.yml`](../.cnb.yml)（**北京时间 `Asia/Shanghai`** `14:53` 与 `15:15` 双定时 + 3 个手动按钮）与 [`.cnb/web_trigger.yml`](../.cnb/web_trigger.yml)
> - 快速启动镜像：[deploy/Dockerfile.cnb](Dockerfile.cnb)（CNB 自动构建并缓存，免每次 `pip install`）
> - 运行与提交脚本：[scripts/cnb_live_run.sh](../scripts/cnb_live_run.sh)、[scripts/cnb_commit_state.sh](../scripts/cnb_commit_state.sh)
> - **已预热至 `2026-12-31` 的正式初始状态**：`state/c2m3_live_state.json`、`state/trade_calendar.json`、`results/c2m3_live/portfolio_c2m3_2026-12-31.json`、`data/live_c2m3_ohlcva/`（64 只 ETF 日线 CSV，无需再手动跑 `--init-state-from-replay`）

---

## 你只需完成的 2 步（因本环境无你的 `cnb.cool` 凭证与微信密钥）

### 第 1 步：把 `feat/theme-rotation-chan` 同步到你的 `cnb.cool` 仓库 `main` 分支

```bash
git fetch origin feat/theme-rotation-chan
git remote add cnb https://cnb.cool/<你的组织>/<你的仓库>.git   # 仅首次
git push cnb feat/theme-rotation-chan:main
```

> 推送后，CNB 会自动识别根目录 `.cnb.yml` 并注册 `main` 分支上的两个工作日定时任务：
> - **`crontab: 53 14 * * 1-5`** = **北京时间 `14:53`**（盘中腾讯快照 + 仅在有交易变动时推微信 + 归档 JSON/推送去重哈希）
> - **`crontab: 15 15 * * 1-5`** = **北京时间 `15:15`**（新浪顺序前复权收盘价更新 + 提交 `state`、`calendar`、`results` 与 64 只 ETF CSV）
>
> **关键提醒**：CNB `crontab:` 使用 **`Asia/Shanghai` 北京时间**（不是 UTC），`.cnb.yml` 已按正确时区配置。

### 第 2 步：在 `cnb.cool` 密钥仓库填入推送密钥，并取消 `.cnb.yml` 中 2 行注释

1. 在 `cnb.cool` 新建（或复用）一个**密钥仓库**，通过网页端新建 `etf_notify.yml`（严禁提交到公开代码仓库）：

```yaml
# 推送通道四选一（可同时配多个）
SERVERCHAN_SENDKEY: "SCT..."        # Server酱（兼容旧版 SCT 与新版 sctp{uid}t）
# PUSHPLUS_TOKEN: ""                # PushPlus 微信推送
# WECOM_WEBHOOK: ""                 # 企业微信群机器人
# FEISHU_WEBHOOK: ""                # 飞书群机器人
# FEISHU_SECRET: ""                 # 可选：飞书加签密钥

# 可选：填写后微信消息自动换算每笔金额与逆回购金额
ETF_CAPITAL: "200000"

# 可选：限制仅你的仓库 main 分支可读取
allow_slugs:
  - "<你的组织>/<你的仓库>"
allow_branches:
  - "main"
```

2. 打开仓库根目录 [`.cnb.yml`](../.cnb.yml)，取消 `.live_env` 下 `imports:` 两行的注释并填入你的密钥仓库地址，提交推送至 `main` 即可生效。
3. 到 `cnb.cool` 仓库的 **代码 → 分支详情页（`main`）** 点击 **`立即测试推送微信`** 按钮（或 `盘中信号预演（不推微信）`），即可验证整条链路！

---

## 尾盘实盘执行清单（`14:53 → 14:57 → 14:57–15:25 CST`）

1. **`14:53–14:55` 收信确认**：仅当调仓买卖、5% 追踪止损、或 `M9a2` 空仓切换/恢复时才会推送（持续空仓或无变动周五保持静默）。卡片直给 **先卖再买顺序、比例、每只持仓的止损价与缠论结构压力价**。确认消息无 `⚠️ 数据异常` 提示。
2. **`14:55–14:56` 先卖**：按 `先卖` 列表卖出（ETF 卖出资金立即可用）。
3. **`14:56–14:57` 再买**：按 `再买` 列表完成买入。
4. **`14:57–15:25` 闲置资金逆回购**：若 `逆回购 >= 2%`，借出 1 天期国债逆回购（沪市 **`204001` GC001** / 深市 **`131810` R-001**）；周四及长假前会高亮 `⭐计息3天+`。
5. **`15:15` 自动定稿与尾盘兜底推送**：流水线自动提交收盘 CSV 与最新状态；**若 `14:53–15:00` 尾盘突发止损或风控空仓，`15:15` 会自动补推提醒**；同日同指令通过 `last_notified_action_hash` 自动去重，不重复打扰。若某日 `15:15` 偶发失败，次日 `14:53` 会自动在内存补齐 `prev_td` 日线并自愈状态。
