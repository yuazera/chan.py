# CNB.cool 部署与微信推送接入指南（`C2 + M3(0.06)` · `V3_Clean` · 逆回购版）

> **策略冻结版本**：`2027-01-C2M3-V3Clean-ReverseRepo-v1`
> - 配置文件：[config/c2m3_v3_clean_production.json](../config/c2m3_v3_clean_production.json)（64 只 `V3_Clean` ETF + `D6` 防御袖）
> - 实盘引擎：[scripts/live_c2m3_signal.py](../scripts/live_c2m3_signal.py)
> - 定时入口：[scripts/cnb_live_run.sh](../scripts/cnb_live_run.sh)
> - 流水线模板：[deploy/cnb.yml.template](cnb.yml.template)（启用时复制为仓库根目录 `.cnb.yml`）

---

## 一、环境变量 / 密钥清单（严禁明文提交）

在 `cnb.cool` 的密钥仓库（如 `etf_notify.yml`）中配置以下任意一个或多个推送通道即可，`scripts/cnb_live_run.sh` 会自动检测并追加 `--notify`（仅在有调仓/止损/空仓切换或恢复时推送，且同日同指令去重）：

| 变量名 | 说明 | 是否必填 |
| --- | --- | --- |
| `SERVERCHAN_SENDKEY` | Server酱 SendKey（自动兼容旧版 `SCT...` 与新版 `sctp{uid}t...`） | 推送通道四选一+ |
| `PUSHPLUS_TOKEN` | PushPlus 微信推送 Token | 推送通道四选一+ |
| `WECOM_WEBHOOK` | 企业微信群机器人 Webhook URL | 推送通道四选一+ |
| `FEISHU_WEBHOOK` | 飞书群机器人 Webhook URL | 推送通道四选一+ |
| `FEISHU_SECRET` | 飞书机器人加签密钥（启用加签时填） | 可选 |
| `ETF_CAPITAL` | 账户总资金（元），如 `200000`；设置后微信消息自动换算每笔金额与逆回购金额 | 可选 |

---

## 二、同步代码到 `cnb.cool`

当前全部最终产出位于 GitHub 分支 `feat/theme-rotation-chan`：

```bash
# 本地拉取最新分支后推送到 cnb.cool
git fetch origin feat/theme-rotation-chan
git checkout feat/theme-rotation-chan
git remote add cnb https://cnb.cool/<your-org>/<your-repo>.git   # 仅首次
git push cnb feat/theme-rotation-chan:main
```

启用定时任务前，将 `deploy/cnb.yml.template` 复制为仓库根目录 `.cnb.yml`，并将 `<your-org>/<your-secret-repo>` 替换为你的密钥仓库地址。

> **注意**：`cnb.yml.template` 中两个 `crontab` 为 UTC 时间（北京时间 `CST = UTC+8`）：
> - `53 6 * * 1-5` = 每个交易日 **`14:53 CST`**（腾讯实时快照 + 因果信号 + 有交易才推微信，**绝不覆盖收盘缓存和正式状态**）
> - `15 7 * * 1-5` = 每个交易日 **`15:15 CST`**（新浪顺序前复权收盘价更新 + 推进并提交 `state/c2m3_live_state.json`）

---

## 三、首次状态初始化（`--init-state-from-replay`）

首次在 `cnb.cool` 或本地部署时，用回放模式精确对齐截至上一交易日的持仓、追踪峰值与止损冷却日：

```bash
# 1) 初始化正式状态（示例：以 2026-12-31 收盘定稿，生成 state/c2m3_live_state.json）
ETF_CAPITAL=200000 ./scripts/cnb_live_run.sh eod --date 2026-12-31 --init-state-from-replay --dry-run-notify

# 2) 将初始化后的 state/c2m3_live_state.json 提交到仓库，后续每日 14:53 / 15:15 自动延续
git add -f state/c2m3_live_state.json state/trade_calendar.json
git commit -m "chore(live): bootstrap C2+M3 V3_Clean state at 2026-12-31"
git push cnb main
```

> 非首次运行无需 `--init-state-from-replay`；脚本会在 `state/c2m3_live_state.json` 缺失时自动回放兜底。

---

## 四、尾盘实盘执行清单（`14:53 → 14:57 → 14:57–15:25 CST`）

1. **`14:53–14:55` 收信确认**：检查微信推送，确认 `数据` 行 `缺失 0 / 滞后 0`（无 ⚠️）。无交易日默认静默不推。
2. **`14:55–14:56` 先卖**：按 `1️⃣ 先卖出` 列表市价/买一价附近卖出，ETF 卖出资金 **立即可用**。
3. **`14:56–14:57` 再买**：按 `2️⃣ 再买入` / `3️⃣ 仓位调整` 列表完成买入（连续竞价尾盘执行，彻底规避 `T+1 Open` 竞价先卖后买卡资金问题）。
4. **`14:57–15:25` 闲置资金逆回购**：若 `闲置逆回购 >= 2%`，借出 1 天期国债逆回购（沪市 **`204001` GC001** / 深市 **`131810` R-001**）。
   - 周一~周三、周五：常规计息 `1` 天；
   - **周四（或长假前倒数第二个交易日）**：推送会高亮 `多日计息 3 天+`，切勿错过！
   - 若券商支持，**15:00 后至 15:25** 仍可挂单 1 天期逆回购；成交利率参考当日盘口，**以实时 `GC001`/`R-001` 利率高者优先**。
5. **`15:15` 自动定稿归档**：流水线用新浪前复权收盘价更新 `state/c2m3_live_state.json` 与 `results/c2m3_live/portfolio_c2m3_YYYY-MM-DD.json`。

---

## 五、风控与运维提示

- **单线程采集**：脚本内所有 `akshare` 历史拉取均严格在主线程顺序执行（规避 `py_mini_racer` V8 多线程段错误）。
- **盘中/收盘隔离**：`14:53` 的 `--mode intraday` 只把当日实时快照拼在内存中，**绝不写入 `data/live_c2m3_ohlcva/*.csv`，也不推进 `prev_weights`/`peaks`/`cooldown_until`**，仅记录 `last_intraday_notify_hash` 防重复推送。
- **冷却期持久化**：5% 追踪止损触发后冷却 5 个交易日，状态文件以 **`YYYY-MM-DD` 交易日历日期**（而非数组下标）存储 `cooldown_until`，重启与跨年不丢状态。
- **只读保护**：切勿修改 `data/etf_main_snapshot.tar.gz`；它仅作为冷启动历史基座。
