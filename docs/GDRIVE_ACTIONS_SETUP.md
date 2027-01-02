# GitHub Actions 自动同步 Google Drive 配置指南

本项目已配置 GitHub Actions 定时任务（`.github/workflows/chan-schedule.yml`）：

| 触发时间（东八区 UTC+8） | Cron（UTC） | 模式 | 内容 |
|---|---|---|---|
| **每周首个交易日 08:00**（通常周一；若周一休市则为节后首交易日） | `0 0 * * 1-5`（经 `scripts/trading_calendar.py` 自动判定） | `weekly_full` | 完整多级别分析（`1d + 60m + 15m + 5m` + 未来 5 日高影响事件） |
| **其余交易日 08:00**（周末及中国法定节假日自动跳过） | `0 0 * * 1-5`（经 `scripts/trading_calendar.py` 自动判定） | `daily_15m` | 15 分钟级别当日走势预测更新（结合 `60m` 背景与 `5m` 区间套） |

默认覆盖标的：`AU0`（沪金期货主力）、`518880`（黄金 ETF）、`159516`（半导体设备 ETF）。

> 未配置 Google Secrets 时，工作流仍会正常运行并把最新结果提交到仓库 `reports/latest/` 与 GitHub Artifact，不会报错中断；配置好以下 4 个 Secret 后即可每次自动原地更新 Google Drive 的 `latest/` 并写入 `archive/` 历史快照。

---

## 需要配置的 4 个 GitHub Secrets

前往仓库：`yuazera/chan.py` → **Settings** → **Secrets and variables** → **Actions** → **New repository secret**：

| Secret 名称 | 说明 |
|---|---|
| `GDRIVE_FOLDER_ID` | Google Drive 目标文件夹 ID（即 `AI-Skills/chan-results` 的文件夹 ID） |
| `GDRIVE_CLIENT_ID` | Google Cloud OAuth 2.0 客户端 ID |
| `GDRIVE_CLIENT_SECRET` | Google Cloud OAuth 2.0 客户端密钥 |
| `GDRIVE_REFRESH_TOKEN` | 具备 `https://www.googleapis.com/auth/drive` 权限的 Refresh Token |

> 个人 Gmail 账号推荐使用 **OAuth Refresh Token** 方式（避免 Service Account 在个人 My Drive 上没有存储配额导致的 403 quota 错误）。

---

## 获取 Refresh Token 的两种方式

### 方式一：本地运行 `scripts/get_gdrive_token.py`（推荐）

1. 打开 [Google Cloud Console](https://console.cloud.google.com/)，新建或选择一个项目，启用 **Google Drive API**。
2. 在 **OAuth consent screen** 中设为 External，并在 Test users 中添加你自己的 Gmail。
3. 在 **Credentials** → **Create Credentials** → **OAuth client ID** → 类型选 **Desktop app**（或 Web application 并添加回调地址 `http://localhost:8765/callback`）。
4. 复制 `Client ID` 和 `Client Secret`，在本机执行：
   ```bash
   python3 scripts/get_gdrive_token.py
   ```
5. 浏览器完成授权后，终端会打印 `GDRIVE_REFRESH_TOKEN`，将其填入 GitHub Secrets 即可。

### 方式二：使用 Google OAuth 2.0 Playground

1. 打开 [OAuth 2.0 Playground](https://developers.google.com/oauthplayground/)。
2. 点击右上角齿轮 → 勾选 **Use your own OAuth credentials**，填入你的 `Client ID` 和 `Client Secret`（需在 OAuth 回调地址中加入 `https://developers.google.com/oauthplayground`）。
3. 左侧勾选 Scope：`https://www.googleapis.com/auth/drive` → **Authorize APIs**。
4. 点击 **Exchange authorization code for tokens**，复制 `Refresh token`。

---

## 手动验证

配置完成后，前往仓库 **Actions** → **Chan Trade Plan Schedule** → **Run workflow**，选择 `daily_15m` 或 `weekly_full` 手动触发一次，确认日志中出现 `[gdrive_sync] Done.` 即配置成功。

> **非交易日默认跳过**：`scripts/scheduled_report.py` 与工作流默认在周末及中国法定节假日直接跳过；如需在非交易日手动测试，请在 Actions 中勾选 `force_run`，或在本地运行时附加 `--force`。
