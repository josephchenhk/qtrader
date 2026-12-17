# WorkBuddy + Futu MCP + atabet-trader: Rigorous Backtesting from Chat

As of 2026-12-17 · Joseph Chen

This is a walkthrough of how we used [WorkBuddy](https://www.workbuddy.ai/?fromSource=intl.25998861.25998861.25998861&utm_medium=cpc&utm_id=intl.25998861.25998861.25998861) (Tencent’s desktop AI workbench) together with the official [Futu MCP](https://open.futunn.com/zh-cn/mcp-docs/overview) connector and [atabet-trader](https://pypi.org/project/atabet-trader/) (the successor to this `qtrader` engine) to **audit market data** and **validate a trading idea** without leaving the agent.

The two public WorkBuddy sessions that this document is based on:

| Session | What we asked | Share link |
|---|---|---|
| Data audit | Analyze HK 1157 bar timestamps and gaps | [workbuddy.cc/p/AOxOH3HsnsbxxBd7…](https://workbuddy.cc/p/AOxOH3HsnsbxxBd7OHOLrW?shareId=5a0588df-a93f-4bb9-9c12-1eba19475ead&ext2=copy_link) |
| Engine + backtest | Explain what atabet-trader does, then backtest MACD+RSI on 700 HK | [workbuddy.cc/p/MBcZ9rLYN5PPQ5QttTBlbZ…](https://workbuddy.cc/p/MBcZ9rLYN5PPQ5QttTBlbZ?shareId=7af0b040-18ed-4917-a5c4-45814337a972&ext2=copy_link) |

A similar “agent as investing assistant” write-up (WorkBuddy + Futu MCP + Hy4, without atabet-trader) is [WorkBuddy_EN.md](https://github.com/gameworkerkim/vibe-investing/blob/main/02.Investment%20Idea%20Column/AI-Quant/WorkBuddy_EN.md) in vibe-investing.

**Try WorkBuddy:** [https://www.workbuddy.ai/?fromSource=intl.25998861.25998861.25998861&utm_medium=cpc&utm_id=intl.25998861.25998861.25998861](https://www.workbuddy.ai/?fromSource=intl.25998861.25998861.25998861&utm_medium=cpc&utm_id=intl.25998861.25998861.25998861)

This document is a technical walkthrough. It is **not** investment advice. Strategy numbers below are from one two-year daily backtest on Tencent (HK.00700) and should not be treated as a recommendation.

---

## Overview

The stack has three parts: the workbench, the broker tools, and the trading engine.

| Component | Role | What we used it for |
|---|---|---|
| [WorkBuddy](https://www.workbuddy.ai/?fromSource=intl.25998861.25998861.25998861&utm_medium=cpc&utm_id=intl.25998861.25998861.25998861) | Execution environment. Breaks down a natural-language request, calls MCP tools, reads/writes local files, and runs Python | Drive the whole loop: inspect data, write strategy + config, run the backtest, debug the chart |
| [Futu MCP](https://open.futunn.com/zh-cn/mcp-docs/overview) | Hands. Hosted HTTP MCP (`https://mcp.futunn.com/mcp`), OAuth 2.1, 130+ tools | Live and historical klines, session calendar, corporate-action rehab, instrument lookup |
| [atabet-trader](https://www.atabet.com) | Brain for execution. Event-driven engine (this repo’s successor: `qtrader` → `atabet_trader`) | Same `BaseStrategy` for backtest / simulate / live; CSV-on-disk `BacktestGateway` |

The flow we actually ran:

1. Ask WorkBuddy in English (or Chinese) to inspect a ticker or to backtest an idea.
2. The agent calls Futu MCP for raw klines (`autype=0`) and rehab events, **not** vendor-adjusted series as the only source of truth.
3. The agent writes local CSVs in atabet-trader’s layout (`K_1D/{code}/ohlcv.csv` + `adj_factor/{code}/adj_factor.csv`).
4. `BacktestGateway` replays bars through `on_bar`; results land as CSV + an equity chart on disk.
5. A follow-up question (“why don’t the two curves start at the same point?”) is how we caught a units bug in the benchmark, not in the engine.

That last step is the point of pairing a workbench with a real engine: the agent can fetch data and write code, but you still force it to **reconcile** fills, fees, dividends, and plot axes.

---

## What we learned from the two prompts

### 1. Treat timestamps as a first-class check (HK.01157)

Prompt used:

> Use HK 1157 as an example. List the bar timestamps and closing prices. Flag any gaps, explain whether they match a normal trading break, and say how you determined the time zone.

WorkBuddy + Futu MCP pulled Zoomlion (`HK.01157`) 15-minute and 1-minute bars from `quote_cur_kline` / `quote_history_kline`, plus `quote_market_state` for the session.

Findings that matter for any HK backtest:

- Futu `time_key` on intraday bars is Unix epoch **milliseconds**. Convert with `Asia/Hong_Kong` (UTC+8, no DST).
- Daily bars are a **date stamp** (naive local midnight encoded as a UTC epoch), not a 16:00 close instant. Do not mix those two conventions in the same gap analysis.
- The JSON field `time_zone: 8` on historical klines is **hours**, not minutes. The public skill/docs sometimes say “minutes (480 = HK)”. Cross-check against the session grid instead of trusting the field name.
- 15-minute bars are **end-labelled**: the 09:45 bar covers 09:30–09:45.
- On 2026-12-10 → 2026-12-11 the only irregular deltas were **overnight** (16:00 → next 09:45) and **lunch** (12:00 → 13:15). Both match HKEX continuous trading 09:30–12:00 / 13:00–16:00. There were no missing bars *inside* a session.
- 1-minute series: 370 bars, 367 deltas of exactly 60 s. Zero-volume minutes are **carried-forward timestamps**, not holes. Do not treat a no-trade minute as a data gap.
- Historical 1-minute for “today” can come back empty; `quote_cur_kline` filled the current session. Always record **which endpoint** produced the series.

This is the audit you want **before** you trust a strategy: session calendar, timezone, bar convention, and “gap vs lunch/overnight” in one pass.

### 2. atabet-trader is the execution contract, not a chat answer

Prompt used:

> what does atabet-trader do?

Then:

> Use futu connector to prepare the data for backtesting. Write a simple strategy based on MACD and RSI, and backtest its performance on 700 HK for the past 2 years.

What the engine actually is (from the local tree at `/Users/joseph/Dropbox/code/atabet-trader`, v1.1.4):

- **One strategy codebase** for backtest, paper, and live: swap the gateway, keep `BaseStrategy.on_bar`.
- **CSV-on-disk backtest only.** `DATA_PATH["kline"]` is the parent of `K_1M` / `K_1D`, not the symbol folder.
- Stock files stay **raw**. Corporate actions live in `adj_factor/{code}/adj_factor.csv` and are applied at load (`ADJ_METHOD=qfq` or `hfq`). Futu rehab is `event_ab` (forward/backward A/B per ex-date).
- `TIME_STEP = 60_000` → 1-minute; `86_400_000` → daily. N-minute bars aggregate from `K_1M` when native files are missing.
- `Engine` is token-gated. `BacktestGateway` runs on a Basic license; live/simulate gateways need Professional (or a legacy token with no `plan` claim).
- This GitHub repo (`qtrader`) is the open, earlier generation. The packaged product is `atabet-trader` on PyPI; same event loop, renamed package and config (`qtrader_config` → `atabet_trader_config`).

### 3. Futu MCP is the data plane; the engine is the accounting plane

Do not backtest on “already adjusted” klines from the connector and then apply factors again. The working recipe:

1. `quote_history_kline` with **no adjustment** (`autype=0` / NONE).
2. `quote_corporate_actions_rehab` (include dividends) → persist Futu A/B events.
3. Convert Futu `date` (`YYYYMMDD`) to `time_key` `YYYY-MM-DD` for daily CSVs.
4. Point `atabet_trader_config.py` at that tree; let the gateway apply QFQ/HFQ at load.

Yahoo (or any other vendor) is a useful **cross-check** of bar count and calendar, not a substitute for Futu rehab if you intend to go live on Futu later.

### 4. The agent will get units wrong unless you force a reconcile

Two bugs we actually hit in the 700 HK run — both would have looked like “alpha” or “a bad strategy” if we had stopped at the first chart:

| Bug | Symptom | Fix |
|---|---|---|
| Order `quantity` is in **lots**, not shares. Cash debit is `price × quantity × lot_size`. | First all-in size multiplied by 100 twice; equity was nonsense | Size in whole lots (`cash * 0.95 // (price * lot)`) |
| Benchmark marked to **HFQ close** (~2,233) after sizing at **raw close** (~405.6) | Buy-&-hold curve started at ~5.4M HKD vs strategy 1.0M | Credit cash dividends on ex-dates on the **raw** price path so both curves start at 1,000,000 |

Fee detail that also failed a first replay: `BacktestFees` is `price × lots × 0.0005`, not `price × shares × 0.0005`. After matching that, a dividend-adjusted replay of the strategy matched engine equity to **0.00** error.

The engine itself **does not credit dividends**. Its reported P&amp;L is price-only. If you plot a buy-&-hold line that includes dividends, say so on the chart and add the same cash to the strategy on days it was long.

### 5. A “classic” MACD+RSI idea can still lose money

On HK.00700 daily, 2024-12-16 → 2026-12-16, 1,000,000 HKD, long-only MACD(12,26,9) golden cross with RSI(14) &lt; 70, exit on death cross or RSI &gt; 80, all-in lots, 5 bps fees:

| | Strategy (price-only, engine) | Strategy + dividends received | Buy &amp; hold + dividends |
|---|---|---|---|
| Start | 1,000,000 | 1,000,000 | 1,000,000 |
| End | 749,917 | 756,176 | 871,840 |
| Return | −25.01% | −24.38% | −12.82% |
| Sharpe (rf=0) | −0.75 | — | — |
| Max drawdown | 40.21% | — | — |
| Trades | 15 buys / 14 sells | 2,000 sh caught the 2025-05-16 dividend only | 2,400 sh × 9.8 HKD = 23,520 HKD dividends |

The strategy had two good 2025 trades, then a string of failed golden crosses in 2026. That is the value of the loop: **invalidate** a tidy indicator story against a real calendar, lot size, fees, and a like-for-like benchmark — in the same chat that fetched the data.

---

## Architecture: who does what

```text
  You (natural language)
          │
          ▼
   WorkBuddy desktop          ← plan / craft, local files, Python
          │
          ├─ Futu MCP ──────── quotes, klines, rehab, sessions, (paper) orders
          │
          └─ atabet-trader ─── BacktestGateway → on_bar → result.csv + chart
                    │
                    └─ later: FutuGateway / IbGateway / QmtGateway (same strategy)
```

**WorkBuddy is not a replacement for the engine.** It is a good place to:

- Call 130+ Futu tools without writing OpenD glue for a research pass.
- Write and run the prepare/strategy/backtest scripts on your machine.
- Iterate on “the chart looks wrong” until accounting matches.

It is a bad place to:

- Accept the first equity curve without a units check.
- Let the agent rewrite risk or fee logic “as an optimization.”
- Send live orders without a human confirm (Futu MCP defaults to simulated trading; keep it that way until you have compared read-only data for several days).

---

## Getting started

WorkBuddy menu names move between versions. Follow what your build shows.

### 1. Install WorkBuddy (desktop)

Custom MCP connectors are a **desktop** feature. China edition: [workbuddy.cn](https://www.workbuddy.cn/). International edition: [workbuddy.ai](https://www.workbuddy.ai/?fromSource=intl.25998861.25998861.25998861&utm_medium=cpc&utm_id=intl.25998861.25998861.25998861).

### 2. Connect Futu MCP

If Futu/Futubull is in the connector marketplace, add it and complete OAuth.

Otherwise add a custom HTTP server (from [Futu MCP docs](https://open.futunn.com/zh-cn/mcp-docs/overview)):

```json
{
  "mcpServers": {
    "futu-mcp": {
      "type": "http",
      "url": "https://mcp.futunn.com/mcp"
    }
  }
}
```

Trust → Connect → Futu OAuth in the browser → green status and a tool list.

You need a Futu account with the quote rights for the market you will backtest. Trading stays in the **simulated** environment until you explicitly change that.

### 3. Install atabet-trader in a local env WorkBuddy can see

```bash
conda create -n atabet_trader_env python=3.10
conda activate atabet_trader_env
pip install "atabet-trader[auth]"
# optional: pip install "atabet-trader[futu]"   # live Futu gateway, not required for CSV backtest
```

Set `ATABET_TRADER_TOKEN` (licensing JWT, or a `DEV_MODE` HMAC token for offline engine tests). Point WorkBuddy’s Python/terminal at this env so Craft mode does not pick a random interpreter.

`qtrader` on this GitHub repo is enough to read the event-loop design. For current packaging, data layout, and `ADJ_METHOD`, use atabet-trader’s `samples/LLM_*.md` guides.

### 4. Prompts that actually stress the stack

Start read-only. Compare numbers with the Futu app.

**Session / timezone audit (copy of the HK 1157 prompt):**

```text
Use HK 1157 as an example. List the bar timestamps and closing prices.
Flag any gaps, explain whether they match a normal trading break,
and say how you determined the time zone.
```

**Idea → data → engine (copy of the 700 HK prompt):**

```text
Use the Futu connector to prepare unadjusted daily bars plus rehab factors
for 700 HK. Write a simple MACD + RSI strategy in atabet-trader
(BaseStrategy, lots not shares) and backtest the past 2 years.
Print total return, CAGR, Sharpe, max drawdown, trade count, and a
buy-and-hold benchmark that starts at the same cash and credits cash
dividends on ex-dates. Save result.csv and an equity chart.
```

**Forced reconcile (the follow-up that caught the HFQ axis bug):**

```text
Why are the starting points of the strategy and buy-and-hold equity
curves not the same? Replay fills and fees until they match the engine
to 0.00, then fix the chart.
```

Other useful checks:

- “Split my Futu holdings into HK and US, show session state (regular / pre / after), and the time each quote was retrieved.”
- “Download HK.00700 daily with autype=0 and the rehab table; write atabet-trader `K_1D` + `adj_factor` files; do not use pre-adjusted closes.”

### 5. Safety and credit use

- Keep Futu MCP on **simulated** trading until read-only klines, lot size, and currency match the app for several days.
- Never let the agent edit a hard risk file (max lots, kill switch) in the same turn it “optimizes” the strategy.
- WorkBuddy Craft/execution mode spends more credits than Ask. Use Ask for lookups, Craft when you need files and a backtest run.
- Model inference is still in the cloud even though files stay on disk. Do not paste live trading passwords into the prompt (Futu also isolates the trading PIN from the AI).

---

## Data contract (so the backtest is not empty)

Daily:

```text
{DATA_PATH["kline"]}/K_1D/{code}/ohlcv.csv
{DATA_PATH["kline"]}/adj_factor/{code}/adj_factor.csv
```

CSV header: `time_key,open,high,low,close,volume`. Daily `time_key` is `YYYY-MM-DD`.

1-minute (this repo’s original HK.01157 example):

```text
{DATA_PATH["kline"]}/K_1M/{code}/YYYY-MM-DD.csv
```

In `atabet_trader_config.py` (or `qtrader_config.py` on this tree):

```python
TIME_STEP = 86_400_000          # daily; 60_000 for 1-minute
DATA_PATH = {"kline": "path/to/k_line"}  # parent of K_1D / K_1M
ADJ_METHOD = "hfq"               # or "qfq"
ACTIVATED_PLUGINS = ["analysis"]
```

For daily bars whose timestamps are midnight, give `BacktestGateway` a full-day trading session so `bar.datetime.time()` is not rejected as “outside HK cash hours.”

A backtest that writes a header-only `result.csv` is a failed run (no bars loaded). Check `TIME_STEP`, folder names, and `code` (`HK.00700` vs `700 HK` vs `00700`).

---

## What WorkBuddy is good at in this workflow

| Strength | Why it showed up here |
|---|---|
| MCP + local files in one agent | Futu kline JSON → `prepare_data.py` → `k_line/` without a separate notebook |
| Long, tool-heavy sessions | HK 1157 used kline + market state + calendar in one answer |
| Follow-up debugging | The equity-curve start mismatch was a one-line question, not a new project |
| Same machine as the engine | Charts and CSVs stay under your project folder for git / review |

| Weakness | Mitigation |
|---|---|
| Agent may not verify its own numbers | Always ask for a replay vs engine equity and a same-cash benchmark |
| Easy to mix adjusted and raw prices | Persist raw + rehab; apply adj only at load |
| Lot vs share confusion | State “quantity is lots” in the prompt |
| Credits and model choice | Ask for quotes; Craft for code; prefer a tool-capable model |
| Live orders | Simulated MCP + human confirm; keep live risk rules out of the agent’s edit set |

---

## Related projects

| Project | Role vs this walkthrough |
|---|---|
| [qtrader](https://github.com/josephchenhk/qtrader) (this repo) | Original open engine; HK.01157 1-minute layout still matches the data audit |
| [atabet-trader](https://pypi.org/project/atabet-trader/) | Current engine: Cython wheels, adj-factor files, licensing, extra gateways |
| [Futu MCP](https://open.futunn.com/zh-cn/mcp-docs/overview) | Quotes / rehab / paper trading from WorkBuddy |
| [futu-stock-mcp-server](https://github.com/shuizhengqi1/futu-stock-mcp-server) | Local OpenD wrapper if you want the OpenAPI gateway instead of hosted MCP |
| [WorkBuddy_EN.md](https://github.com/gameworkerkim/vibe-investing/blob/main/02.Investment%20Idea%20Column/AI-Quant/WorkBuddy_EN.md) | WorkBuddy + Futu + Hy4 as a research assistant, without a backtest engine |

---

## Overall

WorkBuddy + Futu MCP is enough to **see** the market and dump klines. Adding atabet-trader (or this `qtrader` loop) is what makes the session a **backtest**: lot size, fees, sessions, and a benchmark that starts at the same cash.

Use the HK 1157 prompt to prove the clock. Use the 700 HK prompt to prove the idea. Use the “why don’t the curves start together?” prompt to prove the accounting. If those three answers are consistent, you have something worth promoting to paper trading — still not a license to skip a human on live orders.

---

## Sources

- WorkBuddy sessions: [HK 1157 timestamps](https://workbuddy.cc/p/AOxOH3HsnsbxxBd7OHOLrW?shareId=5a0588df-a93f-4bb9-9c12-1eba19475ead&ext2=copy_link), [atabet-trader + 700 HK backtest](https://workbuddy.cc/p/MBcZ9rLYN5PPQ5QttTBlbZ?shareId=7af0b040-18ed-4917-a5c4-45814337a972&ext2=copy_link)
- [WorkBuddy (international, referral)](https://www.workbuddy.ai/?fromSource=intl.25998861.25998861.25998861&utm_medium=cpc&utm_id=intl.25998861.25998861.25998861)
- [Futu MCP overview](https://open.futunn.com/zh-cn/mcp-docs/overview)
- [atabet-trader on PyPI](https://pypi.org/project/atabet-trader/)
- [Atabet first-session guide](https://www.atabet.com/en/start)
- [WorkBuddy + Futu + Hy4 sample column](https://github.com/gameworkerkim/vibe-investing/blob/main/02.Investment%20Idea%20Column/AI-Quant/WorkBuddy_EN.md)
