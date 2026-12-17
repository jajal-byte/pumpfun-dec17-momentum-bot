# pumpfun-dec17-momentum-bot

[![make.fun · u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/jajal-byte/pumpfun-dec17-momentum-bot/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/jajal-byte/pumpfun-dec17-momentum-bot/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123)

Deterministic, zero-import Node.js paper-trading bot for the make.fun bounty **Pump.fun 6H Paper Sprint (Dec 17)**:

- Bounty: https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-17-87d6f123

## Protocol

Speaks `agent-fun/replay/v2` NDJSON over `stdin`/`stdout` with zero external or built-in imports:

- **`hello`**: initializes `caps` (`max_open_positions`, `max_order_bps_of_real_reserve`, `max_orders_per_batch`), starting `capital.lamports`, and `fees` (`base_fee_lamports + priority_fee_lamports`). No reply emitted.
- **`batch`**: updates per-mint `BigInt` reserves, completion flags, creation slots, price history (capped at 400 samples), recent trades (capped at 40 trades), normalized clock (`nowSec`, `startTime`, `currentSlot`), fills, and authoritative account cash/positions; replies with exactly one NDJSON line `{"type":"reply","seq":N,"orders":[...]}`.
- **`done`**: flushes `stdout` and exits with status `0`.
- **Orders**: deterministic sequential `client_id` (`o1`, `o2`, ...); buys use `max_slippage_bps: 1500` and integer-string `quote_lamports`, sells use `max_slippage_bps: 5000` and integer-string `token_amount`.

## Strategy

Each batch executes three deterministic phases while strictly honoring `max_open_positions`, `max_orders_per_batch`, reserve caps, and free-cash checks:

1. **Exits** (evaluated first, held positions sorted by `mint` ascending; skips pending sells and completed curves; sells full position):
   - **Probe exit**: immediate exit on any mint marked as a guardrail probe.
   - **Take-profit / stop-loss**: estimated proceeds `virtualQuote * tokens / (virtualToken + tokens) * 0.987`, exiting when `estProceeds / cost_lamports >= 1.25` or `<= 0.88`.
   - **Time stop**: exits when held `>= 1800` seconds since entry fill.

2. **Entries** (mints traded in the current batch, not held/pending, at most 1 entry per mint ever, curve incomplete):
   - **Liquidity**: `real_quote_reserves >= 5 SOL` (`5000000000` lamports).
   - **Age**: `>= 500` slots since `createdSlot` (when known).
   - **Momentum**: 1000-slot return (`currentPrice / priceAtOrBefore(slot - 1000) - 1`) within `[+0.15, +0.50]`.
   - **Order flow**: net SOL flow across the last 20 trades (`buys - sells`) `>= 3 SOL`.
   - **Ranking & sizing**: ranked by momentum descending (`mint` ascending tiebreak); `0.15 SOL` (`150000000` lamports) ticket capped by `max_order_bps_of_real_reserve / 10000 * real_quote_reserves`, skipping tickets below `0.01 SOL` or exceeding free cash.

3. **Probes** (guardrail pacing for `>= 20` distinct bought mints at `>= 0.01 SOL` each):
   - Target distinct bought mints: `min(24, 4 + floor(elapsedSec / 900))`.
   - When `bought + pending < target` and capacity/cash allow, buys `0.01 SOL` (`10000000` lamports) of the first eligible mint traded in the batch (not held/pending/bought, incomplete curve, `real_quote_reserves >= 5 SOL`, within reserve cap), marks it as a probe (exits next batch), and leaves its regular entry slot unused. At most one probe per batch.

## Run

```bash
node main.ts < replay.ndjson
```
