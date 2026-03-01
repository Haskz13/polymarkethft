# Polymarket BTC 5-Minute HFT Bot — Architecture & Plan

## Table of Contents
1. [Research Findings](#research-findings)
2. [System Architecture](#system-architecture)
3. [Component Breakdown](#component-breakdown)
4. [Data Flow](#data-flow)
5. [Strategy Logic](#strategy-logic)
6. [Risk Management](#risk-management)
7. [Build Phases](#build-phases)

---

## 1. Research Findings

### Market Structure
- **Product**: Polymarket 5-minute BTC Up/Down binary markets
- **Question**: "Will BTC's 5-minute candle close up or down?"
- **Resolution**: Automated via Chainlink oracle BTC/USD price feed
- **Interval**: New market every 5 minutes (aligned to UTC clock)
- **Tokens**: Each market has YES (Up) and NO (Down) outcome tokens
- **Settlement**: YES pays $1.00 if BTC closes higher than open; NO pays $1.00 if lower

### Market Discovery (Critical Path)
- **URL pattern**: `https://polymarket.com/event/btc-updown-5m-{unix_timestamp}`
- **Timestamp**: Unix epoch rounded DOWN to nearest 300-second boundary
- **API**: Gamma API `GET /events?slug=btc-updown-5m-{ts}` returns `clobTokenIds`
- **Token IDs**: Two 256-bit integers — index 0 = YES/Up, index 1 = NO/Down
- Markets are created ~seconds before the interval starts

### Fee Structure (As of Feb 2026)
- **5-minute markets**: Speed bump recently REMOVED — pure latency competition
- **15-minute markets**: Dynamic taker fees up to 3.15% at 50/50 odds
- **5-minute markets**: Fee structure evolving — must query dynamically
- **Maker rebates**: Liquidity providers earn daily rebates from taker fees
- **Implication**: Maker strategy (postOnly orders) is preferred to avoid taker fees

### Latency Landscape
- Polymarket lags Binance by 30-90 seconds on price discovery
- Speed bump removal means latency is now "the only moat"
- Sub-5ms VPS latency to Polymarket servers is achievable (NYC colocation)
- Binance WebSocket trade stream: ~1-5ms latency on `btcusdt@trade`

### Official Rust SDK
- Crate: `polymarket-client-sdk` v0.3 on crates.io
- Features: `clob`, `ws`, `rtds`, `data`, `gamma`, `heartbeats`
- Zero-cost abstractions, typed order builders, alloy signer support
- WebSocket streams: orderbook, prices, midpoints, orders, trades

### Binance Data Feeds
- WebSocket: `wss://stream.binance.com:9443/ws/btcusdt@trade`
- Trade stream: tick-level with price, quantity, timestamp (ms precision)
- AggTrade stream: aggregated per taker order — slightly lower volume
- Microsecond timestamps available via `?timeUnit=MICROSECOND`

---

## 2. System Architecture

```
┌──────────────────────────────────────────────────────────┐
│                    MAIN EVENT LOOP                        │
│              (tokio async runtime)                        │
├──────────────────────────────────────────────────────────┤
│                                                          │
│  ┌─────────────┐    ┌──────────────┐    ┌────────────┐  │
│  │  BINANCE     │    │  POLYMARKET   │    │ POLYMARKET  │  │
│  │  FEED        │    │  WS FEED      │    │ GAMMA       │  │
│  │  (btcusdt    │    │  (orderbook   │    │ (market     │  │
│  │   @trade)    │    │   updates)    │    │  discovery) │  │
│  └──────┬───────┘    └──────┬───────┘    └─────┬──────┘  │
│         │                   │                  │          │
│         ▼                   ▼                  ▼          │
│  ┌──────────────────────────────────────────────────┐    │
│  │              SHARED STATE (Arc<RwLock>)            │    │
│  │  - Latest BTC price + tick buffer (ring buffer)   │    │
│  │  - Current market token IDs                       │    │
│  │  - Polymarket best bid/ask for YES and NO         │    │
│  │  - Position tracking                              │    │
│  │  - 5-min candle OHLC accumulator                  │    │
│  └──────────────────────┬───────────────────────────┘    │
│                         │                                │
│                         ▼                                │
│  ┌──────────────────────────────────────────────────┐    │
│  │              STRATEGY ENGINE                      │    │
│  │  1. Compute BTC momentum from tick data           │    │
│  │  2. Derive implied direction probability          │    │
│  │  3. Compare vs Polymarket YES/NO prices           │    │
│  │  4. Calculate edge (our_prob - market_prob)        │    │
│  │  5. If edge > threshold → generate signal         │    │
│  └──────────────────────┬───────────────────────────┘    │
│                         │                                │
│                         ▼                                │
│  ┌──────────────────────────────────────────────────┐    │
│  │              RISK MANAGER                         │    │
│  │  - Kelly criterion position sizing                │    │
│  │  - Max position per market                        │    │
│  │  - Daily P&L limits (stop loss / take profit)     │    │
│  │  - Consecutive loss circuit breaker               │    │
│  │  - Fee-adjusted edge validation                   │    │
│  └──────────────────────┬───────────────────────────┘    │
│                         │                                │
│                         ▼                                │
│  ┌──────────────────────────────────────────────────┐    │
│  │              ORDER EXECUTOR                       │    │
│  │  - Build EIP-712 signed limit/market orders       │    │
│  │  - Post via Polymarket CLOB API                   │    │
│  │  - Track fills, cancellations, rejections         │    │
│  │  - Prefer postOnly (maker) to avoid taker fees    │    │
│  └──────────────────────────────────────────────────┘    │
│                                                          │
├──────────────────────────────────────────────────────────┤
│  MARKET LIFECYCLE MANAGER                                │
│  - Pre-compute next market slug 30s before interval      │
│  - Query Gamma API for token IDs                         │
│  - Subscribe to new market's WS orderbook                │
│  - Unsubscribe from expired market                       │
│  - Handle resolution/settlement                          │
└──────────────────────────────────────────────────────────┘
```

---

## 3. Component Breakdown

### 3.1 Binance Price Feed (`feeds/binance.rs`)
- **Connection**: `wss://stream.binance.com:9443/ws/btcusdt@trade`
- **Data**: Individual trades with price, qty, timestamp
- **Processing**: 
  - Maintain VWAP over sliding window
  - Track candle OHLC aligned to 5-min UTC boundaries
  - Compute tick momentum (price change rate)
  - Ring buffer of last N ticks for strategy
- **Reconnection**: Exponential backoff, max 5 retries

### 3.2 Polymarket WebSocket Feed (`feeds/polymarket.rs`)
- **Connection**: Via `polymarket-client-sdk` WS feature
- **Streams**: `subscribe_orderbook(asset_ids)` for current market
- **Data**: Best bid/ask prices and sizes for YES and NO tokens
- **Processing**:
  - Track spread, midpoint, book depth
  - Detect stale quotes (no updates > threshold)

### 3.3 Market Discovery (`market/discovery.rs`)
- **Timing**: Calculate next 5-min boundary, pre-fetch 30 seconds early
- **Slug generation**: `btc-updown-5m-{unix_ts}` where ts = floor(now / 300) * 300
- **API call**: `GET https://gamma-api.polymarket.com/events?slug={slug}`
- **Extract**: `clobTokenIds[0]` (YES/Up) and `clobTokenIds[1]` (NO/Down)
- **Fallback**: Retry with 1s delay if market not yet created

### 3.4 Strategy Engine (`strategy/momentum.rs`)
- **Signal generation**:
  1. Compute BTC price change since candle open: `delta = (last - open) / open`
  2. Compute momentum: rate of change over last 30-60 seconds
  3. Derive directional probability using logistic model:
     `P(up) = 1 / (1 + exp(-k * delta * sqrt(remaining_time)))`
  4. Compare P(up) against Polymarket YES price
  5. Edge = P(up) - polymarket_yes_price (for buying YES)
  6. Edge = (1-P(up)) - polymarket_no_price (for buying NO)
- **Entry criteria**:
  - |edge| > min_edge_bps (e.g., 30 bps = 0.3%)
  - Sufficient remaining time in interval (> 60 seconds)
  - Book liquidity available at acceptable price
  - Not already positioned in this market

### 3.5 Risk Manager (`risk/manager.rs`)
- **Position sizing**: Fractional Kelly criterion (0.25 * Kelly)
  - `kelly_fraction = edge / odds`
  - `bet_size = 0.25 * kelly_fraction * bankroll`
- **Hard limits**:
  - Max single bet: 10% of bankroll
  - Max daily loss: 15% of bankroll
  - Max consecutive losses before pause: 10
  - Min bankroll to trade: $50
- **Fee integration**: Subtract estimated fees from edge before sizing

### 3.6 Order Executor (`exchange/executor.rs`)
- Uses `polymarket-client-sdk` authenticated client
- **Order types**:
  - Limit order (postOnly) — preferred, earns maker rebate
  - Market order (FOK) — for urgent entries when edge is large
- **Flow**: Build order → Sign with wallet → Post to CLOB → Track
- **Fills**: Monitor via WS user stream (subscribe_trades)

### 3.7 Market Lifecycle Manager (`market/lifecycle.rs`)
- **State machine**: `Pending → Active → Trading → Closing → Settled`
- **Timeline for each 5-min interval**:
  - T-30s: Discover next market, fetch token IDs
  - T-0s: Market opens, begin monitoring
  - T+0s to T+240s: Active trading window
  - T+240s: Stop entering new positions (60s before close)
  - T+300s: Market resolves, positions settle
  - T+300s: Log P&L, update bankroll, transition to next market

---

## 4. Data Flow (Hot Path)

```
Binance Trade Tick (< 5ms)
    │
    ▼
Parse JSON → Update ring buffer → Compute VWAP + momentum
    │
    ▼
[Every 50ms] Strategy evaluation:
    │
    ├── Read latest BTC state (price, momentum, candle position)
    ├── Read Polymarket orderbook (best bid/ask for YES/NO)
    ├── Compute directional probability
    ├── Calculate edge vs market price
    │
    ▼
If edge > threshold:
    │
    ├── Risk check (position limits, daily P&L, Kelly sizing)
    ├── Build order (price, size, side, token_id)
    ├── Sign order (EIP-712)
    └── POST to CLOB → Track fill
```

**Target Latency Budget:**
- Binance tick → parse: < 1ms
- Strategy compute: < 1ms  
- Order build + sign: < 5ms
- POST to CLOB: < 20ms (network)
- **Total tick-to-order: < 30ms**

---

## 5. Strategy Deep Dive

### Momentum-Based Directional Model

The core insight: If BTC has moved significantly in one direction during the first
portion of a 5-minute candle, the probability of closing in that direction is >50%.

**Calibration parameters** (to be tuned via backtesting):
- `k`: Logistic curve steepness (higher = more aggressive)
- `min_edge`: Minimum edge to trade (accounts for fees)
- `entry_window`: How late into the interval we'll enter (last 60s is risky)
- `momentum_weight`: How much to weight recent tick momentum vs total delta

### Signal Types:
1. **Strong trend**: BTC moved >0.1% with consistent momentum → buy YES/NO aggressively
2. **Mean reversion near close**: Large move reverting in last 90s → fade the move
3. **Stale quote**: Polymarket hasn't updated but Binance moved → snipe stale orders

---

## 6. Build Phases

### Phase 1: Foundation (Files 1-3)
- [ ] Project structure with Cargo.toml
- [ ] Configuration loading (config.toml)
- [ ] Logging and metrics setup
- [ ] Shared state types and ring buffer

### Phase 2: Data Feeds (Files 4-5)  
- [ ] Binance WebSocket client with reconnection
- [ ] Polymarket orderbook WebSocket via SDK
- [ ] Market discovery via Gamma API

### Phase 3: Strategy + Risk (Files 6-7)
- [ ] Momentum probability model
- [ ] Edge calculation
- [ ] Kelly criterion sizing
- [ ] Risk manager with circuit breakers

### Phase 4: Execution (Files 8-9)
- [ ] Polymarket authenticated client setup
- [ ] Order building and signing
- [ ] Fill tracking
- [ ] Market lifecycle state machine

### Phase 5: Main Loop + Paper Trading (File 10)
- [ ] Async event loop tying everything together
- [ ] Paper trading mode (log signals without executing)
- [ ] Performance logging and P&L tracking

### Phase 6: Verification
- [ ] Compile check
- [ ] Logic review of all edge cases
- [ ] Fee calculation verification
- [ ] Timestamp alignment verification
