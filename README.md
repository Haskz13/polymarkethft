# Polymarket BTC 5-Minute HFT Bot

A low-latency Rust bot for trading Polymarket's 5-minute BTC Up/Down binary markets.

## How It Works

Every 5 minutes, Polymarket creates a binary market: **"Will BTC's 5-minute candle close higher than its open?"**  

This bot:
1. **Monitors Binance** BTCUSDT trades in real-time via WebSocket (~1-5ms latency)
2. **Discovers** each new 5-minute market on Polymarket via Gamma API
3. **Computes** directional probability using a logistic momentum model
4. **Compares** our probability against Polymarket's YES/NO prices
5. **Trades** when edge exceeds threshold, sized via fractional Kelly criterion

```
Binance tick → Momentum model → P(up) → Compare vs market → Edge? → Trade!
```

## Architecture

```
┌─ Binance WS Feed ──────┐
│  btcusdt@trade stream   │──┐
│  (tick-level, <5ms)     │  │
└─────────────────────────┘  │
                             ▼
┌─ Shared State ──────────────────────────┐
│  Tick ring buffer → OHLC candle         │
│  Polymarket orderbook (best bid/ask)    │──→ Strategy Engine ──→ Risk Manager ──→ Order Executor
│  Current market token IDs               │         │                    │                │
│  Positions & P&L                        │    P(up) model          Kelly sizing      CLOB POST
└─────────────────────────────────────────┘    edge calc           circuit breakers    EIP-712 signed
                             ▲
┌─ Polymarket Feeds ──────┐  │
│  Orderbook REST poller   │──┘
│  Gamma API (discovery)   │
│  Market lifecycle mgr    │
└─────────────────────────┘
```

## Key Market Intel

| Factor | Detail |
|--------|--------|
| Settlement | Chainlink oracle BTC/USD price feed |
| Speed bump | **Removed** (Feb 2026) — pure latency competition |
| Taker fees (15m) | Dynamic, up to 3.15% at 50/50 odds |
| Taker fees (5m) | Evolving — check current structure |
| Maker rebates | Liquidity providers earn daily rebates |
| Binance→Poly lag | 30-90 seconds typical |
| Market discovery | Slug pattern: `btc-updown-5m-{unix_ts}` |

## Prerequisites

- **Rust** ≥ 1.75 (`rustup install stable`)
- **Polygon wallet** with USDC (for live trading)
- **Polymarket account** with API credentials
- **Low-latency VPS** recommended (NYC-based for Polymarket proximity)

## Quick Start

### 1. Clone and build

```bash
git clone <this-repo>
cd polymarket-hft
cargo build --release
```

### 2. Configure

```bash
cp config.toml config.local.toml
# Edit config.local.toml with your settings
```

### 3. Set secrets via environment variables

```bash
export POLYMARKET_PRIVATE_KEY="0x..."
export POLYMARKET_API_KEY="..."
export POLYMARKET_API_SECRET="..."
export POLYMARKET_API_PASSPHRASE="..."
```

To get API credentials (if you don't have them), use the Polymarket SDK:
```rust
// One-time setup: derive API keys from your wallet
let creds = client.create_or_derive_api_creds().await?;
println!("{:?}", creds); // { apiKey, secret, passphrase }
```

### 4. Run in paper mode first (no real money)

```bash
# Paper trading — logs signals without executing
cargo run --release -- config.local.toml
```

### 5. Go live (when ready)

```toml
# In config.local.toml:
[general]
mode = "live"
```

```bash
cargo run --release -- config.local.toml
```

## Configuration Reference

### Strategy Parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `min_edge_bps` | 30 | Minimum edge to trade (basis points) |
| `max_edge_bps` | 500 | Max edge before treating as bad data |
| `logistic_k` | 150.0 | Model steepness (higher = more aggressive) |
| `momentum_weight` | 0.3 | Weight of momentum vs total delta |
| `entry_cutoff_secs` | 60 | Stop entering with <60s remaining |
| `eval_interval_ms` | 50 | Strategy evaluation frequency |

### Risk Parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `kelly_fraction` | 0.25 | Quarter-Kelly (conservative) |
| `max_bet_fraction` | 0.10 | Max 10% of bankroll per trade |
| `max_daily_loss_fraction` | 0.15 | Stop at 15% daily drawdown |
| `max_consecutive_losses` | 10 | Pause after 10 straight losses |
| `initial_bankroll` | 500.0 | Starting capital (USD) |

## Strategy Details

### Directional Probability Model

```
P(up) = sigmoid(k × adjusted_delta × time_factor)

Where:
  adjusted_delta = delta × (1-w) + momentum × w
  time_factor = sqrt(300 / seconds_remaining)   // increases near close
  delta = (current_price - open_price) / open_price
  momentum = price_change_rate over last 30 seconds
```

As the candle progresses, the current delta becomes increasingly predictive of the final direction — this is captured by the time_factor scaling.

### Kelly Criterion Sizing

```
raw_kelly = (p × b - q) / b

Where:
  p = our_probability (market_price + edge)
  q = 1 - p
  b = (1 - market_price) / market_price    // binary payout odds

bet_size = 0.25 × raw_kelly × bankroll     // quarter-Kelly
bet_size = min(bet_size, 0.10 × bankroll)  // hard cap
```

## Tuning Guide

### If win rate is too low (<55%):
- Increase `min_edge_bps` (require larger edge)
- Decrease `logistic_k` (less aggressive probability estimates)
- Decrease `entry_cutoff_secs` (only trade when very confident)

### If not enough trades:
- Decrease `min_edge_bps` (lower threshold)
- Increase `eval_interval_ms` less frequently (reduce noise)
- Increase `momentum_weight` (react more to short-term moves)

### If drawdowns are too large:
- Decrease `kelly_fraction` (0.10 = tenth-Kelly, very conservative)
- Decrease `max_bet_fraction` (smaller max bet)
- Decrease `max_consecutive_losses` (pause earlier)

## Production Deployment

### Recommended VPS Setup
- **Provider**: QuantVPS, AWS (us-east-1), or equivalent NYC-based
- **Specs**: 4+ cores, 8GB RAM, NVMe SSD
- **Network**: <5ms to Polymarket servers

### Systemd Service

```ini
[Unit]
Description=Polymarket HFT Bot
After=network.target

[Service]
Type=simple
User=bot
ExecStart=/opt/polymarket-hft/target/release/polymarket-hft /opt/polymarket-hft/config.toml
Restart=on-failure
RestartSec=5
Environment=POLYMARKET_PRIVATE_KEY=<key>
Environment=POLYMARKET_API_KEY=<key>
Environment=POLYMARKET_API_SECRET=<secret>
Environment=POLYMARKET_API_PASSPHRASE=<pass>

[Install]
WantedBy=multi-user.target
```

## Risk Warnings

⚠️ **This is not financial advice. Use at your own risk.**

- Binary markets have inherent house edge via fees and spreads
- Edges compress rapidly as competition increases
- Dynamic taker fees can exceed your edge near 50/50 odds
- Prefer **maker orders** (postOnly) to earn rebates instead of paying fees
- Always start in **paper mode** and validate P&L before going live
- VPS downtime or network issues can cause missed settlements
- Polymarket can change fee structures, speed bumps, or market rules at any time

## Project Structure

```
polymarket-hft/
├── Cargo.toml              # Dependencies and build config
├── config.toml             # Default configuration
├── ARCHITECTURE.md         # Detailed system design
├── README.md               # This file
└── src/
    ├── main.rs             # Entry point, async event loop
    ├── config.rs           # Configuration loading and validation
    ├── types.rs            # Shared data types, ring buffer, state
    ├── strategy.rs         # Momentum probability model, edge calc
    ├── risk.rs             # Kelly sizing, circuit breakers
    ├── executor.rs         # Order building, signing, submission
    └── feeds/
        ├── mod.rs          # Feed module declarations
        ├── binance.rs      # Binance WebSocket trade feed
        └── polymarket.rs   # Market discovery, orderbook polling
```

## License

MIT — Use at your own risk.
#   p o l y m a r k e t h f t  
 #   p o l y m a r k e t h f t  
 #   p o l y m a r k e t h f t  
 