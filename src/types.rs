use chrono::{DateTime, Utc};
use parking_lot::RwLock;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::sync::Arc;

// ============================================================
// Binance Tick Data
// ============================================================

/// A single Binance trade tick
#[derive(Debug, Clone)]
pub struct Tick {
    pub price: f64,
    pub quantity: f64,
    pub timestamp_ms: u64,
    pub is_buyer_maker: bool,
}

/// Ring buffer for storing recent ticks with O(1) push/pop
#[derive(Debug)]
pub struct TickBuffer {
    buffer: VecDeque<Tick>,
    capacity: usize,
}

impl TickBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            buffer: VecDeque::with_capacity(capacity),
            capacity,
        }
    }

    pub fn push(&mut self, tick: Tick) {
        if self.buffer.len() >= self.capacity {
            self.buffer.pop_front();
        }
        self.buffer.push_back(tick);
    }

    pub fn len(&self) -> usize {
        self.buffer.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    /// Get the most recent tick
    pub fn latest(&self) -> Option<&Tick> {
        self.buffer.back()
    }

    /// Get ticks within the last N milliseconds
    pub fn ticks_since(&self, since_ms: u64) -> impl Iterator<Item = &Tick> {
        let cutoff = if let Some(latest) = self.buffer.back() {
            latest.timestamp_ms.saturating_sub(since_ms)
        } else {
            0
        };
        self.buffer.iter().filter(move |t| t.timestamp_ms >= cutoff)
    }

    /// Compute VWAP over recent ticks within window_ms
    pub fn vwap(&self, window_ms: u64) -> Option<f64> {
        let mut total_pq = 0.0;
        let mut total_q = 0.0;
        for tick in self.ticks_since(window_ms) {
            total_pq += tick.price * tick.quantity;
            total_q += tick.quantity;
        }
        if total_q > 0.0 {
            Some(total_pq / total_q)
        } else {
            None
        }
    }

    /// Get all ticks as a slice-like iterator
    pub fn iter(&self) -> impl Iterator<Item = &Tick> {
        self.buffer.iter()
    }
}

// ============================================================
// 5-Minute Candle Accumulator
// ============================================================

/// Tracks OHLC for the current 5-minute interval
#[derive(Debug, Clone)]
pub struct CandleState {
    /// Unix timestamp of interval start (rounded to 300s boundary)
    pub interval_start: u64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
    pub tick_count: u64,
    pub first_tick_ts: u64,
    pub last_tick_ts: u64,
}

impl CandleState {
    pub fn new(interval_start: u64) -> Self {
        Self {
            interval_start,
            open: 0.0,
            high: f64::MIN,
            low: f64::MAX,
            close: 0.0,
            volume: 0.0,
            tick_count: 0,
            first_tick_ts: 0,
            last_tick_ts: 0,
        }
    }

    /// Update candle with a new tick
    pub fn update(&mut self, tick: &Tick) {
        if self.tick_count == 0 {
            self.open = tick.price;
            self.first_tick_ts = tick.timestamp_ms;
        }
        if tick.price > self.high {
            self.high = tick.price;
        }
        if tick.price < self.low {
            self.low = tick.price;
        }
        self.close = tick.price;
        self.volume += tick.quantity;
        self.tick_count += 1;
        self.last_tick_ts = tick.timestamp_ms;
    }

    /// Price change from open to current close
    pub fn delta(&self) -> f64 {
        if self.open > 0.0 {
            (self.close - self.open) / self.open
        } else {
            0.0
        }
    }

    /// Seconds remaining in the current 5-minute interval
    pub fn seconds_remaining(&self, now_ms: u64) -> f64 {
        let end_ms = (self.interval_start + 300) * 1000;
        if now_ms >= end_ms {
            0.0
        } else {
            (end_ms - now_ms) as f64 / 1000.0
        }
    }

    /// Check if the interval has expired
    pub fn is_expired(&self, now_ms: u64) -> bool {
        self.seconds_remaining(now_ms) <= 0.0
    }
}

// ============================================================
// Polymarket Market State
// ============================================================

/// Represents a single 5-minute BTC Up/Down market on Polymarket
#[derive(Debug, Clone)]
pub struct MarketInfo {
    /// Gamma API event slug (e.g., "btc-updown-5m-1771168800")
    pub slug: String,
    /// Gamma market ID
    pub market_id: Option<String>,
    /// CLOB token ID for YES/Up outcome
    pub yes_token_id: String,
    /// CLOB token ID for NO/Down outcome
    pub no_token_id: String,
    /// Unix timestamp of interval start
    pub interval_start: u64,
    /// Whether this market uses neg_risk
    pub neg_risk: bool,
    /// Tick size for this market
    pub tick_size: String,
}

/// Best bid/ask for a token on the Polymarket orderbook
#[derive(Debug, Clone, Default)]
pub struct BookSide {
    pub best_price: Decimal,
    pub best_size: Decimal,
    pub depth_levels: u32,
    pub last_update_ms: u64,
}

/// Combined orderbook state for a market
#[derive(Debug, Clone, Default)]
pub struct OrderbookState {
    pub yes_bid: BookSide,
    pub yes_ask: BookSide,
    pub no_bid: BookSide,
    pub no_ask: BookSide,
}

impl OrderbookState {
    /// YES midpoint price
    pub fn yes_mid(&self) -> Decimal {
        if self.yes_bid.best_price > dec!(0) && self.yes_ask.best_price > dec!(0) {
            (self.yes_bid.best_price + self.yes_ask.best_price) / dec!(2)
        } else {
            dec!(0.50) // default to 50/50 if no book
        }
    }

    /// NO midpoint price
    pub fn no_mid(&self) -> Decimal {
        if self.no_bid.best_price > dec!(0) && self.no_ask.best_price > dec!(0) {
            (self.no_bid.best_price + self.no_ask.best_price) / dec!(2)
        } else {
            dec!(0.50)
        }
    }

    /// Check if quotes are stale (no update within threshold)
    pub fn is_stale(&self, now_ms: u64, threshold_ms: u64) -> bool {
        let last_update = self
            .yes_bid
            .last_update_ms
            .max(self.yes_ask.last_update_ms)
            .max(self.no_bid.last_update_ms)
            .max(self.no_ask.last_update_ms);
        if last_update == 0 {
            return true; // no data yet
        }
        now_ms.saturating_sub(last_update) > threshold_ms
    }
}

// ============================================================
// Trading Signal
// ============================================================

#[derive(Debug, Clone, PartialEq)]
pub enum SignalSide {
    BuyYes, // Betting BTC will close UP
    BuyNo,  // Betting BTC will close DOWN
}

#[derive(Debug, Clone)]
pub struct TradingSignal {
    pub side: SignalSide,
    /// Our estimated probability of the outcome
    pub our_probability: f64,
    /// Market's implied probability (from best ask price)
    pub market_probability: Decimal,
    /// Edge = our_prob - market_prob
    pub edge: f64,
    /// Recommended position size in USD
    pub recommended_size: f64,
    /// Token ID to buy
    pub token_id: String,
    /// Price to bid
    pub price: Decimal,
    /// Timestamp of signal generation
    pub generated_at: DateTime<Utc>,
    /// Seconds remaining in the interval
    pub seconds_remaining: f64,
}

// ============================================================
// Position Tracking
// ============================================================

#[derive(Debug, Clone)]
pub struct Position {
    pub market_slug: String,
    pub token_id: String,
    pub side: SignalSide,
    pub entry_price: Decimal,
    pub size: Decimal,
    pub order_id: String,
    pub filled: bool,
    pub entry_time: DateTime<Utc>,
}

// ============================================================
// P&L Tracking
// ============================================================

#[derive(Debug, Clone, Default)]
pub struct DailyPnL {
    pub date: String,
    pub gross_pnl: f64,
    pub fees_paid: f64,
    pub net_pnl: f64,
    pub trades_taken: u32,
    pub wins: u32,
    pub losses: u32,
    pub consecutive_losses: u32,
}

impl DailyPnL {
    pub fn win_rate(&self) -> f64 {
        if self.trades_taken == 0 {
            0.0
        } else {
            self.wins as f64 / self.trades_taken as f64
        }
    }
}

// ============================================================
// Shared Application State
// ============================================================

/// Thread-safe shared state accessible from all async tasks
#[derive(Debug)]
pub struct SharedState {
    pub tick_buffer: RwLock<TickBuffer>,
    pub candle: RwLock<CandleState>,
    /// Stores the delta of the PREVIOUS candle (needed for settlement after reset)
    pub prev_candle_delta: RwLock<f64>,
    pub current_market: RwLock<Option<MarketInfo>>,
    pub orderbook: RwLock<OrderbookState>,
    pub positions: RwLock<Vec<Position>>,
    pub daily_pnl: RwLock<DailyPnL>,
    pub bankroll: RwLock<f64>,
    pub is_paused: RwLock<bool>,
}

impl SharedState {
    pub fn new(tick_buffer_size: usize, initial_bankroll: f64) -> Arc<Self> {
        let now = Utc::now();
        let interval_start = (now.timestamp() as u64 / 300) * 300;

        Arc::new(Self {
            tick_buffer: RwLock::new(TickBuffer::new(tick_buffer_size)),
            candle: RwLock::new(CandleState::new(interval_start)),
            prev_candle_delta: RwLock::new(0.0),
            current_market: RwLock::new(None),
            orderbook: RwLock::new(OrderbookState::default()),
            positions: RwLock::new(Vec::new()),
            daily_pnl: RwLock::new(DailyPnL {
                date: now.format("%Y-%m-%d").to_string(),
                ..Default::default()
            }),
            bankroll: RwLock::new(initial_bankroll),
            is_paused: RwLock::new(false),
        })
    }
}

// ============================================================
// Binance WebSocket Message Types (for deserialization)
// ============================================================

/// Binance individual trade stream message
#[derive(Debug, Deserialize)]
pub struct BinanceTradeMsg {
    /// Event type ("trade")
    #[serde(rename = "e")]
    pub event_type: String,
    /// Event time (ms)
    #[serde(rename = "E")]
    pub event_time: u64,
    /// Symbol ("BTCUSDT")
    #[serde(rename = "s")]
    pub symbol: String,
    /// Trade ID
    #[serde(rename = "t")]
    pub trade_id: u64,
    /// Price (string)
    #[serde(rename = "p")]
    pub price: String,
    /// Quantity (string)
    #[serde(rename = "q")]
    pub quantity: String,
    /// Trade time (ms)
    #[serde(rename = "T")]
    pub trade_time: u64,
    /// Is buyer the market maker?
    #[serde(rename = "m")]
    pub is_buyer_maker: bool,
}

impl BinanceTradeMsg {
    /// Convert to our internal Tick type
    pub fn to_tick(&self) -> Option<Tick> {
        let price = self.price.parse::<f64>().ok()?;
        let quantity = self.quantity.parse::<f64>().ok()?;
        Some(Tick {
            price,
            quantity,
            timestamp_ms: self.trade_time,
            is_buyer_maker: self.is_buyer_maker,
        })
    }
}

// ============================================================
// Gamma API Response Types
// ============================================================

/// Response from Gamma API event lookup
#[derive(Debug, Deserialize)]
pub struct GammaEvent {
    pub id: Option<String>,
    pub slug: Option<String>,
    pub title: Option<String>,
    pub active: Option<bool>,
    pub closed: Option<bool>,
    pub markets: Option<Vec<GammaMarket>>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GammaMarket {
    pub id: Option<String>,
    pub question: Option<String>,
    pub clob_token_ids: Option<String>,
    pub outcomes: Option<String>,
    pub outcome_prices: Option<String>,
    pub active: Option<bool>,
    pub closed: Option<bool>,
    pub neg_risk: Option<bool>,
}

impl GammaMarket {
    /// Parse clobTokenIds JSON string into a Vec<String>
    pub fn parse_token_ids(&self) -> Option<Vec<String>> {
        let raw = self.clob_token_ids.as_ref()?;
        serde_json::from_str::<Vec<String>>(raw).ok()
    }
}
