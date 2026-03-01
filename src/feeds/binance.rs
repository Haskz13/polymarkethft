use crate::types::{BinanceTradeMsg, CandleState, SharedState};
use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use tokio::time::{sleep, Duration};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, error, info, warn};

/// Binance WebSocket feed handler
/// Connects to btcusdt@trade stream and updates shared state
pub async fn run_binance_feed(state: Arc<SharedState>, ws_url: &str, max_retries: u32) {
    let mut retry_count = 0u32;
    let mut reconnect_delay = Duration::from_millis(250);

    loop {
        info!("Connecting to Binance WebSocket: {}", ws_url);

        match connect_async(ws_url).await {
            Ok((ws_stream, response)) => {
                info!(
                    "Connected to Binance (status: {})",
                    response.status()
                );
                retry_count = 0;
                reconnect_delay = Duration::from_millis(250);

                let (mut write, mut read) = ws_stream.split();

                // Process incoming messages
                while let Some(msg_result) = read.next().await {
                    match msg_result {
                        Ok(Message::Text(text)) => {
                            process_binance_message(&state, &text);
                        }
                        Ok(Message::Ping(payload)) => {
                            // Respond to pings immediately to maintain connection
                            if let Err(e) = write.send(Message::Pong(payload)).await {
                                error!("Failed to send pong: {}", e);
                                break;
                            }
                        }
                        Ok(Message::Close(frame)) => {
                            warn!("Binance WebSocket closed: {:?}", frame);
                            break;
                        }
                        Ok(_) => {} // Ignore binary, pong, etc.
                        Err(e) => {
                            error!("Binance WebSocket error: {}", e);
                            break;
                        }
                    }
                }
            }
            Err(e) => {
                error!("Failed to connect to Binance: {}", e);
            }
        }

        // Reconnection logic with exponential backoff
        retry_count += 1;
        if retry_count > max_retries {
            error!(
                "Max reconnect attempts ({}) exceeded for Binance. Exiting feed.",
                max_retries
            );
            return;
        }

        warn!(
            "Reconnecting to Binance in {:?} (attempt {}/{})",
            reconnect_delay, retry_count, max_retries
        );
        sleep(reconnect_delay).await;
        reconnect_delay = (reconnect_delay * 2).min(Duration::from_secs(30));
    }
}

/// Process a single Binance trade message and update shared state
fn process_binance_message(state: &SharedState, raw: &str) {
    // Fast-path deserialization
    let trade: BinanceTradeMsg = match serde_json::from_str(raw) {
        Ok(t) => t,
        Err(e) => {
            // Some messages aren't trades (e.g., subscription confirmations)
            debug!("Non-trade message from Binance: {}", e);
            return;
        }
    };

    // Convert to internal tick
    let tick = match trade.to_tick() {
        Some(t) => t,
        None => {
            warn!("Failed to parse trade tick values");
            return;
        }
    };

    // Update tick buffer
    {
        let mut buffer = state.tick_buffer.write();
        buffer.push(tick.clone());
    }

    // Update 5-minute candle
    {
        let mut candle = state.candle.write();

        // Check if we've crossed into a new 5-minute interval
        let current_interval = (tick.timestamp_ms / 1000 / 300) * 300;
        if current_interval != candle.interval_start {
            // Log the completed candle and save its delta for settlement
            if candle.tick_count > 0 {
                info!(
                    "Candle closed | interval={} O={:.2} H={:.2} L={:.2} C={:.2} delta={:.4}% ticks={}",
                    candle.interval_start,
                    candle.open,
                    candle.high,
                    candle.low,
                    candle.close,
                    candle.delta() * 100.0,
                    candle.tick_count
                );

                // CRITICAL: Save previous candle's delta before resetting
                // This is read by the settlement logic in main.rs
                let mut prev_delta = state.prev_candle_delta.write();
                *prev_delta = candle.delta();
            }

            // Reset for new interval
            *candle = CandleState::new(current_interval);
        }

        candle.update(&tick);
    }
}

/// Calculate tick-level momentum: average price change rate over recent window
pub fn compute_momentum(state: &SharedState, window_ms: u64) -> f64 {
    let buffer = state.tick_buffer.read();

    let ticks: Vec<_> = buffer.ticks_since(window_ms).collect();
    if ticks.len() < 2 {
        return 0.0;
    }

    let first = &ticks[0];
    let last = &ticks[ticks.len() - 1];

    let time_delta_ms = last.timestamp_ms.saturating_sub(first.timestamp_ms) as f64;
    if time_delta_ms <= 0.0 || first.price <= 0.0 {
        return 0.0;
    }

    // Price change per second
    let price_change = (last.price - first.price) / first.price;
    price_change / (time_delta_ms / 1000.0)
}

/// Get the current BTC price from the latest tick
pub fn current_btc_price(state: &SharedState) -> Option<f64> {
    let buffer = state.tick_buffer.read();
    buffer.latest().map(|t| t.price)
}
