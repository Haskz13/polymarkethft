mod config;
mod executor;
mod feeds;
mod risk;
mod strategy;
mod types;

use crate::config::Config;
use crate::executor::OrderExecutor;
use crate::feeds::binance::run_binance_feed;
use crate::feeds::polymarket::{
    run_market_lifecycle, run_orderbook_poller,
};
use crate::risk::RiskManager;
use crate::strategy::StrategyEngine;
use crate::types::SharedState;
use anyhow::Result;
use std::path::Path;
use std::sync::Arc;
use tokio::time::{sleep, Duration, Instant};
use tracing::{error, info, warn};

#[tokio::main]
async fn main() -> Result<()> {
    // ================================================================
    // INITIALIZATION
    // ================================================================

    // Load configuration
    let config_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "config.toml".to_string());
    let config = Config::load(Path::new(&config_path))?;

    // Initialize logging
    let log_filter = format!(
        "polymarket_hft={},info",
        config.general.log_level
    );
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(&log_filter)),
        )
        .with_target(true)
        .with_thread_ids(true)
        .with_timer(tracing_subscriber::fmt::time::UtcTime::rfc_3339())
        .init();

    info!("═══════════════════════════════════════════════════");
    info!("  Polymarket BTC 5-Min HFT Bot v{}", env!("CARGO_PKG_VERSION"));
    info!("  Mode: {:?}", config.general.mode);
    info!("  Initial bankroll: ${:.2}", config.risk.initial_bankroll);
    info!("  Min edge: {} bps ({:.2}%)", config.strategy.min_edge_bps, config.strategy.min_edge_bps as f64 / 100.0);
    info!("  Kelly fraction: {:.0}%", config.risk.kelly_fraction * 100.0);
    info!("═══════════════════════════════════════════════════");

    // Initialize shared state
    let state = SharedState::new(
        config.binance.tick_buffer_size,
        config.risk.initial_bankroll,
    );

    // Initialize components
    let strategy = StrategyEngine::new(config.strategy.clone());
    let risk_manager = RiskManager::new(config.risk.clone());
    let executor = OrderExecutor::new(
        config.general.mode.clone(),
        config.polymarket.clone(),
    );

    // ================================================================
    // SPAWN CONCURRENT TASKS
    // ================================================================

    // Task 1: Binance price feed
    let state_binance = Arc::clone(&state);
    let binance_ws_url = config.binance.ws_url.clone();
    let binance_max_retries = config.binance.max_reconnect_attempts;
    let binance_handle = tokio::spawn(async move {
        run_binance_feed(state_binance, &binance_ws_url, binance_max_retries).await;
    });

    // Task 2: Market lifecycle manager (discovers new markets every 5 min)
    let state_lifecycle = Arc::clone(&state);
    let gamma_url = config.polymarket.gamma_url.clone();
    let prefetch_secs = config.strategy.prefetch_secs;
    let lifecycle_handle = tokio::spawn(async move {
        run_market_lifecycle(state_lifecycle, gamma_url, prefetch_secs).await;
    });

    // Task 3: Orderbook poller
    let state_poller = Arc::clone(&state);
    let clob_url = config.polymarket.clob_url.clone();
    let poll_interval = Duration::from_millis(config.strategy.eval_interval_ms * 2);
    let poller_handle = tokio::spawn(async move {
        run_orderbook_poller(state_poller, clob_url, poll_interval).await;
    });

    // Give feeds a moment to connect and receive initial data
    info!("Waiting 3 seconds for feeds to initialize...");
    sleep(Duration::from_secs(3)).await;

    // ================================================================
    // MAIN STRATEGY LOOP
    // ================================================================

    info!("Starting strategy evaluation loop (every {}ms)", config.strategy.eval_interval_ms);

    let eval_interval = Duration::from_millis(config.strategy.eval_interval_ms);
    let mut last_settlement_interval: u64 = 0;
    let mut total_signals = 0u64;
    let mut total_trades = 0u64;
    let start_time = Instant::now();

    loop {
        let loop_start = Instant::now();

        // --- Settlement Check ---
        // When the 5-minute interval changes, settle any open positions
        {
            let candle = state.candle.read();
            let current_interval = candle.interval_start;
            drop(candle);

            if last_settlement_interval > 0 && current_interval != last_settlement_interval {
                // Interval changed — settle positions from previous interval
                // Use the saved previous candle delta (set by binance.rs before candle reset)
                let prev_delta = {
                    let d = state.prev_candle_delta.read();
                    *d
                };
                let btc_went_up = prev_delta >= 0.0;

                info!(
                    "🏁 Settlement triggered | prev_delta={:.4}% | direction={}",
                    prev_delta * 100.0,
                    if btc_went_up { "UP" } else { "DOWN" }
                );

                let results = executor.settle_positions(&state, btc_went_up).await;
                for (won, pnl, fees) in results {
                    risk_manager.record_outcome(&state, won, pnl, fees);
                }
            }
            last_settlement_interval = current_interval;
        }

        // --- Strategy Evaluation ---
        if let Some(signal) = strategy.evaluate(&state) {
            total_signals += 1;

            // Run through risk manager
            if let Some(approved_signal) = risk_manager.evaluate(&state, signal) {
                // Execute the trade
                match executor.execute(&state, &approved_signal).await {
                    Ok(order_id) => {
                        total_trades += 1;
                        info!(
                            "Order placed: {} | Total: {} signals, {} trades in {:.1}s",
                            &order_id[..8.min(order_id.len())],
                            total_signals,
                            total_trades,
                            start_time.elapsed().as_secs_f64(),
                        );
                    }
                    Err(e) => {
                        error!("Failed to execute order: {}", e);
                    }
                }
            }
        }

        // --- Periodic Stats ---
        let elapsed = start_time.elapsed();
        if elapsed.as_secs() % 60 == 0 && elapsed.as_secs() > 0 {
            let pnl = state.daily_pnl.read();
            let bankroll = state.bankroll.read();
            if elapsed.subsec_millis() < config.strategy.eval_interval_ms as u32 {
                info!(
                    "📈 Stats | Uptime: {:.0}m | Signals: {} | Trades: {} | P&L: ${:.2} | W/L: {}/{} ({:.1}%) | Bankroll: ${:.2}",
                    elapsed.as_secs_f64() / 60.0,
                    total_signals,
                    total_trades,
                    pnl.net_pnl,
                    pnl.wins,
                    pnl.losses,
                    pnl.win_rate() * 100.0,
                    *bankroll,
                );
            }
        }

        // --- Sleep until next evaluation ---
        let eval_time = loop_start.elapsed();
        if eval_time < eval_interval {
            sleep(eval_interval - eval_time).await;
        }
    }
}
