use crate::config::StrategyConfig;
use crate::feeds::binance::compute_momentum;
use crate::types::{SharedState, SignalSide, TradingSignal};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal_macros::dec;
use std::sync::Arc;
use tracing::{debug, info, trace};

/// Strategy engine: evaluates market conditions and generates trading signals
pub struct StrategyEngine {
    config: StrategyConfig,
    /// Minimum edge as decimal (e.g., 0.0030 for 30 bps)
    min_edge: f64,
    /// Maximum edge as decimal
    max_edge: f64,
}

impl StrategyEngine {
    pub fn new(config: StrategyConfig) -> Self {
        let min_edge = config.min_edge_bps as f64 / 10_000.0;
        let max_edge = config.max_edge_bps as f64 / 10_000.0;
        Self {
            config,
            min_edge,
            max_edge,
        }
    }

    /// Main evaluation function — called on each strategy tick (every eval_interval_ms)
    /// Returns Some(TradingSignal) if there's a tradeable edge, None otherwise
    pub fn evaluate(&self, state: &SharedState) -> Option<TradingSignal> {
        // === Step 1: Read candle state ===
        let candle = state.candle.read();

        // Need at least some tick data
        if candle.tick_count < 10 {
            trace!("Not enough ticks yet: {}", candle.tick_count);
            return None;
        }

        let now_ms = Utc::now().timestamp_millis() as u64;
        let seconds_remaining = candle.seconds_remaining(now_ms);

        // Don't enter positions too close to interval end
        if seconds_remaining < self.config.entry_cutoff_secs as f64 {
            trace!(
                "Entry cutoff reached: {:.1}s remaining < {}s cutoff",
                seconds_remaining,
                self.config.entry_cutoff_secs
            );
            return None;
        }

        // Don't trade at the very start either (need some price data)
        if seconds_remaining > 280.0 {
            trace!("Too early in interval: {:.1}s remaining", seconds_remaining);
            return None;
        }

        let delta = candle.delta(); // Price change from open to current close
        let open_price = candle.open;
        let close_price = candle.close;
        drop(candle);

        // === Step 2: Compute momentum ===
        let momentum = compute_momentum(
            state,
            self.config.momentum_window_secs * 1000,
        );

        // === Step 3: Derive directional probability ===
        let our_prob_up = self.compute_probability(
            delta,
            momentum,
            seconds_remaining,
        );

        // === Step 4: Read Polymarket orderbook ===
        let orderbook = state.orderbook.read();

        // Check for stale quotes
        if orderbook.is_stale(now_ms, self.config.stale_quote_threshold_ms) {
            debug!("Orderbook quotes are stale, skipping evaluation");
            return None;
        }

        // Market-implied probabilities (from best ask = cost to buy)
        let market_yes_price = orderbook.yes_ask.best_price;
        let market_no_price = orderbook.no_ask.best_price;

        // Sanity check: prices should be between 0.01 and 0.99
        if market_yes_price < dec!(0.01) || market_yes_price > dec!(0.99) {
            debug!(
                "YES ask price out of range: {}",
                market_yes_price
            );
            return None;
        }
        if market_no_price < dec!(0.01) || market_no_price > dec!(0.99) {
            debug!(
                "NO ask price out of range: {}",
                market_no_price
            );
            return None;
        }

        let yes_size = orderbook.yes_ask.best_size;
        let no_size = orderbook.no_ask.best_size;
        drop(orderbook);

        // === Step 5: Calculate edges ===
        let market_yes_prob = market_yes_price.to_f64().unwrap_or(0.50);
        let market_no_prob = market_no_price.to_f64().unwrap_or(0.50);

        let edge_buy_yes = our_prob_up - market_yes_prob;
        let edge_buy_no = (1.0 - our_prob_up) - market_no_prob;

        trace!(
            "Eval: delta={:.5}% mom={:.8} P(up)={:.4} mkt_yes={:.4} mkt_no={:.4} edge_yes={:.4} edge_no={:.4} remain={:.0}s",
            delta * 100.0,
            momentum,
            our_prob_up,
            market_yes_prob,
            market_no_prob,
            edge_buy_yes,
            edge_buy_no,
            seconds_remaining,
        );

        // === Step 6: Check if any edge exceeds threshold ===
        let (best_edge, best_side, market_prob, token_id_field) =
            if edge_buy_yes > edge_buy_no && edge_buy_yes > self.min_edge {
                (edge_buy_yes, SignalSide::BuyYes, market_yes_price, true)
            } else if edge_buy_no > self.min_edge {
                (edge_buy_no, SignalSide::BuyNo, market_no_price, false)
            } else {
                return None; // No tradeable edge
            };

        // Edge too large — likely bad data
        if best_edge > self.max_edge {
            debug!(
                "Edge too large ({:.4}), likely stale data. Skipping.",
                best_edge
            );
            return None;
        }

        // Check liquidity
        let available_size = if token_id_field { yes_size } else { no_size };
        if available_size < dec!(5) {
            debug!(
                "Insufficient liquidity: {} available at best ask",
                available_size
            );
            return None;
        }

        // Get token ID from current market
        let market = state.current_market.read();
        let token_id = match market.as_ref() {
            Some(m) => {
                if token_id_field {
                    m.yes_token_id.clone()
                } else {
                    m.no_token_id.clone()
                }
            }
            None => {
                debug!("No current market set, cannot generate signal");
                return None;
            }
        };
        drop(market);

        // Check if we already have a position in this market
        let positions = state.positions.read();
        let already_positioned = positions
            .iter()
            .any(|p| p.token_id == token_id && p.filled);
        drop(positions);

        if already_positioned {
            trace!("Already positioned in this token");
            return None;
        }

        // === Generate signal! ===
        let signal = TradingSignal {
            side: best_side.clone(),
            our_probability: our_prob_up,
            market_probability: market_prob,
            edge: best_edge,
            recommended_size: 0.0, // Will be set by risk manager
            token_id,
            price: market_prob, // Will buy at market ask
            generated_at: Utc::now(),
            seconds_remaining,
        };

        info!(
            "🎯 SIGNAL: {:?} | edge={:.2}% | P(up)={:.4} | mkt={} | remain={:.0}s | delta={:.4}%",
            signal.side,
            signal.edge * 100.0,
            our_prob_up,
            market_prob,
            seconds_remaining,
            delta * 100.0,
        );

        Some(signal)
    }

    /// Compute probability of BTC closing UP using logistic model
    ///
    /// Key insight: The probability depends on:
    /// 1. Current price delta from open (strongest signal)
    /// 2. Recent momentum (rate of change)
    /// 3. Time remaining (delta becomes more predictive closer to close)
    ///
    /// Model: P(up) = sigmoid(k * adjusted_delta)
    /// Where adjusted_delta incorporates momentum and time scaling
    fn compute_probability(
        &self,
        delta: f64,
        momentum: f64,
        seconds_remaining: f64,
    ) -> f64 {
        // Time factor: as we approach the end, current delta becomes more predictive
        // Ranges from ~0.5 at start (300s remaining) to ~1.5 near end (60s remaining)
        let time_factor = if seconds_remaining > 0.0 {
            (300.0 / seconds_remaining).sqrt().min(3.0)
        } else {
            3.0
        };

        // Combine delta (absolute position) with momentum (velocity)
        // Momentum is weighted by config (default 0.3)
        let momentum_contribution = momentum * self.config.momentum_window_secs as f64;
        let adjusted_delta = delta * (1.0 - self.config.momentum_weight)
            + momentum_contribution * self.config.momentum_weight;

        // Apply logistic function with time-scaled steepness
        let exponent = -self.config.logistic_k * adjusted_delta * time_factor;
        let prob = 1.0 / (1.0 + exponent.exp());

        // Clamp to [0.02, 0.98] to avoid extreme probabilities
        prob.clamp(0.02, 0.98)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_config() -> StrategyConfig {
        StrategyConfig {
            min_edge_bps: 30,
            max_edge_bps: 500,
            logistic_k: 150.0,
            momentum_weight: 0.3,
            momentum_window_secs: 30,
            entry_cutoff_secs: 60,
            prefetch_secs: 30,
            eval_interval_ms: 50,
            stale_quote_threshold_ms: 2000,
        }
    }

    #[test]
    fn test_probability_neutral() {
        let engine = StrategyEngine::new(default_config());
        // No delta, no momentum → should be ~0.50
        let prob = engine.compute_probability(0.0, 0.0, 200.0);
        assert!((prob - 0.50).abs() < 0.01, "Expected ~0.50, got {}", prob);
    }

    #[test]
    fn test_probability_positive_delta() {
        let engine = StrategyEngine::new(default_config());
        // BTC up 0.1%, no momentum, 150s remaining
        let prob = engine.compute_probability(0.001, 0.0, 150.0);
        assert!(prob > 0.55, "Expected > 0.55, got {}", prob);
    }

    #[test]
    fn test_probability_negative_delta() {
        let engine = StrategyEngine::new(default_config());
        // BTC down 0.1%, 150s remaining
        let prob = engine.compute_probability(-0.001, 0.0, 150.0);
        assert!(prob < 0.45, "Expected < 0.45, got {}", prob);
    }

    #[test]
    fn test_probability_time_scaling() {
        let engine = StrategyEngine::new(default_config());
        let delta = 0.001;
        // Same delta, but closer to end = higher confidence
        let prob_early = engine.compute_probability(delta, 0.0, 280.0);
        let prob_late = engine.compute_probability(delta, 0.0, 70.0);
        assert!(
            prob_late > prob_early,
            "Later eval should be more confident: {} vs {}",
            prob_late,
            prob_early
        );
    }

    #[test]
    fn test_probability_clamped() {
        let engine = StrategyEngine::new(default_config());
        // Extreme delta
        let prob = engine.compute_probability(0.1, 0.0, 60.0);
        assert!(prob <= 0.98, "Should be clamped at 0.98, got {}", prob);
    }
}
