use crate::config::RiskConfig;
use crate::types::{SharedState, TradingSignal};
use rust_decimal::prelude::ToPrimitive;
use std::sync::Arc;
use tracing::{debug, info, warn};

/// Risk manager: position sizing, circuit breakers, exposure limits
pub struct RiskManager {
    config: RiskConfig,
    starting_bankroll: f64,
}

impl RiskManager {
    pub fn new(config: RiskConfig) -> Self {
        let starting_bankroll = config.initial_bankroll;
        Self {
            config,
            starting_bankroll,
        }
    }

    /// Evaluate whether a signal should be traded and compute position size
    /// Returns Some(adjusted_signal) if approved, None if blocked
    pub fn evaluate(&self, state: &SharedState, mut signal: TradingSignal) -> Option<TradingSignal> {
        // === Check 1: Is trading paused? ===
        {
            let paused = state.is_paused.read();
            if *paused {
                debug!("Trading paused — skipping signal");
                return None;
            }
        }

        // === Check 2: Bankroll above minimum ===
        let bankroll = {
            let b = state.bankroll.read();
            *b
        };

        if bankroll < self.config.min_bankroll {
            warn!(
                "Bankroll ({:.2}) below minimum ({:.2}) — cannot trade",
                bankroll, self.config.min_bankroll
            );
            return None;
        }

        // === Check 3: Daily loss limit ===
        let daily_pnl = {
            let pnl = state.daily_pnl.read();
            pnl.clone()
        };

        let max_daily_loss = self.starting_bankroll * self.config.max_daily_loss_fraction;
        if daily_pnl.net_pnl < -max_daily_loss {
            warn!(
                "Daily loss limit hit: {:.2} < -{:.2} — pausing",
                daily_pnl.net_pnl, max_daily_loss
            );
            let mut paused = state.is_paused.write();
            *paused = true;
            return None;
        }

        // === Check 4: Consecutive loss circuit breaker ===
        if daily_pnl.consecutive_losses >= self.config.max_consecutive_losses {
            warn!(
                "Consecutive loss limit hit: {} >= {} — pausing",
                daily_pnl.consecutive_losses, self.config.max_consecutive_losses
            );
            let mut paused = state.is_paused.write();
            *paused = true;
            return None;
        }

        // === Check 5: Already positioned in this market? ===
        {
            let positions = state.positions.read();
            let token = &signal.token_id;
            if positions.iter().any(|p| &p.token_id == token) {
                debug!("Already have a position in token {:.8}...", &token[..8.min(token.len())]);
                return None;
            }
        }

        // === Compute position size using fractional Kelly criterion ===
        let bet_size = self.kelly_bet_size(signal.edge, signal.price.to_f64().unwrap_or(0.50), bankroll);

        if bet_size < 1.0 {
            debug!(
                "Kelly bet size too small ({:.2}) for edge {:.4}",
                bet_size, signal.edge
            );
            return None;
        }

        signal.recommended_size = bet_size;

        info!(
            "✅ Risk approved: size=${:.2} ({:.1}% of {:.2}) | edge={:.2}% | kelly_raw={:.4}",
            bet_size,
            (bet_size / bankroll) * 100.0,
            bankroll,
            signal.edge * 100.0,
            self.raw_kelly(signal.edge, signal.price.to_f64().unwrap_or(0.50)),
        );

        Some(signal)
    }

    /// Calculate raw Kelly fraction
    /// For binary outcomes: kelly = (p * b - q) / b
    /// Where p = our probability, b = payout odds, q = 1 - p
    fn raw_kelly(&self, edge: f64, market_price: f64) -> f64 {
        // If we buy YES at market_price, our cost is market_price per share
        // If we win, we get $1.00, so profit = 1.0 - market_price
        // If we lose, we lose market_price
        // Payout odds (b) = profit / risk = (1 - market_price) / market_price
        if market_price <= 0.0 || market_price >= 1.0 {
            return 0.0;
        }

        let b = (1.0 - market_price) / market_price;
        let p = market_price + edge; // Our estimated true probability
        let q = 1.0 - p;

        // Kelly formula
        let kelly = (p * b - q) / b;
        kelly.max(0.0) // Never negative (don't short)
    }

    /// Calculate fractional Kelly bet size in USD
    fn kelly_bet_size(&self, edge: f64, market_price: f64, bankroll: f64) -> f64 {
        let kelly = self.raw_kelly(edge, market_price);

        // Apply fractional Kelly (conservative)
        let fraction = kelly * self.config.kelly_fraction;

        // Apply maximum bet cap
        let max_bet = bankroll * self.config.max_bet_fraction;
        let bet = (fraction * bankroll).min(max_bet);

        // Round to reasonable precision
        (bet * 100.0).floor() / 100.0
    }

    /// Record a trade outcome and update P&L
    pub fn record_outcome(
        &self,
        state: &SharedState,
        won: bool,
        pnl: f64,
        fees: f64,
    ) {
        let mut daily = state.daily_pnl.write();
        daily.trades_taken += 1;
        daily.gross_pnl += pnl;
        daily.fees_paid += fees;
        daily.net_pnl = daily.gross_pnl - daily.fees_paid;

        if won {
            daily.wins += 1;
            daily.consecutive_losses = 0;
        } else {
            daily.losses += 1;
            daily.consecutive_losses += 1;
        }

        // Update bankroll
        let mut bankroll = state.bankroll.write();
        *bankroll += pnl - fees;

        info!(
            "📊 Trade {} | P&L: {:.2} (fees: {:.2}) | Daily: {:.2} | W/L: {}/{} ({:.1}%) | Bankroll: {:.2}",
            if won { "WIN ✅" } else { "LOSS ❌" },
            pnl,
            fees,
            daily.net_pnl,
            daily.wins,
            daily.losses,
            daily.win_rate() * 100.0,
            *bankroll,
        );
    }

    /// Reset daily P&L tracking (call at midnight UTC)
    pub fn reset_daily(&self, state: &SharedState) {
        let mut daily = state.daily_pnl.write();
        let date = chrono::Utc::now().format("%Y-%m-%d").to_string();
        info!(
            "📅 Day reset | Previous: {} trades, {:.2} net P&L, {:.1}% win rate",
            daily.trades_taken,
            daily.net_pnl,
            daily.win_rate() * 100.0
        );
        *daily = crate::types::DailyPnL {
            date,
            ..Default::default()
        };

        // Unpause if paused
        let mut paused = state.is_paused.write();
        *paused = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn default_config() -> RiskConfig {
        RiskConfig {
            kelly_fraction: 0.25,
            max_bet_fraction: 0.10,
            min_bankroll: 50.0,
            max_daily_loss_fraction: 0.15,
            max_consecutive_losses: 10,
            pause_duration_secs: 300,
            initial_bankroll: 500.0,
        }
    }

    #[test]
    fn test_kelly_basic() {
        let rm = RiskManager::new(default_config());
        // Edge of 5% on a 50-cent market
        let bet = rm.kelly_bet_size(0.05, 0.50, 500.0);
        assert!(bet > 0.0, "Should bet something with 5% edge");
        assert!(bet <= 50.0, "Should not exceed 10% of $500 bankroll");
    }

    #[test]
    fn test_kelly_no_edge() {
        let rm = RiskManager::new(default_config());
        // Zero edge = no bet
        let bet = rm.kelly_bet_size(0.0, 0.50, 500.0);
        assert_eq!(bet, 0.0, "Should not bet with zero edge");
    }

    #[test]
    fn test_kelly_caps_at_max_bet() {
        let rm = RiskManager::new(default_config());
        // Very large edge — should be capped
        let bet = rm.kelly_bet_size(0.40, 0.50, 500.0);
        assert!(
            bet <= 50.0, // 10% of $500
            "Bet {:.2} should be capped at $50",
            bet
        );
    }
}
