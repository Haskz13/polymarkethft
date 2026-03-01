use anyhow::{Context, Result};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::path::Path;

/// Top-level configuration loaded from config.toml
#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub general: GeneralConfig,
    pub binance: BinanceConfig,
    pub polymarket: PolymarketConfig,
    pub strategy: StrategyConfig,
    pub risk: RiskConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct GeneralConfig {
    pub mode: TradingMode,
    pub log_level: String,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TradingMode {
    Paper,
    Live,
}

#[derive(Debug, Clone, Deserialize)]
pub struct BinanceConfig {
    pub ws_url: String,
    pub reconnect_delay_ms: u64,
    pub max_reconnect_attempts: u32,
    pub tick_buffer_size: usize,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PolymarketConfig {
    pub clob_url: String,
    pub ws_url: String,
    pub gamma_url: String,
    pub chain_id: u64,
    pub private_key: String,
    pub api_key: String,
    pub api_secret: String,
    pub api_passphrase: String,
    pub signature_type: u8,
    pub funder_address: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StrategyConfig {
    pub min_edge_bps: u32,
    pub max_edge_bps: u32,
    pub logistic_k: f64,
    pub momentum_weight: f64,
    pub momentum_window_secs: u64,
    pub entry_cutoff_secs: u64,
    pub prefetch_secs: u64,
    pub eval_interval_ms: u64,
    pub stale_quote_threshold_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RiskConfig {
    pub kelly_fraction: f64,
    pub max_bet_fraction: f64,
    pub min_bankroll: f64,
    pub max_daily_loss_fraction: f64,
    pub max_consecutive_losses: u32,
    pub pause_duration_secs: u64,
    pub initial_bankroll: f64,
}

impl Config {
    /// Load config from file, with environment variable overrides for secrets
    pub fn load(path: &Path) -> Result<Self> {
        let contents = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read config file: {}", path.display()))?;

        let mut config: Config =
            toml::from_str(&contents).with_context(|| "Failed to parse config.toml")?;

        // Override secrets from environment variables (never hardcode keys)
        if let Ok(pk) = std::env::var("POLYMARKET_PRIVATE_KEY") {
            if !pk.is_empty() {
                config.polymarket.private_key = pk;
            }
        }
        if let Ok(ak) = std::env::var("POLYMARKET_API_KEY") {
            if !ak.is_empty() {
                config.polymarket.api_key = ak;
            }
        }
        if let Ok(secret) = std::env::var("POLYMARKET_API_SECRET") {
            if !secret.is_empty() {
                config.polymarket.api_secret = secret;
            }
        }
        if let Ok(pass) = std::env::var("POLYMARKET_API_PASSPHRASE") {
            if !pass.is_empty() {
                config.polymarket.api_passphrase = pass;
            }
        }
        if let Ok(funder) = std::env::var("POLYMARKET_FUNDER_ADDRESS") {
            if !funder.is_empty() {
                config.polymarket.funder_address = funder;
            }
        }

        config.validate()?;
        Ok(config)
    }

    /// Validate configuration values are sane
    fn validate(&self) -> Result<()> {
        anyhow::ensure!(
            self.strategy.min_edge_bps < self.strategy.max_edge_bps,
            "min_edge_bps must be less than max_edge_bps"
        );
        anyhow::ensure!(
            self.risk.kelly_fraction > 0.0 && self.risk.kelly_fraction <= 1.0,
            "kelly_fraction must be in (0.0, 1.0]"
        );
        anyhow::ensure!(
            self.risk.max_bet_fraction > 0.0 && self.risk.max_bet_fraction <= 1.0,
            "max_bet_fraction must be in (0.0, 1.0]"
        );
        anyhow::ensure!(
            self.risk.initial_bankroll >= self.risk.min_bankroll,
            "initial_bankroll must be >= min_bankroll"
        );
        anyhow::ensure!(
            self.strategy.momentum_weight >= 0.0 && self.strategy.momentum_weight <= 1.0,
            "momentum_weight must be in [0.0, 1.0]"
        );
        anyhow::ensure!(
            self.strategy.entry_cutoff_secs < 300,
            "entry_cutoff_secs must be less than 300 (5 minutes)"
        );

        // Warn if in live mode without keys
        if self.general.mode == TradingMode::Live && self.polymarket.private_key.is_empty() {
            anyhow::bail!("Live mode requires POLYMARKET_PRIVATE_KEY to be set");
        }

        Ok(())
    }

    /// Convert min_edge_bps to a Decimal fraction
    pub fn min_edge_decimal(&self) -> Decimal {
        Decimal::new(self.strategy.min_edge_bps as i64, 4) // 30 bps = 0.0030
    }

    /// Convert max_edge_bps to a Decimal fraction
    pub fn max_edge_decimal(&self) -> Decimal {
        Decimal::new(self.strategy.max_edge_bps as i64, 4)
    }
}
