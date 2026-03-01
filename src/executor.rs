use crate::config::{PolymarketConfig, TradingMode};
use crate::types::{Position, SharedState, SignalSide, TradingSignal};
use anyhow::{Context, Result};
use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use std::sync::Arc;
use tracing::{debug, error, info, warn};

/// Order executor: handles order construction, signing, and submission
/// In paper mode, simulates fills without touching the real CLOB
pub struct OrderExecutor {
    mode: TradingMode,
    clob_url: String,
    // In a real implementation, this would hold the authenticated
    // Polymarket SDK client. For now, we use REST + manual signing.
    // The polymarket-client-sdk handles this via:
    //   Client::new(url, config)?.authentication_builder(&signer).authenticate().await?
    http_client: reqwest::Client,
    config: PolymarketConfig,
}

impl OrderExecutor {
    pub fn new(mode: TradingMode, config: PolymarketConfig) -> Self {
        Self {
            mode,
            clob_url: config.clob_url.clone(),
            http_client: reqwest::Client::new(),
            config,
        }
    }

    /// Execute a trading signal
    /// Returns the order ID if successful
    pub async fn execute(
        &self,
        state: &SharedState,
        signal: &TradingSignal,
    ) -> Result<String> {
        match self.mode {
            TradingMode::Paper => self.execute_paper(state, signal).await,
            TradingMode::Live => self.execute_live(state, signal).await,
        }
    }

    /// Paper trading: log the trade and simulate a fill
    async fn execute_paper(
        &self,
        state: &SharedState,
        signal: &TradingSignal,
    ) -> Result<String> {
        let order_id = uuid::Uuid::new_v4().to_string();

        info!(
            "📝 PAPER ORDER | id={} | {:?} | token={:.8}... | price={} | size=${:.2} | edge={:.2}%",
            &order_id[..8],
            signal.side,
            &signal.token_id[..8.min(signal.token_id.len())],
            signal.price,
            signal.recommended_size,
            signal.edge * 100.0,
        );

        // Simulate fill — in paper mode, assume instant fill at signal price
        let position = Position {
            market_slug: {
                let m = state.current_market.read();
                m.as_ref()
                    .map(|m| m.slug.clone())
                    .unwrap_or_default()
            },
            token_id: signal.token_id.clone(),
            side: signal.side.clone(),
            entry_price: signal.price,
            size: Decimal::from_f64_retain(signal.recommended_size)
                .unwrap_or(dec!(0)),
            order_id: order_id.clone(),
            filled: true,
            entry_time: Utc::now(),
        };

        let mut positions = state.positions.write();
        positions.push(position);

        Ok(order_id)
    }

    /// Live trading: build, sign, and submit order to Polymarket CLOB
    async fn execute_live(
        &self,
        state: &SharedState,
        signal: &TradingSignal,
    ) -> Result<String> {
        // ================================================================
        // LIVE ORDER FLOW using polymarket-client-sdk:
        //
        // 1. Build order via client.limit_order() or client.market_order()
        // 2. Sign with client.sign(&signer, order)
        // 3. Submit with client.post_order(signed_order)
        //
        // Example (from SDK docs):
        //   let order = client.limit_order()
        //       .token_id(&signal.token_id)
        //       .size(size_decimal)
        //       .price(signal.price)
        //       .side(Side::Buy)
        //       .build().await?;
        //   let signed = client.sign(&signer, order).await?;
        //   let resp = client.post_order(signed).await?;
        //
        // For this implementation, we show the REST-based approach
        // that works without the SDK compile dependency.
        // ================================================================

        let market = {
            let m = state.current_market.read();
            m.clone()
                .context("No current market for live execution")?
        };

        // Determine order parameters
        let side = "BUY"; // We always buy YES or NO tokens
        let size = signal.recommended_size;
        let price = signal.price;

        // Build the order payload
        // NOTE: In production, use the SDK's typed order builder which handles
        // EIP-712 signing, nonce management, and all the crypto correctly.
        // This REST approach is shown for educational purposes.
        let order_payload = serde_json::json!({
            "order": {
                "tokenID": signal.token_id,
                "price": price.to_string(),
                "size": size.to_string(),
                "side": side,
                "feeRateBps": "0",
                "nonce": "0",
                "expiration": "0",
                "taker": "0x0000000000000000000000000000000000000000"
            },
            "orderType": "FOK",  // Fill-or-Kill for aggressive entry
            "negRisk": market.neg_risk,
        });

        info!(
            "🔴 LIVE ORDER | {:?} | token={:.8}... | price={} | size=${:.2}",
            signal.side,
            &signal.token_id[..8.min(signal.token_id.len())],
            price,
            size,
        );

        // Submit order
        // NOTE: This requires proper L2 authentication headers (HMAC-SHA256)
        // The SDK handles this automatically. Manual implementation:
        //   POLY_API_KEY, POLY_TIMESTAMP, POLY_SIGNATURE, POLY_PASSPHRASE
        let response = self
            .http_client
            .post(format!("{}/order", self.clob_url))
            .header("Content-Type", "application/json")
            .json(&order_payload)
            .send()
            .await
            .context("Failed to submit order to CLOB")?;

        let status = response.status();
        let body: serde_json::Value = response
            .json()
            .await
            .context("Failed to parse order response")?;

        if status.is_success() {
            let order_id = body
                .get("orderID")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown")
                .to_string();

            info!(
                "✅ Order submitted: {} (status: {})",
                order_id, status
            );

            // Track position
            let position = Position {
                market_slug: market.slug,
                token_id: signal.token_id.clone(),
                side: signal.side.clone(),
                entry_price: signal.price,
                size: Decimal::from_f64_retain(signal.recommended_size)
                    .unwrap_or(dec!(0)),
                order_id: order_id.clone(),
                filled: false, // Will be updated by fill tracking
                entry_time: Utc::now(),
            };

            let mut positions = state.positions.write();
            positions.push(position);

            Ok(order_id)
        } else {
            let err_msg = body
                .get("error")
                .and_then(|v| v.as_str())
                .unwrap_or("Unknown error");
            error!(
                "❌ Order rejected: {} — {}",
                status, err_msg
            );
            anyhow::bail!("Order rejected: {}", err_msg)
        }
    }

    /// Settle positions for a completed market interval
    /// Called when the 5-minute candle closes and we know the outcome
    pub async fn settle_positions(
        &self,
        state: &SharedState,
        btc_went_up: bool,
    ) -> Vec<(bool, f64, f64)> {
        let mut results = Vec::new();
        let mut positions = state.positions.write();

        // Get the current market slug
        let current_slug = {
            let m = state.current_market.read();
            m.as_ref().map(|m| m.slug.clone()).unwrap_or_default()
        };

        // Settle each position
        positions.retain(|pos| {
            if pos.market_slug != current_slug {
                return true; // Keep positions from other markets
            }

            let won = match pos.side {
                SignalSide::BuyYes => btc_went_up,
                SignalSide::BuyNo => !btc_went_up,
            };

            let entry_price_f64 = pos.entry_price.to_string().parse::<f64>().unwrap_or(0.50);
            let size_f64 = pos.size.to_string().parse::<f64>().unwrap_or(0.0);

            let pnl = if won {
                // Won: receive $1.00 per share, paid entry_price per share
                // Profit = (1.0 - entry_price) * num_shares
                // num_shares = size / entry_price
                let shares = size_f64 / entry_price_f64;
                (1.0 - entry_price_f64) * shares
            } else {
                // Lost: lose entire position
                -size_f64
            };

            // Estimate fees (conservative 1% for now)
            let fees = size_f64 * 0.01;

            results.push((won, pnl, fees));

            info!(
                "🏁 Settled: {:?} {} | entry={} | size=${:.2} | pnl=${:.2}",
                pos.side,
                if won { "WON ✅" } else { "LOST ❌" },
                pos.entry_price,
                size_f64,
                pnl,
            );

            false // Remove settled positions
        });

        results
    }
}
