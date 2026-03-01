use crate::config::PolymarketConfig;
use crate::types::{BookSide, GammaEvent, MarketInfo, OrderbookState, SharedState};
use anyhow::{Context, Result};
use chrono::Utc;
use rust_decimal::Decimal;
use std::str::FromStr;
use std::sync::Arc;
use tokio::time::{sleep, Duration, Instant};
use tracing::{debug, error, info, warn};

// ============================================================
// Market Discovery via Gamma API
// ============================================================

/// Generate the Polymarket event slug for a 5-minute BTC market
/// Format: "btc-updown-5m-{unix_timestamp}"
/// Timestamp is floored to nearest 300-second boundary
pub fn generate_market_slug(timestamp_secs: u64) -> String {
    let interval_start = (timestamp_secs / 300) * 300;
    format!("btc-updown-5m-{}", interval_start)
}

/// Generate slug for the NEXT upcoming 5-minute interval
pub fn next_market_slug() -> (String, u64) {
    let now = Utc::now().timestamp() as u64;
    let current_interval = (now / 300) * 300;
    let next_interval = current_interval + 300;
    (
        format!("btc-updown-5m-{}", next_interval),
        next_interval,
    )
}

/// Generate slug for the CURRENT 5-minute interval
pub fn current_market_slug() -> (String, u64) {
    let now = Utc::now().timestamp() as u64;
    let current_interval = (now / 300) * 300;
    (
        format!("btc-updown-5m-{}", current_interval),
        current_interval,
    )
}

/// Fetch market info from Gamma API for a given slug
/// Returns MarketInfo with token IDs for YES/NO outcomes
pub async fn discover_market(
    gamma_url: &str,
    slug: &str,
    interval_start: u64,
) -> Result<MarketInfo> {
    let client = reqwest::Client::new();

    // Query events by slug
    let url = format!("{}/events?slug={}", gamma_url, slug);
    debug!("Querying Gamma API: {}", url);

    let response = client
        .get(&url)
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .context("Failed to query Gamma API")?;

    if !response.status().is_success() {
        anyhow::bail!(
            "Gamma API returned status {} for slug {}",
            response.status(),
            slug
        );
    }

    let events: Vec<GammaEvent> = response
        .json()
        .await
        .context("Failed to parse Gamma API response")?;

    // Find the matching event
    let event = events
        .into_iter()
        .find(|e| e.slug.as_deref() == Some(slug))
        .or_else(|| None)
        .context(format!("No event found for slug: {}", slug))?;

    // Get the first market in the event
    let markets = event.markets.context("Event has no markets")?;
    let market = markets
        .into_iter()
        .next()
        .context("Event has empty markets array")?;

    // Parse token IDs
    let token_ids = market
        .parse_token_ids()
        .context("Failed to parse clobTokenIds")?;

    if token_ids.len() < 2 {
        anyhow::bail!(
            "Expected 2 token IDs (YES/NO), got {}",
            token_ids.len()
        );
    }

    let market_info = MarketInfo {
        slug: slug.to_string(),
        market_id: market.id,
        yes_token_id: token_ids[0].clone(),
        no_token_id: token_ids[1].clone(),
        interval_start,
        neg_risk: market.neg_risk.unwrap_or(false),
        tick_size: "0.01".to_string(), // Default for crypto markets
    };

    info!(
        "Discovered market: {} | YES={:.8}... NO={:.8}...",
        market_info.slug,
        &market_info.yes_token_id[..8.min(market_info.yes_token_id.len())],
        &market_info.no_token_id[..8.min(market_info.no_token_id.len())]
    );

    Ok(market_info)
}

/// Discover market with retries (market may not exist yet near interval start)
pub async fn discover_market_with_retry(
    gamma_url: &str,
    slug: &str,
    interval_start: u64,
    max_retries: u32,
    retry_delay: Duration,
) -> Result<MarketInfo> {
    for attempt in 1..=max_retries {
        match discover_market(gamma_url, slug, interval_start).await {
            Ok(info) => return Ok(info),
            Err(e) => {
                if attempt < max_retries {
                    debug!(
                        "Market discovery attempt {}/{} failed: {}. Retrying in {:?}",
                        attempt, max_retries, e, retry_delay
                    );
                    sleep(retry_delay).await;
                } else {
                    return Err(e);
                }
            }
        }
    }
    unreachable!()
}

// ============================================================
// Orderbook Price Fetching via CLOB REST API
// ============================================================

/// Fetch current best prices for a token from the CLOB orderbook
pub async fn fetch_orderbook_prices(
    clob_url: &str,
    token_id: &str,
) -> Result<(BookSide, BookSide)> {
    let client = reqwest::Client::new();

    let url = format!("{}/book?token_id={}", clob_url, token_id);

    let response = client
        .get(&url)
        .timeout(Duration::from_secs(3))
        .send()
        .await
        .context("Failed to fetch orderbook")?;

    let book: serde_json::Value = response
        .json()
        .await
        .context("Failed to parse orderbook response")?;

    let now_ms = Utc::now().timestamp_millis() as u64;

    // Parse bids (buy orders)
    let bid = if let Some(bids) = book.get("bids").and_then(|b| b.as_array()) {
        if let Some(best) = bids.first() {
            BookSide {
                best_price: parse_decimal_field(best, "price"),
                best_size: parse_decimal_field(best, "size"),
                depth_levels: bids.len() as u32,
                last_update_ms: now_ms,
            }
        } else {
            BookSide::default()
        }
    } else {
        BookSide::default()
    };

    // Parse asks (sell orders)
    let ask = if let Some(asks) = book.get("asks").and_then(|a| a.as_array()) {
        if let Some(best) = asks.first() {
            BookSide {
                best_price: parse_decimal_field(best, "price"),
                best_size: parse_decimal_field(best, "size"),
                depth_levels: asks.len() as u32,
                last_update_ms: now_ms,
            }
        } else {
            BookSide::default()
        }
    } else {
        BookSide::default()
    };

    Ok((bid, ask))
}

fn parse_decimal_field(value: &serde_json::Value, field: &str) -> Decimal {
    value
        .get(field)
        .and_then(|v| v.as_str())
        .and_then(|s| Decimal::from_str(s).ok())
        .unwrap_or_default()
}

// ============================================================
// Orderbook Polling Loop
// ============================================================

/// Continuously poll the Polymarket orderbook for the current market
/// This is a fallback when WS streaming isn't available or as supplementary data
pub async fn run_orderbook_poller(
    state: Arc<SharedState>,
    clob_url: String,
    poll_interval: Duration,
) {
    info!("Starting orderbook poller (interval: {:?})", poll_interval);

    loop {
        // Get current market token IDs
        let market_info = {
            let market = state.current_market.read();
            market.clone()
        };

        if let Some(market) = market_info {
            // Fetch YES token orderbook
            let yes_result =
                fetch_orderbook_prices(&clob_url, &market.yes_token_id).await;
            let no_result =
                fetch_orderbook_prices(&clob_url, &market.no_token_id).await;

            // Update shared state
            {
                let mut ob = state.orderbook.write();
                if let Ok((bid, ask)) = yes_result {
                    ob.yes_bid = bid;
                    ob.yes_ask = ask;
                } else if let Err(e) = yes_result {
                    debug!("Failed to fetch YES orderbook: {}", e);
                }
                if let Ok((bid, ask)) = no_result {
                    ob.no_bid = bid;
                    ob.no_ask = ask;
                } else if let Err(e) = no_result {
                    debug!("Failed to fetch NO orderbook: {}", e);
                }
            }
        }

        sleep(poll_interval).await;
    }
}

// ============================================================
// Market Lifecycle Manager
// ============================================================

/// Manages the lifecycle of 5-minute markets:
/// discovers new markets, transitions between intervals, handles settlement
pub async fn run_market_lifecycle(
    state: Arc<SharedState>,
    gamma_url: String,
    prefetch_secs: u64,
) {
    info!("Starting market lifecycle manager");

    // First, try to discover the current interval's market
    let (current_slug, current_start) = current_market_slug();
    match discover_market_with_retry(
        &gamma_url,
        &current_slug,
        current_start,
        5,
        Duration::from_secs(2),
    )
    .await
    {
        Ok(market) => {
            info!("Initial market discovered: {}", market.slug);
            let mut m = state.current_market.write();
            *m = Some(market);
        }
        Err(e) => {
            warn!(
                "Could not discover initial market ({}): {}. Will retry at next interval.",
                current_slug, e
            );
        }
    }

    loop {
        let now = Utc::now().timestamp() as u64;
        let current_interval = (now / 300) * 300;
        let next_interval = current_interval + 300;
        let seconds_until_next = next_interval - now;

        // Sleep until prefetch_secs before next interval
        let sleep_time = if seconds_until_next > prefetch_secs {
            seconds_until_next - prefetch_secs
        } else {
            0
        };

        if sleep_time > 0 {
            debug!(
                "Next market prefetch in {} seconds",
                sleep_time
            );
            sleep(Duration::from_secs(sleep_time)).await;
        }

        // Pre-fetch next market
        let (next_slug, next_start) = next_market_slug();
        info!("Pre-fetching next market: {}", next_slug);

        match discover_market_with_retry(
            &gamma_url,
            &next_slug,
            next_start,
            10,
            Duration::from_secs(1),
        )
        .await
        {
            Ok(market) => {
                // Wait until the interval actually starts
                let now = Utc::now().timestamp() as u64;
                if now < next_start {
                    let wait = next_start - now;
                    debug!("Waiting {} seconds for interval to start", wait);
                    sleep(Duration::from_secs(wait)).await;
                }

                // Transition to new market
                {
                    let mut m = state.current_market.write();

                    // Log settlement of previous market
                    if let Some(prev) = m.as_ref() {
                        let candle = state.candle.read();
                        info!(
                            "Market {} settled | delta={:.4}% | direction={}",
                            prev.slug,
                            candle.delta() * 100.0,
                            if candle.delta() >= 0.0 { "UP" } else { "DOWN" }
                        );
                    }

                    *m = Some(market);
                }

                // Reset orderbook for new market
                {
                    let mut ob = state.orderbook.write();
                    *ob = OrderbookState::default();
                }

                info!("Transitioned to market: {}", next_slug);
            }
            Err(e) => {
                error!(
                    "Failed to discover next market {}: {}. Will retry.",
                    next_slug, e
                );
            }
        }
    }
}
