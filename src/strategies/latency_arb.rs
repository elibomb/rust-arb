use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::{Mutex, RwLock};

use crate::core::error::Result;
use crate::core::{Config, Signal};
use crate::data::{ExchangeFeedManager, PolymarketOrderbook, WindowTracker, WINDOW_SECONDS};
use crate::execution::FeeCalculator;
use crate::risk::RiskManager;

pub struct LatencyArbStrategy {
    exchange_feeds: Arc<ExchangeFeedManager>,
    orderbook: Arc<PolymarketOrderbook>,
    window_tracker: Arc<RwLock<WindowTracker>>,
    fee_calc: Arc<FeeCalculator>,
    risk_manager: Arc<RiskManager>,
    min_edge_bps: i32,
    min_delta_pct: f64,
    volatility_scale: f64,
    max_position: f64,
    no_trade_last_seconds: i64,
    traded_windows: Mutex<HashMap<i64, String>>,
}

impl LatencyArbStrategy {
    pub fn new(
        exchange_feeds: Arc<ExchangeFeedManager>,
        orderbook: Arc<PolymarketOrderbook>,
        window_tracker: Arc<RwLock<WindowTracker>>,
        fee_calculator: Arc<FeeCalculator>,
        risk_manager: Arc<RiskManager>,
        config: &Config,
    ) -> Self {
        Self {
            exchange_feeds,
            orderbook,
            window_tracker,
            fee_calc: fee_calculator,
            risk_manager,
            min_edge_bps: config.min_edge_bps,
            min_delta_pct: config.min_delta_pct,
            volatility_scale: config.volatility_scale,
            max_position: config.max_arb_position_size,
            no_trade_last_seconds: config.no_trade_last_seconds,
            traded_windows: Mutex::new(HashMap::new()),
        }
    }

    pub async fn evaluate(&self) -> Vec<Signal> {
        let window_guard = self.window_tracker.read().await;
        let window = match window_guard.active_window.as_ref() {
            Some(w) => w,
            None => return vec![],
        };

        // Check window active
        if !window.is_discovered() {
            return vec![];
        }
        if window.open_price.is_none() {
            return vec![];
        }
        let remaining = window_guard.seconds_remaining();
        if remaining <= 0.0 {
            return vec![];
        }
        if remaining < self.no_trade_last_seconds as f64 {
            return vec![];
        }

        // Already traded this window?
        {
            let traded = self.traded_windows.lock().await;
            if traded.contains_key(&window.window_ts) {
                return vec![];
            }
        }

        // Get current BTC price
        let current_price_opt = self.exchange_feeds.aggregated.read().await.get("BTC").copied();
        let current_price = match current_price_opt {
            Some(p) => p,
            None => return vec![],
        };

        let open_price = match window.open_price {
            Some(p) => p,
            None => return vec![],
        };

        if open_price <= 0.0 {
            return vec![];
        }

        // Calculate delta
        let delta = current_price - open_price;
        let delta_pct = delta / open_price;

        // Noise filter
        if delta_pct.abs() < self.min_delta_pct {
            return vec![];
        }

        // Determine direction and token_id
        let (direction, token_id) = if delta > 0.0 {
            ("up", window.token_id_up.clone())
        } else {
            ("down", window.token_id_down.clone())
        };

        // Get Polymarket orderbook
        let book_guard = self.orderbook.books().read().await;
        let book = match book_guard.get(&token_id) {
            Some(b) => b,
            None => return vec![],
        };

        // Freshness check: orderbook must be < 5 seconds old
        let book_age = std::time::Instant::now().duration_since(book.timestamp);
        if book_age.as_secs_f64() > 5.0 {
            return vec![];
        }

        let best_ask = book.best_ask;
        let best_ask_size = book.best_ask_size;

        if best_ask <= 0.0 {
            return vec![];
        }

        // Fair probability model
        let raw_prob = 0.5 + (delta_pct.abs() / self.volatility_scale);
        let fair_prob = 0.51f64.max(0.99f64.min(raw_prob));

        // Gross edge
        let gross_edge = fair_prob - best_ask;
        if gross_edge <= 0.0 {
            return vec![];
        }

        // Fee
        let fee = self.fee_calc.calculate_fee(best_ask);
        let net_edge = gross_edge - fee;
        let min_edge = self.min_edge_bps as f64 / 10000.0;

        if net_edge < min_edge {
            return vec![];
        }

        // Determine size
        let size = self.max_position.min(best_ask_size * best_ask);
        let final_size = if size <= 0.0 { self.max_position } else { size };

        // Build reason string
        let reason = format!(
            "BTC {}: delta=${:.2} ({:.4}%), fair_prob={:.3}, poly_ask={:.3}, gross_edge={:.4}, fee={:.4}, net_edge={:.4}, remaining={:.0}s",
            if delta > 0.0 { "UP" } else { "DOWN" },
            delta,
            delta_pct * 100.0,
            fair_prob,
            best_ask,
            gross_edge,
            fee,
            net_edge,
            remaining
        );

        // Signal before risk manager
        let mut signal = Signal::new(
            window.market_id.clone(),
            "buy".to_string(),
            direction.to_string(),
            final_size,
            fair_prob,
            reason,
            best_ask,
        );

        // Risk check
        if !self.risk_manager.validate_signal(&signal) {
            return vec![];
        }

        let sized_signal = self.risk_manager.apply_position_sizing(&signal);

        // Mark this window as traded
        self.traded_windows.lock().await.insert(window.window_ts, direction.to_string());

        // Log
        tracing::info!(
            "SIGNAL: {} @ ${:.3} | delta={:.4}% | fair={:.3} | net_edge={:.4} | size=${:.2} | window={}",
            if delta > 0.0 { "UP" } else { "DOWN" },
            best_ask,
            delta_pct * 100.0,
            fair_prob,
            net_edge,
            sized_signal.size,
            window.slug
        );

        vec![sized_signal]
    }
}
