use std::sync::Arc;

use crate::core::{Config, Signal};
use crate::execution::FeeCalculator;
use crate::risk::RiskManager;

#[derive(Debug, Clone)]
pub struct Order {
    pub order_id: String,
    pub market_id: String,
    pub side: String,
    pub outcome: String,
    pub size: f64,
    pub status: String,
    pub token_id: Option<String>,
    pub order_type: Option<String>,
    pub edge_bps: Option<f64>,
    pub fill_price: Option<f64>,
}

pub struct PolymarketTrader {
    dry_run: bool,
    api_key: String,
    api_secret: String,
    fee_calc: Arc<FeeCalculator>,
    risk_manager: Arc<RiskManager>,
    config: Config,
}

impl PolymarketTrader {
    pub fn new(config: Config, fee_calc: Arc<FeeCalculator>, risk_manager: Arc<RiskManager>) -> Self {
        Self {
            dry_run: config.dry_run,
            api_key: config.polymarket_api_key.clone(),
            api_secret: config.polymarket_api_secret.clone(),
            fee_calc,
            risk_manager,
            config,
        }
    }

    pub async fn place_arb_order(
        &self,
        signal: &Signal,
        token_id: &str,
        order_type: &str,
    ) -> Order {
        let edge_bps = signal.confidence * 10000.0;

        if self.dry_run {
            self.simulate_arb_order(signal, token_id, order_type, edge_bps).await
        } else {
            self.real_arb_order(signal, token_id, order_type, edge_bps).await
        }
    }

    async fn simulate_arb_order(
        &self,
        signal: &Signal,
        token_id: &str,
        order_type: &str,
        edge_bps: f64,
    ) -> Order {
        let order = Order {
            order_id: uuid::Uuid::new_v4().to_string(),
            market_id: signal.market_id.clone(),
            side: signal.side.clone(),
            outcome: signal.outcome.clone(),
            size: signal.size,
            status: "filled".to_string(),
            token_id: Some(token_id.to_string()),
            order_type: Some(order_type.to_string()),
            edge_bps: Some(edge_bps),
            fill_price: Some(signal.price),
        };

        tracing::info!(
            "[ARB PAPER] {} {} {} @ ${:.3} | size=${:.2} | edge={:.1}bps | token={}... | reason: {}",
            order_type, signal.side.to_uppercase(), signal.outcome.to_uppercase(),
            signal.price, signal.size, edge_bps,
            &token_id[..std::cmp::min(12, token_id.len())],
            signal.reason
        );

        order
    }

    async fn real_arb_order(
        &self,
        signal: &Signal,
        token_id: &str,
        order_type: &str,
        edge_bps: f64,
    ) -> Order {
        let order = Order {
            order_id: uuid::Uuid::new_v4().to_string(),
            market_id: signal.market_id.clone(),
            side: signal.side.clone(),
            outcome: signal.outcome.clone(),
            size: signal.size,
            status: "submitted".to_string(),
            token_id: Some(token_id.to_string()),
            order_type: Some(order_type.to_string()),
            edge_bps: Some(edge_bps),
            fill_price: None,
        };

        // TODO: Implement actual CLOB API order placement
        // POST {clob_api_url}/order
        // Body: {tokenID, price, size, side, orderType: "FOK", tickSize, negRisk}
        // Auth: HMAC with API key/secret/passphrase

        tracing::warn!(
            "[ARB LIVE] Real order not implemented yet: {} {} {} @ {} size={} edge={:.1}bps",
            order_type, signal.side, signal.outcome, signal.price, signal.size, edge_bps
        );

        let mut order = order;
        order.status = "error".to_string();
        order
    }
}
