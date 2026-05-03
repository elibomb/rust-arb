use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Signal {
    pub market_id: String,
    pub side: String,         // "buy" or "sell"
    pub outcome: String,      // "up" or "down"
    pub size: f64,           // Dollar amount
    pub confidence: f64,     // Probability (0.0-1.0)
    pub reason: String,
    pub price: f64,          // Current market price
    pub token_id: Option<String>,
    pub order_type: Option<String>,
    pub edge_bps: Option<f64>,
}

impl Signal {
    pub fn new(
        market_id: String,
        side: String,
        outcome: String,
        size: f64,
        confidence: f64,
        reason: String,
        price: f64,
    ) -> Self {
        Self {
            market_id,
            side,
            outcome,
            size,
            confidence,
            reason,
            price,
            token_id: None,
            order_type: None,
            edge_bps: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Order {
    pub order_id: String,
    pub market_id: String,
    pub side: String,
    pub outcome: String,
    pub size: f64,
    pub status: String,
    pub timestamp: DateTime<Utc>,
    pub token_id: Option<String>,
    pub order_type: Option<String>,
    pub edge_bps: Option<f64>,
    pub fill_price: Option<f64>,
    pub filled_at: Option<DateTime<Utc>>,
}

impl Order {
    pub fn new(
        market_id: String,
        side: String,
        outcome: String,
        size: f64,
        status: String,
        token_id: Option<String>,
        order_type: Option<String>,
        edge_bps: Option<f64>,
    ) -> Self {
        Self {
            order_id: Uuid::new_v4().to_string(),
            market_id,
            side,
            outcome,
            size,
            status,
            timestamp: Utc::now(),
            token_id,
            order_type,
            edge_bps,
            fill_price: None,
            filled_at: None,
        }
    }

    pub fn filled(mut self, fill_price: f64) -> Self {
        self.status = "filled".to_string();
        self.fill_price = Some(fill_price);
        self.filled_at = Some(Utc::now());
        self
    }
}
