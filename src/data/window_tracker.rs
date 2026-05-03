use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Datelike, Duration, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock};
use tracing::{info, warn};

use crate::core::error::{ArbError, Result};
use crate::core::Config;

pub const WINDOW_SECONDS: i64 = 300;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketWindow {
    pub window_ts: i64,
    pub slug: String,
    pub market_id: String,
    pub token_id_up: String,
    pub token_id_down: String,
    pub tick_size: f64,
    pub neg_risk: bool,
    pub open_price: Option<f64>,
    pub start_time: DateTime<Utc>,
    pub end_time: DateTime<Utc>,
}

impl MarketWindow {
    pub fn is_discovered(&self) -> bool {
        !self.token_id_up.is_empty() && !self.token_id_down.is_empty()
    }
}

#[derive(Debug, Deserialize)]
struct GammaEvent {
    markets: Option<Vec<GammaMarket>>,
}

#[derive(Debug, Deserialize)]
struct GammaMarket {
    id: String,
    clobTokenIds: Vec<String>,
    outcomes: Vec<String>,
    minimumTickSize: Option<f64>,
    negRisk: Option<bool>,
}

pub struct WindowTracker {
    pub active_window: Option<MarketWindow>,
    pub next_window: Option<MarketWindow>,
    gamma_api_url: String,
}

impl WindowTracker {
    pub fn new(config: &Config) -> Self {
        Self {
            active_window: None,
            next_window: None,
            gamma_api_url: config.gamma_api_url.clone(),
        }
    }

    pub fn current_window_ts() -> i64 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        now - (now % WINDOW_SECONDS)
    }

    pub fn next_window_ts() -> i64 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        now - (now % WINDOW_SECONDS) + WINDOW_SECONDS
    }

    pub fn make_slug(window_ts: i64) -> String {
        format!("btc-updown-5m-{}", window_ts)
    }

    pub fn seconds_remaining(&self) -> f64 {
        match &self.active_window {
            Some(w) => {
                let end_ts = w.window_ts + WINDOW_SECONDS;
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64;
                (end_ts - now).max(0) as f64
            }
            None => 0.0,
        }
    }

    pub fn seconds_into_window(&self) -> f64 {
        match &self.active_window {
            Some(w) => {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs() as i64;
                (now - w.window_ts).max(0) as f64
            }
            None => 0.0,
        }
    }

    pub fn is_window_active(&self) -> bool {
        match &self.active_window {
            Some(w) => w.is_discovered() && w.open_price.is_some() && self.seconds_remaining() > 0.0,
            None => false,
        }
    }

    pub fn record_open_price(&mut self, price: f64) {
        if let Some(w) = &mut self.active_window {
            if w.open_price.is_none() {
                w.open_price = Some(price);
                info!("Window {} open price: ${:.2}", w.slug, price);
            }
        }
    }

    pub async fn discover_market(&mut self, window_ts: i64, client: &reqwest::Client) -> Result<Option<MarketWindow>> {
        let slug = Self::make_slug(window_ts);
        let url = format!("{}/events?slug={}", self.gamma_api_url, slug);

        let resp = client.get(&url).send().await?;

        if !resp.status().is_success() {
            warn!("Gamma API returned {} for {}", resp.status(), slug);
            return Ok(None);
        }

        let data: serde_json::Value = resp.json().await?;

        let events = if data.is_array() {
            data.as_array().unwrap().to_vec()
        } else {
            vec![data]
        };

        if events.is_empty() {
            warn!("No event found for slug {}", slug);
            return Ok(None);
        }

        let event = &events[0];
        let markets: &[serde_json::Value] = if let Some(arr) = event.get("markets").and_then(|m| m.as_array()) {
            arr
        } else {
            &[]
        };

        if markets.is_empty() {
            warn!("No markets in event {}", slug);
            return Ok(None);
        }

        let market = &markets[0];
        let market_id = market.get("id").and_then(|v| v.as_str()).unwrap_or("").to_string();

        let clob_token_ids: Vec<String> = market.get("clobTokenIds")
            .and_then(|v| {
                if v.is_array() {
                    Some(v.as_array().unwrap().iter()
                        .filter_map(|s| s.as_str().map(|s| s.to_string()))
                        .collect())
                } else if let Some(s) = v.as_str() {
                    serde_json::from_str::<Vec<String>>(s).ok()
                } else {
                    None
                }
            })
            .unwrap_or_default();

        let outcomes: Vec<String> = market.get("outcomes")
            .and_then(|v| {
                if v.is_array() {
                    Some(v.as_array().unwrap().iter()
                        .filter_map(|s| s.as_str().map(|s| s.to_string()))
                        .collect())
                } else if let Some(s) = v.as_str() {
                    serde_json::from_str::<Vec<String>>(s).ok()
                } else {
                    None
                }
            })
            .unwrap_or_default();

        let mut token_id_up = String::new();
        let mut token_id_down = String::new();

        for (i, outcome) in outcomes.iter().enumerate() {
            if i < clob_token_ids.len() {
                let outcome_lower = outcome.to_lowercase();
                if outcome_lower.contains("up") {
                    token_id_up = clob_token_ids[i].clone();
                } else if outcome_lower.contains("down") {
                    token_id_down = clob_token_ids[i].clone();
                }
            }
        }

        if token_id_up.is_empty() && !clob_token_ids.is_empty() {
            token_id_up = clob_token_ids[0].clone();
        }
        if token_id_down.is_empty() && clob_token_ids.len() > 1 {
            token_id_down = clob_token_ids[1].clone();
        }

        let tick_size = market.get("minimumTickSize")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.01);
        let neg_risk = market.get("negRisk")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        let start_dt = Utc.timestamp_opt(window_ts, 0).single().unwrap_or(Utc::now());
        let end_dt = Utc.timestamp_opt(window_ts + WINDOW_SECONDS, 0).single().unwrap_or(Utc::now() + Duration::seconds(WINDOW_SECONDS));

        let window = MarketWindow {
            window_ts,
            slug,
            market_id,
            token_id_up,
            token_id_down,
            tick_size,
            neg_risk,
            open_price: None,
            start_time: start_dt,
            end_time: end_dt,
        };

        if window.is_discovered() {
            info!("Discovered market {}: id={}, up_token={}..., down_token={}...",
                window.slug, window.market_id,
                &window.token_id_up[..std::cmp::min(12, window.token_id_up.len())],
                &window.token_id_down[..std::cmp::min(12, window.token_id_down.len())]);
            Ok(Some(window))
        } else {
            warn!("Market {} discovered but missing token IDs", window.slug);
            Ok(None)
        }
    }

    pub async fn transition_to_new_window(&mut self, client: &reqwest::Client) -> Result<bool> {
        let wts = Self::current_window_ts();

        if let Some(ref active) = self.active_window {
            if active.window_ts == wts {
                return Ok(active.is_discovered());
            }
        }

        if let Some(ref next) = self.next_window {
            if next.window_ts == wts {
                self.active_window = Some(next.clone());
                self.next_window = None;
                info!("Transitioned to pre-fetched window {}", self.active_window.as_ref().unwrap().slug);
                return Ok(self.active_window.as_ref().unwrap().is_discovered());
            }
        }

        match self.discover_market(wts, client).await? {
            Some(window) => {
                self.active_window = Some(window);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    pub async fn prefetch_next_window(&mut self, client: &reqwest::Client) -> Result<()> {
        let nwts = Self::next_window_ts();
        if let Some(ref next) = self.next_window {
            if next.window_ts == nwts {
                return Ok(());
            }
        }

        if let Some(window) = self.discover_market(nwts, client).await? {
            self.next_window = Some(window);
        }
        Ok(())
    }

    pub fn get_token_ids(&self) -> Option<(String, String)> {
        match &self.active_window {
            Some(w) if w.is_discovered() => {
                Some((w.token_id_up.clone(), w.token_id_down.clone()))
            }
            _ => None,
        }
    }
}
