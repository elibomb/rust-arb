use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tokio::time::sleep;
use futures::{StreamExt, SinkExt};
use tracing::{info, warn, debug};

use crate::core::error::{ArbError, Result};
use crate::core::Config;

const STALE_THRESHOLD: Duration = Duration::from_secs(2);

#[derive(Debug, Clone)]
pub struct PriceTick {
    pub price: f64,
    pub timestamp: std::time::Instant,
}

pub struct ExchangeFeedManager {
    pub prices: Arc<RwLock<HashMap<String, HashMap<String, PriceTick>>>>,
    pub aggregated: Arc<RwLock<HashMap<String, f64>>>,
    on_price_update: Arc<tokio::sync::RwLock<Option<Arc<dyn Fn(&str) + Send + Sync + 'static>>>>,
    running: Arc<std::sync::atomic::AtomicBool>,
    config: Config,
}

impl ExchangeFeedManager {
    pub fn new(config: Config) -> Self {
        Self {
            prices: Arc::new(RwLock::new(HashMap::new())),
            aggregated: Arc::new(RwLock::new(HashMap::new())),
            on_price_update: Arc::new(RwLock::new(None)),
            running: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            config,
        }
    }

    pub fn set_on_price_update<F>(&self, callback: F)
    where
        F: Fn(&str) + Send + Sync + 'static,
    {
        *self.on_price_update.blocking_write() = Some(Arc::new(callback));
    }

    pub fn aggregated(&self) -> &Arc<RwLock<HashMap<String, f64>>> {
        &self.aggregated
    }

    async fn update_aggregated(&self, symbol: &str) {
        let prices = self.prices.read().await;
        if let Some(exchange_ticks) = prices.get(symbol) {
            let now = std::time::Instant::now();
            let mut fresh_prices: Vec<f64> = exchange_ticks.values()
                .filter(|t| now.duration_since(t.timestamp) < STALE_THRESHOLD)
                .map(|t| t.price)
                .collect();
            if !fresh_prices.is_empty() {
                fresh_prices.sort_by(|a, b| a.partial_cmp(b).unwrap());
                let median = if fresh_prices.len() % 2 == 0 {
                    (fresh_prices[fresh_prices.len() / 2 - 1] + fresh_prices[fresh_prices.len() / 2]) / 2.0
                } else {
                    fresh_prices[fresh_prices.len() / 2]
                };
                *self.aggregated.write().await.entry(symbol.to_string()).or_insert(median);
            }
        }
    }

    async fn on_tick(&self, symbol: &str, exchange: &str, price: f64) {
        {
            let mut prices = self.prices.write().await;
            if !prices.contains_key(symbol) {
                prices.insert(symbol.to_string(), HashMap::new());
            }
            if let Some(exchange_map) = prices.get_mut(symbol) {
                exchange_map.insert(exchange.to_string(), PriceTick { price, timestamp: std::time::Instant::now() });
            }
        }
        self.update_aggregated(symbol).await;

        if let Some(cb) = &*self.on_price_update.read().await {
            cb(symbol);
        }
    }

    pub async fn start(self: Arc<Self>) -> Result<()> {
        self.running.store(true, std::sync::atomic::Ordering::SeqCst);

        let _binance = tokio::spawn(self.clone().run_binance());
        let _coinbase = tokio::spawn(self.clone().run_coinbase());
        let _bybit = tokio::spawn(self.clone().run_bybit());

        info!("Exchange feed manager started");
        Ok(())
    }

    pub async fn stop(&self) {
        self.running.store(false, std::sync::atomic::Ordering::SeqCst);
        info!("Exchange feed manager stopped");
    }

    async fn run_binance(self: Arc<Self>) -> Result<()> {
        let base_url = self.config.binance_ws_url.clone();
        loop {
            if !self.running.load(std::sync::atomic::Ordering::SeqCst) {
                break;
            }
            let url = format!("{}/btcusdt@bookTicker", base_url);
            match self.connect_and_run_binance(&url).await {
                Ok(_) => {
                    info!("Binance connection closed, reconnecting...");
                }
                Err(e) => {
                    warn!("Binance error: {}, reconnecting in 5s", e);
                    sleep(Duration::from_secs(5)).await;
                }
            }
        }
        Ok(())
    }

    async fn connect_and_run_binance(&self, url: &str) -> Result<()> {
        let (mut ws, _) = tokio_tungstenite::connect_async(url).await?;
        info!("Binance WS connected");
        while self.running.load(std::sync::atomic::Ordering::SeqCst) {
            match ws.next().await {
                Some(Ok(msg)) => {
                    if let tokio_tungstenite::tungstenite::Message::Text(text) = msg {
                        if let Ok(data) = serde_json::from_str::<serde_json::Value>(&text) {
                            let bid = data.get("b").and_then(|v| v.as_str()).and_then(|s| s.parse().ok()).unwrap_or(0.0);
                            let ask = data.get("a").and_then(|v| v.as_str()).and_then(|s| s.parse().ok()).unwrap_or(0.0);
                            if bid > 0.0 && ask > 0.0 {
                                let mid = (bid + ask) / 2.0;
                                self.on_tick("BTC", "binance", mid).await;
                            }
                        }
                    }
                }
                Some(Err(e)) => return Err(ArbError::Ws(e.to_string())),
                None => break,
            }
        }
        Ok(())
    }

    async fn run_coinbase(self: Arc<Self>) -> Result<()> {
        let url = self.config.coinbase_ws_url.clone();
        loop {
            if !self.running.load(std::sync::atomic::Ordering::SeqCst) {
                break;
            }
            match self.connect_and_run_coinbase(&url).await {
                Ok(_) => {
                    info!("Coinbase connection closed, reconnecting...");
                }
                Err(e) => {
                    warn!("Coinbase error: {}, reconnecting in 5s", e);
                    sleep(Duration::from_secs(5)).await;
                }
            }
        }
        Ok(())
    }

    async fn connect_and_run_coinbase(&self, url: &str) -> Result<()> {
        let (mut ws, _) = tokio_tungstenite::connect_async(url).await?;
        info!("Coinbase WS connected");

        let subscribe_msg = serde_json::json!({
            "type": "subscribe",
            "product_ids": ["BTC-USD"],
            "channels": ["ticker"]
        });
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            subscribe_msg.to_string()
        )).await?;

        while self.running.load(std::sync::atomic::Ordering::SeqCst) {
            match ws.next().await {
                Some(Ok(msg)) => {
                    if let tokio_tungstenite::tungstenite::Message::Text(text) = msg {
                        if let Ok(data) = serde_json::from_str::<serde_json::Value>(&text) {
                            if data.get("type").and_then(|v| v.as_str()) == Some("ticker") {
                                if let Some(price_str) = data.get("price").and_then(|v| v.as_str()) {
                                    if let Ok(price) = price_str.parse::<f64>() {
                                        self.on_tick("BTC", "coinbase", price).await;
                                    }
                                }
                            }
                        }
                    }
                }
                Some(Err(e)) => return Err(ArbError::Ws(e.to_string())),
                None => break,
            }
        }
        Ok(())
    }

    async fn run_bybit(self: Arc<Self>) -> Result<()> {
        let url = self.config.bybit_ws_url.clone();
        loop {
            if !self.running.load(std::sync::atomic::Ordering::SeqCst) {
                break;
            }
            match self.connect_and_run_bybit(&url).await {
                Ok(_) => {
                    info!("Bybit connection closed, reconnecting...");
                }
                Err(e) => {
                    warn!("Bybit error: {}, reconnecting in 5s", e);
                    sleep(Duration::from_secs(5)).await;
                }
            }
        }
        Ok(())
    }

    async fn connect_and_run_bybit(&self, url: &str) -> Result<()> {
        let (mut ws, _) = tokio_tungstenite::connect_async(url).await?;
        info!("Bybit WS connected");

        let subscribe_msg = serde_json::json!({
            "op": "subscribe",
            "args": ["tickers.BTCUSDT"]
        });
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            subscribe_msg.to_string()
        )).await?;

        while self.running.load(std::sync::atomic::Ordering::SeqCst) {
            match ws.next().await {
                Some(Ok(msg)) => {
                    if let tokio_tungstenite::tungstenite::Message::Text(text) = msg {
                        if let Ok(data) = serde_json::from_str::<serde_json::Value>(&text) {
                            if data.get("topic").and_then(|v| v.as_str()).map(|s| s.starts_with("tickers.")) == Some(true) {
                                if let Some(ticker_data) = data.get("data") {
                                    if let Some(last_price) = ticker_data.get("lastPrice").and_then(|v| v.as_str()) {
                                        if let Ok(price) = last_price.parse::<f64>() {
                                            self.on_tick("BTC", "bybit", price).await;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                Some(Err(e)) => return Err(ArbError::Ws(e.to_string())),
                None => break,
            }
        }
        Ok(())
    }
}
