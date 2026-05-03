use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use futures::{StreamExt, SinkExt};
use tracing::{info, warn};

use crate::core::error::{ArbError, Result};
use crate::core::Config;

#[derive(Debug, Clone)]
pub struct OrderbookState {
    pub best_bid: f64,
    pub best_ask: f64,
    pub best_bid_size: f64,
    pub best_ask_size: f64,
    pub timestamp: std::time::Instant,
    pub token_id: String,
}

impl Default for OrderbookState {
    fn default() -> Self {
        Self {
            best_bid: 0.0,
            best_ask: 0.0,
            best_bid_size: 0.0,
            best_ask_size: 0.0,
            timestamp: std::time::Instant::now(),
            token_id: String::new(),
        }
    }
}

pub struct PolymarketOrderbook {
    pub books: Arc<RwLock<HashMap<String, OrderbookState>>>,
    on_book_update: Arc<tokio::sync::RwLock<Option<Arc<dyn Fn(&str) + Send + Sync + 'static>>>>,
    subscribed_ids: Arc<tokio::sync::Mutex<Vec<String>>>,
    running: Arc<std::sync::atomic::AtomicBool>,
    config: Config,
}

impl PolymarketOrderbook {
    pub fn new(config: Config) -> Self {
        Self {
            books: Arc::new(RwLock::new(HashMap::new())),
            on_book_update: Arc::new(RwLock::new(None)),
            subscribed_ids: Arc::new(tokio::sync::Mutex::new(Vec::new())),
            running: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            config,
        }
    }

    pub fn set_on_book_update<F>(&self, callback: F)
    where
        F: Fn(&str) + Send + Sync + 'static,
    {
        *self.on_book_update.blocking_write() = Some(Arc::new(callback));
    }

    pub fn books(&self) -> &Arc<RwLock<HashMap<String, OrderbookState>>> {
        &self.books
    }

    pub async fn subscribe(&self, token_ids: Vec<String>) {
        let mut subscribed = self.subscribed_ids.lock().await;
        *subscribed = token_ids.clone();

        let mut books = self.books.write().await;
        for tid in token_ids {
            if !books.contains_key(&tid) {
                books.insert(tid.clone(), OrderbookState {
                    token_id: tid.clone(),
                    ..Default::default()
                });
            }
        }
    }

    pub async fn start(self: Arc<Self>) -> Result<()> {
        self.running.store(true, std::sync::atomic::Ordering::SeqCst);
        tokio::spawn(async move {
            loop {
                if !self.running.load(std::sync::atomic::Ordering::SeqCst) {
                    break;
                }
                if let Err(e) = self.run_connection().await {
                    warn!("Polymarket WS error: {}, reconnecting in 5s", e);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
            info!("Polymarket WS task exiting");
        });
        Ok(())
    }

    pub async fn stop(&self) {
        self.running.store(false, std::sync::atomic::Ordering::SeqCst);
        info!("Polymarket WS stopped");
    }

    async fn run_connection(&self) -> Result<()> {
        let url = self.config.poly_ws_market_url.clone();
        let (mut ws, _) = tokio_tungstenite::connect_async(&url).await?;
        info!("Polymarket WS connected");

        // Send initial subscription
        let ids = {
            let ids_guard = self.subscribed_ids.lock().await;
            ids_guard.clone()
        };
        if !ids.is_empty() {
            let sub_msg = serde_json::json!({
                "assets_ids": ids,
                "type": "market",
                "custom_feature_enabled": true
            });
            ws.send(tokio_tungstenite::tungstenite::Message::Text(sub_msg.to_string())).await?;
            info!("Subscribed to {} token IDs", ids.len());
        }

        while self.running.load(std::sync::atomic::Ordering::SeqCst) {
            match ws.next().await {
                Some(Ok(msg)) => {
                    if let tokio_tungstenite::tungstenite::Message::Text(text) = msg {
                        self.handle_message(&text).await;
                    }
                }
                Some(Err(e)) => return Err(ArbError::Ws(e.to_string())),
                None => break,
            }
        }
        Ok(())
    }

    async fn handle_message(&self, raw: &str) {
        let data: serde_json::Value = match serde_json::from_str(raw) {
            Ok(d) => d,
            Err(_) => return,
        };

        let events = if data.is_array() { data.as_array().unwrap().to_vec() } else { vec![data] };

        for event in events {
            let event_type = event.get("event_type").and_then(|v| v.as_str()).unwrap_or("");
            let asset_id = event.get("asset_id").and_then(|v| v.as_str()).unwrap_or("");

            if asset_id.is_empty() {
                continue;
            }

            let mut books_write = self.books.write().await;
            if let Some(book) = books_write.get_mut(asset_id) {
                match event_type {
                    "book" => {
                        if let (Some(bids), Some(asks)) = (event.get("bids"), event.get("asks")) {
                            if let Some(best_bid) = bids.as_array().and_then(|arr| arr.first().and_then(|b| b.get("price").and_then(|p| p.as_f64()))) {
                                book.best_bid = best_bid;
                                if let Some(size) = bids.as_array().and_then(|arr| arr.first().and_then(|b| b.get("size").and_then(|s| s.as_f64()))) {
                                    book.best_bid_size = size;
                                }
                            }
                            if let Some(best_ask) = asks.as_array().and_then(|arr| arr.first().and_then(|a| a.get("price").and_then(|p| p.as_f64()))) {
                                book.best_ask = best_ask;
                                if let Some(size) = asks.as_array().and_then(|arr| arr.first().and_then(|a| a.get("size").and_then(|s| s.as_f64()))) {
                                    book.best_ask_size = size;
                                }
                            }
                            book.timestamp = std::time::Instant::now();
                        }
                    }
                    "price_change" => {
                        if let Some(changes) = event.get("changes").and_then(|c| c.as_array()) {
                            for change in changes {
                                let side = change.get("side").and_then(|s| s.as_str()).unwrap_or("");
                                let price = change.get("price").and_then(|p| p.as_f64()).unwrap_or(0.0);
                                let size = change.get("size").and_then(|s| s.as_f64()).unwrap_or(0.0);
                                match side {
                                    "BUY" => {
                                        if price > book.best_bid {
                                            book.best_bid = price;
                                            book.best_bid_size = size;
                                        }
                                    }
                                    "SELL" => {
                                        if price < book.best_ask || book.best_ask == 0.0 {
                                            book.best_ask = price;
                                            book.best_ask_size = size;
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            book.timestamp = std::time::Instant::now();
                        }
                    }
                    "best_bid_ask" | "tick_size_change" => {
                        if let Some(best_bid) = event.get("best_bid").and_then(|v| v.as_f64()) {
                            book.best_bid = best_bid;
                        }
                        if let Some(best_ask) = event.get("best_ask").and_then(|v| v.as_f64()) {
                            book.best_ask = best_ask;
                        }
                        if let Some(best_bid_size) = event.get("best_bid_size").and_then(|v| v.as_f64()) {
                            book.best_bid_size = best_bid_size;
                        }
                        if let Some(best_ask_size) = event.get("best_ask_size").and_then(|v| v.as_f64()) {
                            book.best_ask_size = best_ask_size;
                        }
                        book.timestamp = std::time::Instant::now();
                    }
                    _ => {}
                }

                drop(books_write);
                if let Some(cb) = &*self.on_book_update.read().await {
                    cb(asset_id);
                }
            }
        }
    }
}
