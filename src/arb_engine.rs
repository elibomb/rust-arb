use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;

use anyhow::Result;
use tokio::sync::{mpsc, Mutex, RwLock};
use tokio::time::{sleep, Duration};
use tracing::{info, warn, error};

use crate::core::Config;
use crate::core::signals::Signal;
use crate::data::{ExchangeFeedManager, PolymarketOrderbook, WindowTracker};
use crate::execution::{FeeCalculator, PolymarketTrader};
use crate::risk::RiskManager;
use crate::strategies::LatencyArbStrategy;

pub struct ArbEngine {
    config: Config,
    window_tracker: Arc<RwLock<WindowTracker>>,
    exchange_feeds: Arc<ExchangeFeedManager>,
    polymarket_ws: Arc<PolymarketOrderbook>,
    fee_calc: Arc<FeeCalculator>,
    risk_manager: Arc<RiskManager>,
    trader: PolymarketTrader,
    strategy: LatencyArbStrategy,
    last_window_ts: AtomicI64,
    signals_generated: Arc<Mutex<u64>>,
    orders_placed: Arc<Mutex<u64>>,
    http_client: reqwest::Client,
}

impl ArbEngine {
    pub fn new(config: Config) -> Self {
        let window_tracker = Arc::new(RwLock::new(WindowTracker::new(&config)));
        let exchange_feeds = Arc::new(ExchangeFeedManager::new(config.clone()));
        let polymarket_ws = Arc::new(PolymarketOrderbook::new(config.clone()));
        let fee_calc = Arc::new(FeeCalculator::new(&config));
        let risk_manager = Arc::new(RiskManager::new(&config));
        let trader = PolymarketTrader::new(config.clone(), fee_calc.clone(), risk_manager.clone());

        let strategy = LatencyArbStrategy::new(
            exchange_feeds.clone(),
            polymarket_ws.clone(),
            window_tracker.clone(),
            fee_calc.clone(),
            risk_manager.clone(),
            &config,
        );

        Self {
            config,
            window_tracker,
            exchange_feeds,
            polymarket_ws,
            fee_calc,
            risk_manager,
            trader,
            strategy,
            last_window_ts: AtomicI64::new(0),
            signals_generated: Arc::new(Mutex::new(0)),
            orders_placed: Arc::new(Mutex::new(0)),
            http_client: reqwest::Client::new(),
        }
    }

    pub async fn run(self: Arc<Self>) -> Result<()> {
        // Channel for evaluation triggers
        let (eval_tx, mut eval_rx) = mpsc::unbounded_channel::<()>();

        // Register callbacks
        let eval_tx1 = eval_tx.clone();
        self.exchange_feeds.set_on_price_update(move |_symbol| {
            let _ = eval_tx1.send(());
        });
        let eval_tx2 = eval_tx.clone();
        self.polymarket_ws.set_on_book_update(move |_token_id| {
            let _ = eval_tx2.send(());
        });

        // Start feeds
        self.exchange_feeds.clone().start().await?;
        self.polymarket_ws.clone().start().await?;

        // Initial window discovery
        self.transition_window().await?;

        // Evaluation task
        let eval_engine = self.clone();
        let eval_task: tokio::task::JoinHandle<Result<()>> = tokio::spawn(async move {
            while eval_rx.recv().await.is_some() {
                eval_engine.evaluate_and_execute().await;
            }
            Ok(())
        });

        // Lifecycle task
        let lifecycle_engine = self.clone();
        let lifecycle_task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            loop {
                interval.tick().await;
                lifecycle_engine.window_lifecycle_check().await;
            }
        });

        // Wait for shutdown
        info!("Arb Engine started, waiting for Ctrl-C...");
        tokio::signal::ctrl_c().await.ok();
        info!("Shutdown signal received");

        // Abort helper tasks
        eval_task.abort();
        lifecycle_task.abort();

        // Stop feeds
        self.exchange_feeds.stop().await;
        self.polymarket_ws.stop().await;

        let signals = self.signals_generated.lock().await;
        let orders = self.orders_placed.lock().await;
        info!("Arb Engine stopped. Signals: {}, Orders: {}", *signals, *orders);
        Ok(())
    }

    async fn transition_window(&self) -> Result<()> {
        let mut guard = self.window_tracker.write().await;
        let success = guard.transition_to_new_window(&self.http_client).await?;
        if success {
            if let Some(window) = &guard.active_window {
                self.last_window_ts.store(window.window_ts, Ordering::SeqCst);
                self.polymarket_ws.subscribe(vec![window.token_id_up.clone(), window.token_id_down.clone()]).await;
                info!("Active window: {} | Remaining: {}s", window.slug, guard.seconds_remaining());
            }
        } else {
            warn!("Failed to discover current window market");
        }
        Ok(())
    }

    async fn window_lifecycle_check(&self) {
        let current_wts = WindowTracker::current_window_ts();
        let last_wts = self.last_window_ts.load(Ordering::SeqCst);

        if current_wts != last_wts {
            info!("--- Window transition: {} -> {} ---", last_wts, current_wts);
            if let Err(e) = self.transition_window().await {
                error!("Window transition error: {}", e);
            }
        }

        // Prefetch next window at T-30s
        let remaining = {
            let guard = self.window_tracker.read().await;
            guard.seconds_remaining()
        };
        if remaining <= 30.0 {
            let mut guard = self.window_tracker.write().await;
            let _ = guard.prefetch_next_window(&self.http_client).await;
        }
    }

    async fn evaluate_and_execute(&self) {
        // Record open price if not yet set
        {
            let mut guard = self.window_tracker.write().await;
            if let Some(active) = guard.active_window.as_mut() {
                if active.open_price.is_none() {
                    if let Some(price) = self.exchange_feeds.aggregated().read().await.get("BTC").copied() {
                        guard.record_open_price(price);
                    }
                }
            }
        }

        let signals = self.strategy.evaluate().await;
        for signal in signals {
            *self.signals_generated.lock().await += 1;

            let token_id_opt = {
                let guard = self.window_tracker.read().await;
                guard.active_window.as_ref().and_then(|w| {
                    if signal.outcome == "up" {
                        Some(w.token_id_up.clone())
                    } else if signal.outcome == "down" {
                        Some(w.token_id_down.clone())
                    } else {
                        None
                    }
                })
            };

            if let Some(token_id) = token_id_opt {
                let order = self.trader.place_arb_order(&signal, &token_id, "FOK").await;
                if order.status == "filled" {
                    *self.orders_placed.lock().await += 1;
                    info!("Order filled: {}... {}", &order.order_id[..std::cmp::min(8, order.order_id.len())], signal.outcome.to_uppercase());
                } else {
                    warn!("Order failed: {}", order.status);
                }
            }
        }
    }
}
