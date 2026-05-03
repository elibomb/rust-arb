use std::env;

use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    // Polymarket API
    pub polymarket_api_key: String,
    pub polymarket_api_secret: String,

    // API endpoints
    pub gamma_api_url: String,
    pub clob_api_url: String,
    pub ws_url: String,
    pub ws_auth_url: String,

    // Exchange WebSocket feeds
    pub binance_ws_url: String,
    pub coinbase_ws_url: String,
    pub bybit_ws_url: String,

    // Polymarket WebSocket
    pub poly_ws_market_url: String,

    // Arb strategy
    pub arb_enabled: bool,
    pub min_edge_bps: i32,
    pub min_delta_pct: f64,
    pub volatility_scale: f64,
    pub max_arb_position_size: f64,
    pub no_trade_last_seconds: i64,

    // Fees
    pub crypto_fee_rate: f64,

    // Risk
    pub max_position_size: f64,
    pub daily_loss_limit: f64,

    // Operation
    pub log_level: String,
    pub dry_run: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            polymarket_api_key: env::var("POLYMARKET_API_KEY").unwrap_or_default(),
            polymarket_api_secret: env::var("POLYMARKET_API_SECRET").unwrap_or_default(),
            gamma_api_url: env::var("GAMMA_API_URL").unwrap_or("https://gamma-api.polymarket.com".to_string()),
            clob_api_url: env::var("CLOB_API_URL").unwrap_or("https://clob.polymarket.com".to_string()),
            ws_url: env::var("WS_URL").unwrap_or("wss://ws.polymarket.com".to_string()),
            ws_auth_url: env::var("WS_AUTH_URL").unwrap_or("wss://ws-auth.polymarket.com".to_string()),
            binance_ws_url: env::var("BINANCE_WS_URL").unwrap_or("wss://stream.binance.com:9443/ws".to_string()),
            coinbase_ws_url: env::var("COINBASE_WS_URL").unwrap_or("wss://ws-feed.exchange.coinbase.com".to_string()),
            bybit_ws_url: env::var("BYBIT_WS_URL").unwrap_or("wss://stream.bybit.com/v5/public/spot".to_string()),
            poly_ws_market_url: env::var("POLY_WS_MARKET_URL").unwrap_or("wss://ws-subscriptions-clob.polymarket.com/ws/market".to_string()),
            arb_enabled: env::var("ARB_ENABLED").map(|v| v == "true" || v == "1" || v.to_lowercase() == "yes").unwrap_or(false),
            min_edge_bps: env::var("MIN_EDGE_BPS").ok().and_then(|s| s.parse().ok()).unwrap_or(50),
            min_delta_pct: env::var("MIN_DELTA_PCT").ok().and_then(|s| s.parse().ok()).unwrap_or(0.0002),
            volatility_scale: env::var("VOLATILITY_SCALE").ok().and_then(|s| s.parse().ok()).unwrap_or(0.003),
            max_arb_position_size: env::var("MAX_ARB_POSITION_SIZE").ok().and_then(|s| s.parse().ok()).unwrap_or(200.0),
            no_trade_last_seconds: env::var("NO_TRADE_LAST_SECONDS").ok().and_then(|s| s.parse().ok()).unwrap_or(30),
            crypto_fee_rate: env::var("CRYPTO_FEE_RATE").ok().and_then(|s| s.parse().ok()).unwrap_or(0.072),
            max_position_size: env::var("MAX_POSITION_SIZE").ok().and_then(|s| s.parse().ok()).unwrap_or(1000.0),
            daily_loss_limit: env::var("DAILY_LOSS_LIMIT").ok().and_then(|s| s.parse().ok()).unwrap_or(100.0),
            log_level: env::var("LOG_LEVEL").unwrap_or("INFO".to_string()),
            dry_run: env::var("DRY_RUN").map(|v| v == "true" || v == "1" || v.to_lowercase() == "yes").unwrap_or(true),
        }
    }
}

impl Config {
    pub fn load() -> Self {
        Self::default()
    }
}
