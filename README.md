# Rust Latency Arbitrage Bot

A high-performance Rust implementation of a latency arbitrage strategy between Bitcoin price movements on major exchanges and 5-minute Up/Down markets on Polymarket.

## Overview

The bot monitors BTC prices from Binance, Coinbase, and Bybit, aggregates the median price, and tracks Polymarket CLOB orderbooks for BTC Up/Down 5-minute windows. When a momentum threshold is detected and a profitable edge exists after fees, it places FOK orders on Polymarket.

## Features

- Async I/O with tokio for low-latency processing
- WebSocket feeds from 3 exchanges + Polymarket orderbook
- Gamma API integration for market discovery
- Fee-aware edge calculation
- Risk management with position sizing and daily loss limits
- Dry-run mode for testing
- Structured logging with tracing

## Building

Requires Rust 1.75+ and cargo.

```bash
cargo build --release
```

Binary will be at `target/release/rust-arb`.

## Docker

Build and run with Docker:

```bash
docker build -t rust-arb .
docker run -it --env-file .env rust-arb
```

## Configuration

Set environment variables (see `.env.example`). Minimal required:

```bash
export POLYMARKET_API_KEY=your_key
export POLYMARKET_API_SECRET=your_secret
export ARB_ENABLED=true
export DRY_RUN=true  # set to false for live trading
```

Then run:

```bash
cargo run --release
```

## Deployment to AWS t3 instance

1. Build Docker image and push to ECR (or transfer binary)
2. Launch a t3.medium or t3.large instance (Ubuntu 22.04)
3. Install Docker, pull image
4. Create `.env` with your credentials and configuration
5. Run container with restart policy

Example systemd service unit:

```ini
[Unit]
Description=Rust Arbitrage Bot
After=network.target

[Service]
Type=simple
User=ubuntu
WorkingDirectory=/home/ubuntu/rust-arb
EnvironmentFile=/home/ubuntu/rust-arb/.env
ExecStart=/usr/bin/docker run --rm --env-file /home/ubuntu/rust-arb/.env rust-arb
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
```

## Architecture

- `src/main.rs` - Entry point, loads config and starts engine
- `src/arb_engine.rs` - Coordinates components, lifecycle management
- `src/data/` - Exchange feeds, window tracker, Polymarket WS
- `src/strategies/latency_arb.rs` - Signal generation logic
- `src/execution/` - Fee calculator and Polymarket trader
- `src/risk/manager.rs` - Position sizing and limits
- `src/core/` - Config, error types, signals

## License

Internal use only.
