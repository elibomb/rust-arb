# Build stage
FROM rust:1.75-slim AS builder

WORKDIR /app

# Copy manifests
COPY Cargo.toml ./
COPY src ./src

# Build the application
RUN cargo build --release --bin rust-arb

# Runtime stage
FROM debian:bookworm-slim AS runtime

# Install ca certificates for TLS
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy the binary from builder
COPY --from=builder /app/target/release/rust-arb ./

# Copy environment file template (users should mount their own .env)
COPY .env.example .env.example

# Run the binary
CMD ["./rust-arb"]
