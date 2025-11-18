# Multi-stage build for Rust IoT backend
FROM rust:1.75-slim-bullseye AS builder

WORKDIR /app

# Install build dependencies
RUN apt-get update && apt-get install -y \
    pkg-config \
    libssl-dev \
    && rm -rf /var/lib/apt/lists/*

# Copy manifests
COPY Cargo.toml ./

# Create dummy main.rs to cache dependencies
RUN mkdir src && \
    echo "fn main() {}" > src/main.rs && \
    cargo build --release && \
    rm -rf src

# Copy source code
COPY src ./src

# Build the application (this will use cached dependencies)
RUN touch src/main.rs && cargo build --release

# Runtime stage
FROM debian:bullseye-slim

WORKDIR /app

# Install runtime dependencies
RUN apt-get update && apt-get install -y \
    ca-certificates \
    libssl1.1 \
    && rm -rf /var/lib/apt/lists/*

# Copy the binary from builder
COPY --from=builder /app/target/release/iot-backend-rust /app/iot-backend-rust

# Create directories for data and logs
RUN mkdir -p /app/logs /app/iot /app/events

# Expose HTTP port
EXPOSE 8000

# Run the application
CMD ["/app/iot-backend-rust"]
