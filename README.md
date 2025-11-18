# IoT Backend - Rust

A high-performance IoT backend written in Rust, providing real-time data processing, event detection, and WebSocket streaming for IoT devices.

## Features

- **MQTT Integration**: Subscribes to MQTT topics for real-time IoT data ingestion
- **Data Processing**: Processes and validates water leak detection sensor data
- **Event Detection**: Automatic threshold-based event generation with restoration tracking
  - High humidity (>75%)
  - High temperature (>50°C)
  - High water level (>1.0)
  - No data received timeout (60 seconds)
- **Data Persistence**: Daily log rotation with file-based storage
- **Caching**: In-memory caching with configurable limits
  - IoT data: 20,000 items
  - Events: 100 items
- **REST API**: HTTP endpoints for querying events
- **WebSocket**: Real-time streaming of the latest sensor values
- **Docker Support**: Containerized deployment with Docker Compose

## Architecture

The application is structured into several key components:

- **Models**: Data structures for IoT data and events
- **Services**: Business logic for data processing, event detection, and value tracking
- **Client**: MQTT client for device communication
- **Server**: HTTP/WebSocket server for API and real-time streaming
- **Common**: Shared utilities (file storage, caching)

## API Endpoints

### REST Endpoints

- `GET /events` - Retrieve the last 100 events (threshold and restoration events)
- `GET /events/current` - Get currently active threshold-exceeded events

### WebSocket

- `ws://localhost:8001/ws` - Connect to receive real-time sensor data updates

## Configuration

Configuration is managed through environment variables. See `.env.example` for available options:

```bash
# MQTT Configuration
MQTT_HOST=localhost
MQTT_PORT=10001

# Server Configuration
SERVER_PORT=8000

# Logging
RUST_LOG=info,iot_backend_rust=debug
```

## Development

### Prerequisites

- Rust 1.75 or later
- Docker and Docker Compose (for containerized deployment)

### Local Development

1. Copy the example environment file:
   ```bash
   cp .env.example .env
   ```

2. Build the project:
   ```bash
   cargo build
   ```

3. Run the application:
   ```bash
   cargo run
   ```

### Docker Deployment

1. Build and start the services:
   ```bash
   docker-compose up -d
   ```

2. View logs:
   ```bash
   docker-compose logs -f iot_backend
   ```

3. Stop the services:
   ```bash
   docker-compose down
   ```

## Testing

Run the test suite:

```bash
cargo test
```

## Data Storage

The application stores data in the following directories:

- `logs/` - Application logs with daily rotation
- `iot/` - IoT sensor data (JSONL format, daily files)
- `events/` - Event data (JSONL format, daily files)

## MQTT Topics

The application subscribes to:

- `water_leak/detection` - Water leak sensor data

Expected message format:
```json
{
  "ts": 1234567890000,
  "temperature": 25.5,
  "humidity": 60.0,
  "heatIndex": 26.0,
  "waterLevel": 0.5
}
```

## License

MIT

## Author

Krzysztof Janiec <contact@kjaniec.dev>