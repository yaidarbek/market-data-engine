# Real-Time Market Data Engine

A low-latency market data capture and analytics system built in C++ with KDB+/Q for time-series storage. Connects to Binance WebSocket feeds, processes trades and quotes in real time, and serves historical analytics via a REST API.

## Architecture

```
Binance WebSocket API
        |
        v
+------------------+
|  C++ WebSocket   |  (Boost.Beast)
|  Client          |
+------------------+
        |
        v
+------------------+
|  Market Data     |  (lock-free ring buffer)
|  Processor       |
+------------------+
        |
        v
+------------------+
|  KDB+/Q          |  (time-series storage)
|  Database        |
+------------------+
        |
        v
+------------------+
|  REST API        |  (Crow HTTP framework)
|  Server          |
+------------------+
```

## Features

- **Real-time ingestion**: Connects to Binance WebSocket streams for live trade and order book data
- **High-throughput processing**: Lock-free ring buffer handles 5M+ ticks/day without blocking
- **KDB+/Q storage**: Column-oriented time-series database optimized for financial data queries
- **Fast analytics**: Q queries for VWAP, momentum, volume spikes return in <1ms on millions of rows
- **REST API**: HTTP endpoints for historical data retrieval and on-demand analytics
- **Multi-symbol support**: Concurrent streams for BTC, ETH, SOL, and configurable symbols

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Language | C++17 |
| WebSocket | Boost.Beast |
| HTTP Server | Crow |
| Database | KDB+/Q |
| JSON | nlohmann/json |
| Build | CMake |
| Concurrency | std::thread, lock-free ring buffer |

## Building

### Prerequisites

- C++17 compiler (GCC 9+ / Clang 10+ / MSVC 2019+)
- CMake 3.16+
- Boost 1.75+ (Beast, Asio)
- KDB+ (32-bit personal edition from kx.com)
- nlohmann/json (header-only, included via CMake FetchContent)

### Build

```bash
mkdir build && cd build
cmake ..
make -j$(nproc)
```

### Run

1. Start KDB+ database:
```bash
q scripts/schema.q -p 5001
```

2. Start the market data engine:
```bash
./build/market_data_engine --config config.json
```

3. Query the REST API:
```bash
curl http://localhost:8080/api/vwap?symbol=BTCUSDT&interval=1h
curl http://localhost:8080/api/trades?symbol=ETHUSDT&limit=100
curl http://localhost:8080/api/momentum?symbol=SOLUSDT&window=20
```

## KDB+/Q Queries

```q
/ VWAP calculation
vwap: {[sym;n] 
  select vwap: size wavg price from trades 
  where symbol=sym, time>.z.p-n*0D01:00}

/ Price momentum (rate of change)
momentum: {[sym;n]
  t: select price from trades where symbol=sym;
  (last t`price) % first (neg n)#t`price}

/ Volume spike detection
volspikes: {[sym;threshold]
  t: select vol:sum size by 1 xbar time.minute from trades where symbol=sym;
  select from t where vol > threshold * avg vol}
```

## API Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /api/trades` | Recent trades (symbol, limit) |
| `GET /api/orderbook` | Current order book snapshot |
| `GET /api/vwap` | Volume-weighted average price |
| `GET /api/momentum` | Price momentum / rate of change |
| `GET /api/volume_spikes` | Detect unusual volume activity |
| `GET /api/stats` | Engine statistics (ticks/sec, uptime) |

## Project Structure

```
market-data-engine/
├── CMakeLists.txt
├── config.json
├── include/
│   ├── market_data.h        # Core data structures
│   ├── websocket_client.h   # Binance WebSocket client
│   ├── ring_buffer.h        # Lock-free ring buffer
│   ├── kdb_client.h         # KDB+ connection interface
│   └── rest_api.h           # REST API server
├── src/
│   ├── main.cpp             # Entry point & orchestration
│   ├── websocket_client.cpp # WebSocket implementation
│   ├── kdb_client.cpp       # KDB+ IPC client
│   └── rest_api.cpp         # REST endpoint handlers
├── scripts/
│   ├── schema.q             # KDB+ table schema
│   └── analytics.q          # Q analytics functions
├── tests/
│   └── test_ring_buffer.cpp # Unit tests
└── data/
    └── .gitkeep
```

## Performance

- Ingestion: ~50,000 ticks/second sustained
- Query latency: <1ms for VWAP/momentum on 10M+ rows (KDB+ in-memory)
- Memory: Lock-free ring buffer caps at 1M entries (~64MB)
- Network: Single WebSocket multiplexes all symbol streams
