#pragma once

#include <string>
#include <cstdint>
#include <chrono>

namespace mde {

struct Trade {
    std::string symbol;
    double price;
    double quantity;
    int64_t timestamp;  // unix epoch ms
    bool is_buyer_maker;
    int64_t trade_id;
};

struct OrderBookLevel {
    double price;
    double quantity;
};

struct OrderBookSnapshot {
    std::string symbol;
    int64_t timestamp;
    std::vector<OrderBookLevel> bids;  // sorted best (highest) first
    std::vector<OrderBookLevel> asks;  // sorted best (lowest) first
};

struct TickData {
    enum class Type : uint8_t { TRADE, BID_UPDATE, ASK_UPDATE };

    Type type;
    std::string symbol;
    double price;
    double size;
    int64_t timestamp;
    int64_t sequence;
};

struct VWAPResult {
    std::string symbol;
    double vwap;
    double total_volume;
    int64_t tick_count;
    int64_t from_timestamp;
    int64_t to_timestamp;
};

struct MomentumResult {
    std::string symbol;
    double momentum;      // price[now] / price[now - window] - 1
    double price_now;
    double price_then;
    int window;
};

struct VolumeSpike {
    std::string symbol;
    int64_t timestamp;
    double volume;
    double avg_volume;
    double ratio;  // volume / avg_volume
};

struct EngineStats {
    int64_t ticks_received;
    int64_t ticks_processed;
    int64_t ticks_stored;
    double ticks_per_second;
    int64_t uptime_seconds;
    int active_symbols;
    size_t ring_buffer_size;
    size_t ring_buffer_capacity;
};

inline int64_t now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}

} // namespace mde
