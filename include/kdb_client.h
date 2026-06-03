#pragma once

#include <string>
#include <vector>
#include <thread>
#include <atomic>
#include <mutex>
#include <condition_variable>

#include "market_data.h"
#include "ring_buffer.h"

namespace mde {

// KDB+ IPC connection using the C API (k.h)
// Batches ticks and flushes to KDB+ at configurable intervals
class KDBClient {
public:
    static constexpr size_t BUFFER_CAPACITY = 1048576;  // 1M entries

    KDBClient(const std::string& host, int port, int batch_size, int flush_interval_ms);
    ~KDBClient();

    void start();
    void stop();

    // Called by the WebSocket thread — non-blocking push to ring buffer
    bool enqueue_trade(const Trade& trade);
    bool enqueue_orderbook(const OrderBookSnapshot& snapshot);

    int64_t ticks_stored() const { return ticks_stored_.load(); }
    size_t buffer_size() const { return trade_buffer_.size(); }
    size_t buffer_capacity() const { return BUFFER_CAPACITY - 1; }

private:
    void flush_loop();
    void flush_trades(const std::vector<Trade>& batch);
    void connect();
    void disconnect();
    bool send_query(const std::string& query);

    std::string host_;
    int port_;
    int batch_size_;
    int flush_interval_ms_;

    int handle_ = 0;  // KDB+ connection handle
    std::atomic<bool> connected_{false};
    std::atomic<bool> running_{false};
    std::atomic<int64_t> ticks_stored_{0};

    RingBuffer<Trade, BUFFER_CAPACITY> trade_buffer_;

    std::thread flush_thread_;
    std::mutex flush_mutex_;
    std::condition_variable flush_cv_;
};

} // namespace mde
