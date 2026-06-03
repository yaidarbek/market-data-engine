#include "kdb_client.h"

#include <iostream>
#include <sstream>
#include <cstring>

// KDB+ C API declarations (from k.h)
// In production, include the actual k.h from kx.com
extern "C" {
    typedef long long J;
    typedef int I;
    int khp(const char* host, int port);
    int k(int handle, const char* query, ...);
    void kclose(int handle);
}

namespace mde {

KDBClient::KDBClient(const std::string& host, int port, int batch_size, int flush_interval_ms)
    : host_(host), port_(port), batch_size_(batch_size), flush_interval_ms_(flush_interval_ms) {}

KDBClient::~KDBClient() {
    stop();
}

void KDBClient::start() {
    running_ = true;
    connect();
    flush_thread_ = std::thread(&KDBClient::flush_loop, this);
    std::cout << "[KDB] Writer thread started (batch=" << batch_size_
              << ", flush=" << flush_interval_ms_ << "ms)" << std::endl;
}

void KDBClient::stop() {
    running_ = false;
    flush_cv_.notify_all();
    if (flush_thread_.joinable()) {
        flush_thread_.join();
    }
    disconnect();
}

bool KDBClient::enqueue_trade(const Trade& trade) {
    return trade_buffer_.push(trade);
}

bool KDBClient::enqueue_orderbook(const OrderBookSnapshot& snapshot) {
    // Store top-of-book as a tick for time-series analysis
    if (!snapshot.bids.empty() && !snapshot.asks.empty()) {
        Trade top_of_book;
        top_of_book.symbol = snapshot.symbol;
        top_of_book.price = (snapshot.bids[0].price + snapshot.asks[0].price) / 2.0;  // mid price
        top_of_book.quantity = snapshot.bids[0].quantity + snapshot.asks[0].quantity;
        top_of_book.timestamp = snapshot.timestamp;
        top_of_book.is_buyer_maker = false;
        top_of_book.trade_id = -1;  // sentinel for order book ticks
        return trade_buffer_.push(top_of_book);
    }
    return false;
}

void KDBClient::connect() {
    handle_ = khp(host_.c_str(), port_);
    if (handle_ <= 0) {
        std::cerr << "[KDB] Failed to connect to " << host_ << ":" << port_ << std::endl;
        connected_ = false;
        return;
    }
    connected_ = true;
    std::cout << "[KDB] Connected to " << host_ << ":" << port_ << std::endl;
}

void KDBClient::disconnect() {
    if (handle_ > 0) {
        kclose(handle_);
        handle_ = 0;
        connected_ = false;
    }
}

void KDBClient::flush_loop() {
    std::vector<Trade> batch;
    batch.reserve(batch_size_);

    while (running_) {
        batch.clear();

        // Drain ring buffer into local batch
        while (batch.size() < static_cast<size_t>(batch_size_)) {
            auto tick = trade_buffer_.pop();
            if (!tick.has_value()) break;
            batch.push_back(std::move(*tick));
        }

        // Flush if we have data
        if (!batch.empty()) {
            flush_trades(batch);
        }

        // Wait for next flush interval
        std::unique_lock<std::mutex> lock(flush_mutex_);
        flush_cv_.wait_for(lock, std::chrono::milliseconds(flush_interval_ms_));
    }

    // Final drain on shutdown
    std::vector<Trade> remaining;
    while (auto tick = trade_buffer_.pop()) {
        remaining.push_back(std::move(*tick));
    }
    if (!remaining.empty()) {
        flush_trades(remaining);
    }
}

void KDBClient::flush_trades(const std::vector<Trade>& batch) {
    if (!connected_) {
        connect();
        if (!connected_) return;
    }

    // Build bulk insert query for KDB+
    // Format: `trades insert (symbols; prices; sizes; timestamps; sides; ids)
    std::ostringstream query;
    query << "`trades upsert ([] "
          << "time: " << batch.size() << "#.z.p; "
          << "symbol: `";

    // Symbols
    for (size_t i = 0; i < batch.size(); ++i) {
        if (i > 0) query << "`";
        query << batch[i].symbol;
    }
    query << "; ";

    // Prices
    query << "price: ";
    for (size_t i = 0; i < batch.size(); ++i) {
        if (i > 0) query << " ";
        query << batch[i].price;
    }
    query << "; ";

    // Sizes
    query << "size: ";
    for (size_t i = 0; i < batch.size(); ++i) {
        if (i > 0) query << " ";
        query << batch[i].quantity;
    }
    query << "; ";

    // Timestamps (epoch ms -> KDB+ timestamp)
    query << "tstamp: ";
    for (size_t i = 0; i < batch.size(); ++i) {
        if (i > 0) query << " ";
        query << batch[i].timestamp;
    }
    query << "; ";

    // Side (buyer maker = sell, else buy)
    query << "side: `";
    for (size_t i = 0; i < batch.size(); ++i) {
        if (i > 0) query << "`";
        query << (batch[i].is_buyer_maker ? "S" : "B");
    }
    query << ")";

    if (send_query(query.str())) {
        ticks_stored_ += batch.size();
    }
}

bool KDBClient::send_query(const std::string& query) {
    if (handle_ <= 0) return false;

    int result = k(handle_, query.c_str(), (void*)0);
    if (result < 0) {
        std::cerr << "[KDB] Query failed, reconnecting..." << std::endl;
        disconnect();
        connect();
        return false;
    }
    return true;
}

} // namespace mde
