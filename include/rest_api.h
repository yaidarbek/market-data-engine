#pragma once

#include <string>
#include <memory>
#include <thread>
#include <atomic>

#include "market_data.h"
#include "kdb_client.h"
#include "websocket_client.h"

namespace mde {

class RestAPI {
public:
    RestAPI(const std::string& host, int port,
            KDBClient& kdb, WebSocketClient& ws);
    ~RestAPI();

    void start();
    void stop();

private:
    void run();

    // Query handlers
    std::string handle_trades(const std::string& symbol, int limit);
    std::string handle_orderbook(const std::string& symbol);
    std::string handle_vwap(const std::string& symbol, const std::string& interval);
    std::string handle_momentum(const std::string& symbol, int window);
    std::string handle_volume_spikes(const std::string& symbol, double threshold);
    std::string handle_stats();

    // KDB+ query execution
    std::string query_kdb(const std::string& q_expr);

    std::string host_;
    int port_;
    KDBClient& kdb_;
    WebSocketClient& ws_;

    std::thread server_thread_;
    std::atomic<bool> running_{false};

    int64_t start_time_;
};

} // namespace mde
