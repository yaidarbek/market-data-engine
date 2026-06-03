#include <iostream>
#include <fstream>
#include <csignal>
#include <atomic>

#include <nlohmann/json.hpp>

#include "websocket_client.h"
#include "kdb_client.h"
#include "rest_api.h"
#include "market_data.h"

using json = nlohmann::json;

static std::atomic<bool> g_running{true};

void signal_handler(int signum) {
    std::cout << "\n[MAIN] Shutting down (signal " << signum << ")..." << std::endl;
    g_running = false;
}

int main(int argc, char* argv[]) {
    // Load config
    std::string config_path = "config.json";
    if (argc > 2 && std::string(argv[1]) == "--config") {
        config_path = argv[2];
    }

    std::ifstream config_file(config_path);
    if (!config_file.is_open()) {
        std::cerr << "[MAIN] Failed to open config: " << config_path << std::endl;
        return 1;
    }

    json config;
    config_file >> config;
    config_file.close();

    // Extract config values
    auto symbols = config["symbols"].get<std::vector<std::string>>();
    auto ws_host = config["websocket"]["host"].get<std::string>();
    auto ws_port = config["websocket"]["port"].get<std::string>();
    auto kdb_host = config["kdb"]["host"].get<std::string>();
    int kdb_port = config["kdb"]["port"];
    int batch_size = config["kdb"]["batch_size"];
    int flush_ms = config["kdb"]["flush_interval_ms"];
    auto api_host = config["rest_api"]["host"].get<std::string>();
    int api_port = config["rest_api"]["port"];

    std::cout << "=== Market Data Engine v1.0 ===" << std::endl;
    std::cout << "[MAIN] Symbols: ";
    for (const auto& s : symbols) std::cout << s << " ";
    std::cout << std::endl;

    // Register signal handlers for graceful shutdown
    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);

    // Initialize components
    mde::KDBClient kdb(kdb_host, kdb_port, batch_size, flush_ms);
    mde::WebSocketClient ws(ws_host, ws_port, symbols);
    mde::RestAPI api(api_host, api_port, kdb, ws);

    // Wire callbacks: WebSocket -> Ring Buffer -> KDB+
    ws.set_trade_callback([&kdb](const mde::Trade& trade) {
        if (!kdb.enqueue_trade(trade)) {
            std::cerr << "[MAIN] Ring buffer full, dropping tick" << std::endl;
        }
    });

    ws.set_orderbook_callback([&kdb](const mde::OrderBookSnapshot& snap) {
        kdb.enqueue_orderbook(snap);
    });

    // Start all components
    kdb.start();
    ws.start();
    api.start();

    std::cout << "[MAIN] Engine running. Press Ctrl+C to stop." << std::endl;

    // Main loop: print stats periodically
    while (g_running) {
        std::this_thread::sleep_for(std::chrono::seconds(10));

        if (g_running) {
            int64_t received = ws.ticks_received();
            int64_t stored = kdb.ticks_stored();
            size_t buf_size = kdb.buffer_size();

            std::cout << "[STATS] received=" << received
                      << " stored=" << stored
                      << " buffer=" << buf_size
                      << " connected=" << (ws.is_connected() ? "yes" : "no")
                      << std::endl;
        }
    }

    // Graceful shutdown (reverse order)
    std::cout << "[MAIN] Stopping components..." << std::endl;
    api.stop();
    ws.stop();
    kdb.stop();

    std::cout << "[MAIN] Shutdown complete. Total ticks stored: " << kdb.ticks_stored() << std::endl;
    return 0;
}
