#include "websocket_client.h"

#include <iostream>
#include <sstream>
#include <nlohmann/json.hpp>

using json = nlohmann::json;

namespace mde {

WebSocketClient::WebSocketClient(const std::string& host, const std::string& port,
                                 const std::vector<std::string>& symbols)
    : host_(host), port_(port), symbols_(symbols) {
    ssl_ctx_.set_default_verify_paths();
}

WebSocketClient::~WebSocketClient() {
    stop();
}

void WebSocketClient::set_trade_callback(TradeCallback cb) {
    trade_cb_ = std::move(cb);
}

void WebSocketClient::set_orderbook_callback(OrderBookCallback cb) {
    orderbook_cb_ = std::move(cb);
}

void WebSocketClient::start() {
    running_ = true;
    io_thread_ = std::thread(&WebSocketClient::run, this);
}

void WebSocketClient::stop() {
    running_ = false;
    if (io_thread_.joinable()) {
        io_thread_.join();
    }
}

bool WebSocketClient::is_connected() const {
    return connected_.load();
}

void WebSocketClient::run() {
    while (running_) {
        try {
            connect();
            read_loop();
        } catch (const std::exception& e) {
            std::cerr << "[WS] Error: " << e.what() << std::endl;
            connected_ = false;
        }

        if (running_) {
            std::cerr << "[WS] Reconnecting in " << reconnect_delay_ms_ << "ms..." << std::endl;
            std::this_thread::sleep_for(std::chrono::milliseconds(reconnect_delay_ms_));
        }
    }
}

void WebSocketClient::connect() {
    tcp::resolver resolver(ioc_);
    auto const results = resolver.resolve(host_, port_);

    ws_ = std::make_unique<websocket::stream<beast::ssl_stream<tcp::socket>>>(ioc_, ssl_ctx_);

    auto& tcp_stream = beast::get_lowest_layer(*ws_);
    tcp_stream.connect(results);

    // SSL handshake
    if (!SSL_set_tlsext_host_name(ws_->next_layer().native_handle(), host_.c_str())) {
        throw beast::system_error(
            beast::error_code(static_cast<int>(::ERR_get_error()), net::error::get_ssl_category()),
            "SSL hostname failed");
    }
    ws_->next_layer().handshake(ssl::stream_base::client);

    // WebSocket handshake
    std::string path = build_stream_path();
    ws_->handshake(host_, path);

    connected_ = true;
    std::cout << "[WS] Connected to " << host_ << path << std::endl;
}

void WebSocketClient::read_loop() {
    beast::flat_buffer buffer;

    while (running_ && connected_) {
        buffer.clear();
        ws_->read(buffer);

        std::string msg = beast::buffers_to_string(buffer.data());
        handle_message(msg);
        ticks_received_++;
    }
}

void WebSocketClient::handle_message(const std::string& msg) {
    try {
        auto j = json::parse(msg);

        // Combined stream format: {"stream": "...", "data": {...}}
        if (j.contains("stream")) {
            std::string stream = j["stream"];
            auto& data = j["data"];

            if (stream.find("@trade") != std::string::npos) {
                parse_trade(data.dump());
            } else if (stream.find("@depth") != std::string::npos) {
                parse_depth(data.dump());
            }
        }
        // Single stream format
        else if (j.contains("e")) {
            std::string event = j["e"];
            if (event == "trade") {
                parse_trade(msg);
            } else if (event == "depthUpdate") {
                parse_depth(msg);
            }
        }
    } catch (const json::exception& e) {
        std::cerr << "[WS] JSON parse error: " << e.what() << std::endl;
    }
}

void WebSocketClient::parse_trade(const std::string& msg) {
    auto j = json::parse(msg);

    Trade trade;
    trade.symbol = j["s"];
    trade.price = std::stod(j["p"].get<std::string>());
    trade.quantity = std::stod(j["q"].get<std::string>());
    trade.timestamp = j["T"];
    trade.is_buyer_maker = j["m"];
    trade.trade_id = j["t"];

    if (trade_cb_) {
        trade_cb_(trade);
    }
}

void WebSocketClient::parse_depth(const std::string& msg) {
    auto j = json::parse(msg);

    OrderBookSnapshot snapshot;
    snapshot.symbol = j["s"];
    snapshot.timestamp = j["E"];

    for (auto& bid : j["b"]) {
        snapshot.bids.push_back({
            std::stod(bid[0].get<std::string>()),
            std::stod(bid[1].get<std::string>())
        });
    }

    for (auto& ask : j["a"]) {
        snapshot.asks.push_back({
            std::stod(ask[0].get<std::string>()),
            std::stod(ask[1].get<std::string>())
        });
    }

    if (orderbook_cb_) {
        orderbook_cb_(snapshot);
    }
}

std::string WebSocketClient::build_stream_path() const {
    // Binance combined streams: /stream?streams=btcusdt@trade/ethusdt@trade/...
    std::ostringstream path;
    path << "/stream?streams=";

    for (size_t i = 0; i < symbols_.size(); ++i) {
        if (i > 0) path << "/";
        path << symbols_[i] << "@trade/" << symbols_[i] << "@depth@100ms";
    }

    return path.str();
}

} // namespace mde
