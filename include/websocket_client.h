#pragma once

#include <string>
#include <vector>
#include <functional>
#include <thread>
#include <atomic>
#include <memory>

#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/stream.hpp>

#include "market_data.h"

namespace beast = boost::beast;
namespace websocket = beast::websocket;
namespace net = boost::asio;
namespace ssl = net::ssl;
using tcp = net::ip::tcp;

namespace mde {

class WebSocketClient {
public:
    using TradeCallback = std::function<void(const Trade&)>;
    using OrderBookCallback = std::function<void(const OrderBookSnapshot&)>;

    WebSocketClient(const std::string& host, const std::string& port,
                    const std::vector<std::string>& symbols);
    ~WebSocketClient();

    void set_trade_callback(TradeCallback cb);
    void set_orderbook_callback(OrderBookCallback cb);

    void start();
    void stop();
    bool is_connected() const;

    int64_t ticks_received() const { return ticks_received_.load(); }

private:
    void run();
    void connect();
    void read_loop();
    void handle_message(const std::string& msg);
    void parse_trade(const std::string& msg);
    void parse_depth(const std::string& msg);
    std::string build_stream_path() const;
    void reconnect();

    std::string host_;
    std::string port_;
    std::vector<std::string> symbols_;

    net::io_context ioc_;
    ssl::context ssl_ctx_{ssl::context::tlsv12_client};
    std::unique_ptr<websocket::stream<beast::ssl_stream<tcp::socket>>> ws_;

    TradeCallback trade_cb_;
    OrderBookCallback orderbook_cb_;

    std::thread io_thread_;
    std::atomic<bool> running_{false};
    std::atomic<bool> connected_{false};
    std::atomic<int64_t> ticks_received_{0};

    int reconnect_delay_ms_ = 5000;
};

} // namespace mde
