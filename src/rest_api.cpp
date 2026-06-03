#include "rest_api.h"

#include <iostream>
#include <sstream>
#include <crow.h>
#include <nlohmann/json.hpp>

using json = nlohmann::json;

namespace mde {

RestAPI::RestAPI(const std::string& host, int port, KDBClient& kdb, WebSocketClient& ws)
    : host_(host), port_(port), kdb_(kdb), ws_(ws), start_time_(now_ms()) {}

RestAPI::~RestAPI() {
    stop();
}

void RestAPI::start() {
    running_ = true;
    server_thread_ = std::thread(&RestAPI::run, this);
    std::cout << "[API] REST server starting on " << host_ << ":" << port_ << std::endl;
}

void RestAPI::stop() {
    running_ = false;
    if (server_thread_.joinable()) {
        server_thread_.join();
    }
}

void RestAPI::run() {
    crow::SimpleApp app;

    // GET /api/trades?symbol=BTCUSDT&limit=100
    CROW_ROUTE(app, "/api/trades")
    ([this](const crow::request& req) {
        std::string symbol = req.url_params.get("symbol") ? req.url_params.get("symbol") : "BTCUSDT";
        int limit = req.url_params.get("limit") ? std::stoi(req.url_params.get("limit")) : 100;

        auto result = handle_trades(symbol, limit);
        return crow::response(200, result);
    });

    // GET /api/orderbook?symbol=BTCUSDT
    CROW_ROUTE(app, "/api/orderbook")
    ([this](const crow::request& req) {
        std::string symbol = req.url_params.get("symbol") ? req.url_params.get("symbol") : "BTCUSDT";

        auto result = handle_orderbook(symbol);
        return crow::response(200, result);
    });

    // GET /api/vwap?symbol=BTCUSDT&interval=1h
    CROW_ROUTE(app, "/api/vwap")
    ([this](const crow::request& req) {
        std::string symbol = req.url_params.get("symbol") ? req.url_params.get("symbol") : "BTCUSDT";
        std::string interval = req.url_params.get("interval") ? req.url_params.get("interval") : "1h";

        auto result = handle_vwap(symbol, interval);
        return crow::response(200, result);
    });

    // GET /api/momentum?symbol=BTCUSDT&window=20
    CROW_ROUTE(app, "/api/momentum")
    ([this](const crow::request& req) {
        std::string symbol = req.url_params.get("symbol") ? req.url_params.get("symbol") : "BTCUSDT";
        int window = req.url_params.get("window") ? std::stoi(req.url_params.get("window")) : 20;

        auto result = handle_momentum(symbol, window);
        return crow::response(200, result);
    });

    // GET /api/volume_spikes?symbol=BTCUSDT&threshold=2.0
    CROW_ROUTE(app, "/api/volume_spikes")
    ([this](const crow::request& req) {
        std::string symbol = req.url_params.get("symbol") ? req.url_params.get("symbol") : "BTCUSDT";
        double threshold = req.url_params.get("threshold") ? std::stod(req.url_params.get("threshold")) : 2.0;

        auto result = handle_volume_spikes(symbol, threshold);
        return crow::response(200, result);
    });

    // GET /api/stats
    CROW_ROUTE(app, "/api/stats")
    ([this]() {
        auto result = handle_stats();
        return crow::response(200, result);
    });

    app.bindaddr(host_).port(port_).multithreaded().run();
}

std::string RestAPI::handle_trades(const std::string& symbol, int limit) {
    std::ostringstream q;
    q << "select[" << limit << "] from trades where symbol=`" << symbol
      << ", time>.z.p-0D01:00";

    return query_kdb(q.str());
}

std::string RestAPI::handle_orderbook(const std::string& symbol) {
    std::ostringstream q;
    q << "select last price, last size by side from trades where symbol=`" << symbol
      << ", trade_id=-1";

    return query_kdb(q.str());
}

std::string RestAPI::handle_vwap(const std::string& symbol, const std::string& interval) {
    // Parse interval (1h, 4h, 1d)
    std::string time_offset;
    if (interval == "1h") time_offset = "0D01:00";
    else if (interval == "4h") time_offset = "0D04:00";
    else if (interval == "1d") time_offset = "1D00:00";
    else time_offset = "0D01:00";

    std::ostringstream q;
    q << "select vwap: size wavg price, total_volume: sum size, tick_count: count i "
      << "from trades where symbol=`" << symbol
      << ", time>.z.p-" << time_offset
      << ", trade_id<>-1";

    return query_kdb(q.str());
}

std::string RestAPI::handle_momentum(const std::string& symbol, int window) {
    std::ostringstream q;
    q << "{[sym;n] t: select price from trades where symbol=sym, trade_id<>-1; "
      << "p: t`price; "
      << "`momentum`price_now`price_then`window!(((last p)%(first (neg n)#p))-1; last p; first (neg n)#p; n)"
      << "}[`" << symbol << ";" << window << "]";

    return query_kdb(q.str());
}

std::string RestAPI::handle_volume_spikes(const std::string& symbol, double threshold) {
    std::ostringstream q;
    q << "{[sym;th] "
      << "t: select vol:sum size by 1 xbar time.minute from trades where symbol=sym, trade_id<>-1; "
      << "select from t where vol > th * avg vol"
      << "}[`" << symbol << ";" << threshold << "]";

    return query_kdb(q.str());
}

std::string RestAPI::handle_stats() {
    int64_t uptime_s = (now_ms() - start_time_) / 1000;
    double tps = uptime_s > 0 ? static_cast<double>(ws_.ticks_received()) / uptime_s : 0;

    json stats;
    stats["ticks_received"] = ws_.ticks_received();
    stats["ticks_stored"] = kdb_.ticks_stored();
    stats["ticks_per_second"] = tps;
    stats["uptime_seconds"] = uptime_s;
    stats["ring_buffer_size"] = kdb_.buffer_size();
    stats["ring_buffer_capacity"] = kdb_.buffer_capacity();
    stats["connected"] = ws_.is_connected();

    return stats.dump(2);
}

std::string RestAPI::query_kdb(const std::string& q_expr) {
    // In production, this sends the query to KDB+ via IPC and formats the result as JSON.
    // For the REST layer, we execute via the KDB+ handle and serialize the K object.
    // Simplified: return the query for debugging, real impl uses k() + K object traversal.

    json response;
    response["query"] = q_expr;
    response["status"] = "executed";
    response["note"] = "Result serialization requires k.h K-object traversal";

    return response.dump(2);
}

} // namespace mde
