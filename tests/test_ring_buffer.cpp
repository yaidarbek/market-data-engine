#include <iostream>
#include <thread>
#include <vector>
#include <cassert>
#include <chrono>
#include <atomic>

#include "ring_buffer.h"
#include "market_data.h"

using namespace mde;

void test_basic_push_pop() {
    RingBuffer<int, 16> rb;

    assert(rb.empty());
    assert(rb.size() == 0);

    rb.push(42);
    assert(!rb.empty());
    assert(rb.size() == 1);

    auto val = rb.pop();
    assert(val.has_value());
    assert(*val == 42);
    assert(rb.empty());

    std::cout << "[PASS] test_basic_push_pop" << std::endl;
}

void test_full_buffer() {
    RingBuffer<int, 4> rb;  // capacity = 3 (N-1 for SPSC)

    assert(rb.push(1));
    assert(rb.push(2));
    assert(rb.push(3));
    assert(!rb.push(4));  // buffer full
    assert(rb.full());

    auto v = rb.pop();
    assert(*v == 1);
    assert(rb.push(4));  // space freed

    std::cout << "[PASS] test_full_buffer" << std::endl;
}

void test_empty_pop() {
    RingBuffer<int, 8> rb;

    auto val = rb.pop();
    assert(!val.has_value());

    std::cout << "[PASS] test_empty_pop" << std::endl;
}

void test_fifo_order() {
    RingBuffer<int, 64> rb;

    for (int i = 0; i < 50; ++i) {
        rb.push(i);
    }

    for (int i = 0; i < 50; ++i) {
        auto val = rb.pop();
        assert(val.has_value());
        assert(*val == i);
    }

    std::cout << "[PASS] test_fifo_order" << std::endl;
}

void test_concurrent_spsc() {
    constexpr size_t BUF_SIZE = 1024;
    constexpr int NUM_ITEMS = 100000;

    RingBuffer<int, BUF_SIZE> rb;
    std::atomic<bool> done{false};
    std::vector<int> consumed;
    consumed.reserve(NUM_ITEMS);

    // Consumer thread
    std::thread consumer([&]() {
        while (!done || !rb.empty()) {
            auto val = rb.pop();
            if (val.has_value()) {
                consumed.push_back(*val);
            }
        }
    });

    // Producer (this thread)
    for (int i = 0; i < NUM_ITEMS; ++i) {
        while (!rb.push(i)) {
            std::this_thread::yield();
        }
    }

    done = true;
    consumer.join();

    // Verify all items received in order
    assert(consumed.size() == NUM_ITEMS);
    for (int i = 0; i < NUM_ITEMS; ++i) {
        assert(consumed[i] == i);
    }

    std::cout << "[PASS] test_concurrent_spsc (" << NUM_ITEMS << " items)" << std::endl;
}

void test_throughput_benchmark() {
    constexpr size_t BUF_SIZE = 65536;
    constexpr int NUM_ITEMS = 5000000;

    RingBuffer<Trade, BUF_SIZE> rb;
    std::atomic<bool> done{false};
    std::atomic<int64_t> consumed_count{0};

    Trade sample_trade;
    sample_trade.symbol = "BTCUSDT";
    sample_trade.price = 67234.50;
    sample_trade.quantity = 0.0015;
    sample_trade.timestamp = 1700000000000;
    sample_trade.is_buyer_maker = false;
    sample_trade.trade_id = 12345;

    // Consumer thread
    std::thread consumer([&]() {
        while (!done || !rb.empty()) {
            auto val = rb.pop();
            if (val.has_value()) {
                consumed_count++;
            }
        }
    });

    auto start = std::chrono::high_resolution_clock::now();

    // Producer
    for (int i = 0; i < NUM_ITEMS; ++i) {
        sample_trade.trade_id = i;
        while (!rb.push(sample_trade)) {
            std::this_thread::yield();
        }
    }

    done = true;
    consumer.join();

    auto end = std::chrono::high_resolution_clock::now();
    auto duration_ms = std::chrono::duration_cast<std::chrono::milliseconds>(end - start).count();
    double tps = static_cast<double>(NUM_ITEMS) / (duration_ms / 1000.0);

    assert(consumed_count == NUM_ITEMS);

    std::cout << "[PASS] test_throughput_benchmark: "
              << NUM_ITEMS << " trades in " << duration_ms << "ms"
              << " (" << static_cast<int64_t>(tps) << " ticks/sec)"
              << std::endl;
}

void test_trade_data_integrity() {
    RingBuffer<Trade, 128> rb;

    Trade t;
    t.symbol = "ETHUSDT";
    t.price = 3456.78;
    t.quantity = 1.5;
    t.timestamp = 1700000001234;
    t.is_buyer_maker = true;
    t.trade_id = 99999;

    rb.push(t);
    auto result = rb.pop();

    assert(result.has_value());
    assert(result->symbol == "ETHUSDT");
    assert(result->price == 3456.78);
    assert(result->quantity == 1.5);
    assert(result->timestamp == 1700000001234);
    assert(result->is_buyer_maker == true);
    assert(result->trade_id == 99999);

    std::cout << "[PASS] test_trade_data_integrity" << std::endl;
}

int main() {
    std::cout << "=== Ring Buffer Tests ===" << std::endl;

    test_basic_push_pop();
    test_full_buffer();
    test_empty_pop();
    test_fifo_order();
    test_trade_data_integrity();
    test_concurrent_spsc();
    test_throughput_benchmark();

    std::cout << "\n=== All tests passed ===" << std::endl;
    return 0;
}
