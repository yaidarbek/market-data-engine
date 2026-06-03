#pragma once

#include <atomic>
#include <array>
#include <optional>
#include <cstddef>

namespace mde {

// Single-producer, single-consumer lock-free ring buffer.
// Avoids mutex contention on the hot path between WebSocket ingestion and KDB+ writer.
template <typename T, size_t Capacity>
class RingBuffer {
public:
    RingBuffer() : head_(0), tail_(0) {}

    // Returns false if buffer is full (producer side)
    bool push(const T& item) {
        size_t head = head_.load(std::memory_order_relaxed);
        size_t next = (head + 1) % Capacity;

        if (next == tail_.load(std::memory_order_acquire)) {
            return false;  // buffer full
        }

        buffer_[head] = item;
        head_.store(next, std::memory_order_release);
        return true;
    }

    // Returns nullopt if buffer is empty (consumer side)
    std::optional<T> pop() {
        size_t tail = tail_.load(std::memory_order_relaxed);

        if (tail == head_.load(std::memory_order_acquire)) {
            return std::nullopt;  // buffer empty
        }

        T item = buffer_[tail];
        tail_.store((tail + 1) % Capacity, std::memory_order_release);
        return item;
    }

    size_t size() const {
        size_t head = head_.load(std::memory_order_acquire);
        size_t tail = tail_.load(std::memory_order_acquire);
        if (head >= tail) return head - tail;
        return Capacity - tail + head;
    }

    bool empty() const {
        return head_.load(std::memory_order_acquire) ==
               tail_.load(std::memory_order_acquire);
    }

    bool full() const {
        size_t head = head_.load(std::memory_order_relaxed);
        size_t next = (head + 1) % Capacity;
        return next == tail_.load(std::memory_order_acquire);
    }

    static constexpr size_t capacity() { return Capacity - 1; }

private:
    std::array<T, Capacity> buffer_;
    alignas(64) std::atomic<size_t> head_;  // cache-line aligned to prevent false sharing
    alignas(64) std::atomic<size_t> tail_;
};

} // namespace mde
