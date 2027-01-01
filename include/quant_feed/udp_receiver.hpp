#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>

namespace quant_feed {

// Bounded lock-free single-producer / single-consumer ring buffer for
// trivially copyable payloads (packets). Capacity is rounded up to the next
// power of two and all slots are usable.
//
// Producer owns head_ (next write index), consumer owns tail_ (next read
// index). Indices are free-running uint64_t counters, masked only when
// indexing storage:
//   empty: head == tail
//   full : head - tail == capacity
template <typename T>
class SPSCRingBuffer {
    static_assert(std::is_trivially_copyable_v<T>,
                  "SPSCRingBuffer requires a trivially copyable payload");

public:
    explicit SPSCRingBuffer(std::size_t capacity) {
        std::size_t cap = 2;
        while (cap < capacity) cap <<= 1;
        capacity_ = cap;
        mask_ = cap - 1;
        buffer_.reset(new T[cap]);
    }

    ~SPSCRingBuffer() = default;
    SPSCRingBuffer(const SPSCRingBuffer&) = delete;
    SPSCRingBuffer& operator=(const SPSCRingBuffer&) = delete;

    // Producer side only.
    bool try_push(const T& item) noexcept {
        const std::uint64_t head = head_.load(std::memory_order_relaxed);
        const std::uint64_t tail = tail_.load(std::memory_order_acquire);
        if (head - tail >= capacity_) return false;
        buffer_[head & mask_] = item;
        head_.store(head + 1, std::memory_order_release);
        return true;
    }

    bool try_push(T&& item) noexcept {
        const std::uint64_t head = head_.load(std::memory_order_relaxed);
        const std::uint64_t tail = tail_.load(std::memory_order_acquire);
        if (head - tail >= capacity_) return false;
        buffer_[head & mask_] = std::move(item);
        head_.store(head + 1, std::memory_order_release);
        return true;
    }

    // Consumer side only.
    bool try_pop(T& item) noexcept {
        const std::uint64_t tail = tail_.load(std::memory_order_relaxed);
        if (tail == head_.load(std::memory_order_acquire)) return false;
        item = std::move(buffer_[tail & mask_]);
        tail_.store(tail + 1, std::memory_order_release);
        return true;
    }

    std::size_t size() const noexcept {
        const std::uint64_t tail = tail_.load(std::memory_order_acquire);
        const std::uint64_t head = head_.load(std::memory_order_acquire);
        return static_cast<std::size_t>(head - tail);
    }

    bool empty() const noexcept {
        return tail_.load(std::memory_order_acquire) ==
               head_.load(std::memory_order_acquire);
    }

    bool full() const noexcept { return size() >= capacity_; }
    std::size_t capacity() const noexcept { return capacity_; }

private:
    alignas(64) std::atomic<std::uint64_t> head_{0};
    alignas(64) std::atomic<std::uint64_t> tail_{0};
    std::size_t capacity_ = 0;
    std::size_t mask_ = 0;
    std::unique_ptr<T[]> buffer_;
};

// UDP packet received from multicast. Trivially copyable so it can move
// through the SPSC ring by plain assignment with no heap allocation.
struct UDPPacket {
    static constexpr size_t MAX_SIZE = 2048; // Max UDP payload is 65507; 2048 covers typical MTU/MoldUDP64 packets

    alignas(64) uint8_t data[MAX_SIZE];
    size_t len = 0;
    uint64_t recv_timestamp_ns = 0; // SO_TIMESTAMPNS (CLOCK_REALTIME), or receive wall-clock fallback
    uint32_t src_ip = 0;            // IPv4 address, host byte order
    uint16_t src_port = 0;          // Host byte order
};

// Async UDP multicast receiver (POSIX/Linux only).
// Runs a dedicated network thread that pushes packets into an SPSC ring for a
// consumer thread, or invokes a callback directly if one is installed.
class UDPReceiver {
public:
    struct MulticastConfig {
        std::string multicast_ip;    // e.g., "234.1.1.1"
        uint16_t port = 50001;
        std::string local_ip;        // Local interface IP (empty = any)
        int recv_buffer_size = 8 * 1024 * 1024; // 8MB socket buffer
        bool reuse_port = true;      // SO_REUSEPORT for multi-process
        bool busy_poll = true;       // SO_BUSY_POLL for low latency
        int busy_poll_us = 50;       // Busy-poll budget in microseconds (0 disables)
    };

    using PacketCallback = std::function<void(const UDPPacket&)>;

    explicit UDPReceiver(const MulticastConfig& config, size_t ring_capacity = 8192);
    ~UDPReceiver();

    UDPReceiver(const UDPReceiver&) = delete;
    UDPReceiver& operator=(const UDPReceiver&) = delete;
    UDPReceiver(UDPReceiver&&) = delete;
    UDPReceiver& operator=(UDPReceiver&&) = delete;

    // Binds, joins the multicast group and spawns the network thread.
    // Returns false (and leaves the receiver stopped) if the socket cannot be
    // created, bound or joined.
    bool start();

    void stop();

    bool running() const noexcept { return running_.load(); }

    // Packet ring, populated when no packet callback is set.
    SPSCRingBuffer<UDPPacket>& ring() noexcept { return ring_; }

    struct Stats {
        std::atomic<uint64_t> packets_received{0};
        std::atomic<uint64_t> packets_dropped{0};
        std::atomic<uint64_t> bytes_received{0};
        std::atomic<uint64_t> buffer_full_count{0};
        std::atomic<uint64_t> socket_errors{0};
    };

    const Stats& stats() const noexcept { return stats_; }

    // If set, packets are delivered to this callback on the network thread
    // instead of being pushed into ring(). Must be set before start().
    void set_packet_callback(PacketCallback cb) { callback_ = std::move(cb); }

private:
    void run();
    int create_socket();
    bool configure_socket(int fd);
    bool join_multicast(int fd);

    MulticastConfig config_;
    SPSCRingBuffer<UDPPacket> ring_;
    Stats stats_;
    std::atomic<bool> running_{false};
    std::thread network_thread_;
    int socket_fd_ = -1;
    PacketCallback callback_;
};

}  // namespace quant_feed
