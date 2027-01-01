#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <vector>
#include <atomic>
#include <thread>
#include <memory>

namespace quant_feed {

// Lock-free ring buffer for passing packets from network thread to parser thread
template<typename T, size_t Capacity>
class SPSCRingBuffer {
    static_assert((Capacity & (Capacity - 1)) == 0, "Capacity must be power of 2");
    
    alignas(64) std::atomic<size_t> head_{0};
    alignas(64) std::atomic<size_t> tail_{0};
    alignas(64) T buffer_[Capacity];

public:
    // Producer side (network thread)
    bool try_push(const T& item) noexcept {
        size_t head = head_.load(std::memory_order_relaxed);
        size_t next = (head + 1) & (Capacity - 1);
        if (next == tail_.load(std::memory_order_acquire)) {
            return false; // Full
        }
        buffer_[head] = item;
        head_.store(next, std::memory_order_release);
        return true;
    }

    bool try_push(T&& item) noexcept {
        size_t head = head_.load(std::memory_order_relaxed);
        size_t next = (head + 1) & (Capacity - 1);
        if (next == tail_.load(std::memory_order_acquire)) {
            return false;
        }
        buffer_[head] = std::move(item);
        head_.store(next, std::memory_order_release);
        return true;
    }

    // Consumer side (parser thread)
    bool try_pop(T& item) noexcept {
        size_t tail = tail_.load(std::memory_order_relaxed);
        if (tail == head_.load(std::memory_order_acquire)) {
            return false; // Empty
        }
        item = std::move(buffer_[tail]);
        tail_.store((tail + 1) & (Capacity - 1), std::memory_order_release);
        return true;
    }

    size_t size() const noexcept {
        size_t head = head_.load(std::memory_order_acquire);
        size_t tail = tail_.load(std::memory_order_acquire);
        return (head - tail) & (Capacity - 1);
    }

    bool empty() const noexcept {
        return tail_.load(std::memory_order_acquire) == head_.load(std::memory_order_acquire);
    }

    bool full() const noexcept {
        return ((head_.load(std::memory_order_acquire) + 1) & (Capacity - 1)) 
               == tail_.load(std::memory_order_acquire);
    }
};

// UDP packet received from multicast
struct UDPPacket {
    static constexpr size_t MAX_SIZE = 2048; // Jumbo frame safe
    
    alignas(64) uint8_t data[MAX_SIZE];
    size_t len = 0;
    uint64_t recv_timestamp_ns = 0; // Kernel timestamp (SO_TIMESTAMPNS)
    std::string src_ip;              // For debugging
    uint16_t src_port = 0;
};

// Configuration for multicast receiver
struct MulticastConfig {
    std::string multicast_ip;    // e.g., "234.1.1.1"
    uint16_t port;               // e.g., 50001
    std::string local_ip;        // Local interface IP (empty = any)
    int recv_buffer_size = 8 * 1024 * 1024; // 8MB socket buffer
    bool reuse_port = true;      // SO_REUSEPORT for multi-process
    bool busy_poll = true;       // SO_BUSY_POLL for low latency
    int busy_poll_budget = 1000; // Packets per poll
};

// Async UDP multicast receiver
// Runs on dedicated thread, pushes packets to SPSC ring buffer
class UDPReceiver {
public:
    using PacketCallback = std::function<void(const UDPPacket&)>;

    explicit UDPReceiver(const MulticastConfig& config, size_t ring_capacity = 65536);
    ~UDPReceiver();

    UDPReceiver(const UDPReceiver&) = delete;
    UDPReceiver& operator=(const UDPReceiver&) = delete;
    UDPReceiver(UDPReceiver&&) = delete;
    UDPReceiver& operator=(UDPReceiver&&) = delete;

    // Start receiving (spawns network thread)
    bool start();

    // Stop receiving
    void stop();

    // Check if running
    bool running() const noexcept { return running_.load(); }

    // Get ring buffer for direct access (zero-copy)
    SPSCRingBuffer<UDPPacket, 65536>& ring() noexcept { return ring_; }

    // Statistics
    struct Stats {
        std::atomic<uint64_t> packets_received{0};
        std::atomic<uint64_t> packets_dropped{0};
        std::atomic<uint64_t> bytes_received{0};
        std::atomic<uint64_t> buffer_full_count{0};
        std::atomic<uint64_t> socket_errors{0};
    };
    
    const Stats& stats() const noexcept { return stats_; }

    // Set callback for each packet (alternative to ring buffer)
    void set_packet_callback(PacketCallback cb) { callback_ = std::move(cb); }

private:
    void run();
    int create_socket();
    void configure_socket(int fd);
    void join_multicast(int fd);

    MulticastConfig config_;
    SPSCRingBuffer<UDPPacket, 65536> ring_;
    Stats stats_;
    std::atomic<bool> running_{false};
    std::thread network_thread_;
    int socket_fd_ = -1;
    PacketCallback callback_;
};

} // namespace quant_feed