#include "quant_feed/udp_receiver.hpp"
#include <cassert>
#include <iostream>
#include <thread>
#include <chrono>
#include <vector>

using namespace quant_feed;

void test_ring_buffer_basic() {
    std::cout << "test_ring_buffer_basic... ";
    SPSCRingBuffer<int, 16> ring;
    
    // Empty initially
    assert(ring.empty());
    assert(!ring.full());
    assert(ring.size() == 0);
    
    // Push single
    assert(ring.try_push(42));
    assert(!ring.empty());
    assert(ring.size() == 1);
    
    // Pop single
    int val = 0;
    assert(ring.try_pop(val));
    assert(val == 42);
    assert(ring.empty());
    assert(ring.size() == 0);
    
    std::cout << "PASS\n";
}

void test_ring_buffer_wraparound() {
    std::cout << "test_ring_buffer_wraparound... ";
    SPSCRingBuffer<int, 8> ring;
    
    // Fill
    for (int i = 0; i < 8; ++i) {
        assert(ring.try_push(i));
    }
    assert(ring.full());
    assert(ring.size() == 8);
    
    // Can't push when full
    assert(!ring.try_push(99));
    
    // Pop all
    for (int i = 0; i < 8; ++i) {
        int val = -1;
        assert(ring.try_pop(val));
        assert(val == i);
    }
    assert(ring.empty());
    
    // Push again after wrap
    for (int i = 0; i < 8; ++i) {
        assert(ring.try_push(i + 100));
    }
    assert(ring.full());
    
    // Pop again
    for (int i = 0; i < 8; ++i) {
        int val = -1;
        assert(ring.try_pop(val));
        assert(val == i + 100);
    }
    
    std::cout << "PASS\n";
}

void test_ring_buffer_concurrent() {
    std::cout << "test_ring_buffer_concurrent... ";
    SPSCRingBuffer<uint64_t, 65536> ring;
    std::atomic<bool> done{false};
    std::atomic<uint64_t> pushed{0};
    std::atomic<uint64_t> popped{0};
    std::atomic<uint64_t> errors{0};
    
    std::thread producer([&]() {
        for (uint64_t i = 0; i < 100000; ++i) {
            while (!ring.try_push(i)) {
                std::this_thread::yield();
            }
            pushed.fetch_add(1, std::memory_order_relaxed);
        }
        done.store(true, std::memory_order_release);
    });
    
    std::thread consumer([&]() {
        uint64_t val = 0;
        while (!done.load(std::memory_order_acquire) || !ring.empty()) {
            if (ring.try_pop(val)) {
                popped.fetch_add(1, std::memory_order_relaxed);
            } else {
                std::this_thread::yield();
            }
        }
    });
    
    producer.join();
    consumer.join();
    
    assert(pushed.load() == 100000);
    assert(popped.load() == 100000);
    assert(ring.empty());
    
    std::cout << "PASS\n";
}

void test_ring_buffer_move_semantics() {
    std::cout << "test_ring_buffer_move_semantics... ";
    SPSCRingBuffer<std::vector<int>, 16> ring;
    
    std::vector<int> data = {1, 2, 3, 4, 5};
    assert(ring.try_push(std::move(data)));
    assert(data.empty()); // Moved from
    
    std::vector<int> out;
    assert(ring.try_pop(out));
    assert(out == std::vector<int>({1, 2, 3, 4, 5}));
    
    std::cout << "PASS\n";
}

void test_udp_receiver_construction() {
    std::cout << "test_udp_receiver_construction... ";
    
    UDPReceiver::MulticastConfig config{
        .multicast_ip = "239.1.1.1",
        .port = 50001,
        .local_ip = "",
        .recv_buffer_size = 1024 * 1024,
        .reuse_port = true,
        .busy_poll = false,
    };
    
    UDPReceiver receiver(config);
    assert(!receiver.running());
    
    std::cout << "PASS\n";
}

int main() {
    std::cout << "Running UDP Receiver Tests\n";
    std::cout << "==========================\n";
    
    test_ring_buffer_basic();
    test_ring_buffer_wraparound();
    test_ring_buffer_concurrent();
    test_ring_buffer_move_semantics();
    test_udp_receiver_construction();
    
    std::cout << "\nAll tests passed!\n";
    return 0;
}