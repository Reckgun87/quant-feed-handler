#include "quant_feed/message_dispatcher.hpp"
#include "quant_feed/udp_receiver.hpp"

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <vector>

using namespace quant_feed;

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n", __FILE__, __LINE__, \
                         #cond);                                                 \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

namespace {

void test_ring_buffer_basic() {
    std::printf("test_ring_buffer_basic... ");
    SPSCRingBuffer<int> ring(16);
    CHECK(ring.capacity() == 16);
    CHECK(ring.empty());
    CHECK(!ring.full());
    CHECK(ring.size() == 0);

    CHECK(ring.try_push(42));
    CHECK(!ring.empty());
    CHECK(ring.size() == 1);

    int val = 0;
    CHECK(ring.try_pop(val));
    CHECK(val == 42);
    CHECK(ring.empty());
    CHECK(ring.size() == 0);
    CHECK(!ring.try_pop(val));

    // Non-power-of-two capacity rounds up.
    SPSCRingBuffer<int> ring3(3);
    CHECK(ring3.capacity() == 4);

    std::printf("PASS\n");
}

void test_ring_buffer_full_capacity_and_wrap() {
    std::printf("test_ring_buffer_full_capacity_and_wrap... ");
    SPSCRingBuffer<int> ring(8);

    // All 8 slots usable.
    for (int i = 0; i < 8; ++i) CHECK(ring.try_push(i));
    CHECK(ring.full());
    CHECK(ring.size() == 8);
    CHECK(!ring.try_push(99));

    for (int i = 0; i < 8; ++i) {
        int val = -1;
        CHECK(ring.try_pop(val));
        CHECK(val == i);
    }
    CHECK(ring.empty());

    // Multiple wraps.
    int expected = 100;
    for (int round = 0; round < 50; ++round) {
        for (int i = 0; i < 8; ++i) CHECK(ring.try_push(expected + i));
        for (int i = 0; i < 8; ++i) {
            int val = -1;
            CHECK(ring.try_pop(val));
            CHECK(val == expected + i);
        }
        expected += 8;
    }

    std::printf("PASS\n");
}

void test_ring_buffer_concurrent() {
    std::printf("test_ring_buffer_concurrent... ");
    SPSCRingBuffer<uint64_t> ring(1024);
    constexpr uint64_t kCount = 200'000;

    std::thread producer([&]() {
        for (uint64_t i = 0; i < kCount; ++i) {
            while (!ring.try_push(i)) std::this_thread::yield();
        }
    });

    uint64_t expected = 0;
    std::thread consumer([&]() {
        uint64_t val = 0;
        while (expected < kCount) {
            if (ring.try_pop(val)) {
                CHECK(val == expected);  // order preserved, no loss/duplication
                ++expected;
            } else {
                std::this_thread::yield();
            }
        }
    });

    producer.join();
    consumer.join();
    CHECK(ring.empty());

    std::printf("PASS\n");
}

void test_ring_buffer_move_semantics() {
    std::printf("test_ring_buffer_move_semantics... ");
    // Trivially copyable payload required; demonstrate with a POD aggregate.
    struct Payload {
        uint64_t a;
        uint64_t b;
    };
    SPSCRingBuffer<Payload> ring(4);
    CHECK(ring.try_push(Payload{1, 2}));
    Payload out{};
    CHECK(ring.try_pop(out));
    CHECK(out.a == 1 && out.b == 2);

    std::printf("PASS\n");
}

void test_udp_receiver_construction() {
    std::printf("test_udp_receiver_construction... ");
    UDPReceiver::MulticastConfig config{
        .multicast_ip = "239.1.1.1",
        .port = 50001,
        .local_ip = "",
        .recv_buffer_size = 1024 * 1024,
        .reuse_port = true,
        .busy_poll = false,
    };

    UDPReceiver receiver(config, 256);
    CHECK(!receiver.running());
    CHECK(receiver.ring().capacity() == 256);

    // Exceptionally large config values must not blow the stack: the ring
    // lives on the heap.
    UDPReceiver big(config, 65536);
    CHECK(big.ring().capacity() == 65536);

    std::printf("PASS\n");
}

void test_udp_receiver_start_failure() {
    std::printf("test_udp_receiver_start_failure... ");
    UDPReceiver::MulticastConfig bad;
    bad.multicast_ip = "not-an-ip";
    bad.port = 50002;
    bad.busy_poll = false;

    UDPReceiver receiver(bad, 64);
    CHECK(!receiver.start());
    CHECK(!receiver.running());

    // Bad local interface address must also fail cleanly.
    UDPReceiver::MulticastConfig bad_local = bad;
    bad_local.multicast_ip = "239.1.1.1";
    bad_local.local_ip = "999.999.999.999";
    UDPReceiver receiver2(bad_local, 64);
    CHECK(!receiver2.start());
    CHECK(!receiver2.running());

    std::printf("PASS\n");
}

void test_feed_handler_start_failure() {
    std::printf("test_feed_handler_start_failure... ");
    FeedHandler::Config config;
    config.multicast_ip = "not-an-ip";
    config.port = 50003;
    config.busy_poll = false;
    config.ring_capacity = 64;

    FeedHandler handler(config);
    CHECK(!handler.start());
    CHECK(!handler.running());
    handler.stop();  // no-op

    std::printf("PASS\n");
}

}  // namespace

int main() {
    std::printf("Running UDP receiver tests\n");
    std::printf("==========================\n");

    test_ring_buffer_basic();
    test_ring_buffer_full_capacity_and_wrap();
    test_ring_buffer_concurrent();
    test_ring_buffer_move_semantics();
    test_udp_receiver_construction();
    test_udp_receiver_start_failure();
    test_feed_handler_start_failure();

    std::printf("\nAll tests passed!\n");
    return 0;
}
