// Dependency-free microbenchmark for the feed components.
//
// Reports median ns/op (and derived M msg/s where useful) over several
// samples. Build with -O3 / Release and run on an idle machine; numbers depend
// on compiler, CPU, VM and whether threads are pinned.

#include "quant_feed/itch_parser.hpp"
#include "quant_feed/sequence_tracker.hpp"
#include "quant_feed/udp_receiver.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <thread>
#include <vector>

using namespace quant_feed;
using Clock = std::chrono::steady_clock;

namespace {

constexpr int kSamples = 7;

struct Result {
    double median_ns;
    double min_ns;
};

Result summarize(std::vector<double> samples) {
    std::sort(samples.begin(), samples.end());
    return {samples[samples.size() / 2], samples.front()};
}

template <typename Fn>
Result measure(double ops_per_sample, Fn&& fn) {
    std::vector<double> ns_per_op;
    ns_per_op.reserve(kSamples);
    for (int s = 0; s < kSamples; ++s) {
        const auto t0 = Clock::now();
        const std::uint64_t ops = fn();
        const auto t1 = Clock::now();
        const double ns = static_cast<double>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
        ns_per_op.push_back(ns / static_cast<double>(ops ? ops : ops_per_sample));
    }
    return summarize(std::move(ns_per_op));
}

void print(const char* name, const Result& r, double ops_per_sample) {
    const double msgs_per_sec = 1e3 / r.median_ns;  // ns/op -> M op/s
    std::printf("%-38s median %8.2f ns/op  min %8.2f ns/op  (%6.2f M msg/s)\n",
                name, r.median_ns, r.min_ns, msgs_per_sec);
    (void)ops_per_sample;
}

std::vector<uint8_t> make_add_order_packet(size_t n, uint64_t base_ts = 1'000'000'000) {
    std::vector<uint8_t> packet;
    packet.reserve(n * sizeof(AddOrderMessage));
    for (size_t i = 0; i < n; ++i) {
        AddOrderMessage m{};
        m.header.length =
            __builtin_bswap16(sizeof(AddOrderMessage) - sizeof(ITCHHeader));
        m.header.type = static_cast<uint8_t>(ITCHMessageType::AddOrder);
        m.timestamp = __builtin_bswap64(base_ts + i * 1000);
        m.order_ref = __builtin_bswap64(1'000'000 + i);
        m.side = (i % 2 == 0) ? 'B' : 'S';
        m.shares = __builtin_bswap32(100 + static_cast<uint32_t>(i % 1000));
        std::memcpy(m.stock, "AAPL    ", 8);
        m.price = __builtin_bswap32(1'500'000 + static_cast<uint32_t>(i % 1000));
        const auto* p = reinterpret_cast<const uint8_t*>(&m);
        packet.insert(packet.end(), p, p + sizeof(m));
    }
    return packet;
}

std::vector<uint8_t> make_mixed_packet(size_t rounds) {
    std::vector<uint8_t> packet;
    packet.reserve(rounds * (sizeof(AddOrderMessage) + sizeof(OrderExecutedMessage) +
                             sizeof(OrderCancelMessage)));
    uint64_t ts = 1'000'000'000;
    uint64_t ref = 1'000'000;
    auto add = [&](const auto& m) {
        const auto* p = reinterpret_cast<const uint8_t*>(&m);
        packet.insert(packet.end(), p, p + sizeof(m));
    };
    for (size_t i = 0; i < rounds; ++i) {
        AddOrderMessage a{};
        a.header.length = __builtin_bswap16(sizeof(a) - sizeof(ITCHHeader));
        a.header.type = static_cast<uint8_t>(ITCHMessageType::AddOrder);
        a.timestamp = __builtin_bswap64(ts++);
        a.order_ref = __builtin_bswap64(ref++);
        a.side = (i % 2) ? 'B' : 'S';
        a.shares = __builtin_bswap32(100);
        std::memcpy(a.stock, "AAPL    ", 8);
        a.price = __builtin_bswap32(1'500'000);
        add(a);

        OrderExecutedMessage e{};
        e.header.length = __builtin_bswap16(sizeof(e) - sizeof(ITCHHeader));
        e.header.type = static_cast<uint8_t>(ITCHMessageType::OrderExecuted);
        e.timestamp = __builtin_bswap64(ts++);
        e.order_ref = __builtin_bswap64(ref - 1);
        e.executed_shares = __builtin_bswap32(50);
        e.match_number = __builtin_bswap64(10'000 + i);
        add(e);

        OrderCancelMessage c{};
        c.header.length = __builtin_bswap16(sizeof(c) - sizeof(ITCHHeader));
        c.header.type = static_cast<uint8_t>(ITCHMessageType::OrderCancel);
        c.timestamp = __builtin_bswap64(ts++);
        c.order_ref = __builtin_bswap64(ref - 1);
        c.cancelled_shares = __builtin_bswap32(50);
        add(c);
    }
    return packet;
}

void bench_parser() {
    constexpr size_t kMessages = 100;
    constexpr uint64_t kPackets = 20'000;
    const auto add_packet = make_add_order_packet(kMessages);
    const double ops = static_cast<double>(kPackets * kMessages);

    {
        ITCHParser parser;
        const Result r = measure(ops, [&] {
            std::uint64_t total = 0;
            for (uint64_t i = 0; i < kPackets; ++i) {
                total += parser.parse_packet(add_packet.data(), add_packet.size(), 1);
            }
            return total;
        });
        print("ITCH parse AddOrder (no handler)", r, ops);
    }
    {
        ITCHParser parser;
        std::uint64_t sink = 0;
        parser.set_handler([&](const ParsedMessage& m) { sink += m.add_order.order_ref; });
        const Result r = measure(ops, [&] {
            std::uint64_t total = 0;
            for (uint64_t i = 0; i < kPackets; ++i) {
                total += parser.parse_packet(add_packet.data(), add_packet.size(), 1);
            }
            return total + (sink & 0);  // keep sink live
        });
        print("ITCH parse AddOrder (callback)", r, ops);
    }
    {
        const auto mixed = make_mixed_packet(80);  // 240 messages per packet
        ITCHParser parser;
        const double mixed_ops = static_cast<double>(kPackets * 240);
        const Result r = measure(mixed_ops, [&] {
            std::uint64_t total = 0;
            for (uint64_t i = 0; i < kPackets; ++i) {
                total += parser.parse_packet(mixed.data(), mixed.size(), 1);
            }
            return total;
        });
        print("ITCH parse mixed (A/E/X)", r, mixed_ops);
    }
}

void bench_sequence_tracker() {
    constexpr uint64_t kOps = 1'000'000;

    {
        SequenceTracker tracker(1);
        const Result r = measure(static_cast<double>(kOps), [&] {
            for (uint64_t i = 1; i <= kOps; ++i) {
                tracker.process(0, i, i * 1000);
            }
            tracker.reset_channel(0);
            return kOps;
        });
        print("SequenceTracker in-order", r, static_cast<double>(kOps));
    }
    {
        SequenceTracker tracker(1);
        std::uint64_t gap_count = 0;
        tracker.set_gap_callback([&](const SequenceGap&) { ++gap_count; });
        const Result r = measure(static_cast<double>(kOps / 2), [&] {
            for (uint64_t i = 0; i < kOps / 2; ++i) {
                // Each pair: one gap, one in-order follow-up.
                tracker.process(0, 1 + i * 3, i);
                tracker.process(0, 2 + i * 3, i);
            }
            tracker.reset_channel(0);
            return kOps / 2;
        });
        print("SequenceTracker every other msg gapped", r, static_cast<double>(kOps / 2));
        (void)gap_count;
    }
}

void bench_ring() {
    constexpr uint64_t kOps = 5'000'000;
    constexpr uint64_t kCapacity = 16384;
    using Ring = SPSCRingBuffer<uint64_t>;

    {
        Ring ring(kCapacity);
        std::uint64_t value = 0;
        const Result r = measure(static_cast<double>(kOps), [&] {
            for (uint64_t i = 0; i < kOps; ++i) {
                ring.try_push(i);
                ring.try_pop(value);
            }
            return kOps + (value & 0);
        });
        print("SPSC ring single-thread push+pop", r, static_cast<double>(kOps));
    }
    {
        constexpr uint64_t kItems = 5'000'000;
        std::vector<double> throughput;
        for (int s = 0; s < 3; ++s) {
            Ring ring(kCapacity);
            const auto t0 = Clock::now();
            std::thread producer([&] {
                for (uint64_t i = 0; i < kItems; ++i) {
                    while (!ring.try_push(i)) {
                    }
                }
            });
            std::thread consumer([&] {
                uint64_t count = 0;
                uint64_t v = 0;
                while (count < kItems) {
                    if (ring.try_pop(v)) ++count;
                }
            });
            producer.join();
            consumer.join();
            const auto t1 = Clock::now();
            const double secs = std::chrono::duration<double>(t1 - t0).count();
            throughput.push_back(static_cast<double>(kItems) / secs / 1e6);
        }
        std::sort(throughput.begin(), throughput.end());
        std::printf("%-38s median %8.2f M msg/s  min %8.2f M msg/s\n",
                    "SPSC ring 1P/1C throughput",
                    throughput[throughput.size() / 2], throughput.front());
    }
}

}  // namespace

int main() {
    std::printf("quant-feed-handler microbenchmark (hardware_concurrency=%u, %d samples)\n\n",
                std::thread::hardware_concurrency(), kSamples);

    bench_parser();
    std::printf("\n");
    bench_sequence_tracker();
    std::printf("\n");
    bench_ring();
    return 0;
}
