#include <benchmark/benchmark.h>
#include "quant_feed/itch_parser.hpp"
#include "quant_feed/udp_receiver.hpp"
#include "quant_feed/sequence_tracker.hpp"
#include <random>
#include <vector>
#include <cstring>

using namespace quant_feed;

// Generate synthetic ITCH packets for benchmarking
static std::vector<uint8_t> generate_test_packet(size_t num_messages) {
    std::vector<uint8_t> packet;
    packet.reserve(num_messages * 64);
    
    uint64_t base_ts = 1000000000;
    uint64_t order_ref = 1000000;
    
    for (size_t i = 0; i < num_messages; ++i) {
        AddOrderMessage msg{};
        msg.header.length = __builtin_bswap16(sizeof(AddOrderMessage) - sizeof(ITCHHeader));
        msg.header.type = static_cast<uint8_t>(ITCHMessageType::AddOrder);
        msg.timestamp = __builtin_bswap64(base_ts + i * 1000);
        msg.order_ref = __builtin_bswap64(order_ref + i);
        msg.side = (i % 2 == 0) ? 'B' : 'S';
        msg.shares = __builtin_bswap32(100 + (i % 1000));
        const char* sym = "AAPL    ";
        std::memcpy(msg.stock, sym, 8);
        msg.price = __builtin_bswap32(1500000 + (i % 1000));
        
        packet.insert(packet.end(), 
            reinterpret_cast<uint8_t*>(&msg),
            reinterpret_cast<uint8_t*>(&msg) + sizeof(AddOrderMessage));
    }
    
    return packet;
}

static void BM_ITCHParser_AddOrder(benchmark::State& state) {
    ITCHParser parser;
    auto packet = generate_test_packet(100);
    
    for (auto _ : state) {
        parser.parse_packet(packet.data(), packet.size(), 1000000);
    }
    state.SetItemsProcessed(state.iterations() * 100);
}
BENCHMARK(BM_ITCHParser_AddOrder)->UseRealTime()->Unit(benchmark::kNanosecond);

static void BM_ITCHParser_MixedMessages(benchmark::State& state) {
    ITCHParser parser;
    
    // Build mixed packet
    std::vector<uint8_t> packet;
    packet.reserve(5000);
    
    uint64_t ts = 1000000000;
    uint64_t ref = 1000000;
    
    for (int i = 0; i < 100; ++i) {
        // Add order
        AddOrderMessage a{};
        a.header.length = __builtin_bswap16(sizeof(AddOrderMessage) - sizeof(ITCHHeader));
        a.header.type = static_cast<uint8_t>(ITCHMessageType::AddOrder);
        a.timestamp = __builtin_bswap64(ts++);
        a.order_ref = __builtin_bswap64(ref++);
        a.side = (i % 2) ? 'B' : 'S';
        a.shares = __builtin_bswap32(100);
        std::memcpy(a.stock, "AAPL    ", 8);
        a.price = __builtin_bswap32(1500000);
        packet.insert(packet.end(), 
            reinterpret_cast<uint8_t*>(&a),
            reinterpret_cast<uint8_t*>(&a) + sizeof(a));
        
        // Execute
        OrderExecutedMessage e{};
        e.header.length = __builtin_bswap16(sizeof(OrderExecutedMessage) - sizeof(ITCHHeader));
        e.header.type = static_cast<uint8_t>(ITCHMessageType::OrderExecuted);
        e.timestamp = __builtin_bswap64(ts++);
        e.order_ref = __builtin_bswap64(ref - 1);
        e.executed_shares = __builtin_bswap32(50);
        e.match_number = __builtin_bswap64(i + 10000);
        packet.insert(packet.end(),
            reinterpret_cast<uint8_t*>(&e),
            reinterpret_cast<uint8_t*>(&e) + sizeof(e));
        
        // Cancel
        OrderCancelMessage c{};
        c.header.length = __builtin_bswap16(sizeof(OrderCancelMessage) - sizeof(ITCHHeader));
        c.header.type = static_cast<uint8_t>(ITCHMessageType::OrderCancel);
        c.timestamp = __builtin_bswap64(ts++);
        c.order_ref = __builtin_bswap64(ref - 1);
        c.cancelled_shares = __builtin_bswap32(50);
        packet.insert(packet.end(),
            reinterpret_cast<uint8_t*>(&c),
            reinterpret_cast<uint8_t*>(&c) + sizeof(c));
    }
    
    for (auto _ : state) {
        parser.parse_packet(packet.data(), packet.size(), ts);
    }
    state.SetItemsProcessed(state.iterations() * 300);
}
BENCHMARK(BM_ITCHParser_MixedMessages)->UseRealTime()->Unit(benchmark::kNanosecond);

static void BM_SequenceTracker_NoGaps(benchmark::State& state) {
    SequenceTracker tracker(1);
    
    for (auto _ : state) {
        for (uint64_t i = 1; i <= 10000; ++i) {
            tracker.process(0, i, i * 1000);
        }
        tracker.reset_channel(0);
    }
    state.SetItemsProcessed(state.iterations() * 10000);
}
BENCHMARK(BM_SequenceTracker_NoGaps)->UseRealTime()->Unit(benchmark::kNanosecond);

static void BM_SequenceTracker_WithGaps(benchmark::State& state) {
    SequenceTracker tracker(1);
    std::vector<SequenceGap> gaps;
    tracker.set_gap_callback([&](const SequenceGap& g) { gaps.push_back(g); });
    
    for (auto _ : state) {
        tracker.process(0, 1, 1000);
        tracker.process(0, 100, 2000); // Gap of 99
        tracker.process(0, 101, 3000);
        tracker.process(0, 200, 4000); // Gap of 99
        tracker.reset_channel(0);
        gaps.clear();
    }
    state.SetItemsProcessed(state.iterations() * 4);
}
BENCHMARK(BM_SequenceTracker_WithGaps)->UseRealTime()->Unit(benchmark::kNanosecond);

static void BM_SPSCRingBuffer_PushPop(benchmark::State& state) {
    SPSCRingBuffer<uint64_t, 65536> ring;
    uint64_t val = 0;
    
    for (auto _ : state) {
        ring.try_push(val++);
        uint64_t out;
        ring.try_pop(out);
    }
    state.SetItemsProcessed(state.iterations() * 2);
}
BENCHMARK(BM_SPSCRingBuffer_PushPop)->UseRealTime()->Unit(benchmark::kNanosecond);

static void BM_SPSCRingBuffer_Contention(benchmark::State& state) {
    SPSCRingBuffer<uint64_t, 65536> ring;
    
    // Pre-fill
    for (uint64_t i = 0; i < 32768; ++i) {
        ring.try_push(i);
    }
    
    for (auto _ : state) {
        uint64_t out;
        ring.try_pop(out);
        ring.try_push(out + 100000);
    }
    state.SetItemsProcessed(state.iterations() * 2);
}
BENCHMARK(BM_SPSCRingBuffer_Contention)->UseRealTime()->Unit(benchmark::kNanosecond);

BENCHMARK_MAIN();