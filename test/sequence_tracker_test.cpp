#include "quant_feed/sequence_tracker.hpp"

#include <cstdio>
#include <cstdlib>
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

void test_basic_sequence() {
    std::printf("test_basic_sequence... ");
    SequenceTracker tracker(1);

    CHECK(tracker.process(0, 1, 1000));
    CHECK(tracker.process(0, 2, 2000));
    CHECK(tracker.process(0, 3, 3000));
    CHECK(tracker.expected_sequence(0) == 4);
    CHECK(tracker.last_sequence(0) == 3);
    CHECK(tracker.stats().total_messages.load() == 3);
    CHECK(tracker.stats().gaps_detected.load() == 0);
    CHECK(tracker.get_gaps().empty());
    CHECK(!tracker.process(5, 1, 1000));  // invalid channel

    std::printf("PASS\n");
}

void test_gap_detection_and_history() {
    std::printf("test_gap_detection_and_history... ");
    SequenceTracker tracker(1);
    std::vector<SequenceGap> callbacks;
    tracker.set_gap_callback([&](const SequenceGap& g) { callbacks.push_back(g); });

    CHECK(tracker.process(0, 1, 1000));
    CHECK(tracker.process(0, 100, 2000));  // expected 2, gap 98

    CHECK(callbacks.size() == 1);
    CHECK(callbacks[0].channel_id == 0);
    CHECK(callbacks[0].expected_seq == 2);
    CHECK(callbacks[0].received_seq == 100);
    CHECK(callbacks[0].gap_size == 98);
    CHECK(tracker.stats().gaps_detected.load() == 1);
    CHECK(tracker.stats().total_gap_size.load() == 98);

    auto recorded = tracker.get_gaps();
    CHECK(recorded.size() == 1);
    CHECK(recorded[0].channel_id == 0);
    CHECK(recorded[0].expected_seq == 2);
    CHECK(recorded[0].received_seq == 100);
    CHECK(recorded[0].gap_size == 98);

    // Callback may safely re-enter the tracker (no deadlock).
    std::size_t seen_from_callback = 0;
    tracker.set_gap_callback([&](const SequenceGap&) {
        seen_from_callback = tracker.get_gaps().size();
    });
    CHECK(tracker.process(0, 200, 3000));  // another gap
    CHECK(seen_from_callback == 2);
    CHECK(tracker.get_gaps().size() == 2);

    std::printf("PASS\n");
}

void test_duplicate_and_out_of_order() {
    std::printf("test_duplicate_and_out_of_order... ");
    SequenceTracker tracker(1);

    CHECK(tracker.process(0, 1, 1000));
    CHECK(tracker.process(0, 2, 2000));
    CHECK(!tracker.process(0, 2, 3000));  // exact duplicate
    CHECK(!tracker.process(0, 1, 4000));  // stale / out of order

    CHECK(tracker.stats().duplicates.load() == 1);
    CHECK(tracker.stats().out_of_order.load() == 1);
    CHECK(tracker.expected_sequence(0) == 3);

    std::printf("PASS\n");
}

void test_gap_then_old_arrival() {
    std::printf("test_gap_then_old_arrival... ");
    SequenceTracker tracker(1);

    CHECK(tracker.process(0, 1, 1000));
    CHECK(tracker.process(0, 3, 2000));   // skip 2 -> gap reported
    CHECK(!tracker.process(0, 2, 3000));  // arrives late: out of order
    CHECK(!tracker.process(0, 3, 4000));  // duplicate

    CHECK(tracker.stats().gaps_detected.load() == 1);
    CHECK(tracker.stats().out_of_order.load() == 1);
    CHECK(tracker.stats().duplicates.load() == 1);
    CHECK(tracker.expected_sequence(0) == 4);
    CHECK(tracker.get_gaps().size() == 1);

    std::printf("PASS\n");
}

void test_multiple_channels() {
    std::printf("test_multiple_channels... ");
    SequenceTracker tracker(3);

    tracker.process(0, 1, 1000);
    tracker.process(1, 1, 1000);
    tracker.process(2, 1, 1000);

    tracker.process(0, 2, 2000);
    tracker.process(1, 3, 2000);  // gap on channel 1
    tracker.process(2, 2, 2000);

    CHECK(tracker.expected_sequence(0) == 3);
    CHECK(tracker.expected_sequence(1) == 4);
    CHECK(tracker.expected_sequence(2) == 3);
    CHECK(tracker.stats().gaps_detected.load() == 1);

    auto gaps = tracker.get_gaps();
    CHECK(gaps.size() == 1);
    CHECK(gaps[0].channel_id == 1);

    std::printf("PASS\n");
}

void test_reset() {
    std::printf("test_reset... ");
    SequenceTracker tracker(1);

    tracker.process(0, 100, 1000);  // gap: expected 1, received 100
    tracker.process(0, 200, 2000);  // gap: expected 101, received 200
    CHECK(tracker.expected_sequence(0) == 201);
    CHECK(tracker.get_gaps().size() == 2);

    tracker.reset_channel(0);
    CHECK(tracker.expected_sequence(0) == 1);
    CHECK(tracker.last_sequence(0) == 0);
    CHECK(tracker.get_gaps().empty());

    CHECK(tracker.process(0, 1, 3000));
    CHECK(tracker.expected_sequence(0) == 2);

    std::printf("PASS\n");
}

void test_reset_all() {
    std::printf("test_reset_all... ");
    SequenceTracker tracker(3);

    tracker.process(0, 10, 1000);
    tracker.process(1, 20, 1000);
    tracker.process(2, 30, 1000);
    CHECK(tracker.get_gaps().size() == 3);

    tracker.reset_all();

    CHECK(tracker.expected_sequence(0) == 1);
    CHECK(tracker.expected_sequence(1) == 1);
    CHECK(tracker.expected_sequence(2) == 1);
    CHECK(tracker.get_gaps().empty());

    std::printf("PASS\n");
}

void test_sequence_zero_reset() {
    std::printf("test_sequence_zero_reset... ");
    SequenceTracker tracker(1);

    tracker.process(0, 1, 1000);
    tracker.process(0, 2, 2000);
    CHECK(tracker.expected_sequence(0) == 3);

    CHECK(tracker.process(0, 0, 3000));  // feed reset
    CHECK(tracker.expected_sequence(0) == 1);
    CHECK(tracker.last_sequence(0) == 0);

    std::printf("PASS\n");
}

void test_gap_history_is_bounded() {
    std::printf("test_gap_history_is_bounded... ");
    SequenceTracker tracker(1);
    for (uint64_t i = 0; i < SequenceTracker::kMaxRecordedGaps + 100; ++i) {
        // First call (seq 1) is in order; every later call skips one number.
        tracker.process(0, 1 + i * 2, i);
    }
    CHECK(tracker.stats().gaps_detected.load() ==
          SequenceTracker::kMaxRecordedGaps + 99);
    CHECK(tracker.get_gaps().size() == SequenceTracker::kMaxRecordedGaps);
    CHECK(tracker.get_gaps().front().received_seq ==
          1 + 100ULL * 2);  // oldest retained

    std::printf("PASS\n");
}

}  // namespace

int main() {
    std::printf("Running sequence tracker tests\n");
    std::printf("==============================\n");

    test_basic_sequence();
    test_gap_detection_and_history();
    test_duplicate_and_out_of_order();
    test_gap_then_old_arrival();
    test_multiple_channels();
    test_reset();
    test_reset_all();
    test_sequence_zero_reset();
    test_gap_history_is_bounded();

    std::printf("\nAll tests passed!\n");
    return 0;
}
