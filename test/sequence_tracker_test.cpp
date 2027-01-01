#include "quant_feed/sequence_tracker.hpp"
#include <cassert>
#include <iostream>
#include <vector>

using namespace quant_feed;

void test_basic_sequence() {
    std::cout << "test_basic_sequence... ";
    SequenceTracker tracker(1);
    
    assert(tracker.process(0, 1, 1000));
    assert(tracker.process(0, 2, 2000));
    assert(tracker.process(0, 3, 3000));
    assert(tracker.expected_sequence(0) == 4);
    assert(tracker.last_sequence(0) == 3);
    assert(tracker.stats().total_messages.load() == 3);
    assert(tracker.stats().gaps_detected.load() == 0);
    
    std::cout << "PASS\n";
}

void test_gap_detection() {
    std::cout << "test_gap_detection... ";
    SequenceTracker tracker(1);
    std::vector<SequenceGap> gaps;
    tracker.set_gap_callback([&](const SequenceGap& g) { gaps.push_back(g); });
    
    assert(tracker.process(0, 1, 1000));
    assert(tracker.process(0, 100, 2000)); // Gap of 99
    
    assert(gaps.size() == 1);
    assert(gaps[0].channel_id == 0);
    assert(gaps[0].expected_seq == 2);
    assert(gaps[0].received_seq == 100);
    assert(gaps[0].gap_size == 98);
    assert(tracker.stats().gaps_detected.load() == 1);
    assert(tracker.stats().total_gap_size.load() == 98);
    
    std::cout << "PASS\n";
}

void test_duplicate_detection() {
    std::cout << "test_duplicate_detection... ";
    SequenceTracker tracker(1);
    
    assert(tracker.process(0, 1, 1000));
    assert(tracker.process(0, 2, 2000));
    assert(!tracker.process(0, 2, 3000)); // Duplicate
    assert(!tracker.process(0, 1, 4000)); // Duplicate
    
    assert(tracker.stats().duplicates.load() == 2);
    assert(tracker.expected_sequence(0) == 3);
    
    std::cout << "PASS\n";
}

void test_out_of_order() {
    std::cout << "test_out_of_order... ";
    SequenceTracker tracker(1);
    
    assert(tracker.process(0, 1, 1000));
    assert(tracker.process(0, 3, 2000)); // Skip 2
    assert(!tracker.process(0, 2, 3000)); // Out of order (already past)
    
    assert(tracker.stats().out_of_order.load() == 1);
    assert(tracker.expected_sequence(0) == 4);
    
    std::cout << "PASS\n";
}

void test_multiple_channels() {
    std::cout << "test_multiple_channels... ";
    SequenceTracker tracker(3);
    
    tracker.process(0, 1, 1000);
    tracker.process(1, 1, 1000);
    tracker.process(2, 1, 1000);
    
    tracker.process(0, 2, 2000);
    tracker.process(1, 3, 2000); // Gap on channel 1
    tracker.process(2, 2, 2000);
    
    assert(tracker.expected_sequence(0) == 3);
    assert(tracker.expected_sequence(1) == 4);
    assert(tracker.expected_sequence(2) == 3);
    assert(tracker.stats().gaps_detected.load() == 1);
    
    std::cout << "PASS\n";
}

void test_reset() {
    std::cout << "test_reset... ";
    SequenceTracker tracker(1);
    
    tracker.process(0, 100, 1000);
    tracker.process(0, 101, 2000);
    assert(tracker.expected_sequence(0) == 102);
    
    tracker.reset_channel(0);
    assert(tracker.expected_sequence(0) == 1);
    assert(tracker.last_sequence(0) == 0);
    
    tracker.process(0, 1, 3000);
    assert(tracker.expected_sequence(0) == 2);
    
    std::cout << "PASS\n";
}

void test_reset_all() {
    std::cout << "test_reset_all... ";
    SequenceTracker tracker(3);
    
    tracker.process(0, 10, 1000);
    tracker.process(1, 20, 1000);
    tracker.process(2, 30, 1000);
    
    tracker.reset_all();
    
    assert(tracker.expected_sequence(0) == 1);
    assert(tracker.expected_sequence(1) == 1);
    assert(tracker.expected_sequence(2) == 1);
    
    std::cout << "PASS\n";
}

void test_sequence_zero_reset() {
    std::cout << "test_sequence_zero_reset... ";
    SequenceTracker tracker(1);
    
    tracker.process(0, 1, 1000);
    tracker.process(0, 2, 2000);
    assert(tracker.expected_sequence(0) == 3);
    
    // Sequence 0 triggers reset
    assert(tracker.process(0, 0, 3000));
    assert(tracker.expected_sequence(0) == 1);
    assert(tracker.last_sequence(0) == 0);
    
    std::cout << "PASS\n";
}

int main() {
    std::cout << "Running Sequence Tracker Tests\n";
    std::cout << "==============================\n";
    
    test_basic_sequence();
    test_gap_detection();
    test_duplicate_detection();
    test_out_of_order();
    test_multiple_channels();
    test_reset();
    test_reset_all();
    test_sequence_zero_reset();
    
    std::cout << "\nAll tests passed!\n";
    return 0;
}