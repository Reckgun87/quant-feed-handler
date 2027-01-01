#include "quant_feed/sequence_tracker.hpp"
#include <algorithm>

namespace quant_feed {

SequenceTracker::SequenceTracker(uint32_t num_channels)
    : channels_(num_channels) {}

bool SequenceTracker::process(uint32_t channel_id, uint64_t sequence, uint64_t timestamp_ns) {
    if (channel_id >= channels_.size()) {
        return false;
    }
    
    auto& ch = channels_[channel_id];
    stats_.total_messages.fetch_add(1, std::memory_order_relaxed);
    
    uint64_t expected = ch.expected_seq.load(std::memory_order_relaxed);
    uint64_t last = ch.last_seq.load(std::memory_order_relaxed);
    
    if (sequence == 0) {
        // Special case: sequence 0 means reset
        ch.expected_seq.store(1, std::memory_order_relaxed);
        ch.last_seq.store(0, std::memory_order_relaxed);
        return true;
    }
    
    if (sequence < expected) {
        // Duplicate or out-of-order
        if (sequence == last) {
            ch.dupes.fetch_add(1, std::memory_order_relaxed);
            stats_.duplicates.fetch_add(1, std::memory_order_relaxed);
        } else {
            ch.ooo.fetch_add(1, std::memory_order_relaxed);
            stats_.out_of_order.fetch_add(1, std::memory_order_relaxed);
        }
        return false;
    }
    
    if (sequence > expected) {
        // Gap detected
        uint64_t gap = sequence - expected;
        ch.gaps.fetch_add(1, std::memory_order_relaxed);
        ch.gap_bytes.fetch_add(gap, std::memory_order_relaxed);
        stats_.gaps_detected.fetch_add(1, std::memory_order_relaxed);
        stats_.total_gap_size.fetch_add(gap, std::memory_order_relaxed);
        
        if (gap_callback_) {
            SequenceGap gap_info;
            gap_info.channel_id = channel_id;
            gap_info.expected_seq = expected;
            gap_info.received_seq = sequence;
            gap_info.gap_size = gap;
            gap_info.timestamp_ns = timestamp_ns;
            gap_callback_(gap_info);
        }
    }
    
    // Update state
    ch.expected_seq.store(sequence + 1, std::memory_order_relaxed);
    ch.last_seq.store(sequence, std::memory_order_relaxed);
    
    return true;
}

uint64_t SequenceTracker::expected_sequence(uint32_t channel_id) const {
    if (channel_id >= channels_.size()) return 0;
    return channels_[channel_id].expected_seq.load(std::memory_order_relaxed);
}

uint64_t SequenceTracker::last_sequence(uint32_t channel_id) const {
    if (channel_id >= channels_.size()) return 0;
    return channels_[channel_id].last_seq.load(std::memory_order_relaxed);
}

void SequenceTracker::reset_channel(uint32_t channel_id) {
    if (channel_id >= channels_.size()) return;
    auto& ch = channels_[channel_id];
    ch.expected_seq.store(1, std::memory_order_relaxed);
    ch.last_seq.store(0, std::memory_order_relaxed);
    ch.gaps.store(0, std::memory_order_relaxed);
    ch.gap_bytes.store(0, std::memory_order_relaxed);
    ch.ooo.store(0, std::memory_order_relaxed);
    ch.dupes.store(0, std::memory_order_relaxed);
}

void SequenceTracker::reset_all() {
    for (auto& ch : channels_) {
        ch.expected_seq.store(1, std::memory_order_relaxed);
        ch.last_seq.store(0, std::memory_order_relaxed);
    }
}

std::vector<SequenceGap> SequenceTracker::get_gaps() const {
    // This would require storing gap history
    // For now return empty - implement if needed
    return {};
}

} // namespace quant_feed