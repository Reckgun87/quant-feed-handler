#include "quant_feed/sequence_tracker.hpp"

#include <algorithm>
#include <optional>

namespace quant_feed {

SequenceTracker::SequenceTracker(uint32_t num_channels)
    : channels_(num_channels) {}

bool SequenceTracker::process(uint32_t channel_id, uint64_t sequence,
                              uint64_t timestamp_ns) {
    if (channel_id >= channels_.size()) {
        return false;
    }

    auto& ch = channels_[channel_id];
    stats_.total_messages.fetch_add(1, std::memory_order_relaxed);

    std::optional<SequenceGap> gap_info;
    GapCallback callback_copy;
    {
        std::lock_guard<std::mutex> lock(mutex_);

        const uint64_t expected = ch.expected_seq.load(std::memory_order_relaxed);
        const uint64_t last = ch.last_seq.load(std::memory_order_relaxed);

        if (sequence == 0) {
            // Sequence 0 means feed reset.
            ch.expected_seq.store(1, std::memory_order_relaxed);
            ch.last_seq.store(0, std::memory_order_relaxed);
            return true;
        }

        if (sequence < expected) {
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
            const uint64_t gap = sequence - expected;
            ch.gaps.fetch_add(1, std::memory_order_relaxed);
            ch.gap_bytes.fetch_add(gap, std::memory_order_relaxed);
            stats_.gaps_detected.fetch_add(1, std::memory_order_relaxed);
            stats_.total_gap_size.fetch_add(gap, std::memory_order_relaxed);

            gap_info = SequenceGap{channel_id, expected, sequence, gap, timestamp_ns};
            recorded_gaps_.push_back(*gap_info);
            if (recorded_gaps_.size() > kMaxRecordedGaps) {
                recorded_gaps_.erase(recorded_gaps_.begin());
            }
            callback_copy = gap_callback_;
        }

        ch.expected_seq.store(sequence + 1, std::memory_order_relaxed);
        ch.last_seq.store(sequence, std::memory_order_relaxed);
    }

    // Invoke user callback outside the lock so it can safely query the tracker.
    if (gap_info && callback_copy) {
        callback_copy(*gap_info);
    }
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

void SequenceTracker::set_gap_callback(GapCallback cb) {
    std::lock_guard<std::mutex> lock(mutex_);
    gap_callback_ = std::move(cb);
}

void SequenceTracker::reset_channel(uint32_t channel_id) {
    if (channel_id >= channels_.size()) return;
    std::lock_guard<std::mutex> lock(mutex_);
    auto& ch = channels_[channel_id];
    ch.expected_seq.store(1, std::memory_order_relaxed);
    ch.last_seq.store(0, std::memory_order_relaxed);
    ch.gaps.store(0, std::memory_order_relaxed);
    ch.gap_bytes.store(0, std::memory_order_relaxed);
    ch.ooo.store(0, std::memory_order_relaxed);
    ch.dupes.store(0, std::memory_order_relaxed);
    recorded_gaps_.erase(
        std::remove_if(recorded_gaps_.begin(), recorded_gaps_.end(),
                       [channel_id](const SequenceGap& g) {
                           return g.channel_id == channel_id;
                       }),
        recorded_gaps_.end());
}

void SequenceTracker::reset_all() {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto& ch : channels_) {
        ch.expected_seq.store(1, std::memory_order_relaxed);
        ch.last_seq.store(0, std::memory_order_relaxed);
        ch.gaps.store(0, std::memory_order_relaxed);
        ch.gap_bytes.store(0, std::memory_order_relaxed);
        ch.ooo.store(0, std::memory_order_relaxed);
        ch.dupes.store(0, std::memory_order_relaxed);
    }
    recorded_gaps_.clear();
}

std::vector<SequenceGap> SequenceTracker::get_gaps() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return recorded_gaps_;
}

}  // namespace quant_feed
