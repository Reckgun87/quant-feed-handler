#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <mutex>
#include <vector>

namespace quant_feed {

// Tracks per-channel sequence numbers (as carried by Nasdaq ITCH / MoldUDP64
// packets) and reports gaps, duplicates and out-of-order arrivals.
//
// Standalone utility: callers pass the sequence number they extract from the
// feed framing. The UDPReceiver/FeedHandler in this repo use a simplified
// packet format with no sequence field, so the tracker is not wired into them.
// Thread-safe for concurrent process() calls from multiple channels.
struct SequenceGap {
    uint32_t channel_id;
    uint64_t expected_seq;
    uint64_t received_seq;
    uint64_t gap_size;
    uint64_t timestamp_ns;
};

class SequenceTracker {
public:
    using GapCallback = std::function<void(const SequenceGap&)>;

    explicit SequenceTracker(uint32_t num_channels = 1);
    ~SequenceTracker() = default;

    SequenceTracker(const SequenceTracker&) = delete;
    SequenceTracker& operator=(const SequenceTracker&) = delete;
    SequenceTracker(SequenceTracker&&) = delete;
    SequenceTracker& operator=(SequenceTracker&&) = delete;

    // Process a message with sequence number.
    // Returns true if sequence is valid (including gaps, which are reported
    // via callback and get_gaps()), false for duplicates, out-of-order or
    // out-of-range channel ids.
    bool process(uint32_t channel_id, uint64_t sequence, uint64_t timestamp_ns);

    uint64_t expected_sequence(uint32_t channel_id) const;
    uint64_t last_sequence(uint32_t channel_id) const;

    void set_gap_callback(GapCallback cb);

    void reset_channel(uint32_t channel_id);
    void reset_all();

    struct Stats {
        std::atomic<uint64_t> total_messages{0};
        std::atomic<uint64_t> gaps_detected{0};
        std::atomic<uint64_t> total_gap_size{0};
        std::atomic<uint64_t> out_of_order{0};
        std::atomic<uint64_t> duplicates{0};
    };

    const Stats& stats() const noexcept { return stats_; }

    // Recorded gap history. Memory is bounded to the most recent
    // kMaxRecordedGaps gaps; reset_*() clears it.
    static constexpr size_t kMaxRecordedGaps = 4096;
    std::vector<SequenceGap> get_gaps() const;

private:
    struct ChannelState {
        std::atomic<uint64_t> expected_seq{1};
        std::atomic<uint64_t> last_seq{0};
        std::atomic<uint64_t> gaps{0};
        std::atomic<uint64_t> gap_bytes{0};
        std::atomic<uint64_t> ooo{0};
        std::atomic<uint64_t> dupes{0};
    };

    // Serialises the read-modify-write of a channel's expected/last sequence
    // so concurrent callers cannot both accept the same or reordered values.
    mutable std::mutex mutex_;
    std::vector<ChannelState> channels_;
    GapCallback gap_callback_;
    std::vector<SequenceGap> recorded_gaps_;
    Stats stats_;
};

}  // namespace quant_feed
