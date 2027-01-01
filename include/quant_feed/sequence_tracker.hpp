#pragma once

#include <cstdint>
#include <atomic>
#include <vector>
#include <string>
#include <functional>

namespace quant_feed {

// Tracks sequence numbers per channel to detect gaps
// Used for ITCH 5.0 and other sequenced multicast feeds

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
    SequenceTracker(SequenceTracker&&) = default;
    SequenceTracker& operator=(SequenceTracker&&) = default;

    // Process a message with sequence number
    // Returns true if sequence is valid, false if gap detected
    bool process(uint32_t channel_id, uint64_t sequence, uint64_t timestamp_ns);

    // Get current expected sequence for a channel
    uint64_t expected_sequence(uint32_t channel_id) const;

    // Get last seen sequence for a channel
    uint64_t last_sequence(uint32_t channel_id) const;

    // Set gap callback
    void set_gap_callback(GapCallback cb) { gap_callback_ = std::move(cb); }

    // Reset channel (e.g., on feed restart)
    void reset_channel(uint32_t channel_id);

    // Reset all channels
    void reset_all();

    // Statistics
    struct Stats {
        std::atomic<uint64_t> total_messages{0};
        std::atomic<uint64_t> gaps_detected{0};
        std::atomic<uint64_t> total_gap_size{0};
        std::atomic<uint64_t> out_of_order{0};
        std::atomic<uint64_t> duplicates{0};
    };

    const Stats& stats() const noexcept { return stats_; }

    // Get all recorded gaps (for analysis)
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

    std::vector<ChannelState> channels_;
    GapCallback gap_callback_;
    Stats stats_;
};

// Multi-channel sequence tracker with per-channel buffering
// for handling out-of-order delivery within a small window
class BufferedSequenceTracker {
public:
    struct Config {
        uint32_t num_channels = 1;
        size_t reorder_buffer_size = 1024; // Max messages to buffer per channel
        uint64_t max_reorder_window_ns = 1'000'000; // 1ms max hold
    };

    explicit BufferedSequenceTracker(Config config = {});
    ~BufferedSequenceTracker() = default;

    BufferedSequenceTracker(const BufferedSequenceTracker&) = delete;
    BufferedSequenceTracker& operator=(const BufferedSequenceTracker&) = delete;

    // Process message, returns vector of in-order messages ready for delivery
    template<typename Message>
    std::vector<Message> process(uint32_t channel_id, Message&& msg, uint64_t sequence, uint64_t timestamp_ns);

    // Flush buffered messages (call periodically or on timeout)
    template<typename Message>
    std::vector<Message> flush(uint32_t channel_id, uint64_t current_time_ns);

    const SequenceTracker::Stats& stats() const noexcept { return tracker_.stats(); }

private:
    struct BufferedMsg {
        uint64_t sequence;
        uint64_t timestamp_ns;
        std::vector<uint8_t> data; // Serialized message
    };

    Config config_;
    SequenceTracker tracker_;
    std::vector<std::vector<BufferedMsg>> buffers_; // Per-channel
};

} // namespace quant_feed