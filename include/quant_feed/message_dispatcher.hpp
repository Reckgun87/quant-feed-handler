#pragma once

#include "itch_parser.hpp"
#include "sequence_tracker.hpp"
#include <functional>
#include <vector>
#include <string>
#include <atomic>
#include <thread>

namespace quant_feed {

// High-level feed handler that coordinates:
// UDPReceiver -> ITCHParser -> SequenceTracker -> Application callbacks
// All on a single dedicated thread for deterministic latency

class FeedHandler {
public:
    struct Config {
        // Multicast settings
        std::string multicast_ip = "234.1.1.1";
        uint16_t port = 50001;
        std::string local_ip = "";
        int recv_buffer_size = 8 * 1024 * 1024;
        
        // Processing
        size_t ring_capacity = 65536;
        uint32_t num_sequence_channels = 1;
        bool enable_sequence_tracking = true;
        
        // Symbol filtering
        std::vector<std::string> symbol_filter;
        
        // Thread affinity
        int cpu_core = -1; // -1 = no affinity
    };

    using ParsedMessageCallback = std::function<void(const ParsedMessage&)>;
    using GapCallback = std::function<void(const SequenceGap&)>;
    using StatsCallback = std::function<void(const FeedStats&)>;

    struct FeedStats {
        std::atomic<uint64_t> packets_received{0};
        std::atomic<uint64_t> packets_dropped{0};
        std::atomic<uint64_t> messages_parsed{0};
        std::atomic<uint64_t> parse_errors{0};
        std::atomic<uint64_t> gaps_detected{0};
        std::atomic<uint64_t> callback_errors{0};
        std::atomic<uint64_t> ring_full{0};
        std::atomic<uint64_t> last_packet_ts_ns{0};
    };

    explicit FeedHandler(Config config = {});
    ~FeedHandler();

    FeedHandler(const FeedHandler&) = delete;
    FeedHandler& operator=(const FeedHandler&) = delete;

    // Start the feed handler (spawns processing thread)
    bool start();

    // Stop the feed handler
    void stop();

    // Check if running
    bool running() const noexcept { return running_.load(); }

    // Set callbacks
    void set_message_callback(ParsedMessageCallback cb) { msg_callback_ = std::move(cb); }
    void set_gap_callback(GapCallback cb) { gap_callback_ = std::move(cb); }
    void set_stats_callback(StatsCallback cb, uint64_t interval_ms = 1000) { 
        stats_callback_ = std::move(cb); 
        stats_interval_ms_ = interval_ms;
    }

    // Get current stats
    const FeedStats& stats() const noexcept { return stats_; }

    // Get parser stats
    const ITCHParser::Stats& parser_stats() const noexcept { return parser_.stats(); }

    // Get sequence tracker stats
    const SequenceTracker::Stats& sequence_stats() const noexcept { return tracker_.stats(); }

private:
    void run();
    void process_packets();
    void emit_stats();

    Config config_;
    UDPReceiver receiver_;
    ITCHParser parser_;
    SequenceTracker tracker_;
    
    std::atomic<bool> running_{false};
    std::thread process_thread_;
    
    ParsedMessageCallback msg_callback_;
    GapCallback gap_callback_;
    StatsCallback stats_callback_;
    uint64_t stats_interval_ms_ = 1000;
    
    FeedStats stats_;
    uint64_t last_stats_emit_ = 0;
};

} // namespace quant_feed