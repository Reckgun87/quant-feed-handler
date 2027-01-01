#pragma once

#include "itch_parser.hpp"
#include "udp_receiver.hpp"

#include <atomic>
#include <cstdint>
#include <functional>
#include <string>
#include <thread>
#include <vector>

namespace quant_feed {

// Coordinates UDPReceiver -> ITCHParser -> application callback on a
// dedicated thread. Linux/POSIX only (depends on UDPReceiver).
//
// Threading: the network thread fills the receiver's SPSC ring; the processing
// thread pops packets, parses them and invokes the message callback on that
// same processing thread. Callbacks must not block.
class FeedHandler {
public:
    struct Config {
        std::string multicast_ip = "234.1.1.1";
        uint16_t port = 50001;
        std::string local_ip = "";
        int recv_buffer_size = 8 * 1024 * 1024;
        bool busy_poll = true;

        // Number of packets the SPSC ring can hold (rounded up to a power of
        // two). Each slot is ~2 KB, so 8192 slots is ~17 MB.
        size_t ring_capacity = 8192;

        // Symbol filtering; empty means deliver all symbols.
        std::vector<std::string> symbol_filter;

        // Processor thread affinity; -1 = no affinity (Linux only).
        int cpu_core = -1;
    };

    struct FeedStats {
        std::atomic<uint64_t> packets_received{0};
        std::atomic<uint64_t> packets_dropped{0};
        std::atomic<uint64_t> messages_parsed{0};
        std::atomic<uint64_t> parse_errors{0};
        std::atomic<uint64_t> callback_errors{0};
        std::atomic<uint64_t> last_packet_ts_ns{0};
    };

    using ParsedMessageCallback = std::function<void(const ParsedMessage&)>;
    using StatsCallback = std::function<void(const FeedStats&)>;

    FeedHandler() : FeedHandler(Config{}) {}
    explicit FeedHandler(Config config);
    ~FeedHandler();

    FeedHandler(const FeedHandler&) = delete;
    FeedHandler& operator=(const FeedHandler&) = delete;

    // Binds/joins the multicast group and spawns the processing thread.
    // Returns false if the socket cannot be set up.
    bool start();
    void stop();
    bool running() const noexcept { return running_.load(); }

    void set_message_callback(ParsedMessageCallback cb) { msg_callback_ = std::move(cb); }
    void set_stats_callback(StatsCallback cb, uint64_t interval_ms = 1000) {
        stats_callback_ = std::move(cb);
        stats_interval_ms_ = interval_ms;
    }

    // Counters updated by the processing thread. Callbacks are copied into
    // the parser/receiver at construction/start; set them before start().
    const FeedStats& stats() const noexcept { return stats_; }
    const ITCHParser::Stats& parser_stats() const noexcept { return parser_.stats(); }

private:
    void run();
    void process_packets();
    void emit_stats();
    void on_parsed_message(const ParsedMessage& msg);

    Config config_;
    UDPReceiver receiver_;
    ITCHParser parser_;

    std::atomic<bool> running_{false};
    std::thread process_thread_;

    ParsedMessageCallback msg_callback_;
    StatsCallback stats_callback_;
    uint64_t stats_interval_ms_ = 1000;

    FeedStats stats_;
    uint64_t last_parser_errors_ = 0;
};

}  // namespace quant_feed
