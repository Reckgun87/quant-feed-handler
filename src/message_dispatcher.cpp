#include "quant_feed/message_dispatcher.hpp"
#include <chrono>
#include <thread>
#include <pthread.h>

namespace quant_feed {

FeedHandler::FeedHandler(Config config)
    : config_(std::move(config)),
      receiver_(UDPReceiver::MulticastConfig{
          .multicast_ip = config_.multicast_ip,
          .port = config_.port,
          .local_ip = config_.local_ip,
          .recv_buffer_size = config_.recv_buffer_size,
      }, config_.ring_capacity),
      parser_([this](const ParsedMessage& msg) { on_parsed_message(msg); }),
      tracker_(config_.num_sequence_channels) {
    
    if (config_.enable_sequence_tracking) {
        tracker_.set_gap_callback([this](const SequenceGap& gap) { on_gap(gap); });
    }
    
    if (!config_.symbol_filter.empty()) {
        parser_.set_symbol_filter(config_.symbol_filter);
    }
}

FeedHandler::~FeedHandler() {
    stop();
}

bool FeedHandler::start() {
    if (running_.load()) return true;
    
    if (!receiver_.start()) {
        return false;
    }
    
    running_.store(true);
    process_thread_ = std::thread(&FeedHandler::run, this);
    
    // Set thread affinity if configured
    if (config_.cpu_core >= 0) {
        cpu_set_t cpuset;
        CPU_ZERO(&cpuset);
        CPU_SET(config_.cpu_core, &cpuset);
        pthread_setaffinity_np(process_thread_.native_handle(), sizeof(cpu_set_t), &cpuset);
    }
    
    // Set thread name
    #ifdef __linux__
    pthread_setname_np(process_thread_.native_handle(), "feed-handler");
    #endif
    
    return true;
}

void FeedHandler::stop() {
    if (!running_.load()) return;
    
    running_.store(false);
    receiver_.stop();
    
    if (process_thread_.joinable()) {
        process_thread_.join();
    }
}

void FeedHandler::run() {
    auto last_stats = std::chrono::steady_clock::now();
    
    while (running_.load()) {
        process_packets();
        
        // Emit stats periodically
        auto now = std::chrono::steady_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - last_stats).count();
        if (elapsed >= static_cast<int64_t>(stats_interval_ms_)) {
            emit_stats();
            last_stats = now;
        }
        
        // Small yield to prevent busy-spinning when no data
        std::this_thread::yield();
    }
}

void FeedHandler::process_packets() {
    UDPPacket packet;
    while (receiver_.ring().try_pop(packet)) {
        stats_.packets_received.fetch_add(1, std::memory_order_relaxed);
        stats_.last_packet_ts_ns.store(packet.recv_timestamp_ns, std::memory_order_relaxed);
        
        // Parse packet
        size_t parsed = parser_.parse_packet(packet.data, packet.len, packet.recv_timestamp_ns);
        stats_.messages_parsed.fetch_add(parsed, std::memory_order_relaxed);
        stats_.parse_errors.fetch_add(parser_.stats().parse_errors.load(), std::memory_order_relaxed);
        
        // Sequence tracking (if enabled)
        if (config_.enable_sequence_tracking) {
            // For ITCH, sequence is per-message in the packet
            // This is simplified - real implementation would track per-channel
        }
    }
}

void FeedHandler::on_parsed_message(const ParsedMessage& msg) {
    if (msg_callback_) {
        try {
            msg_callback_(msg);
        } catch (...) {
            stats_.callback_errors.fetch_add(1, std::memory_order_relaxed);
        }
    }
}

void FeedHandler::on_gap(const SequenceGap& gap) {
    stats_.gaps_detected.fetch_add(1, std::memory_order_relaxed);
    if (gap_callback_) {
        try {
            gap_callback_(gap);
        } catch (...) {
            stats_.callback_errors.fetch_add(1, std::memory_order_relaxed);
        }
    }
}

void FeedHandler::emit_stats() {
    if (stats_callback_) {
        try {
            stats_callback_(stats_);
        } catch (...) {
            stats_.callback_errors.fetch_add(1, std::memory_order_relaxed);
        }
    }
}

} // namespace quant_feed