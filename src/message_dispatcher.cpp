#include "quant_feed/message_dispatcher.hpp"

#include <chrono>

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#endif

namespace quant_feed {

FeedHandler::FeedHandler(Config config)
    : config_(std::move(config)),
      receiver_(UDPReceiver::MulticastConfig{
                    .multicast_ip = config_.multicast_ip,
                    .port = config_.port,
                    .local_ip = config_.local_ip,
                    .recv_buffer_size = config_.recv_buffer_size,
                    .reuse_port = true,
                    .busy_poll = config_.busy_poll,
                },
                config_.ring_capacity),
      parser_([this](const ParsedMessage& msg) { on_parsed_message(msg); }) {
    if (!config_.symbol_filter.empty()) {
        parser_.set_symbol_filter(config_.symbol_filter);
    }
}

FeedHandler::~FeedHandler() {
    stop();
}

bool FeedHandler::start() {
    if (running_.load()) return true;
    if (process_thread_.joinable()) {
        process_thread_.join();
    }
    if (!receiver_.start()) {
        return false;
    }

    running_.store(true);
    try {
        process_thread_ = std::thread(&FeedHandler::run, this);
    } catch (...) {
        running_.store(false);
        receiver_.stop();
        return false;
    }

#if defined(__linux__)
    if (config_.cpu_core >= 0) {
        cpu_set_t cpuset;
        CPU_ZERO(&cpuset);
        CPU_SET(config_.cpu_core, &cpuset);
        (void)pthread_setaffinity_np(process_thread_.native_handle(),
                                     sizeof(cpu_set_t), &cpuset);
    }
    pthread_setname_np(process_thread_.native_handle(), "feed-handler");
#endif
    return true;
}

void FeedHandler::stop() {
    running_.store(false);
    receiver_.stop();
    if (process_thread_.joinable()) {
        process_thread_.join();
    }
}

void FeedHandler::run() {
    auto last_stats = std::chrono::steady_clock::now();

    while (running_.load(std::memory_order_relaxed)) {
        process_packets();

        const auto now = std::chrono::steady_clock::now();
        const auto elapsed =
            std::chrono::duration_cast<std::chrono::milliseconds>(now - last_stats).count();
        if (elapsed >= static_cast<int64_t>(stats_interval_ms_)) {
            emit_stats();
            last_stats = now;
        }

        // Nothing left to pop: yield so an idle feed does not burn a core.
        std::this_thread::yield();
    }
}

void FeedHandler::process_packets() {
    UDPPacket packet;
    while (receiver_.ring().try_pop(packet)) {
        stats_.packets_received.fetch_add(1, std::memory_order_relaxed);
        stats_.last_packet_ts_ns.store(packet.recv_timestamp_ns, std::memory_order_relaxed);

        const size_t parsed = parser_.parse_packet(packet.data, packet.len,
                                                   packet.recv_timestamp_ns);
        stats_.messages_parsed.fetch_add(parsed, std::memory_order_relaxed);

        const uint64_t errors =
            parser_.stats().parse_errors.load(std::memory_order_relaxed);
        if (errors > last_parser_errors_) {
            stats_.parse_errors.fetch_add(errors - last_parser_errors_,
                                          std::memory_order_relaxed);
            last_parser_errors_ = errors;
        }
    }
    stats_.packets_dropped.store(receiver_.stats().packets_dropped.load(
                                     std::memory_order_relaxed),
                                 std::memory_order_relaxed);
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

void FeedHandler::emit_stats() {
    if (stats_callback_) {
        try {
            stats_callback_(stats_);
        } catch (...) {
            stats_.callback_errors.fetch_add(1, std::memory_order_relaxed);
        }
    }
}

}  // namespace quant_feed
