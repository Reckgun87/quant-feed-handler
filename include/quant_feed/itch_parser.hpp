#pragma once

#include "itch_messages.hpp"
#include <atomic>
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <vector>

namespace quant_feed {

// Parsed message types for higher-level consumers.
enum class ParsedMessageType : uint8_t {
    AddOrder,
    AddOrderMPID,
    OrderExecuted,
    OrderExecutedWithPrice,
    OrderCancel,
    OrderDelete,
    OrderReplace,
    Trade,
    CrossTrade,
    BrokenTrade,
    SystemEvent,
    StockDirectory,
    NOII,
    RPII
};

// String fields are non-owning views into the packet buffer passed to
// ITCHParser::parse_packet(). They are valid only for the duration of the
// handler call (or until that buffer is overwritten). This keeps parsing
// allocation-free.
struct ParsedAddOrder {
    uint64_t timestamp_ns;
    uint64_t order_ref;
    char side;           // 'B' or 'S'
    uint32_t shares;
    std::string_view symbol;  // Trimmed, no trailing spaces
    uint32_t price_ticks;
};

struct ParsedAddOrderMPID : ParsedAddOrder {
    std::string_view mpid;    // Up to 4 chars, trimmed
};

struct ParsedOrderExecuted {
    uint64_t timestamp_ns;
    uint64_t order_ref;
    uint32_t executed_shares;
    uint64_t match_number;
};

struct ParsedOrderExecutedWithPrice : ParsedOrderExecuted {
    bool printable;
    uint32_t price_ticks;
};

struct ParsedOrderCancel {
    uint64_t timestamp_ns;
    uint64_t order_ref;
    uint32_t cancelled_shares;
};

struct ParsedOrderDelete {
    uint64_t timestamp_ns;
    uint64_t order_ref;
};

struct ParsedOrderReplace {
    uint64_t timestamp_ns;
    uint64_t original_order_ref;
    uint64_t new_order_ref;
    uint32_t shares;
    uint32_t price_ticks;
};

struct ParsedTrade {
    uint64_t timestamp_ns;
    uint64_t order_ref;
    char aggressor_side; // 'B' or 'S'
    uint32_t shares;
    std::string_view symbol;
    uint32_t price_ticks;
    uint64_t match_number;
};

struct ParsedCrossTrade {
    uint64_t timestamp_ns;
    uint32_t shares;
    std::string_view symbol;
    uint32_t price_ticks;
    uint64_t match_number;
    char cross_type;
};

struct ParsedBrokenTrade {
    uint64_t timestamp_ns;
    uint64_t match_number;
};

struct ParsedSystemEvent {
    uint64_t timestamp_ns;
    char event_code;     // 'O','S','Q','M'
};

struct ParsedStockDirectory {
    uint64_t timestamp_ns;
    std::string_view symbol;
    char market_category;
    uint32_t round_lot_size;
};

struct ParsedNOII {
    uint64_t timestamp_ns;
    std::string_view symbol;
    char imbalance_direction; // 'B','S','N','O'
    uint32_t paired_shares;
    uint32_t far_price_ticks;
    uint32_t near_price_ticks;
    uint32_t current_ref_price_ticks;
    char cross_type;
    char price_variation;
};

struct ParsedRPII {
    uint64_t timestamp_ns;
    std::string_view symbol;
    char interest;       // 'B','S','A','N'
    uint32_t shares;
};

// Tagged message. Only the member named by `type` is populated; the other
// members are left default-initialised. Every member is trivially copyable
// (string_views instead of std::string), so copying does not allocate.
struct ParsedMessage {
    ParsedMessageType type = ParsedMessageType::SystemEvent;
    uint64_t timestamp_ns = 0;

    ParsedAddOrder add_order{};
    ParsedAddOrderMPID add_order_mpid{};
    ParsedOrderExecuted order_executed{};
    ParsedOrderExecutedWithPrice order_executed_price{};
    ParsedOrderCancel order_cancel{};
    ParsedOrderDelete order_delete{};
    ParsedOrderReplace order_replace{};
    ParsedTrade trade{};
    ParsedCrossTrade cross_trade{};
    ParsedBrokenTrade broken_trade{};
    ParsedSystemEvent system_event{};
    ParsedStockDirectory stock_directory{};
    ParsedNOII noii{};
    ParsedRPII rpii{};
};

// Parses a packet of length-prefixed messages as produced by this repo's
// message framing (see itch_messages.hpp). Zero-copy: no heap allocation in
// the parse path when no symbol filter is configured; handler receives views
// into `data`.
class ITCHParser {
public:
    using MessageHandler = std::function<void(const ParsedMessage&)>;

    explicit ITCHParser(MessageHandler handler = nullptr);
    ~ITCHParser() = default;

    ITCHParser(const ITCHParser&) = delete;
    ITCHParser& operator=(const ITCHParser&) = delete;

    // Parse a single packet (may contain multiple length-prefixed messages).
    // Returns number of messages delivered to the handler.
    size_t parse_packet(const uint8_t* data, size_t len, uint64_t recv_ts_ns);

    void set_handler(MessageHandler handler) { handler_ = std::move(handler); }

    struct Stats {
        std::atomic<uint64_t> messages_parsed{0};
        std::atomic<uint64_t> bytes_processed{0};
        std::atomic<uint64_t> parse_errors{0};
        std::atomic<uint64_t> unknown_message_types{0};
    };

    const Stats& stats() const noexcept { return stats_; }

    // Symbol filter (only deliver messages whose symbol is in this set).
    void set_symbol_filter(const std::vector<std::string>& symbols);
    void clear_symbol_filter();

private:
    size_t parse_message(const uint8_t* data, size_t len, size_t offset, uint64_t recv_ts_ns);

    size_t parse_add_order(const uint8_t* data, size_t len, size_t offset);
    size_t parse_add_order_mpid(const uint8_t* data, size_t len, size_t offset);
    size_t parse_order_executed(const uint8_t* data, size_t len, size_t offset);
    size_t parse_order_executed_price(const uint8_t* data, size_t len, size_t offset);
    size_t parse_order_cancel(const uint8_t* data, size_t len, size_t offset);
    size_t parse_order_delete(const uint8_t* data, size_t len, size_t offset);
    size_t parse_order_replace(const uint8_t* data, size_t len, size_t offset);
    size_t parse_trade(const uint8_t* data, size_t len, size_t offset);
    size_t parse_cross_trade(const uint8_t* data, size_t len, size_t offset);
    size_t parse_broken_trade(const uint8_t* data, size_t len, size_t offset);
    size_t parse_system_event(const uint8_t* data, size_t len, size_t offset);
    size_t parse_stock_directory(const uint8_t* data, size_t len, size_t offset);
    size_t parse_noii(const uint8_t* data, size_t len, size_t offset);
    size_t parse_rpii(const uint8_t* data, size_t len, size_t offset);

    // Trim trailing spaces/NULs from a fixed-width symbol field.
    static std::string_view trim_field(const char* field, size_t max_len) noexcept;

    // Check if a symbol passes the filter.
    bool check_symbol(std::string_view symbol) const noexcept;

    MessageHandler handler_;
    Stats stats_;
    std::vector<std::string> symbol_filter_;  // sorted
    bool filter_enabled_ = false;
    size_t delivered_count_ = 0;              // per-packet delivered message count
};

}  // namespace quant_feed
