#pragma once

#include "itch_messages.hpp"
#include <cstdint>
#include <functional>
#include <vector>
#include <string>

namespace quant_feed {

// Parsed message types for higher-level consumers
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
    StockDirectory
};

struct ParsedAddOrder {
    uint64_t timestamp_ns;
    uint64_t order_ref;
    char side;           // 'B' or 'S'
    uint32_t shares;
    std::string symbol;  // Null-terminated, trimmed
    uint32_t price_ticks;
};

struct ParsedAddOrderMPID : ParsedAddOrder {
    std::string mpid;    // 4-char MPID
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
    std::string symbol;
    uint32_t price_ticks;
    uint64_t match_number;
};

struct ParsedCrossTrade {
    uint64_t timestamp_ns;
    uint32_t shares;
    std::string symbol;
    uint32_t price_ticks;
    uint64_t match_number;
    char cross_type;
};

struct ParsedSystemEvent {
    uint64_t timestamp_ns;
    char event_code;     // 'O','S','Q','M'
};

struct ParsedStockDirectory {
    uint64_t timestamp_ns;
    std::string symbol;
    char market_category;
    uint32_t round_lot_size;
    // ... other fields as needed
};

// Variant-like union for all parsed messages
// Uses tagged union pattern for performance
struct ParsedMessage {
    ParsedMessageType type;
    uint64_t timestamp_ns;
    
    union {
        ParsedAddOrder add_order;
        ParsedAddOrderMPID add_order_mpid;
        ParsedOrderExecuted order_executed;
        ParsedOrderExecutedWithPrice order_executed_price;
        ParsedOrderCancel order_cancel;
        ParsedOrderDelete order_delete;
        ParsedOrderReplace order_replace;
        ParsedTrade trade;
        ParsedCrossTrade cross_trade;
        ParsedSystemEvent system_event;
        ParsedStockDirectory stock_directory;
    };

    ParsedMessage() noexcept = default;
    ~ParsedMessage() = default;
    
    // Non-copyable due to string members in union
    ParsedMessage(const ParsedMessage&) = delete;
    ParsedMessage& operator=(const ParsedMessage&) = delete;
    ParsedMessage(ParsedMessage&&) noexcept = default;
    ParsedMessage& operator=(ParsedMessage&&) noexcept = default;
};

// ITCH 5.0 Parser - Zero-copy, single-pass
// Parses raw multicast packets into structured messages
class ITCHParser {
public:
    using MessageHandler = std::function<void(const ParsedMessage&)>;

    explicit ITCHParser(MessageHandler handler = nullptr);
    ~ITCHParser() = default;

    ITCHParser(const ITCHParser&) = delete;
    ITCHParser& operator=(const ITCHParser&) = delete;
    ITCHParser(ITCHParser&&) = default;
    ITCHParser& operator=(ITCHParser&&) = default;

    // Parse a single UDP packet (may contain multiple ITCH messages)
    // Returns number of messages parsed
    size_t parse_packet(const uint8_t* data, size_t len, uint64_t recv_ts_ns);

    // Set message handler
    void set_handler(MessageHandler handler) { handler_ = std::move(handler); }

    // Statistics
    struct Stats {
        std::atomic<uint64_t> messages_parsed{0};
        std::atomic<uint64_t> bytes_processed{0};
        std::atomic<uint64_t> parse_errors{0};
        std::atomic<uint64_t> unknown_message_types{0};
    };
    
    const Stats& stats() const noexcept { return stats_; }

    // Symbol filter (only parse messages for these symbols)
    void set_symbol_filter(const std::vector<std::string>& symbols);
    void clear_symbol_filter();

private:
    // Parse single ITCH message at offset
    // Returns bytes consumed, or 0 if incomplete/invalid
    size_t parse_message(const uint8_t* data, size_t len, size_t offset, uint64_t recv_ts_ns);

    // Helpers for each message type
    size_t parse_add_order(const uint8_t* data, size_t len, size_t offset, uint64_t ts);
    size_t parse_add_order_mpid(const uint8_t* data, size_t len, size_t offset, uint64_t ts);
    size_t parse_order_executed(const uint8_t* data, size_t len, size_t offset, uint64_t ts);
    size_t parse_order_executed_price(const uint8_t* data, size_t len, size_t offset, uint64_t ts);
    size_t parse_order_cancel(const uint8_t* data, size_t len, size_t offset, uint64_t ts);
    size_t parse_order_delete(const uint8_t* data, size_t len, size_t offset, uint64_t ts);
    size_t parse_order_replace(const uint8_t* data, size_t len, size_t offset, uint64_t ts);
    size_t parse_trade(const uint8_t* data, size_t len, size_t offset, uint64_t ts);
    size_t parse_cross_trade(const uint8_t* data, size_t len, size_t offset, uint64_t ts);
    size_t parse_broken_trade(const uint8_t* data, size_t len, size_t offset, uint64_t ts);
    size_t parse_system_event(const uint8_t* data, size_t len, size_t offset, uint64_t ts);
    size_t parse_stock_directory(const uint8_t* data, size_t len, size_t offset, uint64_t ts);

    // Extract null-padded stock symbol
    std::string extract_symbol(const char* stock, size_t max_len = 8) const;

    // Check if symbol passes filter
    bool check_symbol(const std::string& symbol) const;

    MessageHandler handler_;
    Stats stats_;
    std::vector<std::string> symbol_filter_;
    bool filter_enabled_ = false;
};

} // namespace quant_feed