#pragma once

#include <cstdint>
#include <cstddef>

namespace quant_feed {

// NASDAQ ITCH 5.0 message types
enum class ITCHMessageType : uint8_t {
    SystemEvent = 'S',
    StockDirectory = 'R',
    StockTradingAction = 'H',
    RegSHORestriction = 'Y',
    MarketParticipantPosition = 'L',
    MWCBDeclineLevel = 'V',
    MWCBStatus = 'W',
    IPOQuotingPeriod = 'K',
    LULDAuctionCollar = 'J',
    OperationalHalt = 'h',
    AddOrder = 'A',
    AddOrderMPID = 'F',
    OrderExecuted = 'E',
    OrderExecutedWithPrice = 'C',
    OrderCancel = 'X',
    OrderDelete = 'D',
    OrderReplace = 'U',
    Trade = 'P',
    CrossTrade = 'Q',
    BrokenTrade = 'B',
    NOII = 'I',
    RPII = 'N'
};

// Packed message structs using the ITCH 5.0 message types and field set.
//
// NOTE: this is a simplified framing, NOT the real Nasdaq ITCH 5.0 wire
// format. Real ITCH messages are framed in MoldUDP64 and carry a stock locate
// and tracking number after the type byte and a 6-byte timestamp; these
// structs omit those fields and use an 8-byte timestamp. Packets produced by
// this repo's tests/benchmarks are self-consistent with these structs only.
// All fields are big-endian on the wire.

#pragma pack(push, 1)

struct ITCHHeader {
    uint16_t length;      // Message length (excludes this field)
    uint8_t  type;        // Message type
};

struct SystemEventMessage {
    ITCHHeader header;
    uint64_t timestamp;   // Nanoseconds since midnight
    char event_code;      // 'O'=Start, 'S'=End, 'Q'=Quote, 'M'=Trade
};

struct StockDirectoryMessage {
    ITCHHeader header;
    uint64_t timestamp;
    char stock[8];        // Right-padded with spaces
    char market_category; // 'Q','G','S','Z'
    char financial_status; // 'D','E','Q','S','G','H','J','K','L','M','N','O','P','R','S','T','U','V','W','X','Y','Z'
    uint32_t round_lot_size;
    char round_lots_only;
    char issue_classification[2];
    char issue_sub_type[2];
    char authenticity;    // 'P'=Production, 'T'=Test
    char short_sale_threshold;
    char ipo_flag;
    char luld_ref_price_tier;
    char etp_flag;
    uint32_t ipo_shares;
    char luld_flag;
    char market_maker_mode[4];
    char ew_flag;
    char inverse_indicator;
};

struct AddOrderMessage {
    ITCHHeader header;
    uint64_t timestamp;
    uint64_t order_ref;   // Unique order reference
    char side;            // 'B'=Buy, 'S'=Sell
    uint32_t shares;
    char stock[8];
    uint32_t price;       // Fixed point 4 decimals (e.g., 100000 = 10.0000)
};

struct AddOrderMPIDMessage {
    ITCHHeader header;
    uint64_t timestamp;
    uint64_t order_ref;
    char side;
    uint32_t shares;
    char stock[8];
    uint32_t price;
    char mpid[4];         // Market participant ID
};

struct OrderExecutedMessage {
    ITCHHeader header;
    uint64_t timestamp;
    uint64_t order_ref;
    uint32_t executed_shares;
    uint64_t match_number;
};

struct OrderExecutedWithPriceMessage {
    ITCHHeader header;
    uint64_t timestamp;
    uint64_t order_ref;
    uint32_t executed_shares;
    uint64_t match_number;
    char printable;       // 'Y' or 'N'
    uint32_t price;       // Execution price (0 if printable='N')
};

struct OrderCancelMessage {
    ITCHHeader header;
    uint64_t timestamp;
    uint64_t order_ref;
    uint32_t cancelled_shares;
};

struct OrderDeleteMessage {
    ITCHHeader header;
    uint64_t timestamp;
    uint64_t order_ref;
};

struct OrderReplaceMessage {
    ITCHHeader header;
    uint64_t timestamp;
    uint64_t original_order_ref;
    uint64_t new_order_ref;
    uint32_t shares;
    uint32_t price;
};

struct TradeMessage {
    ITCHHeader header;
    uint64_t timestamp;
    uint64_t order_ref;
    char side;            // 'B'=Buy, 'S'=Sell (aggressor side)
    uint32_t shares;
    char stock[8];
    uint32_t price;
    uint64_t match_number;
};

struct CrossTradeMessage {
    ITCHHeader header;
    uint64_t timestamp;
    uint64_t shares;
    char stock[8];
    uint32_t cross_price;
    uint64_t match_number;
    char cross_type;      // 'O'=Open, 'C'=Close, 'H'=Halt/IPO
};

struct BrokenTradeMessage {
    ITCHHeader header;
    uint64_t timestamp;
    uint64_t match_number;
};

struct NOIIMessage {
    ITCHHeader header;
    uint64_t timestamp;
    char paired_stock[8];
    char imbalance_direction; // 'B','S','N','O'
    uint32_t paired_shares;
    uint32_t far_price;
    uint32_t near_price;
    uint32_t current_ref_price;
    char cross_type;
    char price_variation;
};

struct RPIIMessage {
    ITCHHeader header;
    uint64_t timestamp;
    char stock[8];
    char rpii_interest;   // 'B','S','A','N'
    uint32_t rpii_shares;
};

#pragma pack(pop)

// Union for zero-copy parsing
union ITCHMessage {
    ITCHHeader header;
    SystemEventMessage system_event;
    StockDirectoryMessage stock_directory;
    AddOrderMessage add_order;
    AddOrderMPIDMessage add_order_mpid;
    OrderExecutedMessage order_executed;
    OrderExecutedWithPriceMessage order_executed_price;
    OrderCancelMessage order_cancel;
    OrderDeleteMessage order_delete;
    OrderReplaceMessage order_replace;
    TradeMessage trade;
    CrossTradeMessage cross_trade;
    BrokenTradeMessage broken_trade;
    NOIIMessage noii;
    RPIIMessage rpii;
};

// Helper functions for endianness conversion
inline uint16_t be16_to_host(uint16_t x) noexcept {
    return __builtin_bswap16(x);
}

inline uint32_t be32_to_host(uint32_t x) noexcept {
    return __builtin_bswap32(x);
}

inline uint64_t be64_to_host(uint64_t x) noexcept {
    return __builtin_bswap64(x);
}

// Price conversion: ITCH price (4 decimals) -> internal ticks (4 decimals)
// They're the same scale, just different endianness
inline uint32_t itch_price_to_ticks(uint32_t itch_price) noexcept {
    return be32_to_host(itch_price);
}

inline uint64_t itch_timestamp_to_ns(uint64_t itch_ts) noexcept {
    return be64_to_host(itch_ts);
}

inline uint64_t itch_order_ref(uint64_t ref) noexcept {
    return be64_to_host(ref);
}

inline uint32_t itch_shares(uint32_t shares) noexcept {
    return be32_to_host(shares);
}

} // namespace quant_feed