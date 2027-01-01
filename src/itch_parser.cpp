#include "quant_feed/itch_parser.hpp"

#include <algorithm>

namespace quant_feed {

ITCHParser::ITCHParser(MessageHandler handler)
    : handler_(std::move(handler)) {}

size_t ITCHParser::parse_packet(const uint8_t* data, size_t len, uint64_t recv_ts_ns) {
    if (!data || len < sizeof(ITCHHeader)) {
        stats_.parse_errors.fetch_add(1, std::memory_order_relaxed);
        return 0;
    }

    stats_.bytes_processed.fetch_add(len, std::memory_order_relaxed);
    delivered_count_ = 0;
    size_t offset = 0;

    while (offset + sizeof(ITCHHeader) <= len) {
        const ITCHHeader* hdr = reinterpret_cast<const ITCHHeader*>(data + offset);
        const uint16_t msg_len = be16_to_host(hdr->length);
        const size_t total = sizeof(ITCHHeader) + static_cast<size_t>(msg_len);

        if (total > len - offset) {
            // Truncated message at end of packet.
            stats_.parse_errors.fetch_add(1, std::memory_order_relaxed);
            break;
        }

        const size_t consumed = parse_message(data, len, offset, recv_ts_ns);
        if (consumed == 0) {
            // Malformed message: skip it and keep going with the next.
            stats_.parse_errors.fetch_add(1, std::memory_order_relaxed);
            offset += total;
            continue;
        }
        offset += consumed;
    }

    if (offset < len && len - offset < sizeof(ITCHHeader)) {
        // Trailing bytes too short to form a header.
        stats_.parse_errors.fetch_add(1, std::memory_order_relaxed);
    }

    return delivered_count_;
}

size_t ITCHParser::parse_message(const uint8_t* data, size_t len, size_t offset,
                                 uint64_t /*recv_ts_ns*/) {
    const ITCHHeader* hdr = reinterpret_cast<const ITCHHeader*>(data + offset);
    const uint8_t msg_type = hdr->type;

    switch (static_cast<ITCHMessageType>(msg_type)) {
        case ITCHMessageType::AddOrder:
            return parse_add_order(data, len, offset);
        case ITCHMessageType::AddOrderMPID:
            return parse_add_order_mpid(data, len, offset);
        case ITCHMessageType::OrderExecuted:
            return parse_order_executed(data, len, offset);
        case ITCHMessageType::OrderExecutedWithPrice:
            return parse_order_executed_price(data, len, offset);
        case ITCHMessageType::OrderCancel:
            return parse_order_cancel(data, len, offset);
        case ITCHMessageType::OrderDelete:
            return parse_order_delete(data, len, offset);
        case ITCHMessageType::OrderReplace:
            return parse_order_replace(data, len, offset);
        case ITCHMessageType::Trade:
            return parse_trade(data, len, offset);
        case ITCHMessageType::CrossTrade:
            return parse_cross_trade(data, len, offset);
        case ITCHMessageType::BrokenTrade:
            return parse_broken_trade(data, len, offset);
        case ITCHMessageType::SystemEvent:
            return parse_system_event(data, len, offset);
        case ITCHMessageType::StockDirectory:
            return parse_stock_directory(data, len, offset);
        case ITCHMessageType::NOII:
            return parse_noii(data, len, offset);
        case ITCHMessageType::RPII:
            return parse_rpii(data, len, offset);
        default:
            stats_.unknown_message_types.fetch_add(1, std::memory_order_relaxed);
            return sizeof(ITCHHeader) + be16_to_host(hdr->length);
    }
}

std::string_view ITCHParser::trim_field(const char* field, size_t max_len) noexcept {
    size_t len = max_len;
    while (len > 0 && (field[len - 1] == ' ' || field[len - 1] == '\0')) {
        --len;
    }
    return std::string_view(field, len);
}

size_t ITCHParser::parse_add_order(const uint8_t* data, size_t len, size_t offset) {
    if (offset + sizeof(AddOrderMessage) > len) return 0;
    const auto* msg = reinterpret_cast<const AddOrderMessage*>(data + offset);

    ParsedMessage parsed{};
    parsed.type = ParsedMessageType::AddOrder;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    parsed.add_order.timestamp_ns = parsed.timestamp_ns;
    parsed.add_order.order_ref = itch_order_ref(msg->order_ref);
    parsed.add_order.side = msg->side;
    parsed.add_order.shares = itch_shares(msg->shares);
    parsed.add_order.symbol = trim_field(msg->stock, sizeof(msg->stock));
    parsed.add_order.price_ticks = itch_price_to_ticks(msg->price);

    if (!check_symbol(parsed.add_order.symbol)) {
        return sizeof(AddOrderMessage);
    }

    ++delivered_count_;
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    return sizeof(AddOrderMessage);
}

size_t ITCHParser::parse_add_order_mpid(const uint8_t* data, size_t len, size_t offset) {
    if (offset + sizeof(AddOrderMPIDMessage) > len) return 0;
    const auto* msg = reinterpret_cast<const AddOrderMPIDMessage*>(data + offset);

    ParsedMessage parsed{};
    parsed.type = ParsedMessageType::AddOrderMPID;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    parsed.add_order_mpid.timestamp_ns = parsed.timestamp_ns;
    parsed.add_order_mpid.order_ref = itch_order_ref(msg->order_ref);
    parsed.add_order_mpid.side = msg->side;
    parsed.add_order_mpid.shares = itch_shares(msg->shares);
    parsed.add_order_mpid.symbol = trim_field(msg->stock, sizeof(msg->stock));
    parsed.add_order_mpid.price_ticks = itch_price_to_ticks(msg->price);
    parsed.add_order_mpid.mpid = trim_field(msg->mpid, sizeof(msg->mpid));

    if (!check_symbol(parsed.add_order_mpid.symbol)) {
        return sizeof(AddOrderMPIDMessage);
    }

    ++delivered_count_;
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    return sizeof(AddOrderMPIDMessage);
}

size_t ITCHParser::parse_order_executed(const uint8_t* data, size_t len, size_t offset) {
    if (offset + sizeof(OrderExecutedMessage) > len) return 0;
    const auto* msg = reinterpret_cast<const OrderExecutedMessage*>(data + offset);

    ParsedMessage parsed{};
    parsed.type = ParsedMessageType::OrderExecuted;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    parsed.order_executed.timestamp_ns = parsed.timestamp_ns;
    parsed.order_executed.order_ref = itch_order_ref(msg->order_ref);
    parsed.order_executed.executed_shares = itch_shares(msg->executed_shares);
    parsed.order_executed.match_number = be64_to_host(msg->match_number);

    ++delivered_count_;
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    return sizeof(OrderExecutedMessage);
}

size_t ITCHParser::parse_order_executed_price(const uint8_t* data, size_t len, size_t offset) {
    if (offset + sizeof(OrderExecutedWithPriceMessage) > len) return 0;
    const auto* msg =
        reinterpret_cast<const OrderExecutedWithPriceMessage*>(data + offset);

    ParsedMessage parsed{};
    parsed.type = ParsedMessageType::OrderExecutedWithPrice;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    parsed.order_executed_price.timestamp_ns = parsed.timestamp_ns;
    parsed.order_executed_price.order_ref = itch_order_ref(msg->order_ref);
    parsed.order_executed_price.executed_shares = itch_shares(msg->executed_shares);
    parsed.order_executed_price.match_number = be64_to_host(msg->match_number);
    parsed.order_executed_price.printable = (msg->printable == 'Y');
    parsed.order_executed_price.price_ticks = itch_price_to_ticks(msg->price);

    ++delivered_count_;
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    return sizeof(OrderExecutedWithPriceMessage);
}

size_t ITCHParser::parse_order_cancel(const uint8_t* data, size_t len, size_t offset) {
    if (offset + sizeof(OrderCancelMessage) > len) return 0;
    const auto* msg = reinterpret_cast<const OrderCancelMessage*>(data + offset);

    ParsedMessage parsed{};
    parsed.type = ParsedMessageType::OrderCancel;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    parsed.order_cancel.timestamp_ns = parsed.timestamp_ns;
    parsed.order_cancel.order_ref = itch_order_ref(msg->order_ref);
    parsed.order_cancel.cancelled_shares = itch_shares(msg->cancelled_shares);

    ++delivered_count_;
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    return sizeof(OrderCancelMessage);
}

size_t ITCHParser::parse_order_delete(const uint8_t* data, size_t len, size_t offset) {
    if (offset + sizeof(OrderDeleteMessage) > len) return 0;
    const auto* msg = reinterpret_cast<const OrderDeleteMessage*>(data + offset);

    ParsedMessage parsed{};
    parsed.type = ParsedMessageType::OrderDelete;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    parsed.order_delete.timestamp_ns = parsed.timestamp_ns;
    parsed.order_delete.order_ref = itch_order_ref(msg->order_ref);

    ++delivered_count_;
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    return sizeof(OrderDeleteMessage);
}

size_t ITCHParser::parse_order_replace(const uint8_t* data, size_t len, size_t offset) {
    if (offset + sizeof(OrderReplaceMessage) > len) return 0;
    const auto* msg = reinterpret_cast<const OrderReplaceMessage*>(data + offset);

    ParsedMessage parsed{};
    parsed.type = ParsedMessageType::OrderReplace;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    parsed.order_replace.timestamp_ns = parsed.timestamp_ns;
    parsed.order_replace.original_order_ref = itch_order_ref(msg->original_order_ref);
    parsed.order_replace.new_order_ref = itch_order_ref(msg->new_order_ref);
    parsed.order_replace.shares = itch_shares(msg->shares);
    parsed.order_replace.price_ticks = itch_price_to_ticks(msg->price);

    ++delivered_count_;
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    return sizeof(OrderReplaceMessage);
}

size_t ITCHParser::parse_trade(const uint8_t* data, size_t len, size_t offset) {
    if (offset + sizeof(TradeMessage) > len) return 0;
    const auto* msg = reinterpret_cast<const TradeMessage*>(data + offset);

    ParsedMessage parsed{};
    parsed.type = ParsedMessageType::Trade;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    parsed.trade.timestamp_ns = parsed.timestamp_ns;
    parsed.trade.order_ref = itch_order_ref(msg->order_ref);
    parsed.trade.aggressor_side = msg->side;
    parsed.trade.shares = itch_shares(msg->shares);
    parsed.trade.symbol = trim_field(msg->stock, sizeof(msg->stock));
    parsed.trade.price_ticks = itch_price_to_ticks(msg->price);
    parsed.trade.match_number = be64_to_host(msg->match_number);

    if (!check_symbol(parsed.trade.symbol)) {
        return sizeof(TradeMessage);
    }

    ++delivered_count_;
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    return sizeof(TradeMessage);
}

size_t ITCHParser::parse_cross_trade(const uint8_t* data, size_t len, size_t offset) {
    if (offset + sizeof(CrossTradeMessage) > len) return 0;
    const auto* msg = reinterpret_cast<const CrossTradeMessage*>(data + offset);

    ParsedMessage parsed{};
    parsed.type = ParsedMessageType::CrossTrade;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    parsed.cross_trade.timestamp_ns = parsed.timestamp_ns;
    parsed.cross_trade.shares = itch_shares(msg->shares);
    parsed.cross_trade.symbol = trim_field(msg->stock, sizeof(msg->stock));
    parsed.cross_trade.price_ticks = itch_price_to_ticks(msg->cross_price);
    parsed.cross_trade.match_number = be64_to_host(msg->match_number);
    parsed.cross_trade.cross_type = msg->cross_type;

    if (!check_symbol(parsed.cross_trade.symbol)) {
        return sizeof(CrossTradeMessage);
    }

    ++delivered_count_;
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    return sizeof(CrossTradeMessage);
}

size_t ITCHParser::parse_broken_trade(const uint8_t* data, size_t len, size_t offset) {
    if (offset + sizeof(BrokenTradeMessage) > len) return 0;
    const auto* msg = reinterpret_cast<const BrokenTradeMessage*>(data + offset);

    ParsedMessage parsed{};
    parsed.type = ParsedMessageType::BrokenTrade;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    parsed.broken_trade.timestamp_ns = parsed.timestamp_ns;
    parsed.broken_trade.match_number = be64_to_host(msg->match_number);

    ++delivered_count_;
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    return sizeof(BrokenTradeMessage);
}

size_t ITCHParser::parse_system_event(const uint8_t* data, size_t len, size_t offset) {
    if (offset + sizeof(SystemEventMessage) > len) return 0;
    const auto* msg = reinterpret_cast<const SystemEventMessage*>(data + offset);

    ParsedMessage parsed{};
    parsed.type = ParsedMessageType::SystemEvent;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    parsed.system_event.timestamp_ns = parsed.timestamp_ns;
    parsed.system_event.event_code = msg->event_code;

    ++delivered_count_;
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    return sizeof(SystemEventMessage);
}

size_t ITCHParser::parse_stock_directory(const uint8_t* data, size_t len, size_t offset) {
    if (offset + sizeof(StockDirectoryMessage) > len) return 0;
    const auto* msg = reinterpret_cast<const StockDirectoryMessage*>(data + offset);

    ParsedMessage parsed{};
    parsed.type = ParsedMessageType::StockDirectory;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    parsed.stock_directory.timestamp_ns = parsed.timestamp_ns;
    parsed.stock_directory.symbol = trim_field(msg->stock, sizeof(msg->stock));
    parsed.stock_directory.market_category = msg->market_category;
    parsed.stock_directory.round_lot_size = be32_to_host(msg->round_lot_size);

    if (!check_symbol(parsed.stock_directory.symbol)) {
        return sizeof(StockDirectoryMessage);
    }

    ++delivered_count_;
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    return sizeof(StockDirectoryMessage);
}

size_t ITCHParser::parse_noii(const uint8_t* data, size_t len, size_t offset) {
    if (offset + sizeof(NOIIMessage) > len) return 0;
    const auto* msg = reinterpret_cast<const NOIIMessage*>(data + offset);

    ParsedMessage parsed{};
    parsed.type = ParsedMessageType::NOII;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    parsed.noii.timestamp_ns = parsed.timestamp_ns;
    parsed.noii.symbol = trim_field(msg->paired_stock, sizeof(msg->paired_stock));
    parsed.noii.imbalance_direction = msg->imbalance_direction;
    parsed.noii.paired_shares = itch_shares(msg->paired_shares);
    parsed.noii.far_price_ticks = itch_price_to_ticks(msg->far_price);
    parsed.noii.near_price_ticks = itch_price_to_ticks(msg->near_price);
    parsed.noii.current_ref_price_ticks = itch_price_to_ticks(msg->current_ref_price);
    parsed.noii.cross_type = msg->cross_type;
    parsed.noii.price_variation = msg->price_variation;

    if (!check_symbol(parsed.noii.symbol)) {
        return sizeof(NOIIMessage);
    }

    ++delivered_count_;
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    return sizeof(NOIIMessage);
}

size_t ITCHParser::parse_rpii(const uint8_t* data, size_t len, size_t offset) {
    if (offset + sizeof(RPIIMessage) > len) return 0;
    const auto* msg = reinterpret_cast<const RPIIMessage*>(data + offset);

    ParsedMessage parsed{};
    parsed.type = ParsedMessageType::RPII;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    parsed.rpii.timestamp_ns = parsed.timestamp_ns;
    parsed.rpii.symbol = trim_field(msg->stock, sizeof(msg->stock));
    parsed.rpii.interest = msg->rpii_interest;
    parsed.rpii.shares = itch_shares(msg->rpii_shares);

    if (!check_symbol(parsed.rpii.symbol)) {
        return sizeof(RPIIMessage);
    }

    ++delivered_count_;
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    return sizeof(RPIIMessage);
}

bool ITCHParser::check_symbol(std::string_view symbol) const noexcept {
    if (!filter_enabled_ || symbol_filter_.empty()) return true;
    auto it = std::lower_bound(
        symbol_filter_.begin(), symbol_filter_.end(), symbol,
        [](const std::string& a, std::string_view b) { return std::string_view(a) < b; });
    return it != symbol_filter_.end() && std::string_view(*it) == symbol;
}

void ITCHParser::set_symbol_filter(const std::vector<std::string>& symbols) {
    symbol_filter_ = symbols;
    std::sort(symbol_filter_.begin(), symbol_filter_.end());
    symbol_filter_.erase(std::unique(symbol_filter_.begin(), symbol_filter_.end()),
                         symbol_filter_.end());
    filter_enabled_ = !symbol_filter_.empty();
}

void ITCHParser::clear_symbol_filter() {
    symbol_filter_.clear();
    filter_enabled_ = false;
}

}  // namespace quant_feed
