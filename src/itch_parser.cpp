#include "quant_feed/itch_parser.hpp"
#include <algorithm>
#include <cstring>

namespace quant_feed {

ITCHParser::ITCHParser(MessageHandler handler)
    : handler_(std::move(handler)) {}

size_t ITCHParser::parse_packet(const uint8_t* data, size_t len, uint64_t recv_ts_ns) {
    if (!data || len < sizeof(ITCHHeader)) {
        stats_.parse_errors.fetch_add(1, std::memory_order_relaxed);
        return 0;
    }

    stats_.bytes_processed.fetch_add(len, std::memory_order_relaxed);
    size_t parsed = 0;
    size_t offset = 0;

    while (offset < len) {
        if (offset + sizeof(ITCHHeader) > len) {
            // Incomplete header at end of packet
            break;
        }

        const ITCHHeader* hdr = reinterpret_cast<const ITCHHeader*>(data + offset);
        uint16_t msg_len = be16_to_host(hdr->length);
        
        if (offset + sizeof(ITCHHeader) + msg_len > len) {
            // Incomplete message
            stats_.parse_errors.fetch_add(1, std::memory_order_relaxed);
            break;
        }

        size_t consumed = parse_message(data, len, offset, recv_ts_ns);
        if (consumed == 0) {
            // Parse error or unknown type - skip this message
            offset += sizeof(ITCHHeader) + msg_len;
            stats_.parse_errors.fetch_add(1, std::memory_order_relaxed);
            continue;
        }

        offset += consumed;
        ++parsed;
    }

    return parsed;
}

size_t ITCHParser::parse_message(const uint8_t* data, size_t len, size_t offset, uint64_t recv_ts_ns) {
    const ITCHHeader* hdr = reinterpret_cast<const ITCHHeader*>(data + offset);
    uint16_t msg_len = be16_to_host(hdr->length);
    uint8_t msg_type = hdr->type;

    switch (static_cast<ITCHMessageType>(msg_type)) {
        case ITCHMessageType::AddOrder:
            return parse_add_order(data, len, offset, recv_ts_ns);
        case ITCHMessageType::AddOrderMPID:
            return parse_add_order_mpid(data, len, offset, recv_ts_ns);
        case ITCHMessageType::OrderExecuted:
            return parse_order_executed(data, len, offset, recv_ts_ns);
        case ITCHMessageType::OrderExecutedWithPrice:
            return parse_order_executed_price(data, len, offset, recv_ts_ns);
        case ITCHMessageType::OrderCancel:
            return parse_order_cancel(data, len, offset, recv_ts_ns);
        case ITCHMessageType::OrderDelete:
            return parse_order_delete(data, len, offset, recv_ts_ns);
        case ITCHMessageType::OrderReplace:
            return parse_order_replace(data, len, offset, recv_ts_ns);
        case ITCHMessageType::Trade:
            return parse_trade(data, len, offset, recv_ts_ns);
        case ITCHMessageType::CrossTrade:
            return parse_cross_trade(data, len, offset, recv_ts_ns);
        case ITCHMessageType::BrokenTrade:
            return parse_broken_trade(data, len, offset, recv_ts_ns);
        case ITCHMessageType::SystemEvent:
            return parse_system_event(data, len, offset, recv_ts_ns);
        case ITCHMessageType::StockDirectory:
            return parse_stock_directory(data, len, offset, recv_ts_ns);
        default:
            stats_.unknown_message_types.fetch_add(1, std::memory_order_relaxed);
            return sizeof(ITCHHeader) + msg_len; // Skip unknown
    }
}

size_t ITCHParser::parse_add_order(const uint8_t* data, size_t len, size_t offset, uint64_t ts) {
    if (offset + sizeof(AddOrderMessage) > len) return 0;
    const AddOrderMessage* msg = reinterpret_cast<const AddOrderMessage*>(data + offset);
    
    ParsedMessage parsed;
    parsed.type = ParsedMessageType::AddOrder;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    
    parsed.add_order.timestamp_ns = parsed.timestamp_ns;
    parsed.add_order.order_ref = itch_order_ref(msg->order_ref);
    parsed.add_order.side = msg->side;
    parsed.add_order.shares = itch_shares(msg->shares);
    parsed.add_order.symbol = extract_symbol(msg->stock);
    parsed.add_order.price_ticks = itch_price_to_ticks(msg->price);
    
    if (!check_symbol(parsed.add_order.symbol)) {
        return sizeof(AddOrderMessage);
    }
    
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    
    return sizeof(AddOrderMessage);
}

size_t ITCHParser::parse_add_order_mpid(const uint8_t* data, size_t len, size_t offset, uint64_t ts) {
    if (offset + sizeof(AddOrderMPIDMessage) > len) return 0;
    const AddOrderMPIDMessage* msg = reinterpret_cast<const AddOrderMPIDMessage*>(data + offset);
    
    ParsedMessage parsed;
    parsed.type = ParsedMessageType::AddOrderMPID;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    
    parsed.add_order_mpid.timestamp_ns = parsed.timestamp_ns;
    parsed.add_order_mpid.order_ref = itch_order_ref(msg->order_ref);
    parsed.add_order_mpid.side = msg->side;
    parsed.add_order_mpid.shares = itch_shares(msg->shares);
    parsed.add_order_mpid.symbol = extract_symbol(msg->stock);
    parsed.add_order_mpid.price_ticks = itch_price_to_ticks(msg->price);
    parsed.add_order_mpid.mpid.assign(msg->mpid, 4);
    
    if (!check_symbol(parsed.add_order_mpid.symbol)) {
        return sizeof(AddOrderMPIDMessage);
    }
    
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    
    return sizeof(AddOrderMPIDMessage);
}

size_t ITCHParser::parse_order_executed(const uint8_t* data, size_t len, size_t offset, uint64_t ts) {
    if (offset + sizeof(OrderExecutedMessage) > len) return 0;
    const OrderExecutedMessage* msg = reinterpret_cast<const OrderExecutedMessage*>(data + offset);
    
    ParsedMessage parsed;
    parsed.type = ParsedMessageType::OrderExecuted;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    
    parsed.order_executed.timestamp_ns = parsed.timestamp_ns;
    parsed.order_executed.order_ref = itch_order_ref(msg->order_ref);
    parsed.order_executed.executed_shares = itch_shares(msg->executed_shares);
    parsed.order_executed.match_number = be64_to_host(msg->match_number);
    
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    
    return sizeof(OrderExecutedMessage);
}

size_t ITCHParser::parse_order_executed_price(const uint8_t* data, size_t len, size_t offset, uint64_t ts) {
    if (offset + sizeof(OrderExecutedWithPriceMessage) > len) return 0;
    const OrderExecutedWithPriceMessage* msg = reinterpret_cast<const OrderExecutedWithPriceMessage*>(data + offset);
    
    ParsedMessage parsed;
    parsed.type = ParsedMessageType::OrderExecutedWithPrice;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    
    parsed.order_executed_price.timestamp_ns = parsed.timestamp_ns;
    parsed.order_executed_price.order_ref = itch_order_ref(msg->order_ref);
    parsed.order_executed_price.executed_shares = itch_shares(msg->executed_shares);
    parsed.order_executed_price.match_number = be64_to_host(msg->match_number);
    parsed.order_executed_price.printable = (msg->printable == 'Y');
    parsed.order_executed_price.price_ticks = itch_price_to_ticks(msg->price);
    
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    
    return sizeof(OrderExecutedWithPriceMessage);
}

size_t ITCHParser::parse_order_cancel(const uint8_t* data, size_t len, size_t offset, uint64_t ts) {
    if (offset + sizeof(OrderCancelMessage) > len) return 0;
    const OrderCancelMessage* msg = reinterpret_cast<const OrderCancelMessage*>(data + offset);
    
    ParsedMessage parsed;
    parsed.type = ParsedMessageType::OrderCancel;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    
    parsed.order_cancel.timestamp_ns = parsed.timestamp_ns;
    parsed.order_cancel.order_ref = itch_order_ref(msg->order_ref);
    parsed.order_cancel.cancelled_shares = itch_shares(msg->cancelled_shares);
    
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    
    return sizeof(OrderCancelMessage);
}

size_t ITCHParser::parse_order_delete(const uint8_t* data, size_t len, size_t offset, uint64_t ts) {
    if (offset + sizeof(OrderDeleteMessage) > len) return 0;
    const OrderDeleteMessage* msg = reinterpret_cast<const OrderDeleteMessage*>(data + offset);
    
    ParsedMessage parsed;
    parsed.type = ParsedMessageType::OrderDelete;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    
    parsed.order_delete.timestamp_ns = parsed.timestamp_ns;
    parsed.order_delete.order_ref = itch_order_ref(msg->order_ref);
    
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    
    return sizeof(OrderDeleteMessage);
}

size_t ITCHParser::parse_order_replace(const uint8_t* data, size_t len, size_t offset, uint64_t ts) {
    if (offset + sizeof(OrderReplaceMessage) > len) return 0;
    const OrderReplaceMessage* msg = reinterpret_cast<const OrderReplaceMessage*>(data + offset);
    
    ParsedMessage parsed;
    parsed.type = ParsedMessageType::OrderReplace;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    
    parsed.order_replace.timestamp_ns = parsed.timestamp_ns;
    parsed.order_replace.original_order_ref = itch_order_ref(msg->original_order_ref);
    parsed.order_replace.new_order_ref = itch_order_ref(msg->new_order_ref);
    parsed.order_replace.shares = itch_shares(msg->shares);
    parsed.order_replace.price_ticks = itch_price_to_ticks(msg->price);
    
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    
    return sizeof(OrderReplaceMessage);
}

size_t ITCHParser::parse_trade(const uint8_t* data, size_t len, size_t offset, uint64_t ts) {
    if (offset + sizeof(TradeMessage) > len) return 0;
    const TradeMessage* msg = reinterpret_cast<const TradeMessage*>(data + offset);
    
    ParsedMessage parsed;
    parsed.type = ParsedMessageType::Trade;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    
    parsed.trade.timestamp_ns = parsed.timestamp_ns;
    parsed.trade.order_ref = itch_order_ref(msg->order_ref);
    parsed.trade.aggressor_side = msg->side;
    parsed.trade.shares = itch_shares(msg->shares);
    parsed.trade.symbol = extract_symbol(msg->stock);
    parsed.trade.price_ticks = itch_price_to_ticks(msg->price);
    parsed.trade.match_number = be64_to_host(msg->match_number);
    
    if (!check_symbol(parsed.trade.symbol)) {
        return sizeof(TradeMessage);
    }
    
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    
    return sizeof(TradeMessage);
}

size_t ITCHParser::parse_cross_trade(const uint8_t* data, size_t len, size_t offset, uint64_t ts) {
    if (offset + sizeof(CrossTradeMessage) > len) return 0;
    const CrossTradeMessage* msg = reinterpret_cast<const CrossTradeMessage*>(data + offset);
    
    ParsedMessage parsed;
    parsed.type = ParsedMessageType::CrossTrade;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    
    parsed.cross_trade.timestamp_ns = parsed.timestamp_ns;
    parsed.cross_trade.shares = itch_shares(msg->shares);
    parsed.cross_trade.symbol = extract_symbol(msg->stock);
    parsed.cross_trade.price_ticks = itch_price_to_ticks(msg->cross_price);
    parsed.cross_trade.match_number = be64_to_host(msg->match_number);
    parsed.cross_trade.cross_type = msg->cross_type;
    
    if (!check_symbol(parsed.cross_trade.symbol)) {
        return sizeof(CrossTradeMessage);
    }
    
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    
    return sizeof(CrossTradeMessage);
}

size_t ITCHParser::parse_broken_trade(const uint8_t* data, size_t len, size_t offset, uint64_t ts) {
    if (offset + sizeof(BrokenTradeMessage) > len) return 0;
    const BrokenTradeMessage* msg = reinterpret_cast<const BrokenTradeMessage*>(data + offset);
    
    ParsedMessage parsed;
    parsed.type = ParsedMessageType::BrokenTrade;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    
    // BrokenTrade only has match_number
    // We store it in a generic way
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    
    return sizeof(BrokenTradeMessage);
}

size_t ITCHParser::parse_system_event(const uint8_t* data, size_t len, size_t offset, uint64_t ts) {
    if (offset + sizeof(SystemEventMessage) > len) return 0;
    const SystemEventMessage* msg = reinterpret_cast<const SystemEventMessage*>(data + offset);
    
    ParsedMessage parsed;
    parsed.type = ParsedMessageType::SystemEvent;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    
    parsed.system_event.timestamp_ns = parsed.timestamp_ns;
    parsed.system_event.event_code = msg->event_code;
    
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    
    return sizeof(SystemEventMessage);
}

size_t ITCHParser::parse_stock_directory(const uint8_t* data, size_t len, size_t offset, uint64_t ts) {
    if (offset + sizeof(StockDirectoryMessage) > len) return 0;
    const StockDirectoryMessage* msg = reinterpret_cast<const StockDirectoryMessage*>(data + offset);
    
    ParsedMessage parsed;
    parsed.type = ParsedMessageType::StockDirectory;
    parsed.timestamp_ns = itch_timestamp_to_ns(msg->timestamp);
    
    parsed.stock_directory.timestamp_ns = parsed.timestamp_ns;
    parsed.stock_directory.symbol = extract_symbol(msg->stock);
    parsed.stock_directory.market_category = msg->market_category;
    parsed.stock_directory.round_lot_size = be32_to_host(msg->round_lot_size);
    
    if (!check_symbol(parsed.stock_directory.symbol)) {
        return sizeof(StockDirectoryMessage);
    }
    
    stats_.messages_parsed.fetch_add(1, std::memory_order_relaxed);
    if (handler_) handler_(parsed);
    
    return sizeof(StockDirectoryMessage);
}

std::string ITCHParser::extract_symbol(const char* stock, size_t max_len) const {
    std::string sym;
    sym.reserve(max_len);
    for (size_t i = 0; i < max_len && stock[i] != ' ' && stock[i] != '\0'; ++i) {
        sym.push_back(stock[i]);
    }
    return sym;
}

bool ITCHParser::check_symbol(const std::string& symbol) const {
    if (!filter_enabled_ || symbol_filter_.empty()) return true;
    return std::binary_search(symbol_filter_.begin(), symbol_filter_.end(), symbol);
}

void ITCHParser::set_symbol_filter(const std::vector<std::string>& symbols) {
    symbol_filter_ = symbols;
    std::sort(symbol_filter_.begin(), symbol_filter_.end());
    filter_enabled_ = !symbol_filter_.empty();
}

void ITCHParser::clear_symbol_filter() {
    symbol_filter_.clear();
    filter_enabled_ = false;
}

} // namespace quant_feed