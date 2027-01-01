#include "quant_feed/itch_parser.hpp"

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

using namespace quant_feed;

// Always-on check (assert() is compiled out under NDEBUG in Release).
#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::fprintf(stderr, "CHECK FAILED %s:%d: %s\n", __FILE__, __LINE__, \
                         #cond);                                                 \
            std::abort();                                                        \
        }                                                                        \
    } while (0)

namespace {

uint64_t b64(uint64_t x) { return __builtin_bswap64(x); }
uint32_t b32(uint32_t x) { return __builtin_bswap32(x); }
uint16_t b16(uint16_t x) { return __builtin_bswap16(x); }

template <typename Msg>
void append_msg(std::vector<uint8_t>& packet, const Msg& msg) {
    const auto* p = reinterpret_cast<const uint8_t*>(&msg);
    packet.insert(packet.end(), p, p + sizeof(Msg));
}

template <typename Msg>
void set_header(Msg& msg, ITCHMessageType type) {
    msg.header.length = b16(static_cast<uint16_t>(sizeof(Msg) - sizeof(ITCHHeader)));
    msg.header.type = static_cast<uint8_t>(type);
}

void test_add_order() {
    std::printf("test_add_order... ");
    AddOrderMessage msg{};
    set_header(msg, ITCHMessageType::AddOrder);
    msg.timestamp = b64(1000000000);
    msg.order_ref = b64(12345);
    msg.side = 'B';
    msg.shares = b32(100);
    std::memcpy(msg.stock, "AAPL    ", 8);
    msg.price = b32(1500000);

    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });

    CHECK(parser.parse_packet(reinterpret_cast<uint8_t*>(&msg), sizeof(msg), 1) == 1);
    CHECK(received.size() == 1);
    CHECK(received[0].type == ParsedMessageType::AddOrder);
    CHECK(received[0].add_order.order_ref == 12345);
    CHECK(received[0].add_order.side == 'B');
    CHECK(received[0].add_order.shares == 100);
    CHECK(received[0].add_order.symbol == "AAPL");
    CHECK(received[0].add_order.price_ticks == 1500000);
    CHECK(received[0].timestamp_ns == 1000000000);

    std::printf("PASS\n");
}

void test_add_order_mpid() {
    std::printf("test_add_order_mpid... ");
    AddOrderMPIDMessage msg{};
    set_header(msg, ITCHMessageType::AddOrderMPID);
    msg.timestamp = b64(1000000000);
    msg.order_ref = b64(12346);
    msg.side = 'S';
    msg.shares = b32(200);
    std::memcpy(msg.stock, "GOOGL   ", 8);
    msg.price = b32(2800000);
    std::memcpy(msg.mpid, "NSDQ", 4);

    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });

    CHECK(parser.parse_packet(reinterpret_cast<uint8_t*>(&msg), sizeof(msg), 1) == 1);
    CHECK(received.size() == 1);
    CHECK(received[0].type == ParsedMessageType::AddOrderMPID);
    CHECK(received[0].add_order_mpid.mpid == "NSDQ");
    CHECK(received[0].add_order_mpid.symbol == "GOOGL");

    std::printf("PASS\n");
}

void test_order_executed_and_with_price() {
    std::printf("test_order_executed_and_with_price... ");

    OrderExecutedMessage e{};
    set_header(e, ITCHMessageType::OrderExecuted);
    e.timestamp = b64(1000000000);
    e.order_ref = b64(12345);
    e.executed_shares = b32(50);
    e.match_number = b64(9999);

    OrderExecutedWithPriceMessage c{};
    set_header(c, ITCHMessageType::OrderExecutedWithPrice);
    c.timestamp = b64(1000000001);
    c.order_ref = b64(12345);
    c.executed_shares = b32(25);
    c.match_number = b64(10000);
    c.printable = 'Y';
    c.price = b32(1500100);

    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });

    std::vector<uint8_t> packet;
    append_msg(packet, e);
    append_msg(packet, c);
    CHECK(parser.parse_packet(packet.data(), packet.size(), 1) == 2);

    CHECK(received.size() == 2);
    CHECK(received[0].type == ParsedMessageType::OrderExecuted);
    CHECK(received[0].order_executed.executed_shares == 50);
    CHECK(received[0].order_executed.match_number == 9999);
    CHECK(received[1].type == ParsedMessageType::OrderExecutedWithPrice);
    CHECK(received[1].order_executed_price.executed_shares == 25);
    CHECK(received[1].order_executed_price.printable == true);
    CHECK(received[1].order_executed_price.price_ticks == 1500100);

    std::printf("PASS\n");
}

void test_cancel_replace_delete() {
    std::printf("test_cancel_replace_delete... ");

    OrderCancelMessage x{};
    set_header(x, ITCHMessageType::OrderCancel);
    x.timestamp = b64(10);
    x.order_ref = b64(77);
    x.cancelled_shares = b32(50);

    OrderDeleteMessage d{};
    set_header(d, ITCHMessageType::OrderDelete);
    d.timestamp = b64(11);
    d.order_ref = b64(78);

    OrderReplaceMessage u{};
    set_header(u, ITCHMessageType::OrderReplace);
    u.timestamp = b64(12);
    u.original_order_ref = b64(79);
    u.new_order_ref = b64(80);
    u.shares = b32(300);
    u.price = b32(1500200);

    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });

    std::vector<uint8_t> packet;
    append_msg(packet, x);
    append_msg(packet, d);
    append_msg(packet, u);
    CHECK(parser.parse_packet(packet.data(), packet.size(), 1) == 3);

    CHECK(received.size() == 3);
    CHECK(received[0].type == ParsedMessageType::OrderCancel);
    CHECK(received[0].order_cancel.cancelled_shares == 50);
    CHECK(received[1].type == ParsedMessageType::OrderDelete);
    CHECK(received[1].order_delete.order_ref == 78);
    CHECK(received[2].type == ParsedMessageType::OrderReplace);
    CHECK(received[2].order_replace.original_order_ref == 79);
    CHECK(received[2].order_replace.new_order_ref == 80);
    CHECK(received[2].order_replace.shares == 300);
    CHECK(received[2].order_replace.price_ticks == 1500200);

    std::printf("PASS\n");
}

void test_trade_cross_broken() {
    std::printf("test_trade_cross_broken... ");

    TradeMessage t{};
    set_header(t, ITCHMessageType::Trade);
    t.timestamp = b64(100);
    t.order_ref = b64(12345);
    t.side = 'B';
    t.shares = b32(100);
    std::memcpy(t.stock, "AAPL    ", 8);
    t.price = b32(1500000);
    t.match_number = b64(555);

    CrossTradeMessage q{};
    set_header(q, ITCHMessageType::CrossTrade);
    q.timestamp = b64(101);
    q.shares = b32(1000);
    std::memcpy(q.stock, "AAPL    ", 8);
    q.cross_price = b32(1500000);
    q.match_number = b64(556);
    q.cross_type = 'O';

    BrokenTradeMessage b{};
    set_header(b, ITCHMessageType::BrokenTrade);
    b.timestamp = b64(102);
    b.match_number = b64(555);

    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });

    std::vector<uint8_t> packet;
    append_msg(packet, t);
    append_msg(packet, q);
    append_msg(packet, b);
    CHECK(parser.parse_packet(packet.data(), packet.size(), 1) == 3);

    CHECK(received.size() == 3);
    CHECK(received[0].type == ParsedMessageType::Trade);
    CHECK(received[0].trade.aggressor_side == 'B');
    CHECK(received[0].trade.shares == 100);
    CHECK(received[0].trade.symbol == "AAPL");
    CHECK(received[0].trade.price_ticks == 1500000);
    CHECK(received[0].trade.match_number == 555);

    CHECK(received[1].type == ParsedMessageType::CrossTrade);
    CHECK(received[1].cross_trade.cross_type == 'O');
    CHECK(received[1].cross_trade.match_number == 556);
    CHECK(received[1].cross_trade.symbol == "AAPL");

    CHECK(received[2].type == ParsedMessageType::BrokenTrade);
    CHECK(received[2].broken_trade.match_number == 555);
    CHECK(received[2].broken_trade.timestamp_ns == 102);

    std::printf("PASS\n");
}

void test_system_event_and_directory() {
    std::printf("test_system_event_and_directory... ");

    SystemEventMessage s{};
    set_header(s, ITCHMessageType::SystemEvent);
    s.timestamp = b64(1000000000);
    s.event_code = 'O';

    StockDirectoryMessage r{};
    set_header(r, ITCHMessageType::StockDirectory);
    r.timestamp = b64(1000000001);
    std::memcpy(r.stock, "MSFT    ", 8);
    r.market_category = 'Q';
    r.round_lot_size = b32(100);

    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });

    std::vector<uint8_t> packet;
    append_msg(packet, s);
    append_msg(packet, r);
    CHECK(parser.parse_packet(packet.data(), packet.size(), 1) == 2);

    CHECK(received.size() == 2);
    CHECK(received[0].type == ParsedMessageType::SystemEvent);
    CHECK(received[0].system_event.event_code == 'O');
    CHECK(received[1].type == ParsedMessageType::StockDirectory);
    CHECK(received[1].stock_directory.symbol == "MSFT");
    CHECK(received[1].stock_directory.market_category == 'Q');
    CHECK(received[1].stock_directory.round_lot_size == 100);

    std::printf("PASS\n");
}

void test_noii_and_rpii() {
    std::printf("test_noii_and_rpii... ");

    NOIIMessage i{};
    set_header(i, ITCHMessageType::NOII);
    i.timestamp = b64(200);
    std::memcpy(i.paired_stock, "AAPL    ", 8);
    i.imbalance_direction = 'B';
    i.paired_shares = b32(500);
    i.far_price = b32(1500000);
    i.near_price = b32(1500100);
    i.current_ref_price = b32(1499900);
    i.cross_type = 'C';
    i.price_variation = 'L';

    RPIIMessage n{};
    set_header(n, ITCHMessageType::RPII);
    n.timestamp = b64(201);
    std::memcpy(n.stock, "MSFT    ", 8);
    n.rpii_interest = 'S';
    n.rpii_shares = b32(700);

    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });

    std::vector<uint8_t> packet;
    append_msg(packet, i);
    append_msg(packet, n);
    CHECK(parser.parse_packet(packet.data(), packet.size(), 1) == 2);

    CHECK(received.size() == 2);
    CHECK(received[0].type == ParsedMessageType::NOII);
    CHECK(received[0].noii.symbol == "AAPL");
    CHECK(received[0].noii.imbalance_direction == 'B');
    CHECK(received[0].noii.paired_shares == 500);
    CHECK(received[0].noii.far_price_ticks == 1500000);
    CHECK(received[0].noii.near_price_ticks == 1500100);
    CHECK(received[0].noii.current_ref_price_ticks == 1499900);
    CHECK(received[0].noii.cross_type == 'C');
    CHECK(received[0].noii.price_variation == 'L');

    CHECK(received[1].type == ParsedMessageType::RPII);
    CHECK(received[1].rpii.symbol == "MSFT");
    CHECK(received[1].rpii.interest == 'S');
    CHECK(received[1].rpii.shares == 700);

    std::printf("PASS\n");
}

void test_multiple_messages_in_packet() {
    std::printf("test_multiple_messages_in_packet... ");

    std::vector<uint8_t> packet;
    AddOrderMessage a{};
    set_header(a, ITCHMessageType::AddOrder);
    a.timestamp = b64(1000000000);
    a.order_ref = b64(1);
    a.side = 'B';
    a.shares = b32(100);
    std::memcpy(a.stock, "AAPL    ", 8);
    a.price = b32(1500000);
    append_msg(packet, a);

    OrderExecutedMessage e{};
    set_header(e, ITCHMessageType::OrderExecuted);
    e.timestamp = b64(1000000001);
    e.order_ref = b64(1);
    e.executed_shares = b32(100);
    e.match_number = b64(100);
    append_msg(packet, e);

    TradeMessage t{};
    set_header(t, ITCHMessageType::Trade);
    t.timestamp = b64(1000000002);
    t.order_ref = b64(1);
    t.side = 'B';
    t.shares = b32(100);
    std::memcpy(t.stock, "AAPL    ", 8);
    t.price = b32(1500000);
    t.match_number = b64(100);
    append_msg(packet, t);

    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });

    CHECK(parser.parse_packet(packet.data(), packet.size(), 1) == 3);
    CHECK(received.size() == 3);
    CHECK(received[0].type == ParsedMessageType::AddOrder);
    CHECK(received[1].type == ParsedMessageType::OrderExecuted);
    CHECK(received[2].type == ParsedMessageType::Trade);

    std::printf("PASS\n");
}

void test_symbol_filter() {
    std::printf("test_symbol_filter... ");
    ITCHParser parser;
    parser.set_symbol_filter({"AAPL", "GOOGL"});

    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });

    AddOrderMessage a1{};
    set_header(a1, ITCHMessageType::AddOrder);
    a1.timestamp = b64(1000000000);
    a1.order_ref = b64(1);
    a1.side = 'B';
    a1.shares = b32(100);
    std::memcpy(a1.stock, "AAPL    ", 8);
    a1.price = b32(1500000);

    AddOrderMessage a2 = a1;
    a2.order_ref = b64(2);
    std::memcpy(a2.stock, "MSFT    ", 8);

    AddOrderMessage a3 = a1;
    a3.order_ref = b64(3);
    std::memcpy(a3.stock, "GOOGL   ", 8);

    std::vector<uint8_t> packet;
    append_msg(packet, a1);
    append_msg(packet, a2);
    append_msg(packet, a3);

    CHECK(parser.parse_packet(packet.data(), packet.size(), 1) == 2);
    CHECK(received.size() == 2);
    CHECK(received[0].add_order.symbol == "AAPL");
    CHECK(received[1].add_order.symbol == "GOOGL");

    parser.clear_symbol_filter();
    CHECK(parser.parse_packet(packet.data(), packet.size(), 1) == 3);

    std::printf("PASS\n");
}

void test_unknown_and_truncated() {
    std::printf("test_unknown_and_truncated... ");
    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });

    // Unknown type 'Z', length 4.
    struct {
        ITCHHeader header;
        uint8_t body[4];
    } unknown{};
    unknown.header.length = b16(4);
    unknown.header.type = 'Z';

    AddOrderMessage a{};
    set_header(a, ITCHMessageType::AddOrder);
    a.timestamp = b64(1);
    a.order_ref = b64(7);
    a.side = 'S';
    a.shares = b32(10);
    std::memcpy(a.stock, "AAPL    ", 8);
    a.price = b32(1000000);

    std::vector<uint8_t> packet;
    append_msg(packet, unknown);
    append_msg(packet, a);
    CHECK(parser.parse_packet(packet.data(), packet.size(), 1) == 1);
    CHECK(received.size() == 1);
    CHECK(parser.stats().unknown_message_types.load() == 1);

    // Truncated: second message cut in half.
    std::vector<uint8_t> truncated(packet.begin(), packet.begin() + sizeof(unknown) + 6);
    CHECK(parser.parse_packet(truncated.data(), truncated.size(), 1) == 0);
    CHECK(parser.stats().parse_errors.load() >= 1);

    // Null / tiny buffers are handled without reading.
    CHECK(parser.parse_packet(nullptr, 0, 1) == 0);
    uint8_t tiny[1] = {0};
    CHECK(parser.parse_packet(tiny, sizeof(tiny), 1) == 0);

    std::printf("PASS\n");
}

void test_statistics() {
    std::printf("test_statistics... ");
    ITCHParser parser;
    parser.set_handler([](const ParsedMessage&) {});

    AddOrderMessage a{};
    set_header(a, ITCHMessageType::AddOrder);
    a.shares = b32(100);
    std::memcpy(a.stock, "AAPL    ", 8);

    for (int i = 0; i < 5; ++i) {
        a.order_ref = b64(i + 1);
        CHECK(parser.parse_packet(reinterpret_cast<uint8_t*>(&a), sizeof(a), 1) == 1);
    }

    CHECK(parser.stats().messages_parsed.load() == 5);
    CHECK(parser.stats().parse_errors.load() == 0);
    CHECK(parser.stats().bytes_processed.load() == 5 * sizeof(a));

    std::printf("PASS\n");
}

void test_view_lifetime_contract() {
    std::printf("test_view_lifetime_contract... ");
    // ParsedMessage is trivially copyable and holds views into the packet.
    static_assert(std::is_trivially_copyable_v<ParsedMessage>);
    static_assert(std::is_trivially_copyable_v<ParsedAddOrder>);

    ITCHParser parser;
    std::string captured;
    parser.set_handler([&](const ParsedMessage& m) {
        captured = std::string(m.add_order.symbol);  // copy before pointer dies
    });

    AddOrderMessage a{};
    set_header(a, ITCHMessageType::AddOrder);
    std::memcpy(a.stock, "NVDA    ", 8);
    CHECK(parser.parse_packet(reinterpret_cast<uint8_t*>(&a), sizeof(a), 1) == 1);
    CHECK(captured == "NVDA");

    std::printf("PASS\n");
}

}  // namespace

int main() {
    std::printf("Running ITCH parser tests\n");
    std::printf("=========================\n");

    test_add_order();
    test_add_order_mpid();
    test_order_executed_and_with_price();
    test_cancel_replace_delete();
    test_trade_cross_broken();
    test_system_event_and_directory();
    test_noii_and_rpii();
    test_multiple_messages_in_packet();
    test_symbol_filter();
    test_unknown_and_truncated();
    test_statistics();
    test_view_lifetime_contract();

    std::printf("\nAll tests passed!\n");
    return 0;
}
