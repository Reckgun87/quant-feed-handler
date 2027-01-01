#include "quant_feed/itch_parser.hpp"
#include <cassert>
#include <iostream>
#include <vector>
#include <cstring>

using namespace quant_feed;

static uint64_t htonll(uint64_t x) { return __builtin_bswap64(x); }
static uint32_t htonl(uint32_t x) { return __builtin_bswap32(x); }
static uint16_t htons(uint16_t x) { return __builtin_bswap16(x); }

void test_add_order() {
    std::cout << "test_add_order... ";
    
    AddOrderMessage msg{};
    msg.header.length = htons(sizeof(AddOrderMessage) - sizeof(ITCHHeader));
    msg.header.type = static_cast<uint8_t>(ITCHMessageType::AddOrder);
    msg.timestamp = htonll(1000000000);
    msg.order_ref = htonll(12345);
    msg.side = 'B';
    msg.shares = htonl(100);
    std::memcpy(msg.stock, "AAPL    ", 8);
    msg.price = htonl(1500000);
    
    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });
    
    parser.parse_packet(reinterpret_cast<uint8_t*>(&msg), sizeof(msg), 1000000000);
    
    assert(received.size() == 1);
    assert(received[0].type == ParsedMessageType::AddOrder);
    assert(received[0].add_order.order_ref == 12345);
    assert(received[0].add_order.side == 'B');
    assert(received[0].add_order.shares == 100);
    assert(received[0].add_order.symbol == "AAPL");
    assert(received[0].add_order.price_ticks == 1500000);
    
    std::cout << "PASS\n";
}

void test_add_order_mpid() {
    std::cout << "test_add_order_mpid... ";
    
    AddOrderMPIDMessage msg{};
    msg.header.length = htons(sizeof(AddOrderMPIDMessage) - sizeof(ITCHHeader));
    msg.header.type = static_cast<uint8_t>(ITCHMessageType::AddOrderMPID);
    msg.timestamp = htonll(1000000000);
    msg.order_ref = htonll(12346);
    msg.side = 'S';
    msg.shares = htonl(200);
    std::memcpy(msg.stock, "GOOGL   ", 8);
    msg.price = htonl(2800000);
    std::memcpy(msg.mpid, "NSDQ", 4);
    
    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });
    
    parser.parse_packet(reinterpret_cast<uint8_t*>(&msg), sizeof(msg), 1000000000);
    
    assert(received.size() == 1);
    assert(received[0].type == ParsedMessageType::AddOrderMPID);
    assert(received[0].add_order_mpid.mpid == "NSDQ");
    
    std::cout << "PASS\n";
}

void test_order_executed() {
    std::cout << "test_order_executed... ";
    
    OrderExecutedMessage msg{};
    msg.header.length = htons(sizeof(OrderExecutedMessage) - sizeof(ITCHHeader));
    msg.header.type = static_cast<uint8_t>(ITCHMessageType::OrderExecuted);
    msg.timestamp = htonll(1000000000);
    msg.order_ref = htonll(12345);
    msg.executed_shares = htonl(50);
    msg.match_number = htonll(9999);
    
    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });
    
    parser.parse_packet(reinterpret_cast<uint8_t*>(&msg), sizeof(msg), 1000000000);
    
    assert(received.size() == 1);
    assert(received[0].type == ParsedMessageType::OrderExecuted);
    assert(received[0].order_executed.executed_shares == 50);
    assert(received[0].order_executed.match_number == 9999);
    
    std::cout << "PASS\n";
}

void test_order_cancel() {
    std::cout << "test_order_cancel... ";
    
    OrderCancelMessage msg{};
    msg.header.length = htons(sizeof(OrderCancelMessage) - sizeof(ITCHHeader));
    msg.header.type = static_cast<uint8_t>(ITCHMessageType::OrderCancel);
    msg.timestamp = htonll(1000000000);
    msg.order_ref = htonll(12345);
    msg.cancelled_shares = htonl(50);
    
    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });
    
    parser.parse_packet(reinterpret_cast<uint8_t*>(&msg), sizeof(msg), 1000000000);
    
    assert(received.size() == 1);
    assert(received[0].type == ParsedMessageType::OrderCancel);
    assert(received[0].order_cancel.cancelled_shares == 50);
    
    std::cout << "PASS\n";
}

void test_trade() {
    std::cout << "test_trade... ";
    
    TradeMessage msg{};
    msg.header.length = htons(sizeof(TradeMessage) - sizeof(ITCHHeader));
    msg.header.type = static_cast<uint8_t>(ITCHMessageType::Trade);
    msg.timestamp = htonll(1000000000);
    msg.order_ref = htonll(12345);
    msg.side = 'B';
    msg.shares = htonl(100);
    std::memcpy(msg.stock, "AAPL    ", 8);
    msg.price = htonl(1500000);
    msg.match_number = htonll(9999);
    
    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });
    
    parser.parse_packet(reinterpret_cast<uint8_t*>(&msg), sizeof(msg), 1000000000);
    
    assert(received.size() == 1);
    assert(received[0].type == ParsedMessageType::Trade);
    assert(received[0].trade.aggressor_side == 'B');
    assert(received[0].trade.shares == 100);
    assert(received[0].trade.symbol == "AAPL");
    assert(received[0].trade.price_ticks == 1500000);
    
    std::cout << "PASS\n";
}

void test_system_event() {
    std::cout << "test_system_event... ";
    
    SystemEventMessage msg{};
    msg.header.length = htons(sizeof(SystemEventMessage) - sizeof(ITCHHeader));
    msg.header.type = static_cast<uint8_t>(ITCHMessageType::SystemEvent);
    msg.timestamp = htonll(1000000000);
    msg.event_code = 'O'; // Start of messages
    
    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });
    
    parser.parse_packet(reinterpret_cast<uint8_t*>(&msg), sizeof(msg), 1000000000);
    
    assert(received.size() == 1);
    assert(received[0].type == ParsedMessageType::SystemEvent);
    assert(received[0].system_event.event_code == 'O');
    
    std::cout << "PASS\n";
}

void test_multiple_messages_in_packet() {
    std::cout << "test_multiple_messages_in_packet... ";
    
    std::vector<uint8_t> packet;
    packet.reserve(512);
    
    // Add order
    AddOrderMessage a{};
    a.header.length = htons(sizeof(AddOrderMessage) - sizeof(ITCHHeader));
    a.header.type = static_cast<uint8_t>(ITCHMessageType::AddOrder);
    a.timestamp = htonll(1000000000);
    a.order_ref = htonll(1);
    a.side = 'B';
    a.shares = htonl(100);
    std::memcpy(a.stock, "AAPL    ", 8);
    a.price = htonl(1500000);
    packet.insert(packet.end(), reinterpret_cast<uint8_t*>(&a), reinterpret_cast<uint8_t*>(&a) + sizeof(a));
    
    // Execute
    OrderExecutedMessage e{};
    e.header.length = htons(sizeof(OrderExecutedMessage) - sizeof(ITCHHeader));
    e.header.type = static_cast<uint8_t>(ITCHMessageType::OrderExecuted);
    e.timestamp = htonll(1000000001);
    e.order_ref = htonll(1);
    e.executed_shares = htonl(100);
    e.match_number = htonll(100);
    packet.insert(packet.end(), reinterpret_cast<uint8_t*>(&e), reinterpret_cast<uint8_t*>(&e) + sizeof(e));
    
    // Trade
    TradeMessage t{};
    t.header.length = htons(sizeof(TradeMessage) - sizeof(ITCHHeader));
    t.header.type = static_cast<uint8_t>(ITCHMessageType::Trade);
    t.timestamp = htonll(1000000002);
    t.order_ref = htonll(1);
    t.side = 'B';
    t.shares = htonl(100);
    std::memcpy(t.stock, "AAPL    ", 8);
    t.price = htonl(1500000);
    t.match_number = htonll(100);
    packet.insert(packet.end(), reinterpret_cast<uint8_t*>(&t), reinterpret_cast<uint8_t*>(&t) + sizeof(t));
    
    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });
    
    parser.parse_packet(packet.data(), packet.size(), 1000000000);
    
    assert(received.size() == 3);
    assert(received[0].type == ParsedMessageType::AddOrder);
    assert(received[1].type == ParsedMessageType::OrderExecuted);
    assert(received[2].type == ParsedMessageType::Trade);
    
    std::cout << "PASS\n";
}

void test_symbol_filter() {
    std::cout << "test_symbol_filter... ";
    
    ITCHParser parser;
    parser.set_symbol_filter({"AAPL", "GOOGL"});
    
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });
    
    // AAPL - should pass
    AddOrderMessage a1{};
    a1.header.length = htons(sizeof(AddOrderMessage) - sizeof(ITCHHeader));
    a1.header.type = static_cast<uint8_t>(ITCHMessageType::AddOrder);
    a1.timestamp = htonll(1000000000);
    a1.order_ref = htonll(1);
    a1.side = 'B';
    a1.shares = htonl(100);
    std::memcpy(a1.stock, "AAPL    ", 8);
    a1.price = htonl(1500000);
    
    // MSFT - should be filtered
    AddOrderMessage a2 = a1;
    a2.order_ref = htonll(2);
    std::memcpy(a2.stock, "MSFT    ", 8);
    
    // GOOGL - should pass
    AddOrderMessage a3 = a1;
    a3.order_ref = htonll(3);
    std::memcpy(a3.stock, "GOOGL   ", 8);
    
    std::vector<uint8_t> packet;
    packet.insert(packet.end(), reinterpret_cast<uint8_t*>(&a1), reinterpret_cast<uint8_t*>(&a1) + sizeof(a1));
    packet.insert(packet.end(), reinterpret_cast<uint8_t*>(&a2), reinterpret_cast<uint8_t*>(&a2) + sizeof(a2));
    packet.insert(packet.end(), reinterpret_cast<uint8_t*>(&a3), reinterpret_cast<uint8_t*>(&a3) + sizeof(a3));
    
    parser.parse_packet(packet.data(), packet.size(), 1000000000);
    
    assert(received.size() == 2);
    assert(received[0].add_order.symbol == "AAPL");
    assert(received[1].add_order.symbol == "GOOGL");
    
    std::cout << "PASS\n";
}

void test_statistics() {
    std::cout << "test_statistics... ";
    
    ITCHParser parser;
    std::vector<ParsedMessage> received;
    parser.set_handler([&](const ParsedMessage& m) { received.push_back(m); });
    
    // Send 5 valid messages
    for (int i = 0; i < 5; ++i) {
        AddOrderMessage a{};
        a.header.length = htons(sizeof(AddOrderMessage) - sizeof(ITCHHeader));
        a.header.type = static_cast<uint8_t>(ITCHMessageType::AddOrder);
        a.timestamp = htonll(1000000000 + i);
        a.order_ref = htonll(i + 1);
        a.side = 'B';
        a.shares = htonl(100);
        std::memcpy(a.stock, "AAPL    ", 8);
        a.price = htonl(1500000);
        
        parser.parse_packet(reinterpret_cast<uint8_t*>(&a), sizeof(a), 1000000000);
    }
    
    const auto& stats = parser.stats();
    assert(stats.messages_parsed.load() == 5);
    assert(stats.parse_errors.load() == 0);
    
    std::cout << "PASS\n";
}

int main() {
    std::cout << "Running ITCH Parser Tests\n";
    std::cout << "=========================\n";
    
    test_add_order();
    test_add_order_mpid();
    test_order_executed();
    test_order_cancel();
    test_trade();
    test_system_event();
    test_multiple_messages_in_packet();
    test_symbol_filter();
    test_statistics();
    
    std::cout << "\nAll tests passed!\n";
    return 0;
}