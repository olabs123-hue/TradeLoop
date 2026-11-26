#include "tradeloop/command_journal.hpp"
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <unistd.h>

// Reconstructs event stream from the authoritative local command journal.
// Output is newline-delimited JSON with stable IDs; Kafka publisher may replay
// entire export after a crash and downstream consumers must deduplicate IDs.
int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: journal_events JOURNAL_PATH\n";
        return 2;
    }
    try {
        if (::access(argv[1], F_OK) != 0) throw std::runtime_error("journal file does not exist");
        tradeloop::CommandJournal journal(argv[1]);
        tradeloop::MatchingEngine engine;
        std::uint64_t seq = 0;
        for (const auto& cmd : journal.commands()) {
            ++seq;
            if (cmd.kind == tradeloop::CommandKind::Cancel) {
                const bool canceled = engine.cancel(cmd.cancel_id);
                std::cout << "{\"schema_version\":1,\"event_id\":\"command:" << seq
                          << "\",\"command_seq\":" << seq
                          << ",\"type\":\"OrderCanceled\",\"order_id\":" << cmd.cancel_id
                          << ",\"canceled\":" << (canceled ? "true" : "false") << "}\n";
                continue;
            }
            const auto& o = cmd.order;
            const auto result = engine.submit(o);
            std::cout << "{\"schema_version\":1,\"event_id\":\"command:" << seq
                      << "\",\"command_seq\":" << seq
                      << ",\"type\":\"OrderProcessed\",\"order_id\":" << o.id
                      << ",\"side\":\"" << (o.side == tradeloop::Side::Buy ? "BUY" : "SELL")
                      << "\",\"order_type\":\"" << (o.type == tradeloop::OrderType::Limit ? "LIMIT" : "MARKET")
                      << "\",\"price_ticks\":" << o.price << ",\"quantity\":" << o.quantity
                      << ",\"accepted\":" << (result.status == tradeloop::OrderStatus::Accepted ? "true" : "false")
                      << ",\"filled\":" << result.filled << ",\"resting\":" << result.resting
                      << ",\"canceled\":" << result.canceled << "}\n";
            std::size_t i = 0;
            for (const auto& trade : result.trades) {
                std::cout << "{\"schema_version\":1,\"event_id\":\"fill:" << seq << ":" << ++i
                          << "\",\"command_seq\":" << seq
                          << ",\"type\":\"Fill\",\"trade_id\":" << trade.trade_id
                          << ",\"maker_id\":" << trade.maker_id << ",\"taker_id\":" << trade.taker_id
                          << ",\"price_ticks\":" << trade.price << ",\"quantity\":" << trade.quantity << "}\n";
            }
        }
    } catch (const std::exception& e) {
        std::cerr << "journal export failed: " << e.what() << '\n';
        return 1;
    }
}
