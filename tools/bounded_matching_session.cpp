#include "tradeloop/indexed_bounded_matching_engine.hpp"
#include <charconv>
#include <cstddef>
#include <iostream>
#include <limits>
#include <string>
#include <string_view>
using namespace tradeloop;

// Opt-in bounded grid; same newline JSON contract as matching_session.
// Explicitly limited: 512 resting slots, max order ID 100000, ticks 1..4096.
// Only choose this executable for experiments with known ID/price bounds.
// --skip-output N processes the first N commands without serializing output,
// then emits results of subsequent commands. The API uses N=history length,
// thus only the just-submitted order/cancel is serialized.
int main(int argc, char** argv) {
    std::size_t skip_output = 0;
    const bool interactive = argc == 2 && std::string_view(argv[1]) == "--interactive";
    if (argc != 1 && !interactive) {
        if (argc != 3 || std::string_view(argv[1]) != "--skip-output") {
            std::cerr << "usage: matching_session [--skip-output N | --interactive]\n";
            return 2;
        }
        const auto value = std::string_view(argv[2]);
        if (value.empty()) return 2;
        const auto parse = std::from_chars(value.data(),value.data()+value.size(),skip_output);
        if (parse.ec != std::errc{} || parse.ptr != value.data()+value.size()) return 2;
    }
    IndexedBoundedMatchingEngine engine(512, 100000, 1, 4096);
    SubmitResult result;
    result.trades.reserve(512);
    std::string op;
    std::size_t processed = 0;
    while (std::cin >> op) {
        if (processed == std::numeric_limits<std::size_t>::max()) return 2;
        ++processed;
        const bool emit = processed > skip_output;
        if (op == "N") {
            OrderId id; char side; Price price; Quantity qty;
            if (!(std::cin >> id >> side >> price >> qty)) return 2;
            if (side != 'B' && side != 'S') return 2;
            engine.submit_into({id,side=='B'?Side::Buy:Side::Sell,
                                OrderType::Limit,price,qty}, result);
            if (!emit) continue;
            std::cout << "{\"accepted\":"
                      << (result.status==OrderStatus::Accepted?"true":"false")
                      << ",\"trades\":[";
            for (std::size_t i=0;i<result.trades.size();++i) {
                const auto& trade=result.trades[i];
                if (i) std::cout << ',';
                std::cout << "{\"id\":" << trade.trade_id
                          << ",\"maker\":" << trade.maker_id
                          << ",\"taker\":" << trade.taker_id
                          << ",\"price\":" << trade.price
                          << ",\"quantity\":" << trade.quantity << "}";
            }
            std::cout << "],\"resting\":" << result.resting
                      << ",\"filled\":" << result.filled << "}\n";
            if (interactive) std::cout.flush();
        } else if (op == "C") {
            OrderId id;
            if (!(std::cin >> id)) return 2;
            const bool canceled=engine.cancel(id);
            if (emit)
                std::cout << "{\"canceled\":" << (canceled?"true":"false") << "}\n";
            if (interactive && emit) std::cout.flush();
        } else {
            return 2;
        }
    }
    // Reject mismatched batch sizes rather than silently producing no result.
    if (argc == 3 && processed <= skip_output) return 2;
    return 0;
}
