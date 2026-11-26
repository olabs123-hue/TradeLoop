#include "tradeloop/indexed_bounded_matching_engine.hpp"
#include <charconv>
#include <cstdlib>
#include <new>
#include <cstdint>
#include <cstddef>
#include <iostream>
#include <limits>
#include <string>
#include <string_view>
using namespace tradeloop;

// Count global C++ new/new[] only inside bounded matching operations.
// Parsing/JSON/network/DB remain outside scope.
namespace {
thread_local bool in_matching_call = false;
std::uint64_t matching_allocations = 0;
void* alloc_global(std::size_t bytes) {
    if (in_matching_call) ++matching_allocations;
    if (void* ptr = std::malloc(bytes ? bytes : 1)) return ptr;
    throw std::bad_alloc();
}
}
void* operator new(std::size_t bytes) { return alloc_global(bytes); }
void* operator new[](std::size_t bytes) { return alloc_global(bytes); }
void operator delete(void* ptr) noexcept { std::free(ptr); }
void operator delete[](void* ptr) noexcept { std::free(ptr); }
void operator delete(void* ptr, std::size_t) noexcept { std::free(ptr); }
void operator delete[](void* ptr, std::size_t) noexcept { std::free(ptr); }

// Opt-in bounded grid; same newline JSON contract as matching_session.
// Explicitly limited: 512 resting slots, max order ID 100000, ticks 1..4096.
// Only choose this executable for experiments with known ID/price bounds.
// --skip-output N processes the first N commands without serializing output,
// then emits results of subsequent commands. The API uses N=history length,
// thus only the just-submitted order/cancel is serialized.
int main(int argc, char** argv) {
    std::size_t skip_output = 0;
    const bool interactive = argc == 2 && std::string_view(argv[1]) == "--interactive";
    const bool allocation_audit = argc == 2 && std::string_view(argv[1]) == "--allocation-audit";
    if (argc != 1 && !interactive && !allocation_audit) {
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
    std::size_t submitted = 0;
    std::size_t cancel_commands = 0;
    std::size_t rejected = 0;
    while (std::cin >> op) {
        if (processed == std::numeric_limits<std::size_t>::max()) return 2;
        ++processed;
        const bool emit = processed > skip_output && !allocation_audit;
        if (op == "N") {
            OrderId id; char side; Price price; Quantity qty;
            if (!(std::cin >> id >> side >> price >> qty)) return 2;
            if (side != 'B' && side != 'S') return 2;
            ++submitted;
            if (allocation_audit) in_matching_call = true;
            engine.submit_into({id,side=='B'?Side::Buy:Side::Sell,
                                OrderType::Limit,price,qty}, result);
            in_matching_call = false;
            if (result.status == OrderStatus::Rejected) ++rejected;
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
            ++cancel_commands;
            if (allocation_audit) in_matching_call = true;
            const bool canceled=engine.cancel(id);
            in_matching_call = false;
            if (emit)
                std::cout << "{\"canceled\":" << (canceled?"true":"false") << "}\n";
            if (interactive && emit) std::cout.flush();
        } else {
            return 2;
        }
    }
    // Reject mismatched batch sizes rather than silently producing no result.
    if (argc == 3 && processed <= skip_output) return 2;
    if (allocation_audit) {
        std::cerr << "ALLOC_AUDIT processed=" << processed
                  << " submitted=" << submitted
                  << " canceled=" << cancel_commands
                  << " rejected=" << rejected
                  << " intercepted_new_calls=" << matching_allocations << "\n";
    }
    return 0;
}
