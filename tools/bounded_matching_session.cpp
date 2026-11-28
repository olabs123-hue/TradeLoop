#include "tradeloop/indexed_bounded_matching_engine.hpp"
#include <charconv>
#include <algorithm>
#include <chrono>
#include <iomanip>
#include <vector>
#include <cstdlib>
#include <new>
#include <cstdint>
#include <cstddef>
#include <iostream>
#include <limits>
#include <string>
#include <string_view>
#include <stdexcept>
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
// 512 resting slots, up to 100000 distinct 64-bit external IDs, <=4096 price ticks.
// Only choose this executable for experiments with known ID/price bounds.
// --skip-output N processes the first N commands without serializing output,
// then emits results of subsequent commands. The API uses N=history length,
// thus only the just-submitted order/cancel is serialized.
int main(int argc, char** argv) {
    std::size_t skip_output = 0;
    const bool interactive = argc == 2 && std::string_view(argv[1]) == "--interactive";
    const bool allocation_audit = argc == 2 && std::string_view(argv[1]) == "--allocation-audit";
    const bool profile_matching = argc == 2 && std::string_view(argv[1]) == "--profile-matching";
    if (argc != 1 && !interactive && !allocation_audit && !profile_matching) {
        if (argc != 3 || std::string_view(argv[1]) != "--skip-output") {
            std::cerr << "usage: bounded_matching_session [--skip-output N | --interactive | --allocation-audit | --profile-matching]\n";
            return 2;
        }
        const auto value = std::string_view(argv[2]);
        if (value.empty()) return 2;
        const auto parse = std::from_chars(value.data(),value.data()+value.size(),skip_output);
        if (parse.ec != std::errc{} || parse.ptr != value.data()+value.size()) return 2;
    }
    const auto price_setting = [](const char* name, Price fallback) -> Price {
        const char* setting = std::getenv(name);
        if (!setting || !*setting) return fallback;
        const std::string_view value(setting);
        Price parsed{};
        const auto result = std::from_chars(value.data(), value.data()+value.size(), parsed);
        if (result.ec != std::errc{} || result.ptr != value.data()+value.size())
            throw std::invalid_argument("invalid configured price band");
        return parsed;
    };
    Price low = 1, high = 4096;
    try {
        low = price_setting("TRADELOOP_PRICE_LOW", 1);
        high = price_setting("TRADELOOP_PRICE_HIGH", 4096);
        if (low < 1 || high < low || high-low >= 4096)
            throw std::invalid_argument("invalid price band width");
    } catch (const std::invalid_argument&) {
        std::cerr << "invalid price band configuration\n";
        return 2;
    }
    // Narrow-capacity injection is explicitly limited to local acceptance tests.
    // Normal executable always reserves 512 resting slots and 512 trade outputs.
    std::size_t resting_limit = 512;
    std::size_t trade_buffer_limit = 512;
    const char* test_flag = std::getenv("TRADELOOP_TEST_REDUCED_CAPACITY");
    const bool reduced_test = test_flag && std::string_view(test_flag) == "1";
    const auto test_limit = [](const char* name, std::size_t fallback) {
        const char* setting = std::getenv(name);
        if (!setting || !*setting) return fallback;
        const std::string_view value(setting);
        std::size_t parsed{};
        const auto result = std::from_chars(value.data(), value.data()+value.size(), parsed);
        if (result.ec != std::errc{} || result.ptr != value.data()+value.size()
            || parsed > 512 || parsed < 1)
            throw std::invalid_argument("invalid test capacity setting");
        return parsed;
    };
    try {
        if (reduced_test) {
            resting_limit = test_limit("TRADELOOP_TEST_RESTING_SLOTS", 512);
            trade_buffer_limit = test_limit("TRADELOOP_TEST_TRADE_BUFFER", resting_limit);
        } else if (std::getenv("TRADELOOP_TEST_RESTING_SLOTS") ||
                   std::getenv("TRADELOOP_TEST_TRADE_BUFFER")) {
            throw std::invalid_argument("test capacity requires explicit test flag");
        }
    } catch (const std::invalid_argument&) {
        std::cerr << "invalid test capacity configuration\n";
        return 2;
    }
    IndexedBoundedMatchingEngine engine(resting_limit, 100000, low, high, true);
    SubmitResult result;
    result.trades.reserve(trade_buffer_limit);
    result.reason.reserve(128); // prewarm rejection strings outside measured matching operations
    std::string op;
    std::size_t processed = 0;
    std::size_t submitted = 0;
    std::size_t cancel_commands = 0;
    std::size_t rejected = 0;
    std::vector<double> submit_latencies_us;
    if (profile_matching) submit_latencies_us.reserve(100000);
    while (std::cin >> op) {
        if (processed == std::numeric_limits<std::size_t>::max()) return 2;
        ++processed;
        const bool emit = processed > skip_output && !allocation_audit && !profile_matching;
        if (op == "N") {
            OrderId id; char side; Price price; Quantity qty;
            if (!(std::cin >> id >> side >> price >> qty)) return 2;
            if (side != 'B' && side != 'S') return 2;
            ++submitted;
            const auto begin = std::chrono::steady_clock::now();
            if (allocation_audit || profile_matching) in_matching_call = true;
            engine.submit_into({id,side=='B'?Side::Buy:Side::Sell,
                                OrderType::Limit,price,qty}, result);
            in_matching_call = false;
            const auto end = std::chrono::steady_clock::now();
            if (profile_matching) {
                submit_latencies_us.push_back(
                    std::chrono::duration<double, std::micro>(end-begin).count());
            }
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
            std::cout << "]";
            if (result.status == OrderStatus::Rejected)
                std::cout << ",\"reason\":\"" << result.reason << "\"";
            std::cout << ",\"resting\":" << result.resting
                      << ",\"filled\":" << result.filled << "}\n";
            if (interactive) std::cout.flush();
        } else if (op == "C") {
            OrderId id;
            if (!(std::cin >> id)) return 2;
            ++cancel_commands;
            if (allocation_audit || profile_matching) in_matching_call = true;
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
    if (profile_matching) {
        if (submit_latencies_us.empty()) return 2;
        double total_us = 0.0;
        for (double sample : submit_latencies_us) total_us += sample;
        std::sort(submit_latencies_us.begin(), submit_latencies_us.end());
        const std::size_t rank = (submit_latencies_us.size()*99 + 99)/100 - 1;
        const double p99 = submit_latencies_us.at(rank);
        const double p50 = submit_latencies_us.at((submit_latencies_us.size()+1)/2 - 1);
        const double throughput = total_us > 0.0
            ? static_cast<double>(submitted)*1000000.0/total_us : 0.0;
        std::cerr << std::fixed << std::setprecision(3)
                  << "MATCH_PROFILE submitted=" << submitted
                  << " canceled=" << cancel_commands
                  << " rejected=" << rejected
                  << " intercepted_new_calls=" << matching_allocations
                  << " submit_p50_us=" << p50
                  << " submit_p99_us=" << p99
                  << " submit_calls_per_sec=" << throughput << "\n";
    }
    return 0;
}
