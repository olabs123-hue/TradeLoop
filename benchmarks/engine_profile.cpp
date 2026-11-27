// Isolated C++17 engine-only benchmark. Not a full-platform latency test.
// Counts global scalar/array new calls made while MatchingEngine::submit runs.
// Does not count allocator-internal malloc, OS allocations or unrelated threads.
#include "tradeloop/matching_engine.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <new>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
std::atomic<std::uint64_t> allocation_calls{0};
thread_local bool measuring_allocations = false;

void* allocate(std::size_t bytes) {
    if (measuring_allocations) allocation_calls.fetch_add(1, std::memory_order_relaxed);
    if (void* ptr = std::malloc(bytes ? bytes : 1)) return ptr;
    throw std::bad_alloc();
}

double percentile(const std::vector<double>& sorted, double fraction) {
    const auto index = static_cast<std::size_t>(
        std::ceil(fraction * static_cast<double>(sorted.size()))) - 1;
    return sorted.at(std::min(index, sorted.size() - 1));
}

struct Sample {
    double p50_us, p95_us, p99_us, max_us, orders_per_sec;
    std::uint64_t allocations, orders_with_allocations, trades;
};
}  // namespace

void* operator new(std::size_t n) { return allocate(n); }
void* operator new[](std::size_t n) { return allocate(n); }
void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }
void operator delete[](void* p, std::size_t) noexcept { std::free(p); }

static Sample benchmark(std::size_t n, std::uint64_t seed, bool reserve_orders, bool reuse_result, bool recycle_nodes, bool recycle_levels, bool recycle_index) {
    using namespace tradeloop;
    using Clock = std::chrono::steady_clock;
    std::mt19937_64 rng(seed);
    std::vector<NewOrder> orders;
    orders.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        const Side side = (rng() & 1) ? Side::Buy : Side::Sell;
        const Price price = 10000 + static_cast<Price>(rng() % 101) - 50;
        orders.push_back({i + 1, side, OrderType::Limit, price, 1 + rng() % 10});
    }
    MatchingEngine engine;
    if (reserve_orders) engine.reserve_order_capacity(n);
    if (recycle_nodes) engine.set_order_node_cache_limit(1024);
    if (recycle_levels) engine.set_price_level_cache_limit(128);
    if (recycle_index) engine.set_order_index_cache_limit(1024);
    SubmitResult result_buffer;
    if (reuse_result) result_buffer.trades.reserve(64);
    std::vector<double> latency_us;
    latency_us.reserve(n);
    std::uint64_t total_allocations = 0, orders_with_allocations = 0, trades = 0;
    const auto batch_start = Clock::now();
    for (const auto& order : orders) {
        const auto before_count = allocation_calls.load(std::memory_order_relaxed);
        const auto before = Clock::now();
        measuring_allocations = true;
        if (reuse_result) engine.submit_into(order, result_buffer);
        else result_buffer = engine.submit(order);
        measuring_allocations = false;
        const auto after = Clock::now();
        const auto calls = allocation_calls.load(std::memory_order_relaxed) - before_count;
        total_allocations += calls;
        orders_with_allocations += calls != 0;
        trades += result_buffer.trades.size();
        latency_us.push_back(
            std::chrono::duration<double, std::micro>(after - before).count());
        if (result_buffer.status != OrderStatus::Accepted)
            throw std::runtime_error("unexpected rejected generated order");
    }
    const auto batch_end = Clock::now();
    std::sort(latency_us.begin(), latency_us.end());
    const double seconds = std::chrono::duration<double>(batch_end - batch_start).count();
    return {
        percentile(latency_us, .50), percentile(latency_us, .95),
        percentile(latency_us, .99), latency_us.back(),
        static_cast<double>(n) / seconds,
        total_allocations, orders_with_allocations, trades
    };
}

int main(int argc, char** argv) {
    try {
        std::size_t orders = 100000;
        std::uint64_t seed = 4321;
        std::string output;
        bool reserve_orders = false;
        bool reuse_result = false;
        bool recycle_nodes = false;
        bool recycle_levels = false;
        bool recycle_index = false;
        for (int i = 1; i < argc; ++i) {
            const std::string arg = argv[i];
            if (arg == "--reserve-orders") {
                reserve_orders = true;
            } else if (arg == "--reuse-result") {
                reuse_result = true;
            } else if (arg == "--recycle-nodes") {
                recycle_nodes = true;
            } else if (arg == "--recycle-levels") {
                recycle_levels = true;
            } else if (arg == "--recycle-index") {
                recycle_index = true;
            } else if ((arg == "--orders" || arg == "--seed" || arg == "--output") && i + 1 < argc) {
                const std::string value = argv[++i];
                if (arg == "--orders") orders = static_cast<std::size_t>(std::stoull(value));
                else if (arg == "--seed") seed = std::stoull(value);
                else output = value;
            } else {
                throw std::invalid_argument("usage: engine_profile [--orders 1..1000000] [--seed N] [--output FILE] [--reserve-orders] [--reuse-result] [--recycle-nodes] [--recycle-levels] [--recycle-index]");
            }
        }
        if (orders < 1 || orders > 1000000)
            throw std::invalid_argument("orders must be between 1 and 1000000");
        const Sample s = benchmark(orders, seed, reserve_orders, reuse_result, recycle_nodes, recycle_levels, recycle_index);
        std::cout << std::fixed << std::setprecision(3)
                  << "orders=" << orders << " seed=" << seed << " reserved=" << (reserve_orders ? "true" : "false")
                  << " reuse_result=" << (reuse_result ? "true" : "false")
                  << " recycle_nodes=" << (recycle_nodes ? "true" : "false")
                  << " recycle_levels=" << (recycle_levels ? "true" : "false")
                  << " recycle_index=" << (recycle_index ? "true" : "false")
                  << " p50_us=" << s.p50_us << " p95_us=" << s.p95_us
                  << " p99_us=" << s.p99_us << " orders_per_sec=" << s.orders_per_sec
                  << " new_calls=" << s.allocations
                  << " orders_with_new_calls=" << s.orders_with_allocations << "\n";
        std::cout << "Scope: single-threaded engine.submit only, including result creation; "
                     "global new/new[] interception, not all heap/OS allocations; "
                     "excludes API, Kafka, PostgreSQL, network and persistence.\n";
        if (!output.empty()) {
            std::ofstream file(output);
            if (!file) throw std::runtime_error("cannot open JSON output");
            file << std::fixed << std::setprecision(6)
                 << "{\n  \"schema_version\": 1,\n"
                 << "  \"scope\": \"single-process C++17 MatchingEngine::submit; not end-to-end\",\n"
                 << "  \"allocation_scope\": \"global new and new[] calls on benchmark thread during submit\",\n"
                 << "  \"orders\": " << orders << ",\n"
                 << "  \"seed\": " << seed << ",\n"
                 << "  \"reserved_order_capacity\": " << (reserve_orders ? "true" : "false") << ",\n"
                 << "  \"reuse_trade_result\": " << (reuse_result ? "true" : "false") << ",\n"
                 << "  \"recycle_order_nodes\": " << (recycle_nodes ? "true" : "false") << ",\n"
                 << "  \"recycle_price_levels\": " << (recycle_levels ? "true" : "false") << ",\n"
                 << "  \"recycle_order_index\": " << (recycle_index ? "true" : "false") << ",\n"
                 << "  \"trades\": " << s.trades << ",\n"
                 << "  \"p50_us\": " << s.p50_us << ",\n"
                 << "  \"p95_us\": " << s.p95_us << ",\n"
                 << "  \"p99_us\": " << s.p99_us << ",\n"
                 << "  \"max_us\": " << s.max_us << ",\n"
                 << "  \"orders_per_sec\": " << s.orders_per_sec << ",\n"
                 << "  \"operator_new_calls\": " << s.allocations << ",\n"
                 << "  \"orders_with_operator_new_calls\": " << s.orders_with_allocations
                 << "\n}\n";
            if (!file) throw std::runtime_error("cannot write JSON output");
        }
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "engine_profile: " << error.what() << '\n';
        return 2;
    }
}
