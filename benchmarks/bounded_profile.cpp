// Experimental bounded matching hot-path allocation check.
// Assesses a restricted alternating one-resting-order/one-crossing-order load.
// Not a general exchange throughput or all-workloads no-allocation guarantee.
#include "tradeloop/bounded_matching_engine.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <new>
#include <stdexcept>
#include <vector>

namespace {
std::atomic<std::uint64_t> counted{0};
thread_local bool active = false;
void* tracked_allocate(std::size_t n) {
    if (active) counted.fetch_add(1, std::memory_order_relaxed);
    if (auto* p = std::malloc(n ? n : 1)) return p;
    throw std::bad_alloc();
}
}  // namespace

void* operator new(std::size_t n) { return tracked_allocate(n); }
void* operator new[](std::size_t n) { return tracked_allocate(n); }
void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }
void operator delete[](void* p, std::size_t) noexcept { std::free(p); }

int main() {
    try {
        using namespace tradeloop;
        using Clock = std::chrono::steady_clock;
        constexpr std::size_t pairs = 10000;
        BoundedMatchingEngine bounded(8, pairs * 2);
        MatchingEngine oracle;
        SubmitResult reused;
        reused.trades.reserve(8);  // all output capacity committed before timing
        std::vector<double> latency;
        latency.reserve(pairs * 2);
        std::uint64_t calls = 0;
        const auto started = Clock::now();
        for (std::size_t i = 0; i < pairs; ++i) {
            for (int leg = 0; leg < 2; ++leg) {
                const NewOrder order{
                    2 * i + static_cast<std::size_t>(leg) + 1,
                    leg ? Side::Buy : Side::Sell,
                    OrderType::Limit,
                    leg ? 101 : 100,
                    1
                };
                const auto before_count = counted.load(std::memory_order_relaxed);
                const auto before = Clock::now();
                active = true;
                bounded.submit_into(order, reused);
                active = false;
                const auto after = Clock::now();
                const auto delta = counted.load(std::memory_order_relaxed) - before_count;
                calls += delta;
                latency.push_back(std::chrono::duration<double, std::micro>(after - before).count());
                const auto expected = oracle.submit(order);
                if (reused.status != expected.status || reused.trades != expected.trades ||
                    reused.filled != expected.filled || reused.resting != expected.resting ||
                    reused.canceled != expected.canceled) {
                    throw std::runtime_error("bounded matcher disagrees with standard matcher");
                }
            }
        }
        const double seconds = std::chrono::duration<double>(Clock::now() - started).count();
        std::sort(latency.begin(), latency.end());
        const auto p99_index = static_cast<std::size_t>(std::ceil(.99 * latency.size())) - 1;
        const double p99 = latency.at(p99_index);
        if (calls != 0) throw std::runtime_error("bounded accepted hot path allocated");
        if (bounded.resting_order_count() != 0) throw std::runtime_error("book not empty");
        std::cout << std::fixed << std::setprecision(3)
                  << "PASS bounded_pairs=" << pairs
                  << " accepted_orders=" << 2 * pairs
                  << " intercepted_new_calls=" << calls
                  << " p99_us=" << p99
                  << " overall_orders_per_sec=" << (2 * pairs / seconds) << '\n';
        std::cout << "Scope: bounded preallocated engine, alternating sell/buy only; "
                     "p99 excludes oracle but throughput includes validation; "
                     "not API, Kafka, PostgreSQL, mixed order book or full-system latency.\n";
        return 0;
    } catch (const std::exception& e) {
        active = false;
        std::cerr << "FAIL bounded_profile: " << e.what() << '\n';
        return 1;
    }
}
