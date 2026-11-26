// Bounded mixed-operation validation: FIFO submissions, cancels, slot reuse.
// Measures new/new[] on bounded engine only, never the independent oracle.
#include "tradeloop/indexed_bounded_matching_engine.hpp"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <new>
#include <stdexcept>
#include <vector>

namespace {
std::atomic<std::uint64_t> calls{0};
thread_local bool measuring=false;
void* allocate(std::size_t n) {
    if (measuring) calls.fetch_add(1, std::memory_order_relaxed);
    if (void* p=std::malloc(n?n:1)) return p;
    throw std::bad_alloc();
}
double p99(std::vector<double>& samples) {
    std::sort(samples.begin(),samples.end());
    return samples.at(static_cast<std::size_t>(std::ceil(.99*samples.size()))-1);
}
} // namespace

void* operator new(std::size_t n) { return allocate(n); }
void* operator new[](std::size_t n) { return allocate(n); }
void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p,std::size_t) noexcept { std::free(p); }
void operator delete[](void* p,std::size_t) noexcept { std::free(p); }

int main() {
    using namespace tradeloop;
    using Clock=std::chrono::steady_clock;
    try {
        constexpr std::size_t cycles=5000;
        IndexedBoundedMatchingEngine bounded(16,cycles*4,90,110);
        MatchingEngine reference;
        SubmitResult result;
        result.trades.reserve(16);
        std::vector<double> submit_us, cancel_us;
        submit_us.reserve(cycles*4);
        cancel_us.reserve(cycles);
        std::uint64_t fills=0;
        for (std::size_t i=0;i<cycles;++i) {
            const OrderId base=4*i+1;
            // Two sellers at same price preserve FIFO; one higher-price seller
            // is cancelled; a crossing buyer fills the two earlier makers.
            const NewOrder orders[]={
                {base,Side::Sell,OrderType::Limit,100,1},
                {base+1,Side::Sell,OrderType::Limit,100,1},
                {base+2,Side::Sell,OrderType::Limit,102,1},
                {base+3,Side::Buy,OrderType::Limit,101,2}
            };
            for (int j=0;j<4;++j) {
                if (j==3) {
                    const auto before=Clock::now();
                    measuring=true;
                    const bool cancelled=bounded.cancel(base+2);
                    measuring=false;
                    const auto after=Clock::now();
                    cancel_us.push_back(std::chrono::duration<double,std::micro>(after-before).count());
                    if (cancelled!=reference.cancel(base+2) || !cancelled)
                        throw std::runtime_error("cancel mismatch");
                }
                const auto before=Clock::now();
                measuring=true;
                bounded.submit_into(orders[j],result);
                measuring=false;
                const auto after=Clock::now();
                submit_us.push_back(std::chrono::duration<double,std::micro>(after-before).count());
                const auto expected=reference.submit(orders[j]);
                if (result.status!=expected.status || result.trades!=expected.trades ||
                    result.filled!=expected.filled || result.resting!=expected.resting ||
                    result.canceled!=expected.canceled)
                    throw std::runtime_error("order mismatch");
                fills+=result.trades.size();
            }
            if (bounded.resting_order_count()!=0 || !bounded.asks().empty() ||
                !bounded.bids().empty() || bounded.contains(base+2))
                throw std::runtime_error("stale position/index after slot reuse");
        }
        const auto observed=calls.load(std::memory_order_relaxed);
        if (observed!=0) throw std::runtime_error("instrumented allocation in mixed hot path");
        if (fills!=cycles*2) throw std::runtime_error("unexpected fill count");
        std::cout<<std::fixed<<std::setprecision(3)
                 <<"PASS indexed_mixed_orders="<<submit_us.size()
                 <<" cancels="<<cancel_us.size()
                 <<" fills="<<fills
                 <<" intercepted_new_calls="<<observed
                 <<" submit_p99_us="<<p99(submit_us)
                 <<" cancel_p99_us="<<p99(cancel_us)<<'\n';
        std::cout<<"Scope: fixed 16-slot and 21-tick preallocated price-indexed engine, deterministic "
                    "submit/cancel/fill cycles, single thread; not Kafka or settlement.\n";
        return 0;
    } catch(const std::exception& e) {
        measuring=false;
        std::cerr<<"FAIL indexed_mixed_profile: "<<e.what()<<'\n';
        return 1;
    }
}
