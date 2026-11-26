#include "tradeloop/matching_engine.hpp"
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <random>
#include <vector>

int main() {
    using namespace tradeloop;
    using Clock = std::chrono::steady_clock;
    constexpr std::size_t N = 100000;
    std::mt19937_64 rng(4321);
    std::vector<NewOrder> input;
    input.reserve(N);
    for (std::size_t i = 0; i < N; ++i) {
        auto side = rng() % 2 ? Side::Buy : Side::Sell;
        auto price = static_cast<Price>(10000 + static_cast<Price>(rng() % 101) - 50);
        input.push_back({i + 1, side, OrderType::Limit, price, 1 + (rng() % 10)});
    }
    MatchingEngine engine;
    std::vector<double> us;
    us.reserve(N);
    const auto start = Clock::now();
    std::size_t trades = 0;
    for (const auto& order : input) {
        const auto before = Clock::now();
        const auto result = engine.submit(order);
        const auto after = Clock::now();
        trades += result.trades.size();
        us.push_back(std::chrono::duration<double, std::micro>(after - before).count());
    }
    const auto finish = Clock::now();
    std::sort(us.begin(), us.end());
    const auto total_s = std::chrono::duration<double>(finish - start).count();
    auto pct = [&](double fraction){return us[static_cast<std::size_t>(fraction * (N - 1))];};
    std::cout << std::fixed << std::setprecision(3)
              << "orders=" << N << " trades=" << trades
              << " p50_us=" << pct(0.50) << " p99_us=" << pct(0.99)
              << " orders_per_sec=" << (N / total_s) << '\n';
    std::cout << "Scope: single-process engine.submit only; NOT Kafka, gateway, settlement or network.\n";
}
