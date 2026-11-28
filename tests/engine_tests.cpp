#include "tradeloop/matching_engine.hpp"
#include "tradeloop/bounded_matching_engine.hpp"
#include "tradeloop/indexed_bounded_matching_engine.hpp"

#include <algorithm>
#ifdef NDEBUG
#undef NDEBUG  // Keep assertions enabled in Release/CI.
#endif
#include <cassert>
#include <cstdint>
#include <iostream>
#include <random>
#include <vector>

using namespace tradeloop;

// Deliberately simpler O(n) oracle: independent of production map/list index.
struct ReferenceBook {
    struct Entry { OrderId id; Side side; Price price; Quantity remaining; std::uint64_t arrival; };
    std::vector<Entry> resting;
    std::vector<OrderId> used;
    std::uint64_t seq = 0;
    std::uint64_t trade = 1;
    SubmitResult submit(const NewOrder& x) {
        SubmitResult r;
        if (!x.id || !x.quantity || (x.type == OrderType::Limit && x.price <= 0)) return r;
        if (std::find(used.begin(), used.end(), x.id) != used.end()) return r;
        used.push_back(x.id);
        r.status = OrderStatus::Accepted;
        Quantity left = x.quantity;
        while (left) {
            std::size_t best = resting.size();
            for (std::size_t i = 0; i < resting.size(); ++i) {
                const auto& e = resting[i];
                if (e.side == x.side) continue;
                if (x.type == OrderType::Limit &&
                    (x.side == Side::Buy ? e.price > x.price : e.price < x.price)) continue;
                if (best == resting.size() ||
                    (x.side == Side::Buy ? e.price < resting[best].price : e.price > resting[best].price) ||
                    (e.price == resting[best].price && e.arrival < resting[best].arrival)) best = i;
            }
            if (best == resting.size()) break;
            auto& maker = resting[best];
            const auto qty = std::min(left, maker.remaining);
            r.trades.push_back({trade++, maker.id, x.id, maker.price, qty});
            left -= qty;
            maker.remaining -= qty;
            if (!maker.remaining) resting.erase(resting.begin() + static_cast<std::ptrdiff_t>(best));
        }
        r.filled = x.quantity - left;
        if (x.type == OrderType::Limit && left) {
            resting.push_back({x.id, x.side, x.price, left, seq++});
            r.resting = left;
        } else r.canceled = left;
        return r;
    }
    bool cancel(OrderId id) {
        auto it = std::find_if(resting.begin(), resting.end(), [id](const Entry& e){return e.id == id;});
        if (it == resting.end()) return false;
        resting.erase(it);
        return true;
    }
    std::vector<Level> levels(Side side) const {
        std::vector<Level> out;
        for (const auto& x : resting) {
            if (x.side != side) continue;
            auto it = std::find_if(out.begin(), out.end(), [&](const Level& y){return y.price == x.price;});
            if (it == out.end()) out.push_back({x.price, x.remaining});
            else it->quantity += x.remaining;
        }
        std::sort(out.begin(), out.end(), [side](const Level& a, const Level& b){
            return side == Side::Buy ? a.price > b.price : a.price < b.price;
        });
        return out;
    }
};

void explicit_tests() {
    MatchingEngine m;
    assert(m.submit({1, Side::Sell, OrderType::Limit, 100, 7}).resting == 7);
    assert(m.submit({2, Side::Sell, OrderType::Limit, 100, 5}).resting == 5);
    auto r = m.submit({3, Side::Buy, OrderType::Limit, 101, 9});
    assert(r.status == OrderStatus::Accepted && r.filled == 9 && r.resting == 0);
    assert(r.trades.size() == 2 && r.trades[0].maker_id == 1 && r.trades[0].quantity == 7);
    assert(r.trades[1].maker_id == 2 && r.trades[1].quantity == 2);
    assert(m.asks() == std::vector<Level>({{100, 3}}));
    assert(!m.cancel(1) && m.cancel(2) && !m.cancel(2));
    assert(m.asks().empty());
    assert(m.submit({1, Side::Sell, OrderType::Limit, 10, 1}).status == OrderStatus::Rejected);
    assert(m.submit({4, Side::Buy, OrderType::Market, 0, 9}).canceled == 9);
    assert(!m.contains(4));
    assert(m.submit({5, Side::Buy, OrderType::Limit, 0, 1}).status == OrderStatus::Rejected);
    assert(m.submit({6, Side::Buy, OrderType::Limit, 100, 0}).status == OrderStatus::Rejected);
    MatchingEngine price;
    price.submit({1, Side::Sell, OrderType::Limit, 102, 1});
    price.submit({2, Side::Sell, OrderType::Limit, 101, 1});
    assert(price.submit({3, Side::Buy, OrderType::Market, 0, 1}).trades[0].maker_id == 2);
    assert(price.submit({4, Side::Buy, OrderType::Limit, 101, 1}).resting == 1);
    assert(price.bids()[0].price == 101 && price.asks()[0].price == 102);
}

void reusable_result_tests() {
    MatchingEngine engine;
    SubmitResult reusable;
    reusable.trades.reserve(8);
    const auto original_capacity = reusable.trades.capacity();
    engine.submit_into({1, Side::Sell, OrderType::Limit, 100, 2}, reusable);
    assert(reusable.status == OrderStatus::Accepted && reusable.resting == 2);
    engine.submit_into({2, Side::Buy, OrderType::Limit, 102, 1}, reusable);
    assert(reusable.trades.size() == 1 && reusable.trades[0].trade_id == 1);
    assert(reusable.filled == 1 && reusable.resting == 0);
    engine.submit_into({2, Side::Buy, OrderType::Limit, 102, 1}, reusable);
    assert(reusable.status == OrderStatus::Rejected);
    assert(reusable.reason == "duplicate order ID");
    assert(reusable.trades.empty() && reusable.filled == 0 && reusable.resting == 0);
    engine.submit_into({3, Side::Buy, OrderType::Limit, 102, 1}, reusable);
    assert(reusable.status == OrderStatus::Accepted && reusable.reason.empty());
    assert(reusable.trades.size() == 1 && reusable.trades[0].trade_id == 2);
    assert(reusable.trades.capacity() == original_capacity);
}

void recyclable_fifo_tests() {
    MatchingEngine engine;
    engine.reserve_order_capacity(64);
    engine.set_order_node_cache_limit(8);
    assert(engine.submit({1, Side::Sell, OrderType::Limit, 100, 1}).resting == 1);
    assert(engine.submit({2, Side::Sell, OrderType::Limit, 100, 1}).resting == 1);
    assert(engine.cancel(1));
    assert(engine.submit({3, Side::Sell, OrderType::Limit, 100, 1}).resting == 1);
    auto matched = engine.submit({4, Side::Buy, OrderType::Limit, 100, 2});
    assert(matched.trades.size() == 2);
    assert(matched.trades[0].maker_id == 2 && matched.trades[1].maker_id == 3);
    assert(engine.asks().empty());
    engine.set_order_node_cache_limit(0);
    assert(engine.submit({5, Side::Buy, OrderType::Limit, 99, 2}).resting == 2);
    assert(engine.cancel(5));
    assert(engine.resting_order_count() == 0);
}

// A detached empty price level may be reused at another price without
// changing price-time ordering or leaving stale resting orders.
void recycled_price_level_tests() {
    MatchingEngine engine;
    engine.set_price_level_cache_limit(2);
    engine.reserve_order_capacity(50);
    engine.set_order_node_cache_limit(4);
    ReferenceBook oracle;
    auto check = [&](const NewOrder& order) {
        auto a = engine.submit(order);
        auto b = oracle.submit(order);
        assert(a.status == b.status && a.trades == b.trades);
        assert(a.filled == b.filled && a.resting == b.resting && a.canceled == b.canceled);
        assert(engine.bids(20) == oracle.levels(Side::Buy));
        assert(engine.asks(20) == oracle.levels(Side::Sell));
    };
    check({1, Side::Sell, OrderType::Limit, 100, 1});
    check({2, Side::Sell, OrderType::Limit, 102, 1});
    assert(engine.cancel(1) == oracle.cancel(1));
    assert(engine.cancel(2) == oracle.cancel(2));
    check({3, Side::Sell, OrderType::Limit, 98, 2});
    check({4, Side::Sell, OrderType::Limit, 99, 1});
    check({5, Side::Buy, OrderType::Limit, 100, 3});
    assert(engine.resting_order_count() == 0);
    check({6, Side::Buy, OrderType::Limit, 90, 3});
    assert(engine.cancel(6) == oracle.cancel(6));
    engine.set_price_level_cache_limit(0); // releasing cached nodes must be safe
    check({7, Side::Buy, OrderType::Limit, 110, 2});
    assert(engine.cancel(7) == oracle.cancel(7));
    assert(engine.bids().empty() && engine.asks().empty());
}

void recycled_order_index_tests() {
    MatchingEngine engine;
    engine.reserve_order_capacity(32);
    engine.set_order_node_cache_limit(8);
    engine.set_price_level_cache_limit(8);
    engine.set_order_index_cache_limit(8);
    ReferenceBook reference;
    auto check = [&](const NewOrder& order) {
        const auto a = engine.submit(order);
        const auto b = reference.submit(order);
        assert(a.status == b.status && a.trades == b.trades);
        assert(a.filled == b.filled && a.resting == b.resting && a.canceled == b.canceled);
        assert(engine.bids(20) == reference.levels(Side::Buy));
        assert(engine.asks(20) == reference.levels(Side::Sell));
    };
    check({1, Side::Sell, OrderType::Limit, 100, 2});
    check({2, Side::Sell, OrderType::Limit, 101, 2});
    assert(engine.cancel(1) == reference.cancel(1));
    check({3, Side::Buy, OrderType::Limit, 102, 3});
    assert(engine.cancel(2) == reference.cancel(2));
    check({4, Side::Buy, OrderType::Limit, 99, 3});
    assert(engine.cancel(4) == reference.cancel(4));
    check({5, Side::Sell, OrderType::Limit, 98, 1});
    check({1, Side::Buy, OrderType::Limit, 100, 1}); // IDs cannot be reused
    engine.set_order_index_cache_limit(0);
    check({6, Side::Sell, OrderType::Limit, 120, 1});
    assert(engine.cancel(6) == reference.cancel(6));
    assert(engine.resting_order_count() == reference.resting.size());
}

// Exercise both halves of the resting-order index cache after maker fills.
void symmetric_order_index_reuse_tests() {
    MatchingEngine actual;
    ReferenceBook reference;
    actual.reserve_order_capacity(64);
    actual.set_order_node_cache_limit(16);
    actual.set_price_level_cache_limit(16);
    actual.set_order_index_cache_limit(16);
    const auto submit = [&](const NewOrder& x) {
        const auto got = actual.submit(x);
        const auto expected = reference.submit(x);
        assert(got.status == expected.status);
        assert(got.trades == expected.trades);
        assert(got.filled == expected.filled);
        assert(got.resting == expected.resting);
        assert(got.canceled == expected.canceled);
        assert(actual.bids(30) == reference.levels(Side::Buy));
        assert(actual.asks(30) == reference.levels(Side::Sell));
        assert(actual.resting_order_count() == reference.resting.size());
    };

    // Repeated sellers rest and are removed by buying takers.
    for (OrderId i = 1; i <= 12; ++i) {
        submit({i, Side::Sell, OrderType::Limit, 100, 1});
        submit({i + 100, Side::Buy, OrderType::Limit, 100, 1});
    }
    // Repeated buyers rest and are removed by selling takers.
    for (OrderId i = 13; i <= 24; ++i) {
        submit({i, Side::Buy, OrderType::Limit, 99, 1});
        submit({i + 100, Side::Sell, OrderType::Limit, 99, 1});
    }
    assert(actual.resting_order_count() == 0);
    // Verify a fully recycled node cannot resurrect an old, permanently used ID.
    submit({1, Side::Sell, OrderType::Limit, 100, 1});
    actual.set_order_index_cache_limit(0);
    submit({300, Side::Sell, OrderType::Limit, 105, 3});
    assert(actual.cancel(300) == reference.cancel(300));
    assert(actual.resting_order_count() == 0);
}

void bounded_capacity_tests() {
    BoundedMatchingEngine bounded(2, 9);
    SubmitResult out;
    out.trades.reserve(2);
    bounded.submit_into({1, Side::Sell, OrderType::Limit, 100, 2}, out);
    assert(out.status == OrderStatus::Accepted && bounded.contains(1));
    bounded.submit_into({2, Side::Sell, OrderType::Limit, 100, 2}, out);
    assert(out.status == OrderStatus::Accepted);
    bounded.submit_into({3, Side::Buy, OrderType::Limit, 99, 1}, out);
    assert(out.status == OrderStatus::Rejected && bounded.resting_order_count() == 2);
    bounded.submit_into({3, Side::Buy, OrderType::Limit, 101, 4}, out);
    assert(out.status == OrderStatus::Accepted && out.trades.size() == 2);
    assert(!bounded.contains(1) && !bounded.contains(2));
    assert(out.trades[0].maker_id == 1 && out.trades[1].maker_id == 2);
    assert(bounded.resting_order_count() == 0);
    assert(!bounded.cancel(1));
    bounded.submit_into({3, Side::Buy, OrderType::Limit, 101, 1}, out);
    assert(out.status == OrderStatus::Rejected && out.trades.empty());
    bounded.submit_into({10, Side::Buy, OrderType::Limit, 101, 1}, out);
    assert(out.status == OrderStatus::Rejected);
    bounded.submit_into({4, Side::Sell, OrderType::Limit, 104, 1}, out);
    assert(out.status == OrderStatus::Accepted && bounded.contains(4));
    assert(bounded.cancel(4) && !bounded.contains(4));
    assert(!bounded.cancel(4));
    bounded.submit_into({5, Side::Sell, OrderType::Limit, 104, 1}, out);
    assert(out.status == OrderStatus::Accepted && bounded.contains(5));
    assert(!bounded.contains(4) && !bounded.cancel(4));
    BoundedMatchingEngine small(2, 9);
    SubmitResult unreserved;
    small.submit_into({1, Side::Sell, OrderType::Limit, 100, 1}, unreserved);
    assert(unreserved.status == OrderStatus::Rejected && small.resting_order_count() == 0);
    unreserved.trades.reserve(2);
    small.submit_into({1, Side::Sell, OrderType::Limit, 100, 1}, unreserved);
    assert(unreserved.status == OrderStatus::Accepted);
}

void bounded_reference_comparison() {
    std::mt19937_64 rng(0xB0ADED);
    for (int round = 0; round < 50; ++round) {
        BoundedMatchingEngine bounded(256, 512);
        ReferenceBook reference;
        SubmitResult out;
        out.trades.reserve(256);
        OrderId next_id = 1;
        for (int step = 0; step < 200; ++step) {
            if ((rng() % 5 == 0) && next_id > 1) {
                const OrderId id = 1 + rng() % (next_id - 1);
                assert(bounded.cancel(id) == reference.cancel(id));
            } else {
                const NewOrder x{next_id++,
                    (rng() % 2 ? Side::Buy : Side::Sell),
                    (rng() % 6 == 0 ? OrderType::Market : OrderType::Limit),
                    static_cast<Price>(90 + rng() % 21),
                    static_cast<Quantity>(1 + rng() % 10)};
                bounded.submit_into(x, out);
                const SubmitResult expected = reference.submit(x);
                assert(out.status == expected.status);
                assert(out.trades == expected.trades);
                assert(out.filled == expected.filled);
                assert(out.resting == expected.resting);
                assert(out.canceled == expected.canceled);
            }
            assert(bounded.bids(100) == reference.levels(Side::Buy));
            assert(bounded.asks(100) == reference.levels(Side::Sell));
            assert(bounded.resting_order_count() == reference.resting.size());
            for (OrderId id = 1; id < next_id; ++id) {
                const bool reference_contains = std::any_of(reference.resting.begin(), reference.resting.end(),
                    [id](const ReferenceBook::Entry& e) { return e.id == id; });
                assert(bounded.contains(id) == reference_contains);
            }
        }
    }
}

void indexed_bounded_tests() {
    IndexedBoundedMatchingEngine e(8, 50, 90, 110);
    SubmitResult r;
    r.trades.reserve(8);
    e.submit_into({1, Side::Sell, OrderType::Limit, 103, 2}, r);
    e.submit_into({2, Side::Sell, OrderType::Limit, 100, 2}, r);
    e.submit_into({3, Side::Sell, OrderType::Limit, 100, 3}, r);
    assert(e.contains(1) && e.contains(2) && e.contains(3));
    e.submit_into({4, Side::Buy, OrderType::Limit, 105, 6}, r);
    assert(r.status == OrderStatus::Accepted && r.trades.size() == 3);
    assert(r.trades[0].maker_id == 2 && r.trades[1].maker_id == 3);
    assert(r.trades[2].maker_id == 1 && r.trades[2].quantity == 1);
    assert(!e.contains(2) && !e.contains(3) && e.contains(1));
    assert(e.cancel(1) && !e.contains(1));
    e.submit_into({5, Side::Buy, OrderType::Limit, 99, 1}, r);
    assert(r.status == OrderStatus::Accepted && e.contains(5));
    assert(e.cancel(5) && !e.cancel(5));
    e.submit_into({6, Side::Sell, OrderType::Limit, 500, 1}, r);
    assert(r.status == OrderStatus::Rejected && !e.contains(6));
    e.submit_into({6, Side::Sell, OrderType::Limit, 101, 1}, r);
    assert(r.status == OrderStatus::Accepted && e.contains(6));
    assert(e.asks() == std::vector<Level>({{101, 1}}));
}
// 10,000 independent bounded-grid command sequences (40 operations each).
// This checks the actual allocation-free matching implementation against the
// independent O(n) reference while keeping the price and ID bounds explicit.
void indexed_reference_comparison() {
    for (int round=0; round<10000; ++round) {
        std::mt19937_64 rng(0x1EDB00CULL +
            static_cast<std::uint64_t>(round) * 0x9e3779b97f4a7c15ULL);
        IndexedBoundedMatchingEngine indexed(256, 512, 80, 120);
        ReferenceBook reference;
        SubmitResult result;
        result.trades.reserve(256);
        OrderId next_id=1;
        for (int step=0; step<40; ++step) {
            if (step % 13 == 0) {
                // Rejected price outside the book's configured 80..120 band
                // must not mark the ID seen or alter resting/reference state.
                const NewOrder out_of_band{
                    next_id, Side::Buy, OrderType::Limit, 121, 1
                };
                indexed.submit_into(out_of_band, result);
                assert(result.status == OrderStatus::Rejected);
                assert(result.reason == "limit price outside configured grid");
                assert(!indexed.contains(next_id));
            } else if (next_id>1 && rng()%5==0) {
                const auto id=1+rng()%(next_id-1);
                assert(indexed.cancel(id)==reference.cancel(id));
            } else {
                const NewOrder order{
                    next_id++,rng()%2?Side::Buy:Side::Sell,
                    rng()%6==0?OrderType::Market:OrderType::Limit,
                    static_cast<Price>(90+rng()%21),
                    static_cast<Quantity>(1+rng()%10)
                };
                indexed.submit_into(order,result);
                const auto expected=reference.submit(order);
                assert(result.status==expected.status);
                assert(result.trades==expected.trades);
                assert(result.filled==expected.filled);
                assert(result.resting==expected.resting);
                assert(result.canceled==expected.canceled);
            }
            assert(indexed.bids(100)==reference.levels(Side::Buy));
            assert(indexed.asks(100)==reference.levels(Side::Sell));
            assert(indexed.resting_order_count()==reference.resting.size());
        }
        // Every seed also exercises the resting-slot capacity boundary,
        // verifies zero state changes on rejection, and reuses the rejected ID.
        IndexedBoundedMatchingEngine capped(1, 3, 80, 120);
        ReferenceBook capped_reference;
        SubmitResult cap_result;
        cap_result.trades.reserve(1);
        capped.submit_into({1, Side::Sell, OrderType::Limit, 100, 1}, cap_result);
        assert(cap_result.status == OrderStatus::Accepted);
        assert(cap_result.trades == capped_reference.submit(
            {1, Side::Sell, OrderType::Limit, 100, 1}).trades);
        capped.submit_into({2, Side::Sell, OrderType::Limit, 102, 1}, cap_result);
        assert(cap_result.status == OrderStatus::Rejected);
        assert(cap_result.reason == "resting capacity reached");
        assert(capped.asks() == capped_reference.levels(Side::Sell));
        capped.submit_into({2, Side::Buy, OrderType::Market, 0, 1}, cap_result);
        const auto market_ref = capped_reference.submit(
            {2, Side::Buy, OrderType::Market, 0, 1});
        assert(cap_result.status == market_ref.status);
        assert(cap_result.trades == market_ref.trades);
        assert(capped.resting_order_count() == 0);
        assert(!capped.cancel(1) && !capped_reference.cancel(1));
    }
}

void indexed_default_rejection_boundaries() {
    // The actual bounded executable uses a 1..4096 tick collar, 512
    // resting slots, 100000 IDs, and a 512-trade preallocated result buffer.
    IndexedBoundedMatchingEngine engine(2, 100000, 95, 105);
    SubmitResult result;
    result.trades.reserve(2);
    result.reason.reserve(128);
    engine.submit_into({100000, Side::Sell, OrderType::Limit, 100, 1}, result);
    assert(result.status == OrderStatus::Accepted);
    engine.submit_into({100001, Side::Buy, OrderType::Limit, 100, 1}, result);
    assert(result.status == OrderStatus::Rejected &&
           result.reason == "order ID outside configured range");
    engine.submit_into({1, Side::Buy, OrderType::Limit, 106, 1}, result);
    assert(result.status == OrderStatus::Rejected &&
           result.reason == "limit price outside configured grid");
    engine.submit_into({1, Side::Sell, OrderType::Limit, 100, 1}, result);
    assert(result.status == OrderStatus::Accepted);
    engine.submit_into({2, Side::Sell, OrderType::Limit, 104, 1}, result);
    assert(result.status == OrderStatus::Rejected &&
           result.reason == "resting capacity reached");
    assert(engine.resting_order_count() == 2 && !engine.contains(2));
    assert(engine.contains(100000) && engine.contains(1));

    IndexedBoundedMatchingEngine short_buffer(2, 100000, 95, 105);
    SubmitResult tiny;
    tiny.trades.reserve(1);
    tiny.reason.reserve(128);
    short_buffer.submit_into({1, Side::Sell, OrderType::Limit, 100, 1}, tiny);
    assert(tiny.status == OrderStatus::Rejected &&
           tiny.reason == "trade buffer capacity too small");
    assert(short_buffer.resting_order_count() == 0);
    assert(!short_buffer.contains(1));
    tiny.trades.reserve(2);
    short_buffer.submit_into({1, Side::Sell, OrderType::Limit, 100, 1}, tiny);
    assert(tiny.status == OrderStatus::Accepted);
}

void sparse_external_order_id_tests() {
    // Distinct arbitrary 64-bit IDs occupy a preallocated fixed-size hash
    // table; resting slots recycle but historic IDs remain forbidden.
    IndexedBoundedMatchingEngine indexed(2, 3, 95, 105, true);
    SubmitResult r;
    r.trades.reserve(2);
    r.reason.reserve(128);
    constexpr OrderId huge = (1ULL << 62);
    constexpr OrderId next = huge + 12345;
    constexpr OrderId third = huge + 90000;
    constexpr OrderId fourth = huge + 90001;
    indexed.submit_into({huge, Side::Sell, OrderType::Limit, 100, 2}, r);
    assert(r.status == OrderStatus::Accepted && indexed.contains(huge));
    indexed.submit_into({next, Side::Buy, OrderType::Limit, 100, 1}, r);
    assert(r.status == OrderStatus::Accepted && r.trades.size() == 1);
    assert(r.trades[0].maker_id == huge && r.trades[0].taker_id == next);
    assert(indexed.cancel(huge) && !indexed.cancel(huge));
    indexed.submit_into({huge, Side::Sell, OrderType::Limit, 100, 1}, r);
    assert(r.status == OrderStatus::Rejected && r.reason == "duplicate order ID");
    indexed.submit_into({third, Side::Sell, OrderType::Limit, 102, 1}, r);
    assert(r.status == OrderStatus::Accepted && indexed.contains(third));
    indexed.submit_into({fourth, Side::Sell, OrderType::Limit, 103, 1}, r);
    assert(r.status == OrderStatus::Rejected &&
           r.reason == "session unique ID capacity reached");
    assert(!indexed.contains(fourth));
    assert(indexed.cancel(third));
    indexed.submit_into({fourth, Side::Sell, OrderType::Limit, 103, 1}, r);
    assert(r.status == OrderStatus::Rejected &&
           r.reason == "session unique ID capacity reached");
}

void sparse_external_reference_sequences() {
    for (int seed = 0; seed < 200; ++seed) {
        std::mt19937_64 rng(0x5A9EULL + static_cast<std::uint64_t>(seed));
        IndexedBoundedMatchingEngine actual(256, 512, 90, 110, true);
        ReferenceBook reference;
        SubmitResult result;
        result.trades.reserve(256);
        result.reason.reserve(128);
        const OrderId base = (1ULL << 56) + static_cast<OrderId>(seed) * 1024;
        OrderId next = base;
        for (int j = 0; j < 40; ++j) {
            if (j > 0 && rng() % 4 == 0) {
                const OrderId id = base + (rng() % (next-base));
                assert(actual.cancel(id) == reference.cancel(id));
            } else {
                const NewOrder order{
                    next++, rng() % 2 ? Side::Buy : Side::Sell,
                    rng() % 6 == 0 ? OrderType::Market : OrderType::Limit,
                    static_cast<Price>(95 + rng() % 11),
                    static_cast<Quantity>(1 + rng() % 5)
                };
                actual.submit_into(order, result);
                const auto expected = reference.submit(order);
                assert(result.status == expected.status && result.trades == expected.trades);
                assert(result.filled == expected.filled &&
                       result.resting == expected.resting && result.canceled == expected.canceled);
            }
            assert(actual.bids(100) == reference.levels(Side::Buy));
            assert(actual.asks(100) == reference.levels(Side::Sell));
        }
    }
}

void randomized_reference_comparison() {
    std::mt19937_64 rng(0x7ADEC0DE);
    for (int round = 0; round < 50; ++round) {
        MatchingEngine actual;
        if (round % 2 == 0) actual.reserve_order_capacity(200);
        if (round % 3 == 0) actual.set_order_node_cache_limit(32);
        ReferenceBook reference;
        SubmitResult reusable;
        reusable.trades.reserve(64);
        std::uint64_t next_id = 1;
        for (int step = 0; step < 200; ++step) {
            if ((rng() % 5 == 0) && next_id > 1) {
                auto id = 1 + rng() % (next_id - 1);
                assert(actual.cancel(id) == reference.cancel(id));
            } else {
                NewOrder x;
                x.id = next_id++;
                x.side = rng() % 2 ? Side::Buy : Side::Sell;
                x.type = rng() % 6 == 0 ? OrderType::Market : OrderType::Limit;
                x.price = 90 + static_cast<Price>(rng() % 21);
                x.quantity = 1 + rng() % 10;
                SubmitResult a;
                if (round % 3 == 0) {
                    actual.submit_into(x, reusable);
                    a = reusable;
                } else {
                    a = actual.submit(x);
                }
                const auto b = reference.submit(x);
                assert(a.status == b.status && a.trades == b.trades);
                assert(a.filled == b.filled && a.resting == b.resting && a.canceled == b.canceled);
            }
            assert(actual.bids(100) == reference.levels(Side::Buy));
            assert(actual.asks(100) == reference.levels(Side::Sell));
            assert(actual.resting_order_count() == reference.resting.size());
            if (!actual.bids().empty() && !actual.asks().empty()) {
                assert(actual.bids()[0].price < actual.asks()[0].price);
            }
        }
    }
}

// 1,000 independently seeded command sequences. Each fresh sequence verifies
// every command outcome, trade identity, FIFO aggregate book, live-order count
// and crossed-book invariant against a simpler O(n) reference oracle.
void thousand_randomized_sequences() {
    constexpr int sequences = 1000;
    constexpr int operations_per_sequence = 40;
    for (int sequence = 0; sequence < sequences; ++sequence) {
        std::mt19937_64 rng(0x20261126ULL + static_cast<std::uint64_t>(sequence) * 0x9e3779b97f4a7c15ULL);
        MatchingEngine actual;
        ReferenceBook oracle;
        if (sequence % 2 == 0) actual.reserve_order_capacity(operations_per_sequence);
        if (sequence % 3 == 0) actual.set_order_node_cache_limit(16);
        if (sequence % 4 == 0) actual.set_price_level_cache_limit(8);
        if (sequence % 5 == 0) actual.set_order_index_cache_limit(16);
        OrderId next_id = 1;
        for (int step = 0; step < operations_per_sequence; ++step) {
            if (next_id > 1 && rng() % 6 == 0) {
                const OrderId cancel_id = 1 + rng() % (next_id - 1);
                assert(actual.cancel(cancel_id) == oracle.cancel(cancel_id));
            } else {
                const bool old_id = next_id > 1 && rng() % 13 == 0;
                const OrderId id = old_id ? 1 + rng() % (next_id - 1) : next_id++;
                const auto side = rng() % 2 == 0 ? Side::Buy : Side::Sell;
                const auto type = rng() % 7 == 0 ? OrderType::Market : OrderType::Limit;
                const Price price = (type == OrderType::Limit && rng() % 23 == 0)
                    ? 0 : static_cast<Price>(90 + rng() % 21);
                const Quantity qty = rng() % 29 == 0 ? 0 : 1 + rng() % 10;
                const NewOrder order{id, side, type, price, qty};
                const auto result = actual.submit(order);
                const auto expected = oracle.submit(order);
                assert(result.status == expected.status);
                assert(result.trades == expected.trades);
                assert(result.filled == expected.filled);
                assert(result.resting == expected.resting);
                assert(result.canceled == expected.canceled);
            }
            assert(actual.bids(100) == oracle.levels(Side::Buy));
            assert(actual.asks(100) == oracle.levels(Side::Sell));
            assert(actual.resting_order_count() == oracle.resting.size());
            if (!actual.bids().empty() && !actual.asks().empty()) {
                assert(actual.bids()[0].price < actual.asks()[0].price);
            }
        }
    }
}

int main() {
    explicit_tests();
    reusable_result_tests();
    recyclable_fifo_tests();
    recycled_price_level_tests();
    recycled_order_index_tests();
    symmetric_order_index_reuse_tests();
    bounded_capacity_tests();
    bounded_reference_comparison();
    indexed_bounded_tests();
    indexed_default_rejection_boundaries();
    sparse_external_order_id_tests();
    sparse_external_reference_sequences();
    indexed_reference_comparison();
    randomized_reference_comparison();
    thousand_randomized_sequences();
    std::cout << "PASS: bounded 10000 seeded oracle sequences, 200 sparse 64-bit ID sequences, boundary and legacy oracle checks\n";
}
