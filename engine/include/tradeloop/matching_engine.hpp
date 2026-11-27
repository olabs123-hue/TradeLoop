#pragma once

#include <cstdint>
#include <list>
#include <map>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace tradeloop {

using OrderId = std::uint64_t;
using Price = std::int64_t;   // integer price ticks (never floating point)
using Quantity = std::uint64_t;

enum class Side { Buy, Sell };
enum class OrderType { Limit, Market };
enum class OrderStatus { Accepted, Rejected };

struct NewOrder {
    OrderId id{};
    Side side{Side::Buy};
    OrderType type{OrderType::Limit};
    Price price{};           // price must be > 0 for limit orders; ignored for market orders
    Quantity quantity{};
};

struct Trade {
    std::uint64_t trade_id{};
    OrderId maker_id{};
    OrderId taker_id{};
    Price price{};           // resting maker price
    Quantity quantity{};
    bool operator==(const Trade& o) const {
        return trade_id == o.trade_id && maker_id == o.maker_id && taker_id == o.taker_id &&
               price == o.price && quantity == o.quantity;
    }
};

struct SubmitResult {
    OrderStatus status{OrderStatus::Rejected};
    std::string reason;
    Quantity filled{};
    Quantity resting{};
    Quantity canceled{}; // unfilled market-order quantity, never posted to the book
    std::vector<Trade> trades;
};

struct Level {
    Price price{};
    Quantity quantity{};
    bool operator==(const Level& o) const { return price == o.price && quantity == o.quantity; }
};

class MatchingEngine {
public:
    // Optional capacity hint for a known workload; never changes matching semantics.
    // Reserve before the timed workload, not during latency measurement.
    void reserve_order_capacity(std::size_t expected_orders);
    // Opt-in bounded cache of removed FIFO list nodes; disabled by default.
    // Call before submitting orders; single-writer engine only.
    void set_order_node_cache_limit(std::size_t max_cached_nodes);
    // Opt-in reuse of emptied std::map price-level nodes, per side. Off by default.
    // Limits and vector reserves are set before the timed matching workload.
    void set_price_level_cache_limit(std::size_t max_cached_levels_per_side);
    // Opt-in reuse of removed unordered_map index nodes; off by default.
    void set_order_index_cache_limit(std::size_t max_cached_indices);
    SubmitResult submit(const NewOrder& order);
    // Reuse an existing result's trade-vector capacity across submissions.
    // The result is overwritten (including on rejection); do not share it across threads.
    void submit_into(const NewOrder& order, SubmitResult& result);
    bool cancel(OrderId id);
    std::vector<Level> bids(std::size_t max_levels = 10) const;
    std::vector<Level> asks(std::size_t max_levels = 10) const;
    std::size_t resting_order_count() const { return index_.size(); }
    bool contains(OrderId id) const { return index_.find(id) != index_.end(); }

private:
    struct RestingOrder {
        OrderId id;
        Quantity remaining;
    };
    using Queue = std::list<RestingOrder>;
    using BidBook = std::map<Price, Queue, std::greater<Price>>;
    using AskBook = std::map<Price, Queue>;
    struct Location {
        Side side;
        Price price;
        Queue::iterator it;
    };

    BidBook bids_;
    AskBook asks_;
    Queue recycled_nodes_;
    std::size_t max_cached_nodes_{0};
    std::size_t max_cached_levels_per_side_{0};
    std::vector<BidBook::node_type> recycled_bid_levels_;
    std::vector<AskBook::node_type> recycled_ask_levels_;
    std::unordered_map<OrderId, Location> index_;
    std::size_t max_cached_indices_{0};
    std::vector<decltype(index_)::node_type> recycled_index_nodes_;
    std::unordered_set<OrderId> seen_ids_; // IDs cannot be reused, even after a fill/cancel
    std::uint64_t next_trade_id_{1};

    void add_resting(const NewOrder& order, Quantity remainder);
    void add_index(OrderId id, const Location& location);
    void remove_index(OrderId id);
    void recycle_removed_node(Queue& queue, Queue::iterator position);
    BidBook::iterator bid_level(Price price);
    AskBook::iterator ask_level(Price price);
    void recycle_bid_level(BidBook::iterator level);
    void recycle_ask_level(AskBook::iterator level);
};

} // namespace tradeloop
