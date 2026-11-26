#include "tradeloop/matching_engine.hpp"

#include <algorithm>
#include <limits>
#include <stdexcept>

namespace tradeloop {

void MatchingEngine::reserve_order_capacity(std::size_t expected_orders) {
    index_.reserve(expected_orders);
    seen_ids_.reserve(expected_orders);
}

void MatchingEngine::set_order_node_cache_limit(std::size_t max_cached_nodes) {
    max_cached_nodes_ = max_cached_nodes;
    // Release surplus cached nodes when lowering the limit.
    while (recycled_nodes_.size() > max_cached_nodes_) recycled_nodes_.pop_back();
}

void MatchingEngine::recycle_removed_node(Queue& queue, Queue::iterator position) {
    if (max_cached_nodes_ && recycled_nodes_.size() < max_cached_nodes_) {
        recycled_nodes_.splice(recycled_nodes_.end(), queue, position);
    } else {
        queue.erase(position);
    }
}

void MatchingEngine::add_resting(const NewOrder& order, Quantity remainder) {
    if (order.side == Side::Buy) {
        auto& queue = bids_[order.price];
        if (recycled_nodes_.empty()) {
            queue.push_back({order.id, remainder});
        } else {
            queue.splice(queue.end(), recycled_nodes_, recycled_nodes_.begin());
            queue.back() = {order.id, remainder};
        }
        index_.emplace(order.id, Location{order.side, order.price, std::prev(queue.end())});
    } else {
        auto& queue = asks_[order.price];
        if (recycled_nodes_.empty()) {
            queue.push_back({order.id, remainder});
        } else {
            queue.splice(queue.end(), recycled_nodes_, recycled_nodes_.begin());
            queue.back() = {order.id, remainder};
        }
        index_.emplace(order.id, Location{order.side, order.price, std::prev(queue.end())});
    }
}

SubmitResult MatchingEngine::submit(const NewOrder& order) {
    SubmitResult result;
    submit_into(order, result);
    return result;
}

void MatchingEngine::submit_into(const NewOrder& order, SubmitResult& result) {
    result.status = OrderStatus::Rejected;
    result.reason.clear();
    result.filled = 0;
    result.resting = 0;
    result.canceled = 0;
    result.trades.clear();
    if (order.id == 0 || order.quantity == 0) {
        result.reason = "order ID and quantity must be positive";
        return;
    }
    if (order.type == OrderType::Limit && order.price <= 0) {
        result.reason = "limit order price must be positive";
        return;
    }
    if (seen_ids_.find(order.id) != seen_ids_.end()) {
        result.reason = "duplicate order ID";
        return;
    }
    // In the future gateway, risk checks and durable command admission happen before calling submit.
    seen_ids_.insert(order.id);
    result.status = OrderStatus::Accepted;
    Quantity remaining = order.quantity;

    if (order.side == Side::Buy) {
        while (remaining && !asks_.empty()) {
            auto best = asks_.begin();
            if (order.type == OrderType::Limit && best->first > order.price) break;
            auto& queue = best->second;
            auto& maker = queue.front();
            const Quantity matched = std::min(remaining, maker.remaining);
            result.trades.push_back({next_trade_id_++, maker.id, order.id, best->first, matched});
            remaining -= matched;
            maker.remaining -= matched;
            if (maker.remaining == 0) {
                index_.erase(maker.id);
                recycle_removed_node(queue, queue.begin());
                if (queue.empty()) asks_.erase(best);
            }
        }
    } else {
        while (remaining && !bids_.empty()) {
            auto best = bids_.begin();
            if (order.type == OrderType::Limit && best->first < order.price) break;
            auto& queue = best->second;
            auto& maker = queue.front();
            const Quantity matched = std::min(remaining, maker.remaining);
            result.trades.push_back({next_trade_id_++, maker.id, order.id, best->first, matched});
            remaining -= matched;
            maker.remaining -= matched;
            if (maker.remaining == 0) {
                index_.erase(maker.id);
                recycle_removed_node(queue, queue.begin());
                if (queue.empty()) bids_.erase(best);
            }
        }
    }
    result.filled = order.quantity - remaining;
    if (order.type == OrderType::Limit && remaining) {
        add_resting(order, remaining);
        result.resting = remaining;
    } else {
        result.canceled = remaining; // market orders are immediate-or-cancel
    }
    return;
}

bool MatchingEngine::cancel(OrderId id) {
    auto location = index_.find(id);
    if (location == index_.end()) return false;
    const auto side = location->second.side;
    const auto price = location->second.price;
    if (side == Side::Buy) {
        auto level = bids_.find(price);
        if (level == bids_.end()) throw std::logic_error("missing bid level");
        recycle_removed_node(level->second, location->second.it);
        if (level->second.empty()) bids_.erase(level);
    } else {
        auto level = asks_.find(price);
        if (level == asks_.end()) throw std::logic_error("missing ask level");
        recycle_removed_node(level->second, location->second.it);
        if (level->second.empty()) asks_.erase(level);
    }
    index_.erase(location);
    return true;
}

std::vector<Level> MatchingEngine::bids(std::size_t max_levels) const {
    std::vector<Level> out;
    for (const auto& [price, queue] : bids_) {
        if (out.size() >= max_levels) break;
        Quantity total = 0;
        for (const auto& order : queue) {
            if (order.remaining > std::numeric_limits<Quantity>::max() - total)
                throw std::overflow_error("aggregate bid quantity overflow");
            total += order.remaining;
        }
        out.push_back({price, total});
    }
    return out;
}

std::vector<Level> MatchingEngine::asks(std::size_t max_levels) const {
    std::vector<Level> out;
    for (const auto& [price, queue] : asks_) {
        if (out.size() >= max_levels) break;
        Quantity total = 0;
        for (const auto& order : queue) {
            if (order.remaining > std::numeric_limits<Quantity>::max() - total)
                throw std::overflow_error("aggregate ask quantity overflow");
            total += order.remaining;
        }
        out.push_back({price, total});
    }
    return out;
}

} // namespace tradeloop
