#pragma once
// Opt-in teaching prototype: bounded storage and O(capacity) price-time scans.
// Direct dense ID-to-slot index makes contains/cancel O(1).
// Not connected to TradeLoop's API, journal, or authoritative settlement.
#include "tradeloop/matching_engine.hpp"
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <vector>

namespace tradeloop {
class BoundedMatchingEngine {
public:
    // Allocate every slot and ID marker before any commands are processed.
    // IDs must be in [1, max_order_id]; max_resting must be positive.
    BoundedMatchingEngine(std::size_t max_resting, std::size_t max_order_id)
        : slots_(max_resting), seen_(max_order_id + 1, 0),
          slot_by_id_(max_order_id + 1, max_resting) {
        if (!max_resting || !max_order_id || max_order_id == std::numeric_limits<std::size_t>::max())
            throw std::invalid_argument("invalid bounded matching capacity");
    }

    // Caller must reserve at least max_resting trade entries in 'out' beforehand.
    // Rejections do not modify book or consume the order ID.
    void submit_into(const NewOrder& order, SubmitResult& out) {
        reset(out);
        if (!order.id || !order.quantity ||
            (order.type == OrderType::Limit && order.price <= 0)) {
            out.reason = "invalid order";
            return;
        }
        if (order.id >= seen_.size()) {
            out.reason = "order ID outside configured range";
            return;
        }
        if (seen_[static_cast<std::size_t>(order.id)]) {
            out.reason = "duplicate order ID";
            return;
        }
        if (out.trades.capacity() < slots_.size()) {
            out.reason = "trade buffer capacity too small";
            return;
        }
        // Conservative capacity check before mutations: if the book is full,
        // reject any limit order that could leave a remainder. Even if a crossing
        // fill might free a slot, this prototype may reject it preemptively.
        if (order.type == OrderType::Limit && resting_order_count() == slots_.size()) {
            Quantity could_fill = 0;
            for (const auto& entry : slots_) {
                if (!crosses(order, entry)) continue;
                const Quantity room = order.quantity - could_fill;
                could_fill += std::min(entry.remaining, room);
                if (could_fill == order.quantity) break;
            }
            if (could_fill < order.quantity) {
                out.reason = "resting capacity reached";
                return;
            }
        }
        seen_[static_cast<std::size_t>(order.id)] = 1;
        out.status = OrderStatus::Accepted;
        Quantity remaining = order.quantity;
        while (remaining) {
            const auto best = best_opposing(order);
            if (best == slots_.size()) break;
            auto& maker = slots_[best];
            const Quantity matched = std::min(remaining, maker.remaining);
            out.trades.push_back({next_trade_id_++, maker.id, order.id, maker.price, matched});
            remaining -= matched;
            maker.remaining -= matched;
            if (!maker.remaining) {
                slot_by_id_[static_cast<std::size_t>(maker.id)] = slots_.size();
                maker.active = false;
            }
        }
        out.filled = order.quantity - remaining;
        if (remaining && order.type == OrderType::Limit) {
            auto it = std::find_if(slots_.begin(), slots_.end(),
                                   [](const Slot& s) { return !s.active; });
            // Preflight above guarantees a slot if the book initially was full.
            if (it == slots_.end()) throw std::logic_error("bounded slot invariant");
            *it = {true, order.id, order.side, order.price, remaining, next_arrival_++};
            slot_by_id_[static_cast<std::size_t>(order.id)] =
                static_cast<std::size_t>(it - slots_.begin());
            out.resting = remaining;
        } else {
            out.canceled = remaining;
        }
    }

    // Direct ID-to-slot lookup replaces full-book scans for cancel/contains.
    bool cancel(OrderId id) noexcept {
        if (!id || id >= slot_by_id_.size()) return false;
        const auto position = slot_by_id_[static_cast<std::size_t>(id)];
        if (position == slots_.size()) return false;
        slots_[position].active = false;
        slot_by_id_[static_cast<std::size_t>(id)] = slots_.size();
        return true;
    }

    bool contains(OrderId id) const noexcept {
        return id > 0 && id < slot_by_id_.size() &&
               slot_by_id_[static_cast<std::size_t>(id)] != slots_.size();
    }

    std::size_t resting_order_count() const noexcept {
        std::size_t count = 0;
        for (const auto& s : slots_) count += s.active;
        return count;
    }

    std::vector<Level> bids(std::size_t max_levels = 10) const {
        return levels(Side::Buy, max_levels);
    }
    std::vector<Level> asks(std::size_t max_levels = 10) const {
        return levels(Side::Sell, max_levels);
    }

private:
    struct Slot {
        bool active{false};
        OrderId id{0};
        Side side{Side::Buy};
        Price price{0};
        Quantity remaining{0};
        std::uint64_t arrival{0};
    };
    std::vector<Slot> slots_;
    std::vector<unsigned char> seen_;
    // Sentinel is slots_.size(); entries never refer to inactive/reused slots.
    std::vector<std::size_t> slot_by_id_;
    std::uint64_t next_trade_id_{1};
    std::uint64_t next_arrival_{0};

    static void reset(SubmitResult& out) {
        out.status = OrderStatus::Rejected;
        out.reason.clear();
        out.filled = out.resting = out.canceled = 0;
        out.trades.clear();
    }
    static bool crosses(const NewOrder& x, const Slot& s) noexcept {
        return s.active && s.side != x.side &&
               (x.type == OrderType::Market ||
                (x.side == Side::Buy ? s.price <= x.price : s.price >= x.price));
    }
    std::size_t best_opposing(const NewOrder& x) const noexcept {
        std::size_t best = slots_.size();
        for (std::size_t i = 0; i < slots_.size(); ++i) {
            const auto& s = slots_[i];
            if (!crosses(x, s)) continue;
            if (best == slots_.size()) { best = i; continue; }
            const auto& incumbent = slots_[best];
            const bool better_price = x.side == Side::Buy
                ? s.price < incumbent.price : s.price > incumbent.price;
            if (better_price || (s.price == incumbent.price && s.arrival < incumbent.arrival))
                best = i;
        }
        return best;
    }
    std::vector<Level> levels(Side side, std::size_t limit) const {
        std::vector<Level> result;
        for (const auto& s : slots_) {
            if (!s.active || s.side != side) continue;
            auto it = std::find_if(result.begin(), result.end(),
                                   [&](const Level& x) { return x.price == s.price; });
            if (it == result.end()) result.push_back({s.price, s.remaining});
            else {
                if (s.remaining > std::numeric_limits<Quantity>::max() - it->quantity)
                    throw std::overflow_error("level quantity overflow");
                it->quantity += s.remaining;
            }
        }
        std::sort(result.begin(), result.end(), [side](const Level& a, const Level& b) {
            return side == Side::Buy ? a.price > b.price : a.price < b.price;
        });
        if (result.size() > limit) result.resize(limit);
        return result;
    }
};
} // namespace tradeloop
