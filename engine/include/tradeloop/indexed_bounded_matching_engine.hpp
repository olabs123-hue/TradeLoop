#pragma once
// Finite-price-grid matcher for the local simulation's bounded default path.
// Book, FIFO queues, sparse external-ID index and resting slots are allocated
// at construction. No C++ global new/new[] is required inside submit/cancel
// when the caller reserves its trade and rejection buffers.
// This does not cover API, Kafka, SQL, JSON or other platform allocations.
#include "tradeloop/matching_engine.hpp"
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <vector>

namespace tradeloop {
class IndexedBoundedMatchingEngine {
public:
    IndexedBoundedMatchingEngine(std::size_t max_resting, std::size_t max_order_id,
                                 Price lowest_tick, Price highest_tick,
                                 bool sparse_external_ids = false)
        : slots_(capacity(max_resting)),
          seen_(sparse_external_ids ? 0 : id_capacity(max_order_id) + 1, 0),
          by_id_(sparse_external_ids ? 0 : max_order_id + 1, max_resting),
          sparse_external_ids_(sparse_external_ids),
          sparse_id_limit_(id_capacity(max_order_id)),
          sparse_keys_(sparse_external_ids ? sparse_table_size(max_order_id) : 0, 0),
          sparse_slots_(sparse_external_ids ? sparse_table_size(max_order_id) : 0, max_resting),
          bids_(price_count(lowest_tick, highest_tick), {max_resting, max_resting}),
          asks_(price_count(lowest_tick, highest_tick), {max_resting, max_resting}),
          low_(lowest_tick), high_(highest_tick) {
        free_slots_.reserve(max_resting);
        for (std::size_t i = max_resting; i > 0; --i) free_slots_.push_back(i - 1);
    }

    void submit_into(const NewOrder& order, SubmitResult& out) {
        reset(out);
        if (!order.id || !order.quantity ||
            (order.type == OrderType::Limit && order.price <= 0)) {
            out.reason = "invalid order";
            return;
        }
        if (!sparse_external_ids_ && order.id >= seen_.size()) {
            out.reason = "order ID outside configured range";
            return;
        }
        if (already_seen(order.id)) {
            out.reason = "duplicate order ID";
            return;
        }
        if (sparse_external_ids_ && sparse_used_ >= sparse_id_limit_) {
            out.reason = "session unique ID capacity reached";
            return;
        }
        if (order.type == OrderType::Limit &&
            (order.price < low_ || order.price > high_)) {
            out.reason = "limit price outside configured grid";
            return;
        }
        if (out.trades.capacity() < slots_.size()) {
            out.reason = "trade buffer capacity too small";
            return;
        }
        // Reject conservatively before mutation if the book is at capacity
        // and the incoming limit order cannot be fully filled.
        if (order.type == OrderType::Limit && free_slots_.empty()) {
            Quantity available = 0;
            for (const auto& slot : slots_) {
                if (!crosses(order, slot)) continue;
                const Quantity room = order.quantity - available;
                available += std::min(room, slot.remaining);
                if (available == order.quantity) break;
            }
            if (available < order.quantity) {
                out.reason = "resting capacity reached";
                return;
            }
        }
        remember_id(order.id);
        out.status = OrderStatus::Accepted;
        Quantity remaining = order.quantity;
        while (remaining) {
            const std::size_t maker_index = best_opposing(order);
            if (maker_index == slots_.size()) break;
            Slot& maker = slots_[maker_index];
            const Quantity matched = std::min(remaining, maker.remaining);
            out.trades.push_back({next_trade_id_++, maker.id, order.id, maker.price, matched});
            remaining -= matched;
            maker.remaining -= matched;
            if (!maker.remaining) release(maker_index);
        }
        out.filled = order.quantity - remaining;
        if (remaining && order.type == OrderType::Limit) {
            if (free_slots_.empty()) throw std::logic_error("missing free slot");
            const std::size_t slot_id = free_slots_.back();
            free_slots_.pop_back();
            auto& slot = slots_[slot_id];
            slot = {true, order.id, order.side, order.price, remaining, slots_.size(), slots_.size()};
            set_slot(order.id, slot_id);
            append(slot_id);
            out.resting = remaining;
        } else {
            out.canceled = remaining;
        }
    }

    bool cancel(OrderId id) noexcept {
        if (!contains(id)) return false;
        release(lookup_slot(id));
        return true;
    }

    bool contains(OrderId id) const noexcept {
        return id > 0 && lookup_slot(id) != slots_.size();
    }

    std::size_t resting_order_count() const noexcept {
        return slots_.size() - free_slots_.size();
    }

    std::vector<Level> bids(std::size_t maximum = 10) const {
        return levels(Side::Buy, maximum);
    }
    std::vector<Level> asks(std::size_t maximum = 10) const {
        return levels(Side::Sell, maximum);
    }

private:
    struct Slot {
        bool active{false};
        OrderId id{};
        Side side{Side::Buy};
        Price price{};
        Quantity remaining{};
        std::size_t prev{}, next{};
    };
    struct PriceQueue { std::size_t head, tail; };

    std::vector<Slot> slots_;
    std::vector<unsigned char> seen_;
    std::vector<std::size_t> by_id_;
    bool sparse_external_ids_{false};
    std::size_t sparse_id_limit_{};
    std::size_t sparse_used_{0};
    std::vector<OrderId> sparse_keys_;
    std::vector<std::size_t> sparse_slots_;
    std::vector<PriceQueue> bids_, asks_;
    std::vector<std::size_t> free_slots_;
    Price low_, high_;
    std::uint64_t next_trade_id_{1};

    static std::size_t capacity(std::size_t value) {
        if (value < 1 || value > 100000) throw std::invalid_argument("max resting 1..100000");
        return value;
    }
    static std::size_t id_capacity(std::size_t value) {
        if (value < 1 || value > 1000000) throw std::invalid_argument("max order id 1..1000000");
        return value;
    }
    static std::size_t sparse_table_size(std::size_t limit) {
        // A power-of-two linear-probe table at <= 50% occupancy. 0 denotes
        // empty key; accepted order IDs must always be strictly positive.
        std::size_t size = 2;
        while (size < limit * 2) size <<= 1;
        return size;
    }
    static std::uint64_t hash_id(std::uint64_t x) noexcept {
        x ^= x >> 30;
        x *= 0xbf58476d1ce4e5b9ULL;
        x ^= x >> 27;
        x *= 0x94d049bb133111ebULL;
        return x ^ (x >> 31);
    }
    std::size_t sparse_index(OrderId id) const noexcept {
        const auto mask = sparse_keys_.size() - 1;
        std::size_t pos = static_cast<std::size_t>(hash_id(id)) & mask;
        while (sparse_keys_[pos] != 0 && sparse_keys_[pos] != id)
            pos = (pos + 1) & mask;
        return pos;
    }
    bool already_seen(OrderId id) const noexcept {
        return sparse_external_ids_ ? sparse_keys_[sparse_index(id)] == id
            : seen_[static_cast<std::size_t>(id)] != 0;
    }
    void remember_id(OrderId id) noexcept {
        if (sparse_external_ids_) {
            sparse_keys_[sparse_index(id)] = id;
            ++sparse_used_;
        } else {
            seen_[static_cast<std::size_t>(id)] = 1;
        }
    }
    std::size_t lookup_slot(OrderId id) const noexcept {
        if (sparse_external_ids_) {
            const auto entry = sparse_index(id);
            return sparse_keys_[entry] == id ? sparse_slots_[entry] : slots_.size();
        }
        return id < by_id_.size() ? by_id_[static_cast<std::size_t>(id)] : slots_.size();
    }
    void set_slot(OrderId id, std::size_t slot) noexcept {
        if (sparse_external_ids_) sparse_slots_[sparse_index(id)] = slot;
        else by_id_[static_cast<std::size_t>(id)] = slot;
    }
    static std::size_t price_count(Price low, Price high) {
        if (low < 1 || high < low || high - low >= 4096)
            throw std::invalid_argument("price grid must have 1..4096 positive ticks");
        return static_cast<std::size_t>(high - low) + 1;
    }
    static void reset(SubmitResult& result) {
        result.status = OrderStatus::Rejected;
        result.reason.clear();
        result.filled = result.resting = result.canceled = 0;
        result.trades.clear();
    }
    bool crosses(const NewOrder& order, const Slot& maker) const noexcept {
        return maker.active && maker.side != order.side &&
               (order.type == OrderType::Market ||
                (order.side == Side::Buy ? maker.price <= order.price : maker.price >= order.price));
    }
    std::vector<PriceQueue>& queues(Side side) noexcept {
        return side == Side::Buy ? bids_ : asks_;
    }
    const std::vector<PriceQueue>& queues(Side side) const noexcept {
        return side == Side::Buy ? bids_ : asks_;
    }
    std::size_t level(Price price) const noexcept {
        return static_cast<std::size_t>(price - low_);
    }
    void append(std::size_t index) noexcept {
        Slot& node = slots_[index];
        auto& queue = queues(node.side)[level(node.price)];
        node.prev = queue.tail;
        node.next = slots_.size();
        if (queue.tail == slots_.size()) queue.head = index;
        else slots_[queue.tail].next = index;
        queue.tail = index;
    }
    void release(std::size_t index) noexcept {
        Slot& node = slots_[index];
        auto& q = queues(node.side)[level(node.price)];
        if (node.prev == slots_.size()) q.head = node.next;
        else slots_[node.prev].next = node.next;
        if (node.next == slots_.size()) q.tail = node.prev;
        else slots_[node.next].prev = node.prev;
        set_slot(node.id, slots_.size());
        node.active = false;
        free_slots_.push_back(index); // capacity reserved at construction
    }
    std::size_t best_opposing(const NewOrder& order) const noexcept {
        const auto& levels = queues(order.side == Side::Buy ? Side::Sell : Side::Buy);
        if (order.side == Side::Buy) {
            for (std::size_t i = 0; i < levels.size(); ++i) {
                const Price price = low_ + static_cast<Price>(i);
                if (order.type == OrderType::Limit && price > order.price) break;
                if (levels[i].head != slots_.size()) return levels[i].head;
            }
        } else {
            for (std::size_t i = levels.size(); i > 0; --i) {
                const Price price = low_ + static_cast<Price>(i - 1);
                if (order.type == OrderType::Limit && price < order.price) break;
                if (levels[i-1].head != slots_.size()) return levels[i-1].head;
            }
        }
        return slots_.size();
    }
    std::vector<Level> levels(Side side, std::size_t limit) const {
        std::vector<Level> result;
        const auto& buckets = queues(side);
        for (std::size_t rank = 0; rank < buckets.size(); ++rank) {
            if (result.size() >= limit) break;
            const std::size_t i = side == Side::Buy ? buckets.size()-1-rank : rank;
            if (buckets[i].head == slots_.size()) continue;
            Quantity total = 0;
            for (auto it = buckets[i].head; it != slots_.size(); it = slots_[it].next) {
                if (slots_[it].remaining > std::numeric_limits<Quantity>::max()-total)
                    throw std::overflow_error("price level quantity overflow");
                total += slots_[it].remaining;
            }
            result.push_back({low_+static_cast<Price>(i), total});
        }
        return result;
    }
};
} // namespace tradeloop
