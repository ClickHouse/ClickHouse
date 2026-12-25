#pragma once

#include <Common/ICachePolicy.h>
#include <Common/CurrentMetrics.h>

#include <list>
#include <unordered_map>

namespace DB
{

/// Cache policy SLRU evicts entries which were used only once and are not used for a long time,
/// this policy protects entries which were used more then once from a sequential scan. Also see cache policy LRU for reference.
/// WeightFunction is a functor that takes Mapped as a parameter and returns "weight" (approximate size) of that value.
/// Cache starts to evict entries when their total weight exceeds max_size_in_bytes.
/// Value weight should not change after insertion.
/// To work with the thread-safe implementation of this class use a class "CacheBase" with first parameter "SLRU"
/// and next parameters in the same order as in the constructor of the current class.
template <typename Key, typename Mapped, typename HashFunction = std::hash<Key>, typename WeightFunction = EqualWeightFunction<Mapped>>
class SLRUCachePolicy : public ICachePolicy<Key, Mapped, HashFunction, WeightFunction>
{
public:
    using Base = ICachePolicy<Key, Mapped, HashFunction, WeightFunction>;
    using typename Base::MappedPtr;
    using typename Base::KeyMapped;
    using typename Base::OnRemoveEntryFunction;

    /** Initialize SLRUCachePolicy with max_size_in_bytes and max_protected_size.
      * max_protected_size shows how many of the most frequently used entries will not be evicted after a sequential scan.
      * max_protected_size == 0 means that the default protected size is equal to half of the total max size.
      */
    /// TODO: construct from special struct with cache policy parameters (also with max_protected_size).
    SLRUCachePolicy(
        CurrentMetrics::Metric size_in_bytes_metric_,
        CurrentMetrics::Metric count_metric_,
        size_t max_size_in_bytes_,
        size_t max_count_,
        double size_ratio_,
        OnRemoveEntryFunction on_remove_entry_function_)
        : Base(std::make_unique<NoCachePolicyUserQuota>())
        , max_size_in_bytes(max_size_in_bytes_)
        , max_protected_size(calculateMaxProtectedValue(max_size_in_bytes_, size_ratio_))
        , max_count(max_count_)
        , max_protected_count(calculateMaxProtectedValue(max_count_, size_ratio_))
        , size_ratio(size_ratio_)
        , current_size_in_bytes_metric(size_in_bytes_metric_)
        , count_metric(count_metric_)
        , on_remove_entry_function(std::move(on_remove_entry_function_))
    {
    }

    ~SLRUCachePolicy() override
    {
        clearImpl();
    }

    [[nodiscard]] size_t sizeInBytes() const override
    {
        return current_size_in_bytes;
    }

    [[nodiscard]] size_t count() const override
    {
        return cells.size();
    }

    [[nodiscard]] size_t maxSizeInBytes() const override
    {
        return max_size_in_bytes;
    }

    [[nodiscard]] size_t maxCount() const override
    {
        return max_count;
    }

    /// A new entry goes to the probationary segment, and the protected segment does not shrink to make room for it.
    /// An entry that replaces another is protected, see `set`, unless it is heavier than the protected limit: then it
    /// goes to the probationary segment as well, next to the protected entries other than the one it replaces.
    [[nodiscard]] size_t maxSizeOfEntry(const Key & key) const override
    {
        auto it = cells.find(key);
        if (it == cells.end())
            return max_size_in_bytes - std::min(max_size_in_bytes, current_protected_size);

        const size_t other_protected_size = current_protected_size - (it->second.is_protected ? it->second.size : 0);
        return std::max(max_protected_size, max_size_in_bytes - std::min(max_size_in_bytes, other_protected_size));
    }

    void setMaxCount(size_t max_count_) override
    {
        const size_t old_size_in_bytes = current_size_in_bytes;
        const size_t old_count = cells.size();

        max_protected_count = calculateMaxProtectedValue(max_count_, size_ratio);
        max_count = max_count_;

        removeOverflow(protected_queue, max_protected_size, current_protected_size, /*is_protected=*/true);
        removeOverflow(probationary_queue, max_size_in_bytes, current_size_in_bytes, /*is_protected=*/false);
        updateMetrics(old_size_in_bytes, old_count);
    }

    void setMaxSizeInBytes(size_t max_size_in_bytes_) override
    {
        const size_t old_size_in_bytes = current_size_in_bytes;
        const size_t old_count = cells.size();

        max_protected_size = calculateMaxProtectedValue(max_size_in_bytes_, size_ratio);
        max_size_in_bytes = max_size_in_bytes_;

        removeOverflow(protected_queue, max_protected_size, current_protected_size, /*is_protected=*/true);
        removeOverflow(probationary_queue, max_size_in_bytes, current_size_in_bytes, /*is_protected=*/false);
        updateMetrics(old_size_in_bytes, old_count);
    }

    void clear() override
    {
        clearImpl();
    }

    void remove(const Key & key) override
    {
        auto it = cells.find(key);
        if (it == cells.end())
            return;

        auto & cell = it->second;

        current_size_in_bytes -= cell.size;
        if (cell.is_protected)
            current_protected_size -= cell.size;
        CurrentMetrics::sub(current_size_in_bytes_metric, cell.size);

        auto & queue = cell.is_protected ? protected_queue : probationary_queue;
        queue.erase(cell.queue_iterator);
        cells.erase(it);
        CurrentMetrics::sub(count_metric);
    }

    void remove(std::function<bool(const Key &, const MappedPtr &)> predicate) override
    {
        const size_t old_size_in_bytes = current_size_in_bytes;
        const size_t old_count = cells.size();

        for (auto it = cells.begin(); it != cells.end();)
        {
            if (predicate(it->first, it->second.value))
            {
                auto & cell = it->second;

                current_size_in_bytes -= cell.size;
                if (cell.is_protected)
                    current_protected_size -= cell.size;

                auto & queue = cell.is_protected ? protected_queue : probationary_queue;
                queue.erase(cell.queue_iterator);
                it = cells.erase(it);
            }
            else
                ++it;
        }

        updateMetrics(old_size_in_bytes, old_count);
    }

    MappedPtr get(const Key & key) override
    {
        auto it = cells.find(key);
        if (it == cells.end())
            return {};

        Cell & cell = it->second;

        if (cell.is_protected)
            protected_queue.splice(protected_queue.end(), protected_queue, cell.queue_iterator);
        else if (!fitsProtected(cell.size))
            probationary_queue.splice(probationary_queue.end(), probationary_queue, cell.queue_iterator);
        else
        {
            cell.is_protected = true;
            current_protected_size += cell.size;
            protected_queue.splice(protected_queue.end(), probationary_queue, cell.queue_iterator);
            removeOverflow(protected_queue, max_protected_size, current_protected_size, /*is_protected=*/true);
        }

        return cell.value;
    }

    std::optional<KeyMapped> getWithKey(const Key & key) override
    {
        auto it = cells.find(key);
        if (it == cells.end())
            return std::nullopt;

        Cell & cell = it->second;

        if (cell.is_protected)
            protected_queue.splice(protected_queue.end(), protected_queue, cell.queue_iterator);
        else if (!fitsProtected(cell.size))
            probationary_queue.splice(probationary_queue.end(), probationary_queue, cell.queue_iterator);
        else
        {
            cell.is_protected = true;
            current_protected_size += cell.size;
            protected_queue.splice(protected_queue.end(), probationary_queue, cell.queue_iterator);
            removeOverflow(protected_queue, max_protected_size, current_protected_size, /*is_protected=*/true);
        }

        return std::make_optional<KeyMapped>({it->first, cell.value});
    }

    bool contains(const Key & key) const override
    {
        return cells.count(key) != 0;
    }

    MappedPtr getWithoutAccess(const Key & key) const override
    {
        auto it = cells.find(key);
        return it == cells.end() ? MappedPtr{} : it->second.value;
    }

    void set(const Key & key, const MappedPtr & mapped) override
    {
        const size_t old_size_in_bytes = current_size_in_bytes;
        const size_t old_count = cells.size();

        auto [it, inserted] = cells.emplace(std::piecewise_construct,
            std::forward_as_tuple(key),
            std::forward_as_tuple());

        Cell & cell = it->second;

        if (inserted)
        {
            try
            {
                cell.queue_iterator = probationary_queue.insert(probationary_queue.end(), key);
            }
            catch (...)
            {
                cells.erase(it);
                throw;
            }
        }
        else
        {
            current_size_in_bytes -= cell.size;
            if (cell.is_protected)
            {
                current_protected_size -= cell.size;
                protected_queue.splice(protected_queue.end(), protected_queue, cell.queue_iterator);
            }
            else
            {
                cell.is_protected = true;
                protected_queue.splice(protected_queue.end(), probationary_queue, cell.queue_iterator);
            }
        }

        cell.value = mapped;
        cell.size = cell.value ? weight_function(*cell.value) : 0;
        if (cell.is_protected && !fitsProtected(cell.size))
        {
            cell.is_protected = false;
            probationary_queue.splice(probationary_queue.end(), protected_queue, cell.queue_iterator);
        }
        current_size_in_bytes += cell.size;
        current_protected_size += cell.is_protected ? cell.size : 0;

        removeOverflow(protected_queue, max_protected_size, current_protected_size, /*is_protected=*/true);
        removeOverflow(probationary_queue, max_size_in_bytes, current_size_in_bytes, /*is_protected=*/false);
        updateMetrics(old_size_in_bytes, old_count);
    }

    std::vector<KeyMapped> dump() const override
    {
        std::vector<KeyMapped> res;
        for (const auto & [key, cell] : cells)
            res.push_back({key, cell.value});
        return res;
    }

private:
    using SLRUQueue = std::list<Key>;
    using SLRUQueueIterator = typename SLRUQueue::iterator;

    SLRUQueue probationary_queue;
    SLRUQueue protected_queue;

    struct Cell
    {
        bool is_protected = false;
        MappedPtr value;
        size_t size{};
        SLRUQueueIterator queue_iterator;
    };

    using Cells = std::unordered_map<Key, Cell, HashFunction>;

    Cells cells;

    size_t max_size_in_bytes;
    size_t max_protected_size;
    size_t max_count;
    size_t max_protected_count;
    const double size_ratio;
    size_t current_protected_size = 0;
    size_t current_size_in_bytes = 0;

    CurrentMetrics::Metric current_size_in_bytes_metric;
    CurrentMetrics::Metric count_metric;

    WeightFunction weight_function;
    OnRemoveEntryFunction on_remove_entry_function;

    /// Whether a cell of this weight can be in the protected segment. A heavier one is not promoted: the protected
    /// segment would move all its cells to the probationary segment to make room for it, and then the cell itself.
    [[nodiscard]] bool fitsProtected(size_t weight) const { return weight <= max_protected_size; }

    /// Applies size_ratio to a cache limit, in bytes or in entries.
    /// static_cast<double>(std::numeric_limits<size_t>::max()) rounds up to 2^64, which is not representable
    /// in size_t, so the product is compared against the limit before it is converted back.
    static size_t calculateMaxProtectedValue(size_t max_value, double size_ratio)
    {
        const double max_protected_value = static_cast<double>(max_value) * std::max(0.0, std::min(1.0, size_ratio));
        if (max_protected_value >= static_cast<double>(max_value))
            return max_value;
        return static_cast<size_t>(max_protected_value);
    }

    /// While `queue` exceeds its limits, moves its oldest cells out of it: a protected cell moves to the
    /// probationary queue, and a probationary cell leaves the cache. The callers update the metrics.
    void removeOverflow(SLRUQueue & queue, size_t max_weight_size, size_t & current_weight_size, bool is_protected)
    {
        size_t current_weight_lost = 0;
        size_t queue_size = queue.size();

        std::function<bool()> need_remove;
        if (is_protected)
        {
            /// Check if after remove all elements from probationary part there will be no more than max elements
            /// in protected queue and weight of all protected elements will be less then max protected weight.
            /// It's not possible to check only cells.size() > max_count
            /// because protected elements move to probationary part and still remain in cache.
            need_remove = [&]()
            {
                return ((max_count != 0 && cells.size() - probationary_queue.size() > max_protected_count)
                || (current_weight_size > max_weight_size)) && (queue_size > 0);
            };
        }
        else
        {
            need_remove = [&]()
            {
                return ((max_count != 0 && cells.size() > max_count) || (current_weight_size > max_weight_size)) && (queue_size > 0);
            };
        }

        while (need_remove())
        {
            const Key & key = queue.front();

            auto it = cells.find(key);
            if (it == cells.end())
                std::terminate(); // Queue became inconsistent

            auto & cell = it->second;

            current_weight_size -= cell.size;

            if (cell.is_protected)
            {
                cell.is_protected = false;
                probationary_queue.splice(probationary_queue.end(), queue, cell.queue_iterator);
            }
            else
            {
                current_weight_lost += cell.size;

                /// We cannot have protected cells in non-protected queue
                chassert(!is_protected);
                /// Update cache-specific metrics.
                if (on_remove_entry_function)
                    on_remove_entry_function(cell.size, cell.value);

                cells.erase(it);
                queue.pop_front();
            }

            --queue_size;
        }

        if (current_size_in_bytes > (1ull << 63))
            std::terminate(); // Queue became inconsistent
    }

    /// Adds to the metrics how much the size and the count of the cache changed since they were
    /// `old_size_in_bytes` and `old_count`. All threads that use caches of the same kind update the same
    /// metrics, so each method updates them once, after all its changes, and skips a metric that did not
    /// change. A lookup only moves a cell between the queues, so it does not update the metrics at all.
    void updateMetrics(size_t old_size_in_bytes, size_t old_count)
    {
        if (current_size_in_bytes != old_size_in_bytes)
            CurrentMetrics::add(
                current_size_in_bytes_metric, static_cast<Int64>(current_size_in_bytes) - static_cast<Int64>(old_size_in_bytes));
        if (cells.size() != old_count)
            CurrentMetrics::add(count_metric, static_cast<Int64>(cells.size()) - static_cast<Int64>(old_count));
    }

    void clearImpl()
    {
        CurrentMetrics::sub(count_metric, cells.size());
        CurrentMetrics::sub(current_size_in_bytes_metric, current_size_in_bytes);

        cells.clear();
        probationary_queue.clear();
        protected_queue.clear();
        current_size_in_bytes = 0;
        current_protected_size = 0;
    }
};

}
