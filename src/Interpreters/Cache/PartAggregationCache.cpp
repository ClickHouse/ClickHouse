#include <Interpreters/Cache/PartAggregationCache.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Interpreters/ActionsDAG.h>
#include <Common/SipHash.h>
#include <base/defines.h>

#include <algorithm>


namespace DB
{

IASTHash PartAggregationCache::calculateQueryHash(
    const Block & header,
    const Names & keys,
    const AggregateDescriptions & aggregates,
    const ActionsDAG * filter_dag)
{
    SipHash hash;

    /// Every variable-length component below is length-prefixed before its bytes, and every
    /// repeated component is preceded by its count. Without these boundaries the values would be
    /// appended to one `SipHash` stream with no delimiters, so different inputs could produce the
    /// same byte sequence and share a cache entry. For example, a fixed-arity aggregate with the
    /// same argument types could make `corr(a, bc)` and `corr(ab, c)` hash the same argument stream
    /// ("abc") and return states built for the wrong columns.
    auto update_string = [&hash](const String & s)
    {
        hash.update(s.size());
        hash.update(s);
    };

    /// Hash keys and aggregates in their original order. Canonicalizing the order
    /// (sorting) would alias cache entries whose column layout differs positionally,
    /// e.g. `GROUP BY k1, k2` vs `GROUP BY k2, k1`. The cached block layout is fixed
    /// by `AggregatingStep` column order, so the hash must distinguish these cases.
    hash.update(keys.size());
    for (const auto & key : keys)
    {
        update_string(key);

        /// Include the key's data type. Existing parts keep the same `{table_id, part_name}`
        /// across metadata-only `ALTER` (e.g. `MODIFY COLUMN`), so without the type a state
        /// cached for the previous type could be reused after the column type changed. Hash a
        /// presence flag so a key with a type cannot collide with one without.
        const auto * column = header.findByName(key);
        hash.update(column != nullptr);
        if (column)
            update_string(column->type->getName());
    }

    hash.update(aggregates.size());
    for (const auto & agg : aggregates)
    {
        update_string(agg.column_name);
        update_string(agg.function->getName());

        /// Include the aggregate state type, which encodes the argument types and parameters.
        /// `AggregateFunction(sum, UInt32)` and `AggregateFunction(sum, UInt64)` must not alias,
        /// otherwise incompatible states could be merged after a metadata-only `ALTER`.
        update_string(agg.function->getStateType()->getName());

        hash.update(agg.argument_names.size());
        for (const auto & arg : agg.argument_names)
            update_string(arg);

        hash.update(agg.parameters.size());
        for (const auto & param : agg.parameters)
            update_string(param.dump());
    }

    if (filter_dag)
    {
        /// Hash the full filter DAG, not only output names. Two filters can share output
        /// column names (e.g. an auto-generated `__filter`) while computing entirely
        /// different predicates, so a name-only hash would alias incompatible queries.
        filter_dag->updateHash(hash);
    }

    return getSipHash128AsPair(hash);
}


bool PartAggregationCache::Key::operator==(const Key & other) const
{
    return query_hash == other.query_hash && table_id == other.table_id && part_name == other.part_name;
}

size_t PartAggregationCache::KeyHasher::operator()(const Key & key) const
{
    SipHash hash;
    hash.update(key.query_hash.low64);
    hash.update(key.query_hash.high64);
    hash.update(key.table_id);
    hash.update(key.part_name);
    return hash.get64();
}

/// Minimum bytes charged per cache entry. The populator intentionally stores empty per-part
/// blocks for fully filtered parts, whose `allocatedBytes` is 0. Charging a floor ensures such
/// entries still consume the cache budget, so a selective query over many parts cannot grow the
/// cache without bound, and accounts for the per-entry bookkeeping (keys, list and map nodes).
static constexpr size_t MIN_ENTRY_SIZE_IN_BYTES = 256;

size_t PartAggregationCache::Entry::sizeInBytes() const
{
    /// `block.allocatedBytes()` undercounts aggregate-state columns: their state data lives in
    /// foreign arenas that `ColumnAggregateFunction::allocatedBytes` does not count. Add the
    /// retained arena memory measured by the populator (`state_arena_bytes`) so the LRU budget
    /// reflects the real footprint.
    return std::max<size_t>(block.allocatedBytes() + state_arena_bytes, MIN_ENTRY_SIZE_IN_BYTES);
}

PartAggregationCache::PartAggregationCache(size_t max_size_in_bytes_)
    : max_size_in_bytes(max_size_in_bytes_)
{
}

PartAggregationCache::EntryPtr PartAggregationCache::get(const Key & key) const
{
    std::lock_guard lock(mutex);

    auto it = cache.find(key);
    if (it == cache.end())
        return nullptr;

    lru_list.splice(lru_list.begin(), lru_list, it->second.lru_iterator);

    return it->second.entry;
}

void PartAggregationCache::set(const Key & key, Block block, size_t state_arena_bytes)
{
    auto new_entry = std::make_shared<Entry>(Entry{.block = std::move(block), .state_arena_bytes = state_arena_bytes});
    size_t entry_bytes = new_entry->sizeInBytes();

    std::lock_guard lock(mutex);

    /// `max_size_in_bytes == 0` means the cache is disabled. Reject all inserts; otherwise empty
    /// entries (which would otherwise round up to a tiny charged size that still exceeds 0) could
    /// accumulate without ever being evicted.
    if (max_size_in_bytes == 0)
        return;

    if (entry_bytes > max_size_in_bytes)
        return;

    auto existing_it = cache.find(key);
    if (existing_it != cache.end())
        removeEntry(key);

    while (current_size_in_bytes + entry_bytes > max_size_in_bytes && !lru_list.empty())
        evictIfNeeded();

    /// Insert into the map, the LRU list and the secondary index transactionally: any of these
    /// allocations can throw (e.g. `std::bad_alloc`), and a partial insertion would leave the
    /// structures inconsistent. In particular, an LRU node without a map entry can never be
    /// evicted by `removeEntry`, so the eviction loop above would spin forever under the mutex.
    auto [cache_it, inserted] = cache.try_emplace(key, CacheEntry{.entry = std::move(new_entry), .lru_iterator = {}});
    chassert(inserted);

    try
    {
        lru_list.push_front(key);
    }
    catch (...)
    {
        cache.erase(cache_it);
        throw;
    }
    cache_it->second.lru_iterator = lru_list.begin();

    try
    {
        part_name_to_keys[key.part_name].push_back(key);
    }
    catch (...)
    {
        auto idx_it = part_name_to_keys.find(key.part_name);
        if (idx_it != part_name_to_keys.end() && idx_it->second.empty())
            part_name_to_keys.erase(idx_it);
        lru_list.erase(cache_it->second.lru_iterator);
        cache.erase(cache_it);
        throw;
    }

    current_size_in_bytes += entry_bytes;
}

void PartAggregationCache::clear()
{
    std::lock_guard lock(mutex);
    cache.clear();
    lru_list.clear();
    part_name_to_keys.clear();
    current_size_in_bytes = 0;
}

void PartAggregationCache::invalidateByPartName(const String & part_name)
{
    std::lock_guard lock(mutex);

    auto it = part_name_to_keys.find(part_name);
    if (it == part_name_to_keys.end())
        return;

    auto keys_to_remove = std::move(it->second);
    part_name_to_keys.erase(it);

    for (const auto & key : keys_to_remove)
    {
        auto cache_it = cache.find(key);
        if (cache_it != cache.end())
        {
            current_size_in_bytes -= cache_it->second.entry->sizeInBytes();
            lru_list.erase(cache_it->second.lru_iterator);
            cache.erase(cache_it);
        }
    }
}

size_t PartAggregationCache::sizeInBytes() const
{
    std::lock_guard lock(mutex);
    return current_size_in_bytes;
}

size_t PartAggregationCache::entryCount() const
{
    std::lock_guard lock(mutex);
    return cache.size();
}

bool PartAggregationCache::isEnabled() const
{
    std::lock_guard lock(mutex);
    return max_size_in_bytes > 0;
}

std::vector<PartAggregationCache::DumpEntry> PartAggregationCache::dump() const
{
    std::lock_guard lock(mutex);

    std::vector<DumpEntry> result;
    result.reserve(cache.size());

    for (const auto & [key, cache_entry] : cache)
    {
        result.push_back(DumpEntry{
            .key = key,
            .size_in_bytes = cache_entry.entry->sizeInBytes(),
            .rows = cache_entry.entry->block.rows(),
        });
    }

    return result;
}

void PartAggregationCache::updateConfiguration(size_t max_size_in_bytes_)
{
    std::lock_guard lock(mutex);
    max_size_in_bytes = max_size_in_bytes_;
    while (current_size_in_bytes > max_size_in_bytes && !lru_list.empty())
        evictIfNeeded();
}

void PartAggregationCache::evictIfNeeded()
{
    if (lru_list.empty())
        return;

    /// Copy the key out of `lru_list` before calling `removeEntry`. `removeEntry`
    /// erases the corresponding list node, which would otherwise leave the
    /// `Key &` parameter dangling for the rest of the function.
    Key evict_key = lru_list.back();
    removeEntry(evict_key);
}

void PartAggregationCache::removeEntry(const Key & key)
{
    auto it = cache.find(key);
    if (it == cache.end())
        return;

    current_size_in_bytes -= it->second.entry->sizeInBytes();
    lru_list.erase(it->second.lru_iterator);
    cache.erase(it);

    auto idx_it = part_name_to_keys.find(key.part_name);
    if (idx_it != part_name_to_keys.end())
    {
        auto & keys = idx_it->second;
        keys.erase(std::remove(keys.begin(), keys.end(), key), keys.end());
        if (keys.empty())
            part_name_to_keys.erase(idx_it);
    }
}

}
