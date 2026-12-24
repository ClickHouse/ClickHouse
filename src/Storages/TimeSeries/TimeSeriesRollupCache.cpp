#include <Storages/TimeSeries/TimeSeriesRollupCache.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnCacheMemory.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/CurrentMetrics.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/ProfileEvents.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/SipHash.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block.h>
#include <Core/DecimalFunctions.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Interpreters/Context.h>
#include <QueryPipeline/SizeLimits.h>
#include <Storages/TimeSeries/PrometheusQueryEvaluationSettings.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesRollupCacheLookup.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>
#include <algorithm>
#include <chrono>
#include <utility>

namespace CurrentMetrics
{
    extern const Metric TimeSeriesRollupCacheBytes;
    extern const Metric TimeSeriesRollupCacheEntries;
}

namespace ProfileEvents
{
    extern const Event TimeSeriesRollupCacheFullHits;
    extern const Event TimeSeriesRollupCachePartialHits;
    extern const Event TimeSeriesRollupCachePrefetchedSteps;
    extern const Event TimeSeriesRollupCacheMisses;
    extern const Event TimeSeriesRollupCacheReadBlocks;
    extern const Event TimeSeriesRollupCacheCoalescedScans;
    extern const Event TimeSeriesRollupCacheWrittenBlocks;
    extern const Event TimeSeriesRollupCacheWrittenPoints;
    extern const Event TimeSeriesRollupCacheDensePoints;
    extern const Event TimeSeriesRollupCacheSparsePoints;
    extern const Event TimeSeriesRollupCacheInvalidations;
    extern const Event TimeSeriesRollupCacheWriteOverflows;
    extern const Event TimeSeriesRollupCacheRejectedWrites;
}

namespace DB
{
namespace TimeSeriesSetting
{
    extern const TimeSeriesSettingsUInt64 samples_bucket_step_seconds;
    extern const TimeSeriesSettingsUInt64 tags_bucket_step_seconds;
    extern const TimeSeriesSettingsUInt64 recent_samples_bucket_step_seconds;
    extern const TimeSeriesSettingsUInt64 recent_samples_ttl_seconds;
    extern const TimeSeriesSettingsUInt64 rollup_cache_expiration_seconds;
    extern const TimeSeriesSettingsUInt64 rollup_cache_size_bytes;
}

namespace Setting
{
    extern const SettingsBool enable_time_series_aggregate_functions;
    extern const SettingsBool enable_time_series_table;
    extern const SettingsBool time_series_prefer_recent_samples_table;
    extern const SettingsBool use_time_series_rollup_cache;
    extern const SettingsUInt64 time_series_rollup_cache_timestamp_offset;
    extern const SettingsUInt64 time_series_rollup_cache_read_ahead_steps;
    extern const SettingsMap additional_table_filters;
    extern const SettingsBool aggregate_functions_null_for_empty;
    extern const SettingsBool apply_deleted_mask;
    extern const SettingsBool apply_mutations_on_fly;
    extern const SettingsBool apply_patch_parts;
    extern const SettingsBool final;
    extern const SettingsBool do_not_merge_across_partitions_select_final;
    extern const SettingsOverflowModeGroupBy group_by_overflow_mode;
    extern const SettingsOverflowMode set_overflow_mode;
    extern const SettingsOverflowMode sort_overflow_mode;
    extern const SettingsOverflowMode transfer_overflow_mode;
    extern const SettingsUInt64 max_rows_to_group_by;
    extern const SettingsUInt64 max_rows_in_set;
    extern const SettingsUInt64 max_bytes_in_set;
    extern const SettingsUInt64 max_rows_to_sort;
    extern const SettingsUInt64 max_bytes_to_sort;
    extern const SettingsUInt64 max_rows_to_transfer;
    extern const SettingsUInt64 max_bytes_to_transfer;
    extern const SettingsBool use_query_cache;
    extern const SettingsBool partial_result_on_first_cancel;
    extern const SettingsDouble limit;
    extern const SettingsDouble offset;
}

namespace
{
constexpr size_t MAX_CACHE_ENTRIES = 4096;
constexpr Int64 BLOCK_POINTS = TimeSeriesRollupCacheEntry::BLOCK_POINTS;
constexpr size_t MIN_POINTS_TO_SEAL = 16;
constexpr Int64 MAX_BLOCKS = 128;
constexpr size_t MAX_INTERVALS = 8;
static_assert(BLOCK_POINTS - 1 <= std::numeric_limits<UInt8>::max());

struct BlockPosition
{
    Int64 number;
    Int64 slot;
};

BlockPosition getBlockPosition(Int64 time, Int64 step)
{
    /// Floor division aligns grids before the Unix epoch without computing an out-of-range block boundary.
    const Int64 grid = time / step - (time % step < 0);
    return {grid / BLOCK_POINTS - (grid % BLOCK_POINTS < 0), (grid % BLOCK_POINTS + BLOCK_POINTS) % BLOCK_POINTS};
}

/// A truncated set of series IDs, aggregation or sort would leave holes in a block marked as complete.
bool mayTruncateRollup(const Settings & settings)
{
    return (settings[Setting::group_by_overflow_mode] != OverflowMode::THROW && settings[Setting::max_rows_to_group_by])
        || (settings[Setting::set_overflow_mode] != OverflowMode::THROW
            && (settings[Setting::max_rows_in_set] || settings[Setting::max_bytes_in_set]))
        || (settings[Setting::transfer_overflow_mode] != OverflowMode::THROW
            && (settings[Setting::max_rows_to_transfer] || settings[Setting::max_bytes_to_transfer]))
        || (settings[Setting::sort_overflow_mode] != OverflowMode::THROW
            && (settings[Setting::max_rows_to_sort] || settings[Setting::max_bytes_to_sort]));
}

UInt128 buildQueryKey(const TimeSeriesRollupCache::Query & query, const ContextPtr & context)
{
    const auto & evaluation = query.evaluation;
    SipHash hash;
    auto add_string = [&](const String & value)
    {
        hash.update(value.size());
        hash.update(value);
    };
    hash.update(evaluation.time_series_version);
    hash.update(evaluation.time_scale);
    add_string(evaluation.time_zone);
    add_string(query.tree.toString());
    hash.update(query.drop_metric_name);
    const Int64 step = query.grid.step;
    const Int64 phase = query.grid.start % step;
    hash.update(step);
    hash.update(phase < 0 ? phase + step : phase);
    const auto user = context->getUserID();
    hash.update(user.has_value());
    if (user)
        hash.update(*user);
    auto roles = context->getEnabledRoles();
    hash.update(roles.size());
    for (const auto & role : roles)
        hash.update(role);

    /// Matcher pushdown is reflected in the tree. Only include settings that change the input rows or rollup values.
    const auto & settings = context->getSettingsRef();
    hash.update(settings[Setting::time_series_prefer_recent_samples_table].value);
    hash.update(settings[Setting::apply_deleted_mask].value);
    hash.update(settings[Setting::apply_mutations_on_fly].value);
    hash.update(settings[Setting::apply_patch_parts].value);
    hash.update(settings[Setting::final].value);
    if (settings[Setting::final])
        hash.update(settings[Setting::do_not_merge_across_partitions_select_final].value);
    hash.update(settings[Setting::aggregate_functions_null_for_empty].value);
    return hash.get128();
}
}

struct TimeSeriesRollupCache::WriteBudget
{
    const std::shared_ptr<TimeSeriesRollupCache> cache;
    const QueryOwner query;
    std::atomic<size_t> bytes{0};

    WriteBudget(std::shared_ptr<TimeSeriesRollupCache> cache_, QueryOwner query_)
        : cache(std::move(cache_)), query(std::move(query_))
    {
    }

    ~WriteBudget()
    {
        ServerOwnedMemoryScope scope;
        std::lock_guard lock(cache->mutex);
        auto it = cache->write_budgets.find(query);
        /// A new writer may already have replaced the expired weak reference.
        if (it != cache->write_budgets.end() && it->second.expired())
            cache->write_budgets.erase(it);
    }
};

std::shared_ptr<TimeSeriesRollupCache::WriteBudget> TimeSeriesRollupCache::getWriteBudget(const ContextPtr & context)
{
    const QueryOwner owner = context->hasQueryContext() ? context->getQueryContext() : context;
    ServerOwnedMemoryScope scope;
    std::lock_guard lock(mutex);
    auto & weak = write_budgets[owner];
    if (auto budget = weak.lock())
        return budget;
    auto budget = makeServerOwned<WriteBudget>(shared_from_this(), owner);
    weak = budget;
    return budget;
}

bool TimeSeriesRollupCache::Lookup::accountWrite(const Entry & entry, size_t & reserved_bytes) const
{
    const size_t total = entry.bytes();
    const size_t bytes = total - entry.prefix_bytes;
    if (total <= max_write_bytes / 4)
    {
        /// While building a block its column capacities only grow. Most rows need no atomic update.
        chassert(bytes >= reserved_bytes);
        if (bytes == reserved_bytes)
            return true;

        const size_t delta = bytes - reserved_bytes;
        size_t used = write_budget->bytes.load(std::memory_order_relaxed);
        while (used <= max_write_bytes - delta)
        {
            if (write_budget->bytes.compare_exchange_weak(used, used + delta, std::memory_order_relaxed))
            {
                reserved_bytes = bytes;
                return true;
            }
        }
    }

    /// Discard the entire candidate. Its coverage must never describe a partial set of labels.
    write_budget->bytes.fetch_sub(reserved_bytes, std::memory_order_relaxed);
    ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheWriteOverflows);
    return false;
}

TimeSeriesRollupCacheEntry::~TimeSeriesRollupCacheEntry()
{
    /// The first segment owning the labels is responsible for their eventual release.
    if (prefix && tags == prefix->tags)
        tags = nullptr;
    if (!owned_by_server)
        return;

    ServerOwnedMemoryScope scope;
    if (tags)
        releaseCachedColumn(tags);
    /// Direct hits share the values and offsets independently, never the array itself.
    auto & array = assert_cast<ColumnArray &>(*values);
    releaseCachedColumn(array.getDataPtr());
    releaseCachedColumn(array.getOffsetsPtr());
    values = nullptr;
    VectorWithMemoryTracking<UInt8>().swap(slots);
}

size_t TimeSeriesRollupCacheEntry::bytesToHandOver() const
{
    const size_t tag_bytes = prefix && tags == prefix->tags ? 0 : chargedBytesOfColumn(*tags);
    return tag_bytes + chargedBytesOfColumn(*values) + slots.capacity() * sizeof(UInt8);
}

size_t TimeSeriesRollupCache::EntryWeight::operator()(const TimeSeriesRollupCacheEntry & entry) const
{
    return entry.bytes();
}

bool TimeSeriesRollupCacheEntry::hasEqualTags(const IColumn & other) const
{
    if (tags.get() == &other)
        return true;
    const auto & left = assert_cast<const ColumnMap &>(*tags);
    const auto & right = assert_cast<const ColumnMap &>(other);
    if (!left.getNestedColumn().hasEqualOffsets(right.getNestedColumn()))
        return false;
    const auto & left_tags = left.getNestedData();
    const auto & right_tags = right.getNestedData();
    for (size_t i = 0; i < left_tags.tupleSize(); ++i)
    {
        const auto & a = assert_cast<const ColumnString &>(left_tags.getColumn(i));
        const auto & b = assert_cast<const ColumnString &>(right_tags.getColumn(i));
        if (!std::ranges::equal(a.getOffsets(), b.getOffsets()) || !std::ranges::equal(a.getChars(), b.getChars()))
            return false;
    }
    return true;
}

void TimeSeriesRollupCache::Lookup::BlockRange::planReadRanges(Int64 step, size_t slot)
{
    Coverage coverage = cached ? cached->coverage : Coverage{};
    for (Int64 time = start;; time += step, ++slot)
    {
        const bool hit = coverage[slot];
        if (read_ranges.empty() || read_ranges.back().from_cache != hit)
            read_ranges.push_back({time, time, hit});
        else
            read_ranges.back().end = time;
        coverage.set(slot);
        if (time == end)
            break;
    }
    if (!cached || coverage != cached->coverage)
        coverage_to_write = coverage;
}

std::shared_ptr<const TimeSeriesRollupCacheEntry> TimeSeriesRollupCache::Lookup::BlockRange::getReusablePrefix() const
{
    /// Only a right extension can share segments. Compact the block when its last hole closes.
    if (!cached || !needsWrite() || coverage_to_write.all())
        return {};
    if (read_ranges.size() > 2 || read_ranges.back().from_cache || read_ranges.back().start <= cached->end)
        return {};

    const auto & prefix = cached->prefix;
    const size_t tail_points = cached->coverage.count() - (prefix ? prefix->coverage.count() : 0);
    return tail_points >= MIN_POINTS_TO_SEAL ? cached : prefix;
}

std::optional<TimeSeriesRollupRange> TimeSeriesRollupCache::Lookup::recentRange() const
{
    const Int64 stable_end = block_ranges.back().end;
    const Int64 end = queryEnd();
    if (stable_end == end)
        return {};
    return TimeSeriesRollupRange{stable_end + grid_step, end};
}

bool TimeSeriesRollupCache::Lookup::splitIntoBlocks(UInt128 query_key, Int64 start, Int64 stable_end)
{
    auto [block_number, first_slot] = getBlockPosition(start, grid_step);
    const Int64 last_index = (stable_end - start) / grid_step;
    if (last_index >= MAX_BLOCKS * BLOCK_POINTS - first_slot)
        return false;

    block_ranges.reserve(1 + (first_slot + last_index) / BLOCK_POINTS);
    for (Int64 index = 0; index <= last_index; ++block_number)
    {
        const Int64 slot = index == 0 ? first_slot : 0;
        const Int64 last = std::min(last_index, index + BLOCK_POINTS - slot - 1);
        SipHash hash;
        hash.update(query_key);
        hash.update(block_number);
        block_ranges.emplace_back(hash.get128(), start + index * grid_step, start + last * grid_step);
        index = last + 1;
    }
    return true;
}

bool TimeSeriesRollupCache::Lookup::loadCachedBlocks(Int128 deadline, Int64 multiplier)
{
    std::lock_guard lock(cache->mutex);
    if (cache->mutations || cache->stopped || !cache->expiration_seconds)
        return false;
    const size_t capacity = cache->blocks.maxSizeInBytes();
    if (!capacity)
        return false;
    max_write_bytes = capacity;
    cache->trackWritesThrough(block_ranges.back().end / multiplier);
    generation = cache->generation;
    for (auto & block_range : block_ranges)
    {
        auto entry = cache->blocks.get(block_range.key);
        block_range.observed = entry;
        if (entry && entry->generation == generation && entry->end <= deadline && !cache->isExpired(*entry))
            block_range.cached = std::move(entry);
    }
    return true;
}

/// Adjacent gaps share one scan, even across block boundaries.
void TimeSeriesRollupCache::ReadPlan::addMissingRange(Int64 start, Int64 end)
{
    if (!missing.empty() && start - missing.back().end == lookup.grid_step)
        missing.back().end = end;
    else
        missing.push_back({start, end});
}

bool TimeSeriesRollupCache::ReadPlan::collectMissingRanges()
{
    size_t first_slot = static_cast<size_t>(getBlockPosition(lookup.block_ranges.front().start, lookup.grid_step).slot);
    for (auto & block_range : lookup.block_ranges)
    {
        block_range.planReadRanges(lookup.grid_step, first_slot);
        first_slot = 0;
        for (const auto & range : block_range.read_ranges)
            if (!range.from_cache)
                addMissingRange(range.start, range.end);
        if (missing.size() > MAX_INTERVALS)
            return false;
    }

    if (const auto recent = lookup.recentRange())
        addMissingRange(recent->start, recent->end);
    else
        coalesceScans();
    return missing.size() <= MAX_INTERVALS;
}

/// When both edges and more than half the grid are missing, one scan avoids rereading storage granules.
void TimeSeriesRollupCache::ReadPlan::coalesceScans()
{
    const Int64 start = lookup.block_ranges.front().start;
    const Int64 end = lookup.block_ranges.back().end;
    if (missing.size() < 2 || missing.front().start != start || missing.back().end != end)
        return;
    size_t points = 0;
    for (const auto & gap : missing)
        points += 1 + (gap.end - gap.start) / lookup.grid_step;
    if (points * 2 <= lookup.points_per_series)
        return;

    missing.assign(1, TimeSeriesRollupRange{start, end});
    for (auto & block_range : lookup.block_ranges)
    {
        block_range.read_ranges.assign(1, Lookup::ReadRange{block_range.start, block_range.end, false});
        /// Keep cached rows only to preserve points outside the requested range when rewriting a block.
        auto & cached = block_range.cached;
        if (cached && (!block_range.needsWrite() || (cached->start >= block_range.start && cached->end <= block_range.end)))
            cached.reset();
    }
    ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheCoalescedScans);
}

/// On a one-step counter refresh, prefetch stable points from the same storage buckets and cache block.
void TimeSeriesRollupCache::ReadPlan::planReadAhead(
    const TimeSeriesSettings & settings, Int64 window, Int128 deadline, UInt64 max_steps)
{
    if (!max_steps || lookup.recentRange() || !settings.hasEndInclusiveBuckets())
        return;

    auto & last = lookup.block_ranges.back();
    const Int64 grid_step = lookup.grid_step;
    if (missing.size() != 1 || missing.front().start != last.end || !last.cached || last.cached->end != last.end - grid_step)
        return;

    const Int64 last_slot = getBlockPosition(last.end, grid_step).slot;
    const Int64 span_steps = static_cast<Int64>(lookup.points_per_series - 1);
    const Int64 steps = std::min({BLOCK_POINTS - 1 - last_slot, window / grid_step, span_steps / 8});
    if (steps <= 0)
        return;
    Int128 limit = std::min<Int128>(deadline, std::numeric_limits<Int64>::max());
    auto cap_at_bucket = [&](UInt64 seconds)
    {
        const Int128 width = Int128(seconds) * DecimalUtils::scaleMultiplier<Int64>(lookup.time_scale);
        const Int128 remainder = ((-Int128(last.end) % width) + width) % width;
        limit = std::min(limit, Int128(last.end) + remainder);
    };
    cap_at_bucket(settings[TimeSeriesSetting::samples_bucket_step_seconds]);
    cap_at_bucket(settings[TimeSeriesSetting::tags_bucket_step_seconds]);
    if (settings[TimeSeriesSetting::recent_samples_ttl_seconds] != 0)
        cap_at_bucket(settings[TimeSeriesSetting::recent_samples_bucket_step_seconds]);

    const auto extra = static_cast<Int64>(std::min<Int128>({max_steps, steps, (limit - last.end) / grid_step}));
    if (extra <= 0)
        return;
    lookup.prefetch_end = last.end + extra * grid_step;
    missing.front().end = *lookup.prefetch_end;
    for (Int64 i = 1; i <= extra; ++i)
        last.coverage_to_write.set(static_cast<size_t>(last_slot + i));
    ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCachePrefetchedSteps, extra);
}

std::shared_ptr<TimeSeriesRollupCacheEntry> TimeSeriesRollupCache::Lookup::createEntry(
    const BlockRange & block_range, const Block & header) const
{
    /// The query owns the growing columns until the cache accepts the entry.
    auto entry = std::allocate_shared<Entry>(ServerOwnedAllocator<Entry>{});
    entry->generation = generation;
    entry->coverage = block_range.coverage_to_write;
    entry->start = block_range.cached ? std::min(block_range.start, block_range.cached->start) : block_range.start;
    if (prefetch_end && block_range.end == block_ranges.back().end)
        entry->end = *prefetch_end;
    else
        entry->end = block_range.cached ? std::max(block_range.end, block_range.cached->end) : block_range.end;
    entry->created = block_range.cached ? block_range.cached->created : created;
    entry->prefix = block_range.getReusablePrefix();
    if (entry->prefix)
        entry->prefix_bytes = entry->prefix->bytes();
    entry->tags = header.getByName(TimeSeriesColumnNames::Tags).type->createColumn();
    entry->values = ColumnArray::create(ColumnFloat64::create());
    entry->width = static_cast<size_t>((entry->end - entry->segmentStart(grid_step)) / grid_step) + 1;
    chassert(entry->width <= BLOCK_POINTS);
    return entry;
}

bool TimeSeriesRollupCache::Lookup::tryPublish(const BlockRange & block_range, const std::shared_ptr<Entry> & entry) const
{
    /// Deduplicate tags and release spare capacity before taking the cache lock.
    if (entry->tags->size())
    {
        if (entry->prefix && entry->hasEqualTags(*entry->prefix->tags))
            entry->tags = entry->prefix->tags;
        else
            entry->tags->shrinkToFit();
        entry->values->shrinkToFit();
        entry->slots.shrink_to_fit();
    }
    /// Even an empty suffix adds metadata to the shared prefix.
    if (entry->bytes() > max_write_bytes / 4)
    {
        ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheWriteOverflows);
        return false;
    }
    const size_t hand_over = entry->bytesToHandOver();
    {
        std::lock_guard lock(cache->mutex);
        if (cache->generation != generation || cache->mutations || cache->stopped || cache->isExpired(*entry))
        {
            ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheRejectedWrites);
            return false;
        }
        /// A concurrent extension must not be overwritten by a candidate built from an older snapshot.
        if (auto current = cache->blocks.get(block_range.key); current && current != block_range.observed.lock())
        {
            ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheRejectedWrites);
            return false;
        }
        if (!cache->blocks.setAndContains(block_range.key, entry, [&] { entry->owned_by_server = true; }))
        {
            ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheRejectedWrites);
            return false;
        }
    }
    handOverCurrentQueryMemoryToServer(hand_over);
    ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheWrittenBlocks);
    const size_t points = entry->valueArray().getData().size();
    ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheWrittenPoints, points);
    ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheDensePoints, points - entry->slots.size());
    ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheSparsePoints, entry->slots.size());
    return true;
}

TimeSeriesRollupCache::TimeSeriesRollupCache(const TimeSeriesSettings & settings)
    : blocks(
          CurrentMetrics::TimeSeriesRollupCacheBytes,
          CurrentMetrics::TimeSeriesRollupCacheEntries,
          settings[TimeSeriesSetting::rollup_cache_size_bytes],
          MAX_CACHE_ENTRIES)
    , expiration_seconds(settings[TimeSeriesSetting::rollup_cache_expiration_seconds])
{
    blocks.markServerOwned();
}

bool TimeSeriesRollupCache::isExpired(const TimeSeriesRollupCacheEntry & entry) const
{
    const auto age = std::chrono::steady_clock::now() - entry.created;
    return static_cast<UInt64>(std::chrono::duration_cast<std::chrono::seconds>(age).count()) >= expiration_seconds;
}

TimeSeriesRollupCache::MutationGuard::MutationGuard(std::shared_ptr<TimeSeriesRollupCache> cache_) : cache(std::move(cache_))
{
    std::lock_guard lock(cache->mutex);
    cache->clearUnlocked();
    ++cache->mutations;
}

TimeSeriesRollupCache::MutationGuard::~MutationGuard()
{
    std::lock_guard lock(cache->mutex);
    --cache->mutations;
    ++cache->generation;
}

void TimeSeriesRollupCache::reset(const TimeSeriesSettings & settings)
{
    std::lock_guard lock(mutex);
    clearUnlocked();
    blocks.setMaxSizeInBytes(settings[TimeSeriesSetting::rollup_cache_size_bytes]);
    expiration_seconds = settings[TimeSeriesSetting::rollup_cache_expiration_seconds];
}

void TimeSeriesRollupCache::shutdown()
{
    std::lock_guard lock(mutex);
    stopped = true;
    clearUnlocked();
}

void TimeSeriesRollupCache::invalidate()
{
    std::lock_guard lock(mutex);
    clearUnlocked();
}

void TimeSeriesRollupCache::advanceGeneration()
{
    /// Keep keys stable so a refresh replaces the stale entry in place. In-flight writers check the generation at publication.
    ++generation;
    latest_timestamp.store(std::numeric_limits<Int64>::min());
    ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheInvalidations);
}

void TimeSeriesRollupCache::clearUnlocked()
{
    /// A backfill may have invalidated all entries without evicting them.
    if (!isActive() && !blocks.count())
        return;
    advanceGeneration();
    blocks.clear();
}

void TimeSeriesRollupCache::trackWritesThrough(Int64 timestamp)
{
    if (timestamp > latest_timestamp.load())
        latest_timestamp.store(timestamp);
}

void TimeSeriesRollupCache::invalidateIfNeeded(Int64 min_timestamp) noexcept
{
    auto overlaps = [&]
    {
        const Int64 latest = latest_timestamp.load();
        return latest != std::numeric_limits<Int64>::min() && min_timestamp <= latest;
    };

    /// Normal appends need no lock. Another insert might have already invalidated the observed generation.
    if (!overlaps())
        return;
    std::lock_guard lock(mutex);
    if (overlaps())
        advanceGeneration();
}

std::optional<Int128> TimeSeriesRollupCache::getCutoff(
    const TimeSeriesSettings & storage_settings, const ContextPtr & context, UInt32 time_scale)
{
    const auto & settings = context->getSettingsRef();
    if (!settings[Setting::use_time_series_rollup_cache] || !storage_settings.hasBucketedTags()
        || !storage_settings[TimeSeriesSetting::rollup_cache_size_bytes] || !storage_settings[TimeSeriesSetting::rollup_cache_expiration_seconds]
        || (!settings[Setting::enable_time_series_table] && !settings[Setting::enable_time_series_aggregate_functions])
        || settings[Setting::use_query_cache] || settings[Setting::partial_result_on_first_cancel] || mayTruncateRollup(settings)
        || !settings[Setting::additional_table_filters].value.empty() || settings[Setting::limit] != 0 || settings[Setting::offset] != 0
        || context->getCurrentTransaction())
        return {};
    return Int128(DecimalUtils::getCurrentDateTime64(time_scale).value)
        - Int128(settings[Setting::time_series_rollup_cache_timestamp_offset].value) * DecimalUtils::scaleMultiplier<Int64>(time_scale);
}

std::optional<TimeSeriesRollupCache::ReadPlan> TimeSeriesRollupCache::lookup(
    const Query & query, const TimeSeriesSettings & storage_settings, const ContextPtr & context)
{
    const auto & evaluation = query.evaluation;
    const auto & grid = query.grid;
    const UInt32 table_scale = tryGetDecimalScale(*evaluation.table_timestamp_type).value_or(0);
    const Int64 multiplier = DecimalUtils::scaleMultiplier<Int64>(evaluation.time_scale - table_scale);

    const auto key = buildQueryKey(query, context);
    ReadPlan plan{Lookup{
        .cache = shared_from_this(),
        .time_scale = evaluation.time_scale,
        .grid_step = grid.step,
        .points_per_series = grid.points,
    }};
    auto & result = plan.lookup;
    if (!result.splitIntoBlocks(key, grid.start, grid.stable_end)
        || !result.loadCachedBlocks(grid.deadline, multiplier)
        || !plan.collectMissingRanges())
        return {};

    const size_t hits = std::ranges::count_if(result.block_ranges, [](const Lookup::BlockRange & block_range)
    {
        return std::ranges::any_of(block_range.read_ranges, &Lookup::ReadRange::from_cache);
    });
    if (hits && !plan.isFullHit() && query.allow_read_ahead)
    {
        const UInt64 max_steps = context->getSettingsRef()[Setting::time_series_rollup_cache_read_ahead_steps];
        plan.planReadAhead(storage_settings, query.window, grid.deadline, max_steps);
        if (const auto ahead = result.prefetch_end)
        {
            std::lock_guard lock(mutex);
            if (generation == result.generation)
                trackWritesThrough(*ahead / multiplier);
        }
    }

    if (std::ranges::any_of(result.block_ranges, &Lookup::BlockRange::needsWrite))
        result.write_budget = getWriteBudget(context);

    ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheReadBlocks, hits);
    if (!hits)
        ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheMisses);
    else if (plan.isFullHit())
        ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheFullHits);
    else
        ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCachePartialHits);
    return plan;
}

bool TimeSeriesRollupCache::ReadPlan::isTailRefresh() const
{
    return missing.size() == 1 && missing.front().start > lookup.block_ranges.front().start
        && missing.front().end == lookup.prefetch_end.value_or(lookup.queryEnd());
}

}
