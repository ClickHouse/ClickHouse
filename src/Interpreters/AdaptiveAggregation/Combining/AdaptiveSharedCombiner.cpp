#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveSharedCombiner.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string_view>

#include <Common/CacheLine.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveGroupRanks.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveSharedTable.h>
#include <Interpreters/AggregationCommon.h>
#include <Interpreters/AggregationSettings.h>

namespace ProfileEvents
{
    extern const Event AdaptiveAggregationCombinedRows;
    extern const Event AdaptiveAggregationSharedCombinerSavedRecords;
    extern const Event AdaptiveAggregationSharedCombinerActivations;
    extern const Event AdaptiveAggregationSharedCombinerPartitionedActivations;
    extern const Event AdaptiveAggregationSharedCombinerDeactivations;
}

namespace DB
{

namespace
{

using Layout = AdaptiveSharedTable::Layout;
using KeyRange = AdaptiveSharedTable::KeyRange;
constexpr size_t max_cells = 1 << 20;

/// Bounds the hot part of the table even with several independent ordering columns. Staging the
/// key alone is cheap, so require more locality by using a smaller table for key-only records.
Layout tableLayout(size_t width, const AdaptiveRowSelection * selection, bool simple_count)
{
    const bool counts = simple_count || (selection && selection->countsRows());
    const bool compares = selection && selection->compares();
    const size_t groups = selection ? selection->ordering_groups.size() : 0;
    const size_t words = 1 + groups + 2 * counts;
    const size_t capacity = !selection && !counts
        ? 1 << 18
        : std::min(max_cells, std::bit_floor((32 << 20) / (words * sizeof(UInt64))));
    return {
        .capacity = capacity,
        .width = width,
        .groups = groups,
        .counts = counts,
        .compares = compares,
    };
}

/// Looking up a separate copy of the key or arguments costs about two words of copying. Try
/// shorter records only near a spill, with enough room for the table to fill before the next one.
bool worthSampling(const Layout & layout, const AdaptiveAggregationProducer & producer, size_t spill_share)
{
    if (!layout.needsKeyBytes() || producer.total_staged_record_bytes > producer.total_staged_records * 2 * sizeof(UInt64))
        return true;
    return spill_share >= (8 << 20) && producer.total_staged_record_bytes >= spill_share / 8;
}

/// Dense and sparse blocks must use the same bytes for the same argument. On little-endian
/// machines a single fixed-width value is already in its serialized representation.
class ComparedArguments
{
public:
    explicit ComparedArguments(const AdaptiveRowArguments & input) : columns(input.columns())
    {
        if (std::endian::native == std::endian::little && columns.size() == 1 && columns.front()->isFixedAndContiguous())
        {
            values = columns.front()->getRawData().data();
            stride = columns.front()->sizeOfValueIfFixed();
        }
    }

    std::string_view at(size_t row)
    {
        if (columns.empty())
            return {};
        if (values)
            return {values + row * stride, stride};
        if (bytes)
            pool.rollback(bytes);
        const auto serialized = serializeKeysToPoolContiguous(row, columns.size(), columns, pool);
        bytes = serialized.size();
        return serialized;
    }

private:
    const ColumnRawPtrs & columns;
    const char * values = nullptr;
    size_t stride = 0;
    Arena pool;
    size_t bytes = 0;
};

struct Reduction
{
    size_t records = 0;
    size_t saved = 0;
    size_t misses = 0;
    size_t inserted = 0;
    size_t measured_records = 0;
    size_t record_bytes = 0;
    size_t scattered_updates = 0;
    KeyRange range{};
};

}

/// All producers share one sample and measurement window. An active generation can divide
/// the slots among groups of producers. Each group filters records by exact matches.
struct AdaptiveSharedCombiner::Generation
{
    using Ordering = AdaptiveMissOrdering;
    using Storage = AdaptiveSharedTable::Storage;
    static constexpr UInt32 skip = AdaptiveSharedTable::skip;

    /// The sample always hashes digests. Only an active table can index the keys by offset.
    explicit Generation(const Layout & shape)
        : sampling(true)
    {
        tables.emplace_back(
            Layout{
                .capacity = shape.capacity / AdaptiveMissBatch::key_sample_rate,
                .width = sizeof(UInt64),
                .groups = shape.groups,
                .counts = false,
                .compares = false,
            },
            KeyRange{});
    }

    Generation(Layout shape, const KeyRange & range, size_t num_tables)
        : sampling(false)
    {
        chassert(std::has_single_bit(num_tables));
        shape.capacity /= num_tables;
        for (size_t i = 0; i < num_tables; ++i)
            tables.emplace_back(shape, range);
    }

    /// A producer must publish counts to the same table it probed, even if it changes threads.
    AdaptiveSharedTable & tableFor(const AdaptiveAggregationProducer & producer)
    {
        return tables[producer.index & (tables.size() - 1)];
    }

    enum class Admission : UInt8
    {
        Immediate,
        OnRepeat,
        Stopped,
    };

    /// Computes ranks only for sampled records. Each group can keep a different row of the same key.
    bool improvesSample(const AdaptiveAggregationProducer & producer, const AdaptiveRowSelection & selection, UInt32 slot, size_t record)
    {
        bool better = false;
        for (size_t g = 0; g < selection.ordering_groups.size(); ++g)
        {
            const auto & group = selection.ordering_groups[g];
            const auto & column = producer.ordering_ranks[group.column];
            const auto row = producer.misses.slotRow(g, record);
            const auto rank = column.rankAt(row);
            better |= tables.front().improveRank(slot, g, group.complemented ? ~rank : rank);
        }
        return better;
    }

    /// The sample follows the same fraction of the keys and the slots. It never suppresses a record,
    /// so a hash can stand for the key and its compared arguments.
    Reduction observe(AdaptiveAggregationProducer & producer, const Layout & shape, const AdaptiveRowSelection * selection)
    {
        const auto mode = admission.load(std::memory_order_relaxed);
        if (mode == Admission::Stopped)
            return {};
        const auto & misses = producer.misses;
        Reduction result;
        bool require_repeat = mode == Admission::OnRepeat;

        const auto key_at = [&](size_t i) -> UInt64
        {
            const char * key = misses.getKeys().data() + shape.width * i;
            return shape.width == sizeof(UInt64) ? unalignedLoad<UInt64>(key) : unalignedLoad<UInt32>(key);
        };

        misses.forEachSampledRecord([&](size_t i, UInt64 hash)
        {
            /// The sample fixes the low bits of the routing hash. Mix them again but keep all
            /// argument tuples of a key in the same probe sequence, as in the active table.
            const UInt64 home = intHash64(hash);
            UInt64 identity = home;
            bool scattered = false;
            if (shape.compares)
            {
                SipHash digest;
                digest.update(hash);
                for (const auto * column : producer.row_arguments.columns())
                    column->updateHashWithValue(misses.getSourceRows()[i], digest);
                identity = digest.get64();
            }
            else if (!shape.needsKeyBytes())
            {
                const UInt64 value = key_at(i);
                result.range.extend({value, value});
                require_repeat |= !result.range.fits(shape.capacity);

                /// Compare with the preceding record in the batch. Sampled keys alone would
                /// look scattered even in sorted input. A gap of a cache line in keys separates
                /// even the one-byte counters of a dense table.
                if (i && !require_repeat)
                {
                    const UInt64 previous = key_at(i - 1);
                    scattered = std::max(value, previous) - std::min(value, previous) >= CH_CACHE_LINE_SIZE;
                }
            }

            const auto lookup = tables.front().findOrInsert<Storage::Word>(home, identity, require_repeat);
            ++result.records;
            result.misses += !lookup.found;
            if (lookup.slot != skip)
            {
                result.inserted += !lookup.found;
                const bool better = shape.groups && improvesSample(producer, *selection, lookup.slot, i);
                result.saved += lookup.found && !better;

                /// The sample stores no counts. A repeat can only add to a record that
                /// already represents at least one row.
                const bool can_add_count = shape.counts
                    && (!misses.hasMultiplicities() || stagedMultiplicityTakes(1, misses.getMultiplicities()[i]));
                result.scattered_updates += scattered && lookup.found && (can_add_count || better);
            }
        });

        /// The sample precedes serialization. Estimate record size from each producer's earlier writes.
        /// A producer on its first batch contributes to the hit rate but has no size estimate yet.
        if (!shape.needsKeyBytes() && producer.total_staged_records)
        {
            result.measured_records = result.records;
            result.record_bytes = result.records * (producer.total_staged_record_bytes / producer.total_staged_records);
        }
        return result;
    }

    template <Storage layout, typename Key, bool counts, Ordering ordering, bool direct = false>
    static Reduction filter(
        AdaptiveSharedTable & table,
        AdaptiveAggregationProducer & producer,
        const Layout & shape,
        const AdaptiveRowSelection * selection,
        DirectInput input = {})
    {
        constexpr bool indirect = layout == Storage::Indirect;
        constexpr bool orders = ordering != Ordering::none;
        const size_t width = [&]
        {
            if constexpr (std::is_void_v<Key>)
                return shape.width;
            else
                return sizeof(Key);
        }();
        auto & batch = producer.pending_counts;
        auto & misses = producer.misses;
        const auto total = direct ? input.rows : misses.size();
        if constexpr (counts)
            batch.slots.resize(total);

        AdaptiveGroupRanks<ordering> ranks(producer.ordering_ranks, selection);
        if constexpr (orders)
        {
            ranks.rankAll();
            ranks.take();
        }

        std::span<char> block;
        std::optional<ComparedArguments> arguments;
        if constexpr (indirect)
            arguments.emplace(producer.row_arguments);
        const char * const keys = direct ? input.keys : misses.getKeys().data();
        const auto * const hashes = misses.getHashes().data();
        const auto hash_at = [=](size_t i) ALWAYS_INLINE
        {
            if constexpr (direct)
                return HashCRC32<Key>{}(unalignedLoad<Key>(keys + width * i));
            else
                return hashes[i];
        };
        size_t kept = 0;
        size_t records = 0;

        /// A packed count needs just one cache line for both the key and the update.
        /// Measurements favored a shorter prefetch distance for these cells.
        constexpr size_t ahead = layout == Storage::PackedCount ? 8 : 32;
        for (size_t next_row = 0; next_row < total;)
        {
            const size_t i = next_row;
            ++next_row;
            if (layout != Storage::Dense && i + ahead < total)
            {
                table.prefetch<layout, counts, orders>(hash_at(i + ahead));
                if constexpr (indirect)
                {
                    /// Fetch the key bytes halfway between prefetching the slot and checking the key.
                    table.prefetchIdentity(hashes[i + ahead / 2]);
                }
            }
            const auto hash = hash_at(i);
            const auto * key = keys + width * i;
            UInt32 rows = 1;
            if constexpr (direct)
            {
                while (next_row < total && unalignedLoad<Key>(keys + width * next_row) == unalignedLoad<Key>(key))
                    ++next_row;
                rows = static_cast<UInt32>(next_row - i);
            }
            else if constexpr (counts)
                rows = misses.hasMultiplicities() ? misses.getMultiplicities()[i] : 1;
            ++records;
            AdaptiveSharedTable::Lookup lookup{};
            if constexpr (layout == Storage::Dense)
                lookup = table.findOrInsertDense<counts>(unalignedLoad<Key>(key));
            else if constexpr (layout == Storage::Wide)
                lookup = table.findOrInsert(hash, key);
            else if constexpr (indirect)
            {
                const auto values = arguments->at(misses.getSourceRows()[i]);
                lookup = table.findOrInsert(hash, {{key, width}, values}, block);
            }
            else
                lookup = table.findOrInsert<layout>(hash, unalignedLoad<Key>(key));

            bool hit = lookup.found;
            if constexpr (orders)
            {
                /// An improvement in any group retains the whole record. Update every rank, including
                /// those of a new key, so later probes see both extremes of a `min` and `max` pair.
                if (lookup.slot != skip)
                {
                    for (size_t g = 0; g < ranks.groups(); ++g)
                        if (table.improveRank(lookup.slot, g, ranks.of(g, misses.slotRow(g, i))))
                            hit = false;
                }
            }
            if constexpr (counts)
            {
                hit = hit && table.addCount<layout>(lookup, rows);
                if (hit && producer.top_k_bins.holdsRowCounts())
                    producer.top_k_bins.add(hash, rows);
            }
            if (hit)
            {
                if (AdaptiveMissBatch::isSampledHash(hash)) [[unlikely]]
                    producer.sampleSharedHit(hash, direct ? static_cast<UInt32>(input.first_row + i) : misses.getSourceRows()[i]);
                if (producer.distinct_key_counter)
                    producer.distinct_key_counter->add(hash);
                continue;
            }
            if constexpr (counts)
                batch.slots[kept] = lookup.found ? skip : lookup.slot;
            if constexpr (direct)
            {
                const auto row = static_cast<UInt32>(input.first_row + i);
                if constexpr (counts)
                    misses.addCount<Key>(row, hash, unalignedLoad<Key>(key), rows, false);
                else
                    misses.add<Key>(row, hash, unalignedLoad<Key>(key), false);
            }
            else
                misses.keepFixed(i, kept, width);
            ++kept;
        }
        if constexpr (!direct)
            misses.truncateFixed(kept, width);
        return {.records = records, .saved = records - kept};
    }

    Reduction combine(
        AdaptiveAggregationProducer & producer, const Layout & shape, const AdaptiveRowSelection * selection, DirectInput input)
    {
        auto & table = tableFor(producer);
        const auto storage = table.storage;
        const auto run = [&]<Storage layout, typename Key = void>()
        {
            const auto dispatch_ordering = [&]<bool counts>()
            {
                if constexpr (!std::is_void_v<Key>)
                    if (input.keys)
                        return filter<layout, Key, counts, Ordering::none, true>(table, producer, shape, nullptr, input);
                switch (shape.groups)
                {
                    case 0:
                        return filter<layout, Key, counts, Ordering::none>(table, producer, shape, selection);
                    case 1:
                        return filter<layout, Key, counts, Ordering::one>(table, producer, shape, selection);
                    default:
                        return filter<layout, Key, counts, Ordering::several>(table, producer, shape, selection);
                }
            };
            if (shape.counts)
                return dispatch_ordering.template operator()<true>();
            return dispatch_ordering.template operator()<false>();
        };
        if (storage == Storage::Indirect)
            return run.template operator()<Storage::Indirect>();
        if (storage == Storage::Wide)
            return run.template operator()<Storage::Wide>();
        auto narrow = [&]<typename Key>()
        {
            if (storage == Storage::Dense)
                return run.template operator()<Storage::Dense, Key>();
            if (storage == Storage::PackedCount)
            {
                if (input.keys)
                    return filter<Storage::PackedCount, Key, true, Ordering::none, true>(table, producer, shape, nullptr, input);
                return filter<Storage::PackedCount, Key, true, Ordering::none>(table, producer, shape, selection);
            }
            return run.template operator()<Storage::Word, Key>();
        };
        if (shape.width == sizeof(UInt64))
            return narrow.template operator()<UInt64>();
        chassert(shape.width == sizeof(UInt32));
        return narrow.template operator()<UInt32>();
    }

    enum class Action : UInt8
    {
        Keep,
        Sample,
        Enable,
    };

    static constexpr size_t records_per_producer = 65536;

    /// Start with one table. Splitting reduces contention when at least half the records
    /// would update counts or ranks at scattered offsets. Each group needs at least two
    /// producers and room for the same key range. Each extra group can stage its own first
    /// records and rank improvements. Limit those duplicates to one per unused sample slot.
    [[nodiscard]] size_t chooseTableCount(const Layout & shape, size_t producer_count) const
    {
        if (2 * window.scattered_updates < window.records)
            return 1;

        const size_t retained = window.records - window.saved;
        const size_t spare_slots = tables.front().capacity - window.inserted;
        size_t num_tables = 1;
        for (size_t next = 2; next <= producer_count / 2; next *= 2)
        {
            if (!window.range.fits(shape.capacity / next) || (next - 1) * retained > spare_slots)
                break;
            num_tables = next;
        }
        return num_tables;
    }

    /// Runs under the window lock. The sample models the admission rule of the active table.
    /// Keys that need a separate byte comparison still have to fit at half occupancy.
    Action evaluateSample(const Layout & shape, size_t producer_count)
    {
        const bool fits = window.misses <= tables.front().capacity / 2;
        const bool needs_bytes = shape.needsKeyBytes();
        if (needs_bytes)
        {
            if (!fits)
                admission.store(Admission::Stopped, std::memory_order_relaxed);
        }
        else if (window.records && !window.range.fits(shape.capacity))
            admission.store(Admission::OnRepeat, std::memory_order_relaxed);

        /// Local combining can leave only a few records per block. Check early after two batches
        /// per producer on average. Count all records so one sampled hot key cannot end the window.
        const size_t deadline = std::max(4 * (fits ? shape.capacity : max_cells), producer_count * records_per_producer);
        const bool early = !needs_bytes && seen >= shape.capacity && batches >= 2 * producer_count;
        if (window.records >= tables.front().capacity && (early || seen >= deadline))
        {
            /// Require two saved records for each record the sample would keep. The active table
            /// starts empty, so allow one more record to fill each slot the sample used.
            const size_t retained = window.records - window.saved;
            const bool saves_records = window.saved >= 2 * retained + window.inserted;

            /// An `argMax` record with an eight-byte key, value and rank occupies 24 bytes. Skipping
            /// half those records saves enough copying to pay for a lookup.
            constexpr size_t min_saved_bytes_per_lookup = 12;
            const size_t record_size = window.measured_records ? window.record_bytes / window.measured_records : 0;
            const bool saves_bytes = window.saved * 3 >= window.records
                && window.saved * record_size >= min_saved_bytes_per_lookup * window.records;
            const bool pays_for_lookup = needs_bytes ? (fits && saves_records) : (saves_records || saves_bytes);

            /// The lookup estimate covers one rank. Each additional ordering group makes the record
            /// larger but also adds a rank to store and compare for each key. Require three saved
            /// records per extra rank, two for the work and one to fill the slot.
            const size_t extra_ranks = shape.groups ? (shape.groups - 1) * window.inserted : 0;
            if (pays_for_lookup && window.saved >= 3 * extra_ranks)
                return Action::Enable;
        }

        /// A negative early check keeps the evidence collected so far.
        return seen < deadline ? Action::Keep : Action::Sample;
    }

    Action report(const Reduction & part, const Layout & shape, size_t producer_count, size_t records)
    {
        std::lock_guard lock(window_mutex);
        if (changing)
            return Action::Keep;
        window.records += part.records;
        window.saved += part.saved;
        if (sampling)
        {
            window.range.extend(part.range);
            window.misses += part.misses;
            window.inserted += part.inserted;
            window.measured_records += part.measured_records;
            window.record_bytes += part.record_bytes;
            window.scattered_updates += part.scattered_updates;
            seen += records;
            ++batches;
            const auto action = evaluateSample(shape, producer_count);
            changing = action != Action::Keep;
            return action;
        }

        /// Keep the table while it saves at least one record in four. Otherwise a fresh sample
        /// can find a new set of repeating keys.
        if (window.records < std::max(2 * shape.capacity, producer_count * 2 * records_per_producer))
            return Action::Keep;
        const bool useful = window.saved * 4 >= window.records;
        window = {};
        changing = !useful;
        return useful ? Action::Keep : Action::Sample;
    }

    const bool sampling;
    DequeWithMemoryTracking<AdaptiveSharedTable> tables;
    std::mutex window_mutex;
    Reduction window;
    std::atomic<Admission> admission{Admission::Immediate};
    size_t batches = 0;
    size_t seen = 0;
    bool changing = false;
};

AdaptiveSharedCombiner::AdaptiveSharedCombiner(size_t producers_, const AggregationSettings & settings)
    : producers(producers_)
    , spill_share(settings.max_bytes_before_external_group_by / producers)
    , enabled(producers > 1 && settings.adaptive_aggregator_combine_rows_across_threads)
{
}

AdaptiveSharedCombiner::~AdaptiveSharedCombiner() = default;

AdaptiveSharedCombiner::Result AdaptiveSharedCombiner::combine(
    AdaptiveAggregationProducer & producer, size_t width, const AdaptiveRowSelection * selection, bool simple_count)
{
    return process(producer, width, selection, simple_count, {});
}

AdaptiveSharedCombiner::Result AdaptiveSharedCombiner::process(
    AdaptiveAggregationProducer & producer, size_t width, const AdaptiveRowSelection * selection, bool simple_count, DirectInput direct)
{
    if (!enabled)
        return Result::Skipped;

    const auto shape = tableLayout(width, selection, simple_count);
    if (!worthSampling(shape, producer, spill_share))
        return Result::Skipped;

    std::shared_lock lock(mutex);
    if (direct.keys && (!state || state->sampling))
        return Result::Skipped;
    if (!state)
    {
        lock.unlock();
        std::lock_guard create(mutex);
        if (!state)
            state = std::make_unique<Generation>(shape);
        return Result::Skipped;
    }
    const UInt64 current = generation;
    const bool sampling = state->sampling;

    /// A replacement carries the rows of a record already rolled back from the partition buffer.
    /// Staging accounts for both records together, so write this batch intact and release the tails
    /// before the next batch.
    if (!sampling && producer.misses.replacedRecords())
        return Result::WriteOnly;
    const auto records = producer.misses.size();
    const auto part = sampling ? state->observe(producer, shape, selection) : state->combine(producer, shape, selection, direct);
    if (!sampling)
    {
        /// A batch has already counted the rows combined locally. A direct probe also combines
        /// adjacent rows, so every input row except the first of each retained run counts here.
        const size_t combined_rows = direct.keys ? direct.rows - producer.misses.size() : part.saved;
        std::get<AdaptiveAggregationProducer::FrozenState>(producer.phase).shared_hits += part.saved;
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationCombinedRows, combined_rows);
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSharedCombinerSavedRecords, part.saved);
    }
    const auto action = state->report(part, shape, producers, records);
    if (action != Generation::Action::Keep)
    {
        lock.unlock();
        std::lock_guard change(mutex);
        if (generation == current)
        {
            const bool enable = action == Generation::Action::Enable;
            const auto range = state->window.range;
            const size_t num_tables = enable ? state->chooseTableCount(shape, producers) : 1;
            discardGeneration();
            state = enable ? std::make_unique<Generation>(shape, range, num_tables) : std::make_unique<Generation>(shape);
            if (enable)
            {
                ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSharedCombinerActivations);
                if (num_tables > 1)
                    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSharedCombinerPartitionedActivations);
            }
            else if (!sampling)
                ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSharedCombinerDeactivations);
        }
    }
    if (sampling)
        return Result::Skipped;
    if (!shape.counts)
        return Result::WriteOnly;
    producer.pending_counts.generation = current;
    return Result::PublishCounts;
}

void AdaptiveSharedCombiner::publish(const AdaptiveAggregationProducer & producer, std::span<char * const> positions, size_t offset)
{
    const auto & batch = producer.pending_counts;
    chassert(positions.size() <= batch.slots.size());
    std::shared_lock lock(mutex);
    if (batch.generation != generation)
        return;
    auto & table = state->tableFor(producer);
    for (size_t i = 0; i < positions.size(); ++i)
    {
        if (const auto slot = batch.slots[i]; slot != AdaptiveSharedTable::skip)
            table.publish(slot, positions[i] + offset);
    }
}

void AdaptiveSharedCombiner::discardGeneration()
{
    for (auto & table : state->tables)
        table.flush();
    state.reset();
    ++generation;
}

void AdaptiveSharedCombiner::reset()
{
    std::lock_guard lock(mutex);
    if (state)
        discardGeneration();
}

}
