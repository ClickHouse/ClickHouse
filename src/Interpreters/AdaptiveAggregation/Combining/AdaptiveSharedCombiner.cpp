#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveSharedCombiner.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string_view>
#include <type_traits>

#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveGroupRanks.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveSharedTable.h>
#include <Interpreters/AggregationCommon.h>

namespace ProfileEvents
{
    extern const Event AdaptiveAggregationSharedCombinerActivations;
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
Layout tableLayout(size_t width, const AdaptiveRowSelection * selection)
{
    const bool compares = selection && selection->compares();
    const size_t groups = selection ? selection->ordering_groups.size() : 0;
    const size_t words = 1 + groups;
    const size_t capacity = !selection
        ? 1 << 18
        : std::min(max_cells, std::bit_floor((32 << 20) / (words * sizeof(UInt64))));
    return {
        .capacity = capacity,
        .width = width,
        .groups = groups,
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
        if constexpr (std::endian::native == std::endian::little)
        {
            if (columns.size() == 1 && columns.front()->isFixedAndContiguous())
            {
                values = columns.front()->getRawData().data();
                stride = columns.front()->sizeOfValueIfFixed();
            }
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

}

struct AdaptiveSharedCombiner::Reduction
{
    /// The records probed and the records a lookup saved or would have saved.
    size_t records = 0;
    size_t saved = 0;

    /// Only the sample needs these measurements. Its window advances by all input records,
    /// even after the sample has stopped probing because too many keys missed.
    size_t seen = 0;
    size_t misses = 0;
    size_t inserted = 0;
    size_t measured_records = 0;
    size_t record_bytes = 0;
    KeyRange range{};
};

/// A generation owns either the sample of digests or the table of exact identities.
struct AdaptiveSharedCombiner::Generation
{
    using Ordering = AdaptiveMissOrdering;
    using Storage = AdaptiveSharedTable::Storage;
    static constexpr size_t prefetch_distance = 32;

    /// The sample always hashes digests. Only an active table can index the keys by offset.
    explicit Generation(const Layout & shape_)
        : shape(shape_)
        , sampling(true)
        , table(
              Layout{
                  .capacity = shape.capacity / AdaptiveMissBatch::key_sample_rate,
                  .width = sizeof(UInt64),
                  .groups = shape.groups,
                  .compares = false,
              },
              KeyRange{})
    {
    }

    Generation(const Layout & shape_, const KeyRange & range)
        : shape(shape_)
        , sampling(false)
        , table(shape, range)
    {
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
            better |= table.improveRank(slot, g, group.complemented ? ~rank : rank);
        }
        return better;
    }

    /// The sample follows the same fraction of the keys and the slots. It never suppresses a record,
    /// so a hash can stand for the key and its compared arguments.
    Reduction observe(AdaptiveAggregationProducer & producer, const AdaptiveRowSelection * selection)
    {
        const auto & misses = producer.misses;
        Reduction result{.seen = misses.size()};
        const auto mode = admission.load(std::memory_order_relaxed);
        if (mode == Admission::Stopped)
            return result;
        bool require_repeat = mode == Admission::OnRepeat;

        misses.forEachSampledRecord([&](size_t i, UInt64 hash)
        {
            /// The sample fixes the low bits of the routing hash. Mix them again but keep all
            /// argument tuples of a key in the same probe sequence, as in the active table.
            const UInt64 home = intHash64(hash);
            UInt64 identity = home;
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
                const char * key = misses.getKeys().data() + shape.width * i;
                const UInt64 value = shape.width == sizeof(UInt64) ? unalignedLoad<UInt64>(key) : unalignedLoad<UInt32>(key);
                result.range.extend({value, value});
                require_repeat |= !result.range.fits(shape.capacity);
            }

            const auto lookup = table.findOrInsert(home, identity, require_repeat);
            ++result.records;
            result.misses += !lookup.found;
            if (lookup.hasSlot())
            {
                result.inserted += !lookup.found;
                const bool better = shape.groups && improvesSample(producer, *selection, lookup.slot, i);
                result.saved += lookup.found && !better;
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

    /// Each run would produce one local record. Probe once for the run and build a descriptor only
    /// for a key that still needs a record.
    template <Storage layout, typename Key>
    Reduction filterRuns(AdaptiveAggregationProducer & producer, std::span<const Key> keys, size_t first_row)
    {
        static_assert(layout == Storage::Dense || layout == Storage::Word);
        chassert(producer.misses.empty());
        const auto key_at = [&](size_t i) { return unalignedLoad<Key>(keys.data() + i); };
        size_t runs = 0;
        for (size_t i = 0; i < keys.size();)
        {
            if (layout == Storage::Word && i + prefetch_distance < keys.size())
                table.prefetch<layout, false>(HashCRC32<Key>{}(key_at(i + prefetch_distance)));
            const auto row = static_cast<UInt32>(first_row + i);
            const auto key = key_at(i);
            const auto hash = HashCRC32<Key>{}(key);
            ++i;
            while (i < keys.size() && key_at(i) == key)
                ++i;
            ++runs;

            const auto lookup = layout == Storage::Dense ? table.findOrInsertDense(key) : table.findOrInsert(hash, key);
            if (lookup.found)
                producer.observeSharedHit(hash, row);
            else
                producer.misses.add<Key>(row, hash, key, false);
        }
        return {.records = runs, .saved = runs - producer.misses.size()};
    }

    template <Storage layout, typename Key, Ordering ordering>
    Reduction filter(AdaptiveAggregationProducer & producer, const AdaptiveRowSelection * selection)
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
        auto & misses = producer.misses;
        const auto total = misses.size();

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
        const char * const keys = misses.getKeys().data();
        const auto * const hashes = misses.getHashes().data();
        size_t kept = 0;
        for (size_t i = 0; i < total; ++i)
        {
            if (layout != Storage::Dense && i + prefetch_distance < total)
            {
                table.prefetch<layout, orders>(hashes[i + prefetch_distance]);
                if constexpr (indirect)
                {
                    /// Fetch the key bytes halfway between prefetching the slot and checking the key.
                    table.prefetchIdentity(hashes[i + prefetch_distance / 2]);
                }
            }
            const auto hash = hashes[i];
            const auto * key = keys + width * i;
            AdaptiveSharedTable::Lookup lookup{};
            if constexpr (layout == Storage::Dense)
                lookup = table.findOrInsertDense(unalignedLoad<Key>(key));
            else if constexpr (layout == Storage::Wide)
                lookup = table.findOrInsert(hash, key);
            else if constexpr (indirect)
            {
                const auto values = arguments->at(misses.getSourceRows()[i]);
                lookup = table.findOrInsert(hash, {{key, width}, values}, block);
            }
            else
                lookup = table.findOrInsert(hash, unalignedLoad<Key>(key));

            bool hit = lookup.found;
            if constexpr (orders)
            {
                /// An improvement in any group retains the whole record. Update every rank, including
                /// those of a new key, so later probes see both extremes of a `min` and `max` pair.
                if (lookup.hasSlot())
                {
                    for (size_t g = 0; g < ranks.groups(); ++g)
                        if (table.improveRank(lookup.slot, g, ranks.of(g, misses.slotRow(g, i))))
                            hit = false;
                }
            }
            if (hit)
                producer.observeSharedHit(hash, misses.getSourceRows()[i]);
            else
            {
                misses.keepFixed(i, kept, width);
                ++kept;
            }
        }
        misses.truncateFixed(kept, width);
        return {.records = total, .saved = total - kept};
    }

    Reduction combine(AdaptiveAggregationProducer & producer, const AdaptiveRowSelection * selection)
    {
        const auto storage = table.storage;
        const auto run = [&]<Storage layout, typename Key = void>()
        {
            switch (shape.groups)
            {
                case 0:
                    return filter<layout, Key, Ordering::none>(producer, selection);
                case 1:
                    return filter<layout, Key, Ordering::one>(producer, selection);
                default:
                    return filter<layout, Key, Ordering::several>(producer, selection);
            }
        };
        if (storage == Storage::Indirect)
            return run.template operator()<Storage::Indirect>();
        if (storage == Storage::Wide)
            return run.template operator()<Storage::Wide>();
        auto narrow = [&]<typename Key>()
        {
            if (storage == Storage::Dense)
                return run.template operator()<Storage::Dense, Key>();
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

    /// Runs under the window lock. The sample models the admission rule of the active table.
    /// Keys that need a separate byte comparison still have to fit at half occupancy.
    Action evaluateSample(size_t producer_count)
    {
        const bool fits = window.misses <= table.capacity / 2;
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
        const bool early = !needs_bytes && window.seen >= shape.capacity && batches >= 2 * producer_count;
        if (window.records >= table.capacity && (early || window.seen >= deadline))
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
        return window.seen < deadline ? Action::Keep : Action::Sample;
    }

    Action report(const Reduction & part, size_t producer_count)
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
            window.seen += part.seen;
            ++batches;
            const auto action = evaluateSample(producer_count);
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

    const Layout shape;
    const bool sampling;
    AdaptiveSharedTable table;
    std::mutex window_mutex;
    Reduction window;
    std::atomic<Admission> admission{Admission::Immediate};
    size_t batches = 0;
    bool changing = false;
};

AdaptiveSharedCombiner::AdaptiveSharedCombiner(size_t producers_, size_t spill_share_)
    : producers(producers_)
    , spill_share(spill_share_)
{
}

AdaptiveSharedCombiner::~AdaptiveSharedCombiner() = default;

template <typename Key>
bool AdaptiveSharedCombiner::tryCombineDirect(AdaptiveAggregationProducer & producer, std::span<const Key> keys, size_t first_row)
{
    static_assert(std::is_same_v<Key, UInt32> || std::is_same_v<Key, UInt64>);
    std::shared_lock lock(mutex);
    if (!state || state->sampling)
        return false;

    using Storage = AdaptiveSharedTable::Storage;
    const auto storage = state->table.storage;
    chassert(storage == Storage::Dense || storage == Storage::Word);
    const auto part = storage == Storage::Dense
        ? state->filterRuns<Storage::Dense>(producer, keys, first_row)
        : state->filterRuns<Storage::Word>(producer, keys, first_row);
    producer.accountSharedBatch(part.saved, keys.size() - part.records);
    finishBatch(lock, part);
    return true;
}

template bool AdaptiveSharedCombiner::tryCombineDirect(AdaptiveAggregationProducer &, std::span<const UInt32>, size_t);
template bool AdaptiveSharedCombiner::tryCombineDirect(AdaptiveAggregationProducer &, std::span<const UInt64>, size_t);

bool AdaptiveSharedCombiner::combine(AdaptiveAggregationProducer & producer, size_t width, const AdaptiveRowSelection * selection)
{
    const auto shape = tableLayout(width, selection);
    if (!worthSampling(shape, producer, spill_share))
        return false;

    std::shared_lock lock(mutex);
    if (!state)
    {
        lock.unlock();
        std::lock_guard create(mutex);
        if (!state)
            state = std::make_unique<Generation>(shape);
        return false;
    }
    if (state->sampling)
    {
        finishBatch(lock, state->observe(producer, selection));
        return false;
    }

    /// A replacement carries the rows of a record already rolled back from the partition buffer.
    /// Staging accounts for both records together, so write this batch intact and release the tails
    /// before the next batch.
    if (producer.misses.replacedRecords())
        return true;
    const auto part = state->combine(producer, selection);
    producer.accountSharedBatch(part.saved, /*local_repeats=*/0);
    finishBatch(lock, part);
    return true;
}

void AdaptiveSharedCombiner::finishBatch(std::shared_lock<SharedMutex> & lock, const Reduction & part)
{
    const auto action = state->report(part, producers);
    if (action != Generation::Action::Keep)
    {
        /// Only the producer that set `changing` can replace this generation. The exclusive
        /// lock waits for all probes of the old table to finish before releasing its storage.
        lock.unlock();
        std::lock_guard change(mutex);
        const bool enable = action == Generation::Action::Enable;
        const bool sampling = state->sampling;
        const auto shape = state->shape;
        const auto range = state->window.range;
        state.reset();
        state = enable ? std::make_unique<Generation>(shape, range) : std::make_unique<Generation>(shape);
        if (enable)
            ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSharedCombinerActivations);
        else if (!sampling)
            ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSharedCombinerDeactivations);
    }
}

}
