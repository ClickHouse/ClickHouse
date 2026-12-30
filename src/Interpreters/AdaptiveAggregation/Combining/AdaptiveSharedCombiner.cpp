#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveSharedCombiner.h>

#include <atomic>
#include <bit>
#include <mutex>
#include <shared_mutex>
#include <span>

#include <base/memcmpSmall.h>
#include <Common/SipHash.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AggregationCommon.h>

namespace ProfileEvents
{
    extern const Event AdaptiveAggregationCombinedRows;
    extern const Event AdaptiveAggregationSharedCombinedRows;
    extern const Event AdaptiveAggregationSharedCombinerActivations;
    extern const Event AdaptiveAggregationSharedCombinerRetirements;
}

namespace DB
{

namespace
{

/// A word holds a short key. Longer keys and keys with compared arguments need a second lookup
/// for their bytes. A count also needs a read and an update of a shared counter.
struct Shape
{
    static constexpr size_t max_cells = 1 << 20;

    size_t width;
    const AdaptiveRowSelection * selection;
    bool counts;
    bool indirect;
    size_t groups;

    /// Keep the hot part of the table bounded even with several independent ordering columns.
    [[nodiscard]] size_t capacity() const
    {
        /// With only the key, staging a record is cheap. Use a smaller table that needs more
        /// locality to pay for looking up a key instead of copying it.
        if (!selection && !counts)
            return 1 << 18;
        const size_t words = 1 + groups + 2 * counts;
        return std::min(max_cells, std::bit_floor((32 << 20) / (words * sizeof(UInt64))));
    }

    /// Count an extra lookup as two words of copying and a shared update as twice that.
    /// It takes both a lookup and an exclusive cache line. For a narrow record
    /// such as a lone count, try it only when the buffers approach a spill. Leave room for each
    /// producer's working set so the next spill does not empty the table before it fills.
    [[nodiscard]] bool worthSampling(const AdaptiveAggregationProducer & producer, size_t spill_share) const
    {
        const size_t extra_bytes = 2 * sizeof(UInt64) * (static_cast<size_t>(indirect) + 2 * counts);
        if (!extra_bytes || producer.total_staged_record_bytes > producer.total_staged_records * extra_bytes)
            return true;
        return spill_share >= (8 << 20) && producer.total_staged_record_bytes >= spill_share / 8;
    }
};

/// The exact identity of a record is its key and the tuple of arguments that must repeat. Every
/// component of the tuple has a fixed size or a self-delimiting serialization. The key has one
/// width for the aggregation.
struct Identity
{
    std::string_view key;
    std::string_view arguments;

    [[nodiscard]] bool matches(const char * from) const
    {
        /// A wide key occupies whole 16-byte words. Read exactly its bytes because another
        /// producer can still be filling the adjacent identity.
        if (key.size() % 16 == 0)
        {
            if (memcmpSmallMultipleOf16(key.data(), from, key.size()))
                return false;
        }
        else if (key != std::string_view(from, key.size()))
            return false;
        from += key.size();
        const size_t bytes = unalignedLoad<size_t>(from);
        return bytes == arguments.size() && (!bytes || memcmp(arguments.data(), from + sizeof(size_t), bytes) == 0);
    }

    [[nodiscard]] size_t size() const { return key.size() + sizeof(size_t) + arguments.size(); }

    void write(char * to) const
    {
        memcpy(to, key.data(), key.size());
        to += key.size();
        unalignedStore<size_t>(to, arguments.size());
        if (!arguments.empty())
            memcpy(to + sizeof(size_t), arguments.data(), arguments.size());
    }
};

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
    size_t distinct = 0;
};

}

/// A slot keeps one identity until the table retires. Every rank stored for it comes from a record
/// that goes to the merge. If two producers both improve a rank, they can both write their records.
/// Even the lower rank still proves that a later row below it cannot win.
struct AdaptiveSharedCombiner::Table
{
    static constexpr UInt32 skip = std::numeric_limits<UInt32>::max();

    template <typename T>
    using Array = PODArray<T, 4096, Allocator<true>>;

    Table(const Shape & shape, bool sampling_)
        : sampling(sampling_)
        , capacity(shape.capacity() / (sampling ? AdaptiveMissBatch::key_sample_rate : 1))
        , cells(capacity)
    {
        if (shape.groups)
            ranks.resize(capacity * shape.groups);
        if (!sampling && shape.counts)
        {
            counters.resize(capacity);
            targets.resize(capacity);
        }
        if (!sampling && shape.indirect)
            identities.resize(16 << 20);
    }

    struct Lookup
    {
        UInt32 slot;
        bool found;
    };

    /// A producer reserves space for several identities at once. Running out of space or probes
    /// leaves a record to the ordinary writer.
    UInt64 save(const Identity & identity, std::span<char> & block)
    {
        const size_t bytes = identity.size();
        if (bytes > block.size())
        {
            if (bytes > identities.size() || next.load(std::memory_order_relaxed) >= identities.size())
                return 0;
            const size_t allocation = std::max<size_t>(bytes, 4096);
            const size_t pos = next.fetch_add(allocation, std::memory_order_relaxed);
            if (pos + allocation > identities.size())
                return 0;
            block = {identities.data() + pos, allocation};
        }
        char * to = block.data();
        block = block.subspan(bytes);
        identity.write(to);
        return static_cast<UInt64>(to - identities.data());
    }

    template <typename Key>
    ALWAYS_INLINE Lookup find(UInt64 hash, Key key, std::span<char> & block)
    {
        constexpr bool indirect = std::is_same_v<Key, Identity>;
        if constexpr (!indirect)
            if (!key)
                return {skip, false};

        /// Bound the cost of an unsuccessful search when a new range of keys fills the table.
        constexpr size_t max_probes = 12;
        for (size_t i = 0; i < max_probes; ++i)
        {
            const auto slot = static_cast<UInt32>((hash + i) & (capacity - 1));
            std::atomic_ref<UInt64> cell(cells[slot]);
            auto stored = cell.load(indirect ? std::memory_order_acquire : std::memory_order_relaxed);
            if (!stored)
            {
                UInt64 word = 0;
                if constexpr (indirect)
                {
                    word = save(key, block);
                    if (!word)
                        return {skip, false};
                }
                else
                    word = key;
                if (cell.compare_exchange_strong(stored, word, indirect ? std::memory_order_acq_rel : std::memory_order_relaxed))
                    return {slot, false};
            }
            if constexpr (indirect)
            {
                if (key.matches(identities.data() + stored))
                    return {slot, true};
            }
            else if (stored == key)
                return {slot, true};
        }
        return {skip, false};
    }

    /// Any improved slot requires the whole record. A row in a different slot can be the winner
    /// for another aggregate, for example the minimum and maximum of the same column.
    template <bool sample>
    ALWAYS_INLINE bool improves(AdaptiveAggregationProducer & producer, const Shape & shape, UInt32 slot, size_t record)
    {
        bool better = false;
        for (size_t g = 0; g < shape.groups; ++g)
        {
            const auto & group = shape.selection->ordering_groups[g];
            const auto & column = producer.ordering_ranks[group.column];
            const auto row = producer.misses.slotRow(g, record);
            const auto rank = sample ? column.rankAt(row) : column.data()[row];

            /// Flipping the sign bit makes zero the lowest possible rank in the zero-filled array.
            const UInt64 candidate = static_cast<UInt64>(group.complemented ? ~rank : rank) ^ (1ULL << 63);
            std::atomic_ref<UInt64> best(ranks[shape.groups * slot + g]);
            if (candidate > best.load(std::memory_order_relaxed))
            {
                best.store(candidate, std::memory_order_relaxed);
                better = true;
            }
        }
        return better;
    }

    /// The sample follows the same fraction of the keys and the slots. It never suppresses a record,
    /// so a hash can stand for the key and its compared arguments.
    Reduction observe(AdaptiveAggregationProducer & producer, const Shape & shape)
    {
        if (too_many_keys.load(std::memory_order_relaxed))
            return {};
        const auto & misses = producer.misses;
        std::span<char> unused;
        Reduction result;
        misses.forEachSampledRecord([&](size_t i, UInt64 hash)
        {
            /// The sample fixes the low bits of the routing hash. Mix them again but keep all
            /// argument tuples of a key in the same probe sequence, as in the active table.
            const UInt64 home = intHash64(hash);
            UInt64 identity = home;
            if (shape.selection && shape.selection->compares())
            {
                SipHash digest;
                digest.update(hash);
                for (const auto * column : producer.row_arguments.columns())
                    column->updateHashWithValue(misses.getSourceRows()[i], digest);
                identity = digest.get64();
            }

            const auto [slot, found] = find(home, identity, unused);
            ++result.records;
            result.distinct += !found;
            if (slot != skip)
            {
                const bool better = improves<true>(producer, shape, slot, i);
                result.saved += found && !better;
            }
        });
        return result;
    }

    /// Only the first writer of an identity supplies a count. Until it publishes that count,
    /// racing records go to their own buffers. A full counter also leaves further records alone.
    ALWAYS_INLINE bool addCount(UInt32 slot, UInt32 rows)
    {
        std::atomic_ref<UInt64> counter(counters[slot]);
        UInt64 old = counter.load(std::memory_order_relaxed);
        if (!old || old >= staged_multiplicity_max)
            return false;
        if (rows == 1)
            return counter.fetch_add(1, std::memory_order_relaxed) < staged_multiplicity_max;
        return stagedMultiplicityTakes(static_cast<UInt32>(old), rows)
            && counter.compare_exchange_strong(old, old + rows, std::memory_order_relaxed);
    }

    template <typename Key, bool counts, bool orders>
    Reduction filter(AdaptiveAggregationProducer & producer, const Shape & shape)
    {
        constexpr bool indirect = std::is_same_v<Key, Identity>;
        const size_t width = indirect ? shape.width : sizeof(Key);
        auto & batch = producer.pending_counts;
        auto & misses = producer.misses;
        const auto total = misses.size();
        if constexpr (counts)
            batch.slots.resize(total);
        if constexpr (orders)
            for (size_t i = 0; i < shape.selection->ordering_columns.size(); ++i)
                producer.ordering_ranks[i].rankAll();

        std::span<char> block;
        std::optional<ComparedArguments> arguments;
        if constexpr (indirect)
            arguments.emplace(producer.row_arguments);
        const char * const keys = misses.getKeys().data();
        const auto * const hashes = misses.getHashes().data();
        const auto mask = capacity - 1;
        size_t kept = 0;
        for (size_t i = 0; i < total; ++i)
        {
            constexpr size_t ahead = 32;
            if (i + ahead < total)
            {
                const auto home = hashes[i + ahead] & mask;
                __builtin_prefetch(cells.data() + home);
                if constexpr (counts)
                    __builtin_prefetch(counters.data() + home, 1);
                if constexpr (orders)
                    __builtin_prefetch(ranks.data() + shape.groups * home);
                if constexpr (indirect)
                {
                    /// The key bytes need a second memory access. Fetch them halfway between
                    /// prefetching the slot and checking the key. Only the check needs an acquire.
                    const auto slot = hashes[i + ahead / 2] & mask;
                    const auto offset = std::atomic_ref<UInt64>(cells[slot]).load(std::memory_order_relaxed);
                    __builtin_prefetch(identities.data() + offset);
                }
            }
            const auto hash = hashes[i];
            const auto * key = keys + width * i;
            Lookup lookup{};
            if constexpr (indirect)
                lookup = find(hash, Identity{{key, width}, arguments->at(misses.getSourceRows()[i])}, block);
            else
                lookup = find(hash, unalignedLoad<Key>(key), block);

            bool hit = lookup.found;
            if constexpr (orders)
                if (lookup.slot != skip && improves<false>(producer, shape, lookup.slot, i))
                    hit = false;
            if constexpr (counts)
            {
                const UInt32 rows = misses.hasMultiplicities() ? misses.getMultiplicities()[i] : 1;
                hit = hit && addCount(lookup.slot, rows);
                if (hit && producer.top_k_bins.holdsRowCounts())
                    producer.top_k_bins.add(hash, rows);
            }
            if (hit)
            {
                if (producer.distinct_key_counter)
                    producer.distinct_key_counter->add(hash);
                continue;
            }
            if constexpr (counts)
                batch.slots[kept] = lookup.found ? skip : lookup.slot;
            misses.keepFixed(i, kept, width);
            ++kept;
        }
        misses.truncateFixed(kept, width);
        if constexpr (counts)
            batch.positions.resize(kept);
        return {.records = total, .saved = total - kept};
    }

    Reduction combine(AdaptiveAggregationProducer & producer, const Shape & shape)
    {
        auto run = [&]<typename Key>()
        {
            if (shape.counts)
                return shape.groups ? filter<Key, true, true>(producer, shape) : filter<Key, true, false>(producer, shape);
            return shape.groups ? filter<Key, false, true>(producer, shape) : filter<Key, false, false>(producer, shape);
        };
        if (shape.indirect)
            return run.template operator()<Identity>();
        if (shape.width == sizeof(UInt64))
            return run.template operator()<UInt64>();
        chassert(shape.width == sizeof(UInt32));
        return run.template operator()<UInt32>();
    }

    /// A single-row addition that raced the last free place can overshoot the cap. Its caller
    /// kept the record, so only the rows up to the cap belong to the first record.
    void flush()
    {
        for (size_t i = 0; i < counters.size(); ++i)
            if (targets[i])
                writeStagedMultiplicity(targets[i], static_cast<UInt32>(std::min<UInt64>(staged_multiplicity_max, counters[i])));
    }

    enum class Action : UInt8 { Keep, Sample, Enable };

    Action report(const Reduction & part, size_t producer_count, size_t records)
    {
        /// Give each producer a chance to contribute about one block to the sample and two
        /// blocks to the active table, where the first writers must also publish their counts.
        constexpr size_t records_per_producer = 65536;

        std::lock_guard lock(window_mutex);
        if (changing)
            return Action::Keep;
        window.records += part.records;
        window.saved += part.saved;
        window.distinct += part.distinct;
        if (sampling)
        {
            /// Count all records so one hot sampled key cannot finish the window. Once too many
            /// different keys have arrived, skip the probes until the next window.
            seen += records;
            const bool fits = window.distinct <= capacity / 2;
            if (!fits)
                too_many_keys.store(true, std::memory_order_relaxed);

            /// Small tables can start sooner. After rejection even they wait a full window so that
            /// an unproductive sample does not make all the producers switch tables too often.
            const size_t cells_to_fill = fits ? capacity * AdaptiveMissBatch::key_sample_rate : Shape::max_cells;
            if (seen < std::max(4 * cells_to_fill, producer_count * records_per_producer))
                return Action::Keep;

            /// Enable combining when the sample fits and would save two out of three records.
            /// A time-ordered input can repeat every key but keep improving its rank.
            changing = true;
            return fits && window.records >= capacity && window.saved * 3 >= 2 * window.records
                ? Action::Enable : Action::Sample;
        }

        /// Keep the table while it saves at least one record in four. Otherwise a fresh sample
        /// can find a new set of repeating keys.
        if (window.records < std::max(2 * capacity, producer_count * 2 * records_per_producer))
            return Action::Keep;
        const bool useful = window.saved * 4 >= window.records;
        window = {};
        changing = !useful;
        return useful ? Action::Keep : Action::Sample;
    }

    const bool sampling;
    const size_t capacity;
    Array<UInt64> cells;
    Array<UInt64> ranks;
    Array<UInt64> counters;
    Array<char *> targets;
    PODArray<char> identities;
    std::atomic<size_t> next{1};
    std::mutex window_mutex;
    Reduction window;
    std::atomic<bool> too_many_keys{false};
    size_t seen = 0;
    bool changing = false;
};

AdaptiveSharedCombiner::AdaptiveSharedCombiner(size_t producers_, size_t spill_threshold)
    : producers(producers_), spill_share(spill_threshold / producers)
{
}

AdaptiveSharedCombiner::~AdaptiveSharedCombiner() = default;

char ** AdaptiveSharedCombiner::combine(
    AdaptiveAggregationProducer & producer, size_t width, const AdaptiveRowSelection * selection, bool simple_count)
{
    /// A batch that rolled back a tail must write its replacement even if the tails closed later
    /// in the same block. The replacement includes rows already counted in an earlier batch.
    if (producers == 1 || producer.misses.replacedRecords())
        return nullptr;

    const Shape shape{
        .width = width,
        .selection = selection,
        .counts = simple_count || (selection && selection->countsRows()),
        .indirect = width > sizeof(UInt64) || (selection && selection->compares()),
        .groups = selection ? selection->ordering_groups.size() : 0,
    };

    if (!shape.worthSampling(producer, spill_share))
        return nullptr;

    std::shared_lock lock(mutex);
    if (!table)
    {
        lock.unlock();
        std::lock_guard create(mutex);
        if (!table)
            table = std::make_unique<Table>(shape, true);
        return nullptr;
    }
    const UInt64 current = generation;
    const bool sampling = table->sampling;
    const auto records = producer.misses.size();
    const auto part = sampling ? table->observe(producer, shape) : table->combine(producer, shape);
    if (!sampling)
    {
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSharedCombinedRows, part.saved);
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationCombinedRows, part.saved);
    }
    const auto action = table->report(part, producers, records);
    if (action != Table::Action::Keep)
    {
        lock.unlock();
        std::lock_guard change(mutex);
        if (generation == current)
        {
            discardTable();
            const bool enable = action == Table::Action::Enable;
            table = std::make_unique<Table>(shape, !enable);
            if (enable)
                ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSharedCombinerActivations);
            else if (!sampling)
                ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSharedCombinerRetirements);
        }
    }
    if (sampling || !shape.counts)
        return nullptr;
    producer.pending_counts.generation = current;
    return producer.pending_counts.positions.data();
}

void AdaptiveSharedCombiner::publish(const PendingCounts & batch, size_t offset)
{
    std::shared_lock lock(mutex);
    if (batch.generation != generation)
        return;
    for (size_t i = 0; i < batch.positions.size(); ++i)
    {
        if (const auto slot = batch.slots[i]; slot != Table::skip)
        {
            char * target = batch.positions[i] + offset;
            table->targets[slot] = target;
            std::atomic_ref<UInt64>(table->counters[slot]).store(readStagedMultiplicity(target), std::memory_order_relaxed);
        }
    }
}

void AdaptiveSharedCombiner::discardTable()
{
    table->flush();
    table.reset();
    ++generation;
}

void AdaptiveSharedCombiner::reset()
{
    std::lock_guard lock(mutex);
    if (table)
        discardTable();
}

}
