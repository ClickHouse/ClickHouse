#include <Processors/Transforms/RadixUniqExactTransform.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/CompressTable.h>
#include <Columns/ColumnsNumber.h>
#include <base/arithmeticOverflow.h>
#include <Common/Arena.h>
#include <Common/ColumnsHashing/Hash128ManyRows.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/SipHash.h>
#include <Common/SipHashStrings.h>
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashMap.h>
#include <Common/HashTable/HashSet.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <base/getL2CacheSize.h>
#include <base/simd.h>
#include <base/unaligned.h>
#include <Interpreters/AggregationCommon.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Interpreters/TemporaryFileFrameReader.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/IDataType.h>
#include <Processors/RowsBeforeStepCounter.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <optional>


/// Accounts the allocations of the state to its tracker (see `IRadixUniqExactState::getMemoryTracker`). Only the calls
/// into the state are wrapped: the input chunk was allocated under the tracker of the query, so freeing it here would
/// be charged to the state.
#define RADIX_UNIQ_EXACT_TRACK_MEMORY(state_) \
    std::optional<MemoryTrackerSwitcher> memory_tracker_switcher; \
    if ((state_)->useOwnTracker()) \
        memory_tracker_switcher.emplace((state_)->getMemoryTracker())

namespace ProfileEvents
{
    extern const Event ExternalAggregationCompressedBytes;
    extern const Event ExternalAggregationUncompressedBytes;
    extern const Event ExternalAggregationWritePart;
    extern const Event ReplicatedColumnsRepeatedRowsSkipped;
}

namespace CurrentMetrics
{
    extern const Metric TemporaryFilesForAggregation;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

struct RadixUniqExactGrouping
{
    using Counts = HashMap<UInt64, UInt64>;

    explicit RadixUniqExactGrouping(const RadixUniqExactGroupParams & params_) : params(params_) {}

    const RadixUniqExactGroupParams params;
    /// Each builder updates only its own counters. The sum transform merges them into the first map.
    VectorWithMemoryTracking<Counts> counts;
    /// With other aggregates the barrier collects their results. Otherwise emit the keys of the merged map.
    Chunks results;
    Counts::Iterator position;

    void merge(UInt64 total);
    Chunk next(const Block & header);
};

namespace
{

/// The bucket of a key is selected by the top bits of `intHash64`, the finalizer of MurmurHash3:
/// - Every bit of the key affects every bit of the hash, so the keys that differ only in their low bits, such as
///   sequential identifiers or timestamps, are spread evenly over the buckets. The top bits of the key itself, or of
///   a weak hash, would send them all to a few buckets, and the build of these buckets would not be balanced.
/// - `intHashCRC32` is not good enough for it: it has only 32 bits, and they fail the avalanche and bit independence
///   tests of SMHasher (see the comment on CRC32C in `Common/HashTable/Hash.h`).
/// - It is cheap (two multiplications) and computed only once per routed key.
ALWAYS_INLINE inline UInt64 bucketHash(UInt64 x)
{
    return intHash64(x);
}

ALWAYS_INLINE inline UInt64 bucketHash(UInt32 x)
{
    return intHash64(x);
}

/// The low half of the 128-bit keys is uniformly distributed (see `mixKey`), so it is used as the hash.
ALWAYS_INLINE inline UInt64 bucketHash(UInt128 x)
{
    return static_cast<UInt64>(x);
}

/// The 256-bit keys are the values themselves, as in `uniqExact`, so every word goes through `intHash64`.
ALWAYS_INLINE inline UInt64 bucketHash(UInt256 x)
{
    return intHash64(x.items[0] ^ intHash64(x.items[1] ^ intHash64(x.items[2] ^ intHash64(x.items[3]))));
}

/// The slot of a key in a set is selected by the top bits of a different hash:
/// - The keys of a bucket share the top bits of `bucketHash`, so a hash that is independent of it is needed to
///   spread them over the whole set.
/// - It is computed for every insertion into a set (the local set, the deduplication of the buffered keys, the build
///   of a bucket), so it must be as cheap as possible. It is Fibonacci hashing (Knuth, TAOCP vol. 3, 6.4): the
///   multiplication by 2^64 divided by the golden ratio, a single instruction. Its top bits depend on all the bits of
///   the key, and it spreads a range of consecutive keys over the set almost without collisions, whatever the size
///   of the set.
ALWAYS_INLINE inline UInt64 slotHash(UInt64 x)
{
    return common::mulIgnoreOverflow(x, 0x9E3779B97F4A7C15ULL); /// Modulo 2^64 by design.
}

ALWAYS_INLINE inline UInt64 slotHash(UInt32 x)
{
    return slotHash(UInt64{x});
}

/// The high half of `mixKey` keeps the varying bits of the value in place (e.g. the low bytes of a zero-padded
/// `FixedString(12)`), so it is multiplied too.
ALWAYS_INLINE inline UInt64 slotHash(UInt128 x)
{
    return slotHash(static_cast<UInt64>(x >> 64));
}

/// The words are combined by multiplications by odd constants (the primes of xxHash64), which keep a word that differs
/// different, without the cost of `intHash64` at every insertion.
ALWAYS_INLINE inline UInt64 slotHash(UInt256 x)
{
    return slotHash(static_cast<UInt64>(
        x.items[0] ^ common::mulIgnoreOverflow(UInt64{x.items[1]}, 0xC2B2AE3D27D4EB4FULL)
        ^ common::mulIgnoreOverflow(UInt64{x.items[2]}, 0x165667B19E3779F9ULL)
        ^ common::mulIgnoreOverflow(UInt64{x.items[3]}, 0x27D4EB2F165667C5ULL)));
}

/// A bijection that makes the 128-bit values that are not hashes (`UUID`, `UInt128`, `Int128`, `Decimal128`) uniformly
/// distributed, so that both halves of the result can serve as hashes. It is a two-round Feistel network with
/// `intHash64` as the round function: each round only XORs one half with a function of the other one, so it can be
/// undone, and distinct values stay distinct. The first round leaves the top bit alone, so the result keeps the top bit
/// of the value (see `LONG_STRING_KEY_BIT`).
ALWAYS_INLINE inline UInt128 mixKey(UInt128 x)
{
    UInt64 low = static_cast<UInt64>(x);
    UInt64 high = static_cast<UInt64>(x >> 64) ^ (bucketHash(low) & (~0ULL >> 1));
    low ^= bucketHash(high);
    return (UInt128(high) << 64) | low;
}

/// A string of up to 15 bytes as its bytes in the low bytes and its size in the high byte, so that distinct strings
/// stay distinct without `SipHash`, which costs more than half of the routing of short strings. The data is followed by
/// at least 15 readable bytes (`PaddedPODArray`).
ALWAYS_INLINE inline UInt128 packShortString(const char * data, size_t size)
{
    auto low_bytes = [](size_t n) { return (1ULL << (n * 8)) - 1; };
    UInt64 low = unalignedLoadLittleEndian<UInt64>(data);
    UInt64 high = unalignedLoadLittleEndian<UInt64>(data + 8);
    if (size < 8)
    {
        low &= low_bytes(size);
        high = 0;
    }
    else
    {
        high &= low_bytes(size - 8);
    }
    high |= static_cast<UInt64>(size) << 56;
    return (UInt128(high) << 64) | low;
}

/// The packed short strings have the top bit clear, and so do their keys (see `mixKey`), so the `SipHash` of the longer
/// strings sets it: otherwise it could equal the key of a short string (`mixKey` is easy to invert), and they would be
/// counted once. The `SipHash` is uniformly distributed already, so it is not mixed. The longer strings keep 127 bits of
/// their hash, so two of them collide with probability 2^-127 instead of 2^-128.
constexpr UInt128 LONG_STRING_KEY_BIT = UInt128(1) << 127;

/// When a set does not fit into the L2 cache, the cell of the key this far ahead is prefetched while a key is inserted,
/// so that the cache misses of the inserts overlap.
constexpr size_t PREFETCH_DISTANCE = 32;

template <typename Key>
struct SlotHash
{
    size_t operator()(Key key) const { return slotHash(key); }
};

/// Linear probing with the slot selected by the top bits of the hash (see `slotHash`). The hash table never grows by
/// itself: the load factor of 0.5 is kept by the callers, which rebuild the set (see `growLocalSet`).
struct SlotGrower : HashTableGrower<1>
{
    [[nodiscard]] size_t place(size_t x) const { return x >> (64 - size_degree); }
    [[nodiscard]] bool overflow(size_t /*elems*/) const { return false; }
};

/// A `HashSet` with the interface the streams and the buckets use.
template <typename Key>
class RadixSet
{
    using Set = HashSetTable<Key, HashTableCell<Key, SlotHash<Key>>, SlotHash<Key>, SlotGrower, HashTableAllocator>;

public:
    /// Empties the set and makes its capacity `capacity`, a power of two.
    void reset(size_t capacity)
    {
        chassert(std::has_single_bit(capacity));
        if (capacity == set.getBufferSizeInCells())
        {
            set.clear();
            return;
        }
        set = Set();
        set.reserve(capacity / 2);
    }

    /// Returns true if the key was not in the set.
    ALWAYS_INLINE bool insert(Key key)
    {
        typename Set::LookupResult it;
        bool inserted = false;
        set.emplace(key, it, inserted);
        return inserted;
    }

    /// Inserts the keys, which must fit without exceeding the load factor of 0.5.
    template <bool prefetch>
    void insertMany(const Key * keys, size_t num_keys)
    {
        chassert((numCellsInUse() + num_keys) * 2 <= capacity());
        set.template insertManyWithoutResize<prefetch ? PREFETCH_DISTANCE : 0>(keys, num_keys);
    }

    /// Inserts the keys, choosing whether to prefetch by the size of the set.
    void insertMany(const Key * keys, size_t num_keys)
    {
        if (capacity() * sizeof(Key) > getL2CacheSize())
            insertMany<true>(keys, num_keys);
        else
            insertMany<false>(keys, num_keys);
    }

    [[nodiscard]] size_t size() const { return set.size(); }
    [[nodiscard]] size_t capacity() const { return set.getBufferSizeInCells(); }
    [[nodiscard]] size_t numCellsInUse() const { return set.size() - set.hasZero(); }

    template <typename Func>
    void forEach(Func && func) const
    {
        for (const auto & cell : set)
            func(cell.getKey());
    }

private:
    Set set;
};

/// A stream switches from its local set to the routing once the set would outgrow this size.
constexpr size_t MAX_LOCAL_SET_BYTES = 1024 * 1024;

/// A stream deduplicates its buffered keys once it has buffered this many keys for the first time.
constexpr size_t INITIAL_DEDUPLICATION_BUDGET = 64 * 1024;

/// The number of buffered keys of a stream, and the number of buffers, that are deduplicated first to estimate whether
/// the deduplication of all of them is worth it.
constexpr size_t DEDUPLICATION_SAMPLE_KEYS = 4096;
constexpr size_t DEDUPLICATION_SAMPLE_BUFFERS = 8;

/// After a deduplication leaves N keys in the buffers of a stream, the next one starts when the buffers hold N times this
/// factor. For example, if 10000 distinct keys are left, the next deduplication comes at 80000 buffered keys, after 70000
/// more keys are routed. Each deduplication inserts all the buffered keys again, so a large factor deduplicates the
/// repeated keys less often, at the cost of memory.
constexpr size_t DEDUPLICATION_BUDGET_FACTOR = 8;

/// The first deduplication after the switch to the routing comes sooner, because it decides whether the stream goes
/// back to its local set, and the keys routed until then are wasted work if it does.
constexpr size_t FIRST_DEDUPLICATION_BUDGET_FACTOR = 4;

/// A stream whose keys are mostly repeated goes back to inserting them into its local set only if the set would not
/// be larger than this. Larger sets do not fit into the CPU caches, and the inserts into them are slower than routing
/// and deduplicating the keys in cache-resident sets, even if every key is deduplicated several times.
constexpr size_t MAX_UNBOUNDED_SET_BYTES = 4 * 1024 * 1024;

/// The number of buckets per stream. Many buckets keep the bucket sets cache-resident even when there are
/// many distinct keys, and they balance the build between the threads.
constexpr size_t BUCKETS_PER_STREAM = 16;

/// A bucket whose set would be larger than this is partitioned again when it is built (see `buildSplitBucket`): the
/// builders fill their sets at the same time, and large sets do not fit into the caches together.
constexpr size_t MAX_BUCKET_SET_BYTES = 2 * 1024 * 1024;

/// The keys of a part are inserted by chunks, so that its set grows with the distinct keys rather than all the keys.
constexpr size_t SPLIT_INSERT_CHUNK = 1024;

/// At least 256 buckets, and at most 4096, because every stream keeps a buffer per bucket.
constexpr size_t MIN_BUCKET_BITS = 8;

/// Two pages of keys, see `bucketBits`.
constexpr size_t MIN_BUFFER_BYTES = 8192;

/// A stream starts in its set from the statistics only if each of its keys was routed this many times (see
/// `startFromHint`), e.g. `number % 200000` with 16 streams, but not `EventTime` of `hits`, repeated 4 times: the
/// estimate of the distinct keys, from a sample, would move it between the modes from run to run.
constexpr size_t MIN_REPEATS_TO_START_IN_SET = 8;
constexpr size_t MAX_BUCKET_BITS = 12;

/// The blocks of a buffer of buffered keys grow from `MIN_BLOCK_SIZE` to `MIN_BLOCK_SIZE << MAX_BLOCK_CLASS` keys,
/// so that the buffers of the buckets with few keys stay small.
constexpr size_t MIN_BLOCK_SIZE = 16;
constexpr size_t MAX_BLOCK_CLASS = 6;

/// The smallest share of a buffer in `isHot`, a full block of the largest class, so that a small budget early in the
/// stream does not make every buffer hot.
constexpr size_t MIN_HOT_BUFFER_SHARE = MIN_BLOCK_SIZE << MAX_BLOCK_CLASS;

/// Before a spill, a deduplication pays even if it drops only a tenth of the keys: writing a key and reading it back costs
/// more than inserting it into a cache-resident set.
constexpr double SPILL_DEDUPLICATION_MAX_REMAINING_RATIO = 0.9;

/// Fits into one read of `TemporaryFileFrameReader`, which takes up to 128 KiB.
constexpr size_t SPILL_FRAME_BYTES = 64 * 1024;

/// The arena of the blocks of a stream grows linearly past this size: a stream holds tens of MiB, and the doubling of
/// the default arena leaves up to half of its last chunk unused.
constexpr size_t ARENA_LINEAR_GROWTH_THRESHOLD = 1024 * 1024;

/// The rows of one vector register are checked at once to be all equal to the previous row, and skipped then.
#if defined(__AVX512BW__)
constexpr size_t DUPLICATES_BLOCK_BYTES = 64;
#elif defined(__AVX2__)
constexpr size_t DUPLICATES_BLOCK_BYTES = 32;
#else
constexpr size_t DUPLICATES_BLOCK_BYTES = 16; /// SSE2, NEON
#endif

/// The size of the cache of the recent keys (see `routeValues`): a few frequent keys fit, and it stays in L1.
constexpr size_t RECENT_KEYS_BITS = 6;

#if defined(__SSSE3__) || CH_SIMD_ARM
/// Appends to `keys` the values (zero-extended to `Key`) of the rows from `row` (> 0) that differ from their previous rows,
/// four vectors at a time, and advances `row` past them. Stores whole vectors, so `keys` needs room for all the rows.
template <typename T, typename Key>
ALWAYS_INLINE size_t appendDistinctFromPrevious(const char * bytes, size_t & row, size_t end, Key * keys, size_t num_keys)
{
    static_assert(sizeof(Key) == 4 || sizeof(Key) == 8);
    static_assert(sizeof(T) <= sizeof(Key));
    /// The rows of one permute: 32 bytes of dwords with AVX2, else 16 bytes.
    constexpr size_t lanes = COMPRESS_ROWS<sizeof(Key)>;
    constexpr size_t vector_bytes = lanes * sizeof(Key);
    using Unit = std::conditional_t<COMPRESS_DWORDS<sizeof(Key)>, UInt32, UInt8>;
    using Units = VectorType<Unit, vector_bytes / sizeof(Unit)>;
    using Control = UInt8VectorType<vector_bytes / sizeof(Unit)>;
    constexpr size_t vectors = 4;
    constexpr size_t rows_per_step = vectors * lanes;
    using Values = VectorType<T, lanes>;
    using Keys = VectorType<Key, lanes>;

    for (; row + rows_per_step <= end; row += rows_per_step)
    {
        const char * position = bytes + row * sizeof(T);
        std::array<UInt32, vectors> masks; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - set before its read
        UInt32 any = 0;
        if constexpr (sizeof(T) < 4)
        {
            using StepValues = VectorType<T, rows_per_step>;
            StepValues current;
            StepValues previous;
            SIMD::load(current, position);
            SIMD::load(previous, position - sizeof(T));
            any = SIMD::bitMask<rows_per_step>(SIMD::notEqual(current, previous));
            for (size_t i = 0; i < vectors; ++i)
                masks[i] = (any >> (i * lanes)) & ((1U << lanes) - 1);
        }
        else
        {
            for (size_t i = 0; i < vectors; ++i)
            {
                Values current;
                Values previous;
                SIMD::load(current, position + i * sizeof(Values));
                SIMD::load(previous, position + i * sizeof(Values) - sizeof(T));
                masks[i] = SIMD::bitMaskOfNonZero(Values(current ^ previous));
                any |= masks[i];
            }
        }

        if (!any)
            continue;

        for (size_t i = 0; i < vectors; ++i)
        {
            Values values;
            SIMD::load(values, position + i * sizeof(Values));
            Control control;
            SIMD::load(control, compress_table<sizeof(Key)>[masks[i]].data());
            const Units compacted
                = permute(__builtin_bit_cast(Units, __builtin_convertvector(values, Keys)), __builtin_convertvector(control, Units));
            SIMD::store(keys + num_keys, compacted);
            num_keys += std::popcount(masks[i]);
        }
    }
    return num_keys;
}
#endif

/// The columns that `packFixedBatch` packs for the elements of a tuple (see `packedTupleSize`). A `Nullable` element is its
/// null flag, normalized to 0 or 1, and its values, with zero bytes for NULL, so that equal tuples have equal bytes whatever
/// the nested column holds under a NULL.
Columns packedTupleColumns(const ColumnTuple & tuple)
{
    Columns columns;
    for (const auto & element : tuple.getColumns())
    {
        const auto * nullable = typeid_cast<const ColumnNullable *>(element.get());
        if (!nullable)
        {
            columns.push_back(element);
            continue;
        }

        const size_t num_rows = nullable->size();
        const UInt8 * nulls = nullable->getNullMapRawDataOrZeros();
        auto flags = ColumnUInt8::create(num_rows);
        auto & flags_data = flags->getData();
        for (size_t row = 0; row < num_rows; ++row)
            flags_data[row] = nulls[row] != 0;
        columns.push_back(std::move(flags));

        const IColumn & nested = nullable->getNestedColumn();
        auto zero_nulls = [&]<typename T>()
        {
            const T * values = reinterpret_cast<const T *>(nested.getRawData().data()); /// NOLINT(bugprone-suspicious-stringview-data-usage)
            auto zeroed = ColumnVector<T>::create(num_rows);
            auto & zeroed_data = zeroed->getData();
            for (size_t row = 0; row < num_rows; ++row)
                zeroed_data[row] = nulls[row] ? T{} : values[row];
            columns.push_back(std::move(zeroed));
        };
        switch (nested.sizeOfValueIfFixed())
        {
            case sizeof(UInt8): zero_nulls.template operator()<UInt8>(); break;
            case sizeof(UInt16): zero_nulls.template operator()<UInt16>(); break;
            case sizeof(UInt32): zero_nulls.template operator()<UInt32>(); break;
            case sizeof(UInt64): zero_nulls.template operator()<UInt64>(); break;
            case sizeof(UInt128): zero_nulls.template operator()<UInt128>(); break;
            default:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected column {} in a packed tuple", nested.getName());
        }
    }
    return columns;
}

template <typename Key>
class RadixUniqExactState final : public IRadixUniqExactState
{
public:
    RadixUniqExactState(
        size_t num_streams_,
        size_t bucket_bits_,
        const StatsCollectingParams & stats_collecting_params_,
        std::optional<RadixUniqExactEntry> hint_,
        size_t max_hint_bytes,
        const RadixUniqExactSpillParams & spill_params,
        bool pack_tuples_)
        : pack_tuples(pack_tuples_)
        , bucket_bits(bucket_bits_)
        , num_buckets(1ULL << bucket_bits_)
        , streams(num_streams_)
        , stats_collecting_params(stats_collecting_params_)
        , hint(hint_)
        , max_bytes_before_spill(spill_params.max_bytes)
        , min_bytes_before_spill(std::max(spill_params.min_bytes, spill_params.max_bytes / (2 * num_streams_)))
        , min_free_disk_space(spill_params.min_free_disk_space)
        , spill_on_request(spill_params.spill_on_request)
    {
        /// Not compressed, so that the builds read their frames at their positions, as the set of `IN` on disk does.
        if ((spill_params.max_bytes || spill_on_request) && spill_params.tmp_data_scope && getMemoryTracker())
        {
            spill_scope = spill_params.tmp_data_scope->childScope(
                {.current_metric = CurrentMetrics::TemporaryFilesForAggregation,
                 .bytes_compressed = ProfileEvents::ExternalAggregationCompressedBytes,
                 .bytes_uncompressed = ProfileEvents::ExternalAggregationUncompressedBytes,
                 .num_files = ProfileEvents::ExternalAggregationWritePart,
                 .spilled_to_disk_operator = "aggregation"},
                SPILL_FRAME_BYTES,
                "NONE");
        }

        /// The sets preallocated from the statistics are the memory of the state.
        RADIX_UNIQ_EXACT_TRACK_MEMORY(this);
        for (auto & stream : streams)
        {
            stream.local_set.reset(INITIAL_LOCAL_SET_CAPACITY);
            if (hint)
                startFromHint(stream, max_hint_bytes);
        }
    }

    /// Inserts the keys of the rows (after skipping NULLs and consecutive duplicates) of the column. `extract` maps
    /// the row number to the key, `same(last_row, row)` tells whether the key of `row` is known to be routed already,
    /// such as when the row equals the last routed row. The rows are compared before the keys are computed, because
    /// computing a key (hashing a string) is more expensive.
    /// With `defer`, the keys of the rows where `defer(row)` holds are computed after the other rows of a batch by
    /// `extract_deferred(begin, positions, count, row_keys)`, which sets `row_keys[positions[i]]` to the key of row
    /// `begin + positions[i]`.
    template <typename Extract, typename Same, typename Defer = std::nullptr_t, typename ExtractDeferred = std::nullptr_t>
    ALWAYS_INLINE void routeRows(
        size_t stream_index,
        size_t num_rows,
        const UInt8 * null_map,
        Extract && extract,
        Same && same,
        Defer && defer = nullptr,
        ExtractDeferred && extract_deferred = nullptr)
    {
        constexpr bool has_deferred = !std::is_same_v<std::decay_t<Defer>, std::nullptr_t>;
        auto & stream = streams[stream_index];
        std::array<Key, KEYS_BATCH_SIZE> keys; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - only the first num_keys entries are read
        size_t last_row = 0;
        bool has_last_row = false;
        bool has_routed = false;

        [[maybe_unused]] std::array<Key, has_deferred ? KEYS_BATCH_SIZE : 0> row_keys; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - set before its read
        [[maybe_unused]] std::array<UInt32, has_deferred ? KEYS_BATCH_SIZE : 0> deferred_positions; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - only the first num_deferred entries are read

        /// The keys repeated within a few rows are skipped by a cache of the recent keys, as in `routeValues`, while they are
        /// frequent. The keys are hashes, so the cache compares them as fixed-size values.
        bool skip_recent = true;
        size_t num_seen_recent = 0;
        size_t num_skipped_recent = 0;
        std::array<Key, 1 << RECENT_KEYS_BITS> recent; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - filled before its first read

        for (size_t begin = 0; begin < num_rows; begin += keys.size())
        {
            const size_t end = std::min(begin + keys.size(), num_rows);
            size_t num_keys = 0;
            size_t num_computed = 0;
            [[maybe_unused]] size_t num_deferred = 0;

            auto add = [&](const Key & key) ALWAYS_INLINE
            {
                ++num_computed;
                if (!has_routed)
                {
                    /// Every slot holds a key that is routed, so that a key is never skipped without being routed.
                    has_routed = true;
                    recent.fill(key);
                    keys[num_keys] = key;
                    ++num_keys;
                }
                else if (skip_recent)
                {
                    Key & slot = recent[slotHash(key) >> (64 - RECENT_KEYS_BITS)];
                    keys[num_keys] = key;
                    num_keys += slot != key;
                    slot = key;
                }
                else
                {
                    keys[num_keys] = key;
                    ++num_keys;
                }
            };

            for (size_t row = begin; row < end; ++row)
            {
                if (null_map && null_map[row])
                    continue;

                if (has_last_row && same(last_row, row))
                    continue;
                last_row = row;
                has_last_row = true;

                if constexpr (has_deferred)
                {
                    if (defer(row))
                    {
                        deferred_positions[num_deferred] = static_cast<UInt32>(row - begin);
                        ++num_deferred;
                        continue;
                    }
                }

                add(extract(row));
            }

            if constexpr (has_deferred)
            {
                if (num_deferred)
                {
                    extract_deferred(begin, deferred_positions.data(), num_deferred, row_keys.data());
                    for (size_t i = 0; i < num_deferred; ++i)
                        add(row_keys[deferred_positions[i]]);
                }
            }

            if (skip_recent)
            {
                num_seen_recent += num_computed;
                num_skipped_recent += num_computed - num_keys;
                skip_recent = num_seen_recent == 0 || num_skipped_recent * 4 > num_seen_recent;
            }

            insertBatch(stream, keys.data(), num_keys);
        }

        rows.fetch_add(num_rows, std::memory_order_relaxed);
        checkSpill(stream);
    }

    /// The key of a value of the column: a 128-bit value is mixed (see `mixKey`), the others are zero-extended.
    template <typename T>
    static ALWAYS_INLINE Key valueKey(T value)
    {
        if constexpr (std::is_same_v<Key, UInt128>)
            return mixKey(static_cast<UInt128>(value));
        else
            return static_cast<Key>(value);
    }

    /// The same as `routeRows` for the values that are the keys themselves (zero-extended, or mixed for 128 bits). NULLs and consecutive
    /// duplicates are dropped without branches into a buffer, which is then inserted. As in the ordinary `uniqExact`,
    /// the consecutive duplicates are looked for only while they are frequent.
    /// The values are loaded from the bytes, as the column may hold another type of the same size (e.g. `Float64`).
    template <typename T>
    void routeValues(size_t stream_index, const char * bytes, size_t num_rows, const UInt8 * null_map)
    {
        auto data = [bytes](size_t row) { return unalignedLoad<T>(bytes + row * sizeof(T)); };
        auto & stream = streams[stream_index];
        std::array<Key, KEYS_BATCH_SIZE> keys; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - only the first num_keys entries are read
        T last_value{};
        bool has_last_value = false;
        bool skip_duplicates = true;
        size_t num_seen = 0;
        size_t num_skipped = 0;

        /// Without consecutive duplicates, a few frequent keys that alternate, such as `number % 3`, are still repeated
        /// within a few rows. They are looked for in a direct-mapped cache of the recent keys, while they are frequent, so
        /// that their copies are not routed and deduplicated later.
        bool skip_recent = false;
        bool tried_recent = false;
        size_t num_seen_recent = 0;
        size_t num_skipped_recent = 0;
        std::array<Key, 1 << RECENT_KEYS_BITS> recent; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - filled before its first read

        for (size_t begin = 0; begin < num_rows; begin += keys.size())
        {
            const size_t end = std::min(begin + keys.size(), num_rows);
            size_t num_keys = 0;
            if (null_map)
            {
                for (size_t row = begin; row < end; ++row)
                {
                    const T value = data(row);
                    const bool is_null = null_map[row];
                    keys[num_keys] = valueKey(value);
                    num_keys += !is_null && !(skip_duplicates && has_last_value && value == last_value);
                    last_value = is_null ? last_value : value;
                    has_last_value |= !is_null;
                }
            }
            else if (skip_duplicates)
            {
#if defined(__SSSE3__) || CH_SIMD_ARM
                if constexpr ((std::is_same_v<Key, UInt32> && sizeof(T) <= 4) || (std::is_same_v<Key, UInt64> && sizeof(T) == 8))
                {
                    size_t row = begin;
                    if (row == 0)
                    {
                        keys[num_keys] = valueKey(data(row));
                        ++num_keys;
                        ++row;
                    }
                    num_keys = appendDistinctFromPrevious<T, Key>(bytes, row, end, keys.data(), num_keys);
                    for (; row < end; ++row)
                    {
                        keys[num_keys] = valueKey(data(row));
                        num_keys += data(row) != data(row - 1);
                    }
                }
                else
#endif
                {
                    /// The rows of a column are contiguous, so a row is compared with the previous one in memory, and
                    /// the only dependency between the iterations is the number of keys.
                    /// A block that repeats the previous row (long runs, e.g. a sorted `CounterID`) is skipped with
                    /// vector compares, as the per-row stores would cost 1.85x the ordinary `uniqExact` there.
                    /// At least one row, as a 32-byte value does not fit into the 16-byte registers of SSE2 and NEON.
                    constexpr size_t block_size = std::max<size_t>(DUPLICATES_BLOCK_BYTES / sizeof(T), 1);
                    for (size_t block = begin; block < end; block += block_size)
                    {
                        const size_t block_end = std::min(block + block_size, end);
                        if (block != 0 && block_end - block == block_size)
                        {
                            bool all_same = true;
                            for (size_t i = 0; i < block_size; ++i)
                                all_same &= data(block + i) == data(block + i - 1);
                            if (all_same)
                                continue;
                        }

                        for (size_t row = block; row < block_end; ++row)
                        {
                            keys[num_keys] = valueKey(data(row));
                            num_keys += row == 0 || data(row) != data(row - 1);
                        }
                    }
                }
            }
            else if (skip_recent)
            {
                size_t row = begin;
                if (num_seen_recent == 0)
                {
                    /// Every slot holds a key that is routed, so that a key is never skipped without being routed.
                    keys[num_keys] = valueKey(data(row));
                    ++num_keys;
                    recent.fill(keys[0]);
                    ++row;
                }

                for (; row < end; ++row)
                {
                    const Key key = valueKey(data(row));
                    Key & slot = recent[slotHash(key) >> (64 - RECENT_KEYS_BITS)];
                    keys[num_keys] = key;
                    num_keys += slot != key;
                    slot = key;
                }
            }
            else
            {
                for (size_t row = begin; row < end; ++row)
                {
                    keys[num_keys] = valueKey(data(row));
                    ++num_keys;
                }
            }

            if (skip_duplicates)
            {
                num_seen += end - begin;
                num_skipped += end - begin - num_keys;
                skip_duplicates = num_skipped * 4 > num_seen;
                skip_recent = !skip_duplicates && !null_map && !tried_recent;
                tried_recent |= skip_recent;
            }
            else if (skip_recent)
            {
                num_seen_recent += end - begin;
                num_skipped_recent += end - begin - num_keys;
                skip_recent = num_skipped_recent * 4 > num_seen_recent;
            }

            insertBatch(stream, keys.data(), num_keys);
        }

        rows.fetch_add(num_rows, std::memory_order_relaxed);
        checkSpill(stream);
    }

    void route(size_t stream_index, const IColumn & column, const UInt8 * null_map) override
    {
        if (!pack_tuples)
        {
            routeColumn(stream_index, column, null_map);
            return;
        }

        /// The elements of a tuple are packed into one key, as `packFixedBatch` packs the keys of `GROUP BY`, and the keys
        /// are routed as the values of a column of the key type (see `packedTupleSize`).
        const Columns columns = packedTupleColumns(assert_cast<const ColumnTuple &>(column));
        ColumnRawPtrs elements;
        Sizes sizes;
        for (const auto & element : columns)
        {
            elements.push_back(element.get());
            sizes.push_back(element->sizeOfValueIfFixed());
        }
        auto packed = ColumnVector<Key>::create();
        packFixedBatch(elements.size(), elements, sizes, packed->getData());
        routeColumn(stream_index, *packed, null_map);
    }

    void routeColumn(size_t stream_index, const IColumn & column, const UInt8 * null_map);

    template <typename Group, typename Value>
    void routePairsImpl(size_t stream_index, std::string_view groups, std::string_view values, size_t num_rows)
    {
        auto & stream = streams[stream_index];
        std::array<UInt128, KEYS_BATCH_SIZE> keys; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - filled below
        auto pair = [&](size_t row)
        {
            const auto group = unalignedLoad<Group>(&groups[row * sizeof(Group)]);
            const auto value = unalignedLoad<Value>(&values[row * sizeof(Value)]);
            return (UInt128(value) << 64) | group;
        };
        for (size_t begin = 0; begin < num_rows; begin += keys.size())
        {
            const size_t end = std::min(begin + keys.size(), num_rows);
            size_t count = 0;
            for (size_t row = begin; row < end; ++row)
            {
                keys[count] = pair(row);
                count += row == 0 || pair(row) != pair(row - 1);
            }
            for (size_t i = 0; i < count; ++i)
                keys[i] = mixKey(keys[i]);
            insertBatch(stream, keys.data(), count);
        }
        rows.fetch_add(num_rows, std::memory_order_relaxed);
        checkSpill(stream);
    }

    void routePairs(size_t stream_index, const IColumn & groups, const IColumn & values) override
    {
        if constexpr (std::is_same_v<Key, UInt128>)
        {
            const auto group_bytes = groups.getRawData();
            const auto value_bytes = values.getRawData();
            auto route_pairs = [&]<typename Group>()
            {
                if (values.sizeOfValueIfFixed() == sizeof(UInt32))
                    routePairsImpl<Group, UInt32>(stream_index, group_bytes, value_bytes, groups.size());
                else
                    routePairsImpl<Group, UInt64>(stream_index, group_bytes, value_bytes, groups.size());
            };
            if (groups.sizeOfValueIfFixed() == sizeof(UInt32))
                route_pairs.template operator()<UInt32>();
            else
                route_pairs.template operator()<UInt64>();
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Grouped radix uniqExact requires 128-bit keys");
    }

    void finishStream(size_t stream_index) override
    {
        auto & stream = streams[stream_index];
        /// The local set holds distinct keys, so no buffer needs a deduplication while it is moved.
        if (stream.mode != Mode::Routing)
        {
            stream.estimated_distinct = stream.local_set.size();
            switchToRouting(stream);
            /// The keys are in the buffers now, and a spill allocates its own scratch set.
            stream.local_set = {};
        }
        else
        {
            /// Estimated from a sample of buffers (see the statistics in `RadixUniqExactTransform.h`).
            size_t sampled_keys = 0;
            size_t sampled_distinct = 0;
            size_t num_sampled = 0;
            syncBuffers(stream);
            for (; num_sampled < num_buckets && (sampled_keys < DEDUPLICATION_SAMPLE_KEYS || num_sampled < DEDUPLICATION_SAMPLE_BUFFERS);
                 ++num_sampled)
            {
                auto & buffer = stream.local_buffers[num_sampled];
                sampled_keys += buffer.size;
                stream.num_buffered -= buffer.size;
                deduplicateBuffer(stream, num_sampled);
                stream.num_buffered += buffer.size;
                sampled_distinct += buffer.size;
            }
            stream.estimated_distinct = sampled_distinct * num_buckets / std::max<size_t>(num_sampled, 1);
        }

        stream.finished = true;
        /// The keys moved from the local set may exceed the threshold.
        checkSpill(stream);
        if (stream.spill_file)
        {
            stream.spill_file->finishWriting();
            stream.spill_shared_file.emplace(*stream.spill_file);
        }

        /// The build does not read the set, so it must not hold memory while the bucket sets are built.
        stream.local_set = {};
    }

    /// Count a pair on its first insertion in the final set. All copies of it are in this
    /// bucket (and part, if split), even when they came from different streams or spills.
    static void insertFinal(RadixSet<Key> & set, const Key * keys, size_t num_keys, RadixUniqExactGrouping::Counts * counts)
    {
        if constexpr (std::is_same_v<Key, UInt128>)
        {
            if (counts)
            {
                for (size_t i = 0; i < num_keys; ++i)
                {
                    const auto key = keys[i];
                    if (set.insert(key))
                    {
                        /// Undo the second round of `mixKey` to recover the group in the low word.
                        const UInt64 group = static_cast<UInt64>(key) ^ bucketHash(static_cast<UInt64>(key >> 64));
                        ++(*counts)[group];
                    }
                }
                return;
            }
        }
        set.insertMany(keys, num_keys);
    }

    size_t buildBucket(size_t bucket, size_t builder) override
    {
        auto * counts = grouping ? &grouping->counts[builder] : nullptr;
        size_t buffered = 0;
        size_t total = 0;
        for (const auto & stream : streams)
        {
            if (stream.mode != Mode::Routing)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "A bucket is built before all the streams are routed");
            buffered += stream.local_buffers[bucket].size;
            if (!stream.spilled_keys.empty())
                total += stream.spilled_keys[bucket];
        }
        total += buffered;

        /// Counted before the early return of an empty bucket, the statistics need every bucket to be built.
        num_built_buckets.fetch_add(1, std::memory_order_relaxed);
        if (total == 0)
            return 0;

        /// The load factor is at most 0.5, the actual number of distinct keys can only be lower. With the statistics, the
        /// set is allocated for the expected number of distinct keys of a bucket, with a margin for the variation
        /// between the buckets, and it grows if there are more of them.
        size_t expected = total;
        if (hint)
        {
            const size_t bucket_distinct = hint->num_distinct / num_buckets;
            expected = std::min(total, bucket_distinct + bucket_distinct / 16 + MIN_BLOCK_SIZE);
        }

        const size_t set_bytes = std::bit_ceil(expected * 2) * sizeof(Key);
        size_t count = 0;
        if (set_bytes > MAX_BUCKET_SET_BYTES)
        {
            count = buildSplitBucket(bucket, total, expected, std::countr_zero(set_bytes / MAX_BUCKET_SET_BYTES), total != buffered, counts);
        }
        else
        {
            RadixSet<Key> bucket_set;
            bucket_set.reset(std::bit_ceil(expected * 2));
            forEachKeys(bucket, [&](const Key * keys, size_t num_keys)
            {
                while ((bucket_set.numCellsInUse() + num_keys) * 2 > bucket_set.capacity())
                    growLocalSet(bucket_set);
                insertFinal(bucket_set, keys, num_keys, counts);
            });
            count = bucket_set.size();
        }
        return count;
    }

    /// Calls `f(keys, num_keys)` for the keys of the bucket, by chunks of at most `SPLIT_INSERT_CHUNK` keys: those in the
    /// buffers, then those on disk.
    template <typename F>
    void forEachKeys(size_t bucket, F && f)
    {
        for (const auto & stream : streams)
        {
            for (const Block * block = stream.local_buffers[bucket].head; block; block = block->next)
                f(block->keys(), block->size);
        }

        /// Copied, because the data of a frame is not aligned for the keys.
        std::array<Key, SPLIT_INSERT_CHUNK> keys; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - only the first num_keys entries are read
        for (const auto & stream : streams)
        {
            if (stream.spilled_frames.empty() || stream.spilled_frames[bucket].empty())
                continue;

            const auto & frames = stream.spilled_frames[bucket];
            TemporaryFileFrameReader reader(*stream.spill_shared_file, {frames.begin(), frames.end()});
            for (const auto & frame : frames)
            {
                const std::string_view data = reader.read(frame.offset);
                chassert(data.size() % sizeof(Key) == 0);
                const size_t frame_keys = data.size() / sizeof(Key);
                for (size_t begin = 0; begin < frame_keys; begin += keys.size())
                {
                    const size_t num_keys = std::min(keys.size(), frame_keys - begin);
                    memcpy(keys.data(), data.data() + begin * sizeof(Key), num_keys * sizeof(Key));
                    f(keys.data(), num_keys);
                }
            }
        }
    }

    /// Builds a bucket whose set would not fit into the caches: its keys are partitioned again by the next bits of
    /// `bucketHash`, and a small set is built for each part. This is the multi-pass radix partitioning of Boncz, Manegold,
    /// Kersten, "Database Architecture Optimized for the New Bottleneck: Memory Access" (VLDB 1999).
    size_t buildSplitBucket(
        size_t bucket, size_t total, size_t expected, size_t split_bits, bool spilled, RadixUniqExactGrouping::Counts * counts)
    {
        const size_t num_parts = size_t{1} << split_bits;

        /// The spills of a stream write the same keys again, so the keys of a spilled bucket can be many times its distinct
        /// keys. Its parts are deduplicated in place once they exceed their share of the memory of a builder, and twice
        /// their distinct keys, so that the build memory follows the distinct keys.
        size_t part_limit = std::numeric_limits<size_t>::max();
        if (spilled)
        {
            const size_t builder_bytes = std::max(max_bytes_before_spill / streams.size(), MAX_BUCKET_SET_BYTES);
            part_limit = std::max(builder_bytes / sizeof(Key) / num_parts, SPLIT_INSERT_CHUNK);
        }

        VectorWithMemoryTracking<PODArray<Key>> parts(num_parts);
        for (auto & part : parts)
            part.reserve(std::min(total / num_parts + total / (8 * num_parts) + MIN_BLOCK_SIZE, part_limit));

        RadixSet<Key> part_set;
        VectorWithMemoryTracking<size_t> deduplicate_at(spilled ? num_parts : 0, part_limit);
        const size_t shift = 64 - split_bits;
        forEachKeys(bucket, [&](const Key * keys, size_t num_keys)
        {
            for (size_t i = 0; i < num_keys; ++i)
                parts[(bucketHash(keys[i]) << bucket_bits) >> shift].push_back(keys[i]);

            for (size_t part = 0; part < deduplicate_at.size(); ++part)
            {
                if (parts[part].size() > deduplicate_at[part])
                {
                    deduplicatePart(parts[part], part_set);
                    deduplicate_at[part] = std::max(part_limit, 2 * parts[part].size());
                }
            }
        });

        const size_t part_expected = expected / num_parts + expected / (16 * num_parts) + MIN_BLOCK_SIZE;
        size_t count = 0;
        for (const auto & part : parts)
        {
            if (part.empty())
                continue;

            part_set.reset(std::bit_ceil(std::min(part.size(), part_expected) * 2));
            for (size_t begin = 0; begin < part.size(); begin += SPLIT_INSERT_CHUNK)
            {
                const size_t num_keys = std::min(SPLIT_INSERT_CHUNK, part.size() - begin);
                while ((part_set.numCellsInUse() + num_keys) * 2 > part_set.capacity())
                    growLocalSet(part_set);
                insertFinal(part_set, part.data() + begin, num_keys, counts);
            }
            count += part_set.size();
        }
        return count;
    }

    /// Leaves the distinct keys of `part` in it, using `set` as the scratch set.
    static void deduplicatePart(PODArray<Key> & part, RadixSet<Key> & set)
    {
        set.reset(std::bit_ceil(part.size() * 2));
        set.insertMany(part.data(), part.size());
        part.clear();
        set.forEach([&](Key key) { part.push_back(key); });
    }

    bool canSpillOnRequest() const override { return spill_scope && spill_on_request; }

    ProcessorMemoryStats getStreamMemoryStats(size_t stream_index) const override
    {
        const auto & stream = streams[stream_index];
        if (!canSpillOnRequest() || stream.finished)
            return {};

        /// Without keys a spill frees nothing: it creates the same empty arena and set again.
        const size_t moved_keys = stream.mode == Mode::Routing ? 0 : stream.local_set.size();
        if (stream.num_buffered == 0 && moved_keys == 0)
            return {};

        ProcessorMemoryStats res;
        res.spillable_memory_bytes = static_cast<Int64>(streamBytes(stream));
        /// A spill moves the keys of the local set to the buffers, deduplicates each buffer in a scratch set, which grows
        /// with the largest one, and writes through the buffers of the temporary file.
        size_t largest_bucket = 0;
        for (size_t bucket = 0; bucket < stream.local_buffers.size(); ++bucket)
        {
            /// The keys of the head block are counted in `size` only by `syncBuffer`.
            const auto & buffer = stream.local_buffers[bucket];
            const size_t head_keys = buffer.head ? static_cast<size_t>(stream.local_cursors[bucket].pos - buffer.head->keys()) : 0;
            largest_bucket = std::max(largest_bucket, buffer.size + head_keys);
        }
        size_t moved_bytes = 0;
        if (moved_keys)
        {
            /// The last block of a bucket may be almost empty, and so may the last chunk of the arena.
            const size_t bucket_keys = moved_keys / num_buckets + 1;
            const size_t bucket_capacity = std::min(2 * bucket_keys + MIN_BLOCK_SIZE, bucket_keys + (MIN_BLOCK_SIZE << MAX_BLOCK_CLASS));
            moved_bytes = num_buckets * bucket_capacity * sizeof(Key);
            moved_bytes += std::min(moved_bytes, ARENA_LINEAR_GROWTH_THRESHOLD);
            largest_bucket += bucket_keys;
        }
        const size_t scratch_set_bytes = std::bit_ceil(2 * largest_bucket) * sizeof(Key);
        res.need_reserved_memory_bytes = static_cast<Int64>(
            moved_bytes + scratch_set_bytes + getTemporaryFileWriteBuffersSize(spill_scope->getSettings().buffer_size));
        return res;
    }

    size_t spillStream(size_t stream_index) override
    {
        auto & stream = streams[stream_index];
        if (!canSpillOnRequest() || stream.finished)
            return 0;

        /// Measured on the stream: the tracker is shared by all the streams, and its frees may not have reached it yet.
        RADIX_UNIQ_EXACT_TRACK_MEMORY(this);
        const size_t bytes_before = streamBytes(stream);
        spill(stream, /*on_request=*/ true);
        const size_t bytes_after = streamBytes(stream);
        return bytes_before > bytes_after ? bytes_before - bytes_after : 0;
    }

    const TemporaryDataOnDiskScope * getSpillScope() const override { return spill_scope.get(); }

    void recordStatistics(size_t num_distinct) override
    {
        /// A run without keys tells nothing about the next one: it would start every stream in an unbounded set. A stream that
        /// spilled does not know its distinct keys.
        if (!stats_collecting_params.isCollectionAndUseEnabled() || num_built_buckets.load(std::memory_order_relaxed) != num_buckets
            || num_distinct == 0 || has_spilled.load(std::memory_order_relaxed))
            return;

        VectorWithMemoryTracking<size_t> stream_distinct;
        VectorWithMemoryTracking<size_t> stream_keys;
        for (const auto & stream : streams)
        {
            stream_distinct.push_back(stream.estimated_distinct);
            stream_keys.push_back(stream.num_routed);
        }

        auto median = [](VectorWithMemoryTracking<size_t> & values)
        {
            auto middle = values.begin() + values.size() / 2;
            std::nth_element(values.begin(), middle, values.end());
            return *middle;
        };

        getHashTablesStatistics<RadixUniqExactEntry>().update(
            RadixUniqExactEntry{
                .num_distinct = num_distinct,
                .stream_distinct = median(stream_distinct),
                .stream_keys = median(stream_keys),
                .num_streams = streams.size()},
            stats_collecting_params);
    }

    size_t numBuckets() const override { return num_buckets; }

    /// The memory that the sets of the streams take from the start with the hint: only the streams that start in
    /// `UnboundedSet` allocate a set for their keys.
    static size_t startSetBytes(const RadixUniqExactEntry & entry, size_t num_streams)
    {
        return startsInUnboundedSet(entry) ? num_streams * unboundedStartCapacity(entry) * sizeof(Key) : 0;
    }

private:
    static constexpr size_t INITIAL_LOCAL_SET_CAPACITY = 256;

    static bool startsInUnboundedSet(const RadixUniqExactEntry & entry)
    {
        return entry.stream_distinct * MIN_REPEATS_TO_START_IN_SET <= entry.stream_keys
            && entry.stream_distinct * 2 * sizeof(Key) <= MAX_UNBOUNDED_SET_BYTES;
    }

    static size_t unboundedStartCapacity(const RadixUniqExactEntry & entry)
    {
        return std::bit_ceil(std::max<size_t>(entry.stream_distinct * 2, INITIAL_LOCAL_SET_CAPACITY));
    }

    /// Caps the initial scratch set of a deduplication, so that many repeated keys do not allocate a set for all of them.
    static constexpr size_t MAX_INITIAL_SET_KEYS = MAX_BUCKET_SET_BYTES / (2 * sizeof(Key));

    /// The keys of a column are computed into a buffer of this size, which is then inserted.
    static constexpr size_t KEYS_BATCH_SIZE = 256;

    enum class Mode : uint8_t
    {
        /// The keys are inserted into the local set, until it outgrows the cache.
        BoundedSet,
        /// The keys are buffered in the buffers of the buckets.
        Routing,
        /// The keys are inserted into the local set, which grows without a limit.
        UnboundedSet,
    };

    /// The header of a block, followed by its keys.
    struct Block
    {
        Block * next;
        UInt32 size;
        /// The capacity is `MIN_BLOCK_SIZE << size_class`.
        UInt32 size_class;

        [[nodiscard]] size_t capacity() const { return MIN_BLOCK_SIZE << size_class; }
        Key * keys() { return reinterpret_cast<Key *>(this + 1); }
        [[nodiscard]] const Key * keys() const { return reinterpret_cast<const Key *>(this + 1); }
    };

    /// The keys follow the header, aligned.
    static_assert(sizeof(Block) % alignof(Key) == 0);

    /// Where the next key of a buffer is written. It is all that routing a key touches besides the key's slot, so the
    /// cursors are kept apart from the buffers and more of them fit into the cache.
    struct Cursor
    {
        Key * pos = nullptr;
        Key * end = nullptr;
    };

    /// The size of the head block and of the buffer are up to date only after `syncBuffer`.
    struct Buffer
    {
        /// The most recent block, the only one that may be not full.
        Block * head = nullptr;
        size_t size = 0;
        /// The number of the oldest keys of the buffer that are known to be distinct: those that were left by its last
        /// deduplication, or moved from the local set.
        size_t num_distinct = 0;
        /// So that a buffer is added to `Stream::hot_buckets` once.
        bool hot = false;
    };

    struct Stream
    {
        /// Before the switch to the routing, the keys are inserted into this set. After the switch, it is reused
        /// as the scratch set for the deduplication of buffers.
        RadixSet<Key> local_set;
        Mode mode = Mode::BoundedSet;

        VectorWithMemoryTracking<Buffer> local_buffers;
        VectorWithMemoryTracking<Cursor> local_cursors;
        std::unique_ptr<Arena> arena = std::make_unique<Arena>(4096, 2, ARENA_LINEAR_GROWTH_THRESHOLD);
        std::array<Block *, MAX_BLOCK_CLASS + 1> free_blocks{};

        /// The total number of keys in the buffers, and the number at which they are deduplicated next (see
        /// `DEDUPLICATION_BUDGET_FACTOR`).
        size_t num_buffered = 0;
        size_t deduplication_budget = INITIAL_DEDUPLICATION_BUDGET;
        /// The buffer where the next sample for the deduplication starts.
        size_t next_sample_buffer = 0;
        /// Deduplicated after the batch, because a deduplication inside `push` would push again (see `isHot`).
        VectorWithMemoryTracking<size_t> hot_buckets;
        /// Only the growth of the stream can cross the threshold, so it checks again only once it has grown.
        size_t bytes_at_last_spill_check = 0;
        /// A file of its own, so that the spills take no lock. The builds read it through `spill_shared_file`. The frames grow
        /// with the spilled keys, so their memory is checked against the limit as it grows.
        std::unique_ptr<TemporaryDataBuffer> spill_file;
        VectorWithMemoryTracking<VectorWithMemoryTracking<TemporaryFileFrameReader::Frame>> spilled_frames;
        VectorWithMemoryTracking<size_t> spilled_keys;
        std::optional<TemporaryFileFrameReader::SharedFile> spill_shared_file;
        /// Whether the empty string is routed already, so that it is not routed again: it is often the most frequent
        /// value of a `String` column, and it is not consecutive to itself when it alternates with other values.
        bool routed_empty_string = false;

        /// For the statistics: the number of keys passed to `insertBatch`, and the estimate of the number of distinct
        /// keys of the stream when it is finished.
        size_t num_routed = 0;
        size_t estimated_distinct = 0;

        /// The builds read the buffers of a finished stream, so it is not spilled on request any more.
        bool finished = false;
    };

    /// Starts the stream in the mode and with the budget that the statistics of a previous run tell (see the statistics in
    /// `RadixUniqExactTransform.h`).
    void startFromHint(Stream & stream, size_t max_hint_bytes)
    {
        /// Whether a stream ended in a set does not tell whether a set pays: a stream that started in it ends in it. With
        /// many streams, each one has few distinct keys, and a set from the start costs inserts that miss the cache, which
        /// pays only for keys repeated many times. The bound is far from the one of the switch during the routing, so that
        /// the estimate of the distinct keys, from a sample, does not move the stream between the modes from run to run.
        const size_t stream_distinct = hint->stream_distinct;
        if (startsInUnboundedSet(*hint))
        {
            stream.mode = Mode::UnboundedSet;
            stream.local_set.reset(unboundedStartCapacity(*hint));
            return;
        }

        /// A stream that fits into the bounded set starts in it, as without the statistics.
        if (stream_distinct * 2 * sizeof(Key) <= MAX_LOCAL_SET_BYTES)
            return;

        /// Keys with many repeats, or without the memory for all of them, are deduplicated as without the statistics.
        if (hint->stream_keys > stream_distinct * DEDUPLICATION_BUDGET_FACTOR * 2
            || hint->stream_keys * streams.size() * sizeof(Key) > max_hint_bytes)
            return;

        /// The other keys are not deduplicated until the stream grows to twice its previous size.
        switchToRouting(stream);
        stream.deduplication_budget = std::max(INITIAL_DEDUPLICATION_BUDGET, hint->stream_keys * 2);
    }

    ALWAYS_INLINE void insert(Stream & stream, Key key)
    {
        if (stream.mode != Mode::Routing)
        {
            auto & set = stream.local_set;
            if (set.insert(key) && set.numCellsInUse() * 2 > set.capacity())
            {
                if (stream.mode == Mode::BoundedSet && set.capacity() * 2 * sizeof(Key) > MAX_LOCAL_SET_BYTES)
                    switchToRouting(stream);
                else
                    growLocalSet(set);
            }
            return;
        }

        push</*detect_hot=*/true>(stream, bucketHash(key) >> (64 - bucket_bits), key);
        ++stream.num_buffered;
        if (stream.num_buffered > stream.deduplication_budget) [[unlikely]]
            deduplicateStream(stream);
    }

    /// Inserts the keys into the local set or routes them, as `insert` does for each of them. The checks of `insert`
    /// are done once for as many keys as possible.
    ALWAYS_INLINE void insertBatch(Stream & stream, const Key * keys, size_t num_keys)
    {
        stream.num_routed += num_keys;
        size_t i = 0;
        while (i < num_keys)
        {
            if (stream.mode == Mode::Routing)
            {
                /// The keys within the budget are pushed without checking it, the next one starts a deduplication.
                const size_t num_pushed = std::min(stream.deduplication_budget - stream.num_buffered, num_keys - i);
                pushMany(stream, keys + i, num_pushed);
                i += num_pushed;
            }
            else
            {
                /// Only the new keys take room, so with frequent keys, the set has room for chunks of the batch long
                /// before it has room for the whole batch.
                auto & set = stream.local_set;
                const size_t num_inserted = std::min(set.capacity() / 2 - set.numCellsInUse(), num_keys - i);
                if (num_inserted)
                {
                    set.insertMany(keys + i, num_inserted);
                    i += num_inserted;
                    continue;
                }
            }

            /// The set may need to grow, the stream may switch to another mode, or the keys may be deduplicated.
            if (i < num_keys)
            {
                insert(stream, keys[i]);
                ++i;
            }
        }

        if (!stream.hot_buckets.empty()) [[unlikely]]
            deduplicateHotBuffers(stream);
    }

    void pushMany(Stream & stream, const Key * keys, size_t num_keys)
    {
        const size_t shift = 64 - bucket_bits;
        for (size_t i = 0; i < num_keys; ++i)
            push</*detect_hot=*/true>(stream, bucketHash(keys[i]) >> shift, keys[i]);
        stream.num_buffered += num_keys;
    }

    static void growLocalSet(RadixSet<Key> & set)
    {
        RadixSet<Key> grown;
        grown.reset(set.capacity() * 2);
        set.forEach([&](Key key) { grown.insert(key); });
        set = std::move(grown);
    }

    void switchToRouting(Stream & stream)
    {
        stream.local_buffers.resize(num_buckets);
        stream.local_cursors.resize(num_buckets);
        stream.mode = Mode::Routing;
        stream.local_set.forEach([&](Key key) { push(stream, bucketHash(key) >> (64 - bucket_bits), key); });
        syncBuffers(stream);
        for (auto & buffer : stream.local_buffers)
            buffer.num_distinct = buffer.size;
        stream.num_buffered = stream.local_set.size();
        stream.deduplication_budget = std::max(INITIAL_DEDUPLICATION_BUDGET, stream.num_buffered * FIRST_DEDUPLICATION_BUDGET_FACTOR);
    }

    /// Only the routed keys can make a buffer hot, not those moved between the buffers and the sets.
    template <bool detect_hot = false>
    ALWAYS_INLINE void push(Stream & stream, size_t bucket, Key key)
    {
        Cursor & cursor = stream.local_cursors[bucket];
        if (cursor.pos == cursor.end) [[unlikely]]
            addBlock<detect_hot>(stream, bucket);
        *cursor.pos = key;
        ++cursor.pos;
    }

    /// The copies of a few frequent keys that are not consecutive pile up in their buffers, and the median of
    /// `deduplicateSample` ignores these buffers.
    bool isHot(const Stream & stream, const Buffer & buffer) const
    {
        const size_t share = std::max(stream.deduplication_budget / num_buckets, MIN_HOT_BUFFER_SHARE);
        return buffer.size - buffer.num_distinct > DEDUPLICATION_BUDGET_FACTOR * std::max(buffer.num_distinct, share);
    }

    void deduplicateHotBuffers(Stream & stream)
    {
        for (const size_t bucket : stream.hot_buckets)
        {
            auto & buffer = stream.local_buffers[bucket];
            buffer.hot = false;
            syncBuffer(stream, bucket);
            stream.num_buffered -= buffer.size;
            deduplicateBuffer(stream, bucket, /*hot=*/ true);
            stream.num_buffered += buffer.size;
        }
        stream.hot_buckets.clear();
    }

    /// Brings the size of the head block and of the buffer up to date with its cursor.
    static void syncBuffer(Stream & stream, size_t bucket)
    {
        Buffer & buffer = stream.local_buffers[bucket];
        if (!buffer.head)
            return;
        const UInt32 head_size = static_cast<UInt32>(stream.local_cursors[bucket].pos - buffer.head->keys());
        buffer.size += head_size - buffer.head->size;
        buffer.head->size = head_size;
    }

    static void syncBuffers(Stream & stream)
    {
        for (size_t bucket = 0; bucket < stream.local_buffers.size(); ++bucket)
            syncBuffer(stream, bucket);
    }

    template <bool detect_hot>
    void addBlock(Stream & stream, size_t bucket)
    {
        syncBuffer(stream, bucket);
        Buffer & buffer = stream.local_buffers[bucket];
        if constexpr (detect_hot)
        {
            if (!buffer.hot && isHot(stream, buffer))
            {
                buffer.hot = true;
                stream.hot_buckets.push_back(bucket);
            }
        }

        const UInt32 size_class = buffer.head ? std::min<UInt32>(buffer.head->size_class + 1, MAX_BLOCK_CLASS) : 0;

        Block * block = stream.free_blocks[size_class];
        if (block)
        {
            stream.free_blocks[size_class] = block->next;
        }
        else
        {
            block = reinterpret_cast<Block *>(
                stream.arena->alignedAlloc(sizeof(Block) + (MIN_BLOCK_SIZE << size_class) * sizeof(Key), alignof(Block)));
            block->size_class = size_class;
        }

        block->next = buffer.head;
        block->size = 0;
        buffer.head = block;
        stream.local_cursors[bucket] = {block->keys(), block->keys() + block->capacity()};
    }

    /// Deduplicates the buffered keys of the stream once they exceed the budget. The keys of a sample of buffers are
    /// deduplicated first. The buckets are selected by the hash, so the sample is representative: if it has few
    /// duplicates, the other buffers are left as is. Either way, the budget grows geometrically, so every buffered key
    /// takes part in a bounded number of deduplications on average, and the buffered keys stay within a small factor
    /// of the distinct keys of the stream.
    void deduplicateStream(Stream & stream)
    {
        const auto sample = deduplicateSample(stream);
        size_t num_deduplicated = sample.num_buffers;

        const size_t estimated_size = static_cast<size_t>(static_cast<double>(stream.num_buffered) * sample.remaining_ratio) + 1;
        const size_t set_bytes = std::bit_ceil(std::max<size_t>(estimated_size * 2, INITIAL_LOCAL_SET_CAPACITY)) * sizeof(Key);
        if (sample.new_distinct_ratio <= 0.25 && estimated_size * 2 * sizeof(Key) <= MAX_UNBOUNDED_SET_BYTES && !setWouldSpill(set_bytes))
        {
            switchToUnboundedSet(stream, estimated_size);
            return;
        }

        if (sample.remaining_ratio > 0.75)
        {
            stream.deduplication_budget = std::max(INITIAL_DEDUPLICATION_BUDGET, stream.num_buffered * DEDUPLICATION_BUDGET_FACTOR);
            return;
        }

        for (; num_deduplicated < num_buckets; ++num_deduplicated)
        {
            const size_t bucket = stream.next_sample_buffer;
            stream.next_sample_buffer = (stream.next_sample_buffer + 1) % num_buckets;
            syncBuffer(stream, bucket);
            auto & buffer = stream.local_buffers[bucket];
            stream.num_buffered -= buffer.size;
            deduplicateBuffer(stream, bucket);
            stream.num_buffered += buffer.size;
        }
        stream.deduplication_budget = std::max(INITIAL_DEDUPLICATION_BUDGET, stream.num_buffered * DEDUPLICATION_BUDGET_FACTOR);
    }

    struct DeduplicationSample
    {
        size_t num_buffers = 0;
        /// The median over the sampled buffers of the ratio of the keys left by the deduplication.
        double remaining_ratio = 1;
        /// The median of the ratio of the distinct keys among the keys routed since the last deduplication.
        double new_distinct_ratio = 1;
    };

    /// Deduplicates a sample of the buffers of the stream, from `next_sample_buffer` on.
    DeduplicationSample deduplicateSample(Stream & stream)
    {
        /// The decisions are made by the medians over the sampled buffers, not by the totals: a key that is repeated
        /// much more often than the others (such as an empty string) is in a single buffer, and must not make the
        /// stream look like all its keys are repeated.
        VectorWithMemoryTracking<double> remaining_ratios;
        VectorWithMemoryTracking<double> new_distinct_ratios;
        size_t sampled_keys = 0;
        size_t num_deduplicated = 0;
        for (; num_deduplicated < num_buckets && (sampled_keys < DEDUPLICATION_SAMPLE_KEYS || num_deduplicated < DEDUPLICATION_SAMPLE_BUFFERS);
             ++num_deduplicated)
        {
            const size_t bucket = stream.next_sample_buffer;
            stream.next_sample_buffer = (stream.next_sample_buffer + 1) % num_buckets;
            syncBuffer(stream, bucket);
            auto & buffer = stream.local_buffers[bucket];
            const size_t before = buffer.size;
            const size_t known_distinct = buffer.num_distinct;
            deduplicateBuffer(stream, bucket);
            const size_t after = buffer.size;

            sampled_keys += before;
            stream.num_buffered -= before - after;
            if (before != 0)
                remaining_ratios.push_back(static_cast<double>(after) / static_cast<double>(before));
            /// Whether the keys are mostly repeated is decided by the keys that were routed since the last
            /// deduplication: once every key of the stream has been seen, the ratio of all the buffered keys to the
            /// distinct ones is `DEDUPLICATION_BUDGET_FACTOR` after every deduplication, whatever the number of repeats.
            if (before != known_distinct)
            {
                new_distinct_ratios.push_back(
                    static_cast<double>(after - known_distinct) / static_cast<double>(before - known_distinct));
            }
        }

        auto median = [](VectorWithMemoryTracking<double> & values, double if_empty)
        {
            if (values.empty())
                return if_empty;
            auto middle = values.begin() + values.size() / 2;
            std::nth_element(values.begin(), middle, values.end());
            return *middle;
        };
        return {
            .num_buffers = num_deduplicated,
            .remaining_ratio = median(remaining_ratios, 1),
            .new_distinct_ratio = median(new_distinct_ratios, 1)};
    }

    /// Most of the keys of the stream are repeated, and their set is small, so they are better deduplicated right
    /// away, as the ordinary aggregation does: moves the buffered keys into the local set, which grows without a limit
    /// since then. The keys are moved to the buffers when the stream finishes.
    void switchToUnboundedSet(Stream & stream, size_t estimated_size)
    {
        auto & set = stream.local_set;
        set.reset(std::bit_ceil(std::max<size_t>(estimated_size * 2, INITIAL_LOCAL_SET_CAPACITY)));
        stream.mode = Mode::UnboundedSet;

        syncBuffers(stream);
        for (const auto & buffer : stream.local_buffers)
        {
            for (const Block * block = buffer.head; block; block = block->next)
            {
                for (size_t i = 0; i < block->size; ++i)
                    insert(stream, block->keys()[i]);
            }
        }

        stream.local_buffers.clear();
        stream.local_cursors.clear();
        stream.free_blocks = {};
        stream.arena = std::make_unique<Arena>(4096, 2, ARENA_LINEAR_GROWTH_THRESHOLD);
        stream.num_buffered = 0;
        stream.hot_buckets.clear();
    }

    /// As in `Aggregator`, the threshold is compared with the memory of the whole query, which another operator, such as a
    /// hash join, may hold. The tracker of the state is under the one of the query when the keys are spilled.
    Int64 queryMemoryUsage() const { return getMemoryTracker()->getParent()->get(); }

    /// A set over the spill threshold would be spilled right away, and allocated again by the next switch to it.
    bool setWouldSpill(size_t set_bytes) const
    {
        return spill_scope && max_bytes_before_spill
            && queryMemoryUsage() + static_cast<Int64>(set_bytes) > static_cast<Int64>(max_bytes_before_spill);
    }

    static size_t streamBytes(const Stream & stream) { return stream.arena->allocatedBytes() + stream.local_set.capacity() * sizeof(Key); }

    static size_t keysBytes(const Stream & stream) { return (stream.num_buffered + stream.local_set.capacity()) * sizeof(Key); }

    /// Spills the stream if the state uses more memory than the threshold.
    void checkSpill(Stream & stream)
    {
        if (!spill_scope || !max_bytes_before_spill)
            return;

        /// The growth follows the keys, not the arena: the arena doubles, so it is half free right after it grows, and `spill`
        /// skips such a stream until its keys fill that space.
        const size_t keys_bytes = keysBytes(stream);
        if (keys_bytes <= stream.bytes_at_last_spill_check
            || queryMemoryUsage() <= static_cast<Int64>(max_bytes_before_spill))
            return;

        stream.bytes_at_last_spill_check = keys_bytes;
        if (stream.arena->allocatedBytes() + stream.local_set.capacity() * sizeof(Key) < min_bytes_before_spill)
            return;

        spill(stream);
    }

    /// `on_request`: the workload scheduler asks for memory, so the keys are written, not compacted (the compaction is judged
    /// only against the static threshold).
    void spill(Stream & stream, bool on_request = false)
    {
        /// The keys moved from a set fill the arena, so its free space does not keep the memory from growing.
        const bool from_set = stream.mode != Mode::Routing;
        if (from_set)
            switchToRouting(stream);
        syncBuffers(stream);

        /// Repeated keys are better dropped than written. The median of the sample misses the buffers of a few frequent keys,
        /// which every spill would write again.
        const auto sample = deduplicateSample(stream);
        const bool deduplicate_all = sample.remaining_ratio <= SPILL_DEDUPLICATION_MAX_REMAINING_RATIO;
        const size_t share = std::max(stream.deduplication_budget / num_buckets, MIN_HOT_BUFFER_SHARE);
        for (size_t num_deduplicated = sample.num_buffers; num_deduplicated < num_buckets; ++num_deduplicated)
        {
            const size_t bucket = stream.next_sample_buffer;
            stream.next_sample_buffer = (stream.next_sample_buffer + 1) % num_buckets;
            auto & buffer = stream.local_buffers[bucket];
            const size_t new_keys = buffer.size - buffer.num_distinct;
            if (new_keys == 0 || (!deduplicate_all && new_keys <= 2 * std::max(buffer.num_distinct, share)))
                continue;
            stream.num_buffered -= buffer.size;
            deduplicateBuffer(stream, bucket);
            stream.num_buffered += buffer.size;
        }

        /// With half of the arena free, the keys are moved to a new arena instead of written, if that brings the state under
        /// the threshold: the free blocks are of the classes that the buffers outgrew, and they would hold the memory.
        const size_t arena_bytes = stream.arena->allocatedBytes();
        if (!on_request && !from_set && max_bytes_before_spill && stream.num_buffered * sizeof(Key) * 2 <= arena_bytes
            && queryMemoryUsage() - static_cast<Int64>(arena_bytes / 2) <= static_cast<Int64>(max_bytes_before_spill))
        {
            compact(stream);
            stream.bytes_at_last_spill_check = keysBytes(stream);
            return;
        }

        if (!stream.spill_file)
        {
            /// `min_free_disk_space` is checked only here: the later spills append to the file without a check, as to the
            /// other temporary files that are appended to.
            stream.spill_file = std::make_unique<TemporaryDataBuffer>(spill_scope, getTemporaryFileReserveSize(stream.arena->allocatedBytes(), min_free_disk_space));
            stream.spilled_frames.resize(num_buckets);
            stream.spilled_keys.resize(num_buckets);
        }
        writeSpillFrames(stream);

        LOG_TRACE(
            getLogger("RadixUniqExactTransform"),
            "Spilled {} keys ({}) of a stream with an arena of {} and a set of {}, the state uses {}, the query {}",
            stream.num_buffered,
            ReadableSize(stream.num_buffered * sizeof(Key)),
            ReadableSize(stream.arena->allocatedBytes()),
            ReadableSize(stream.local_set.capacity() * sizeof(Key)),
            ReadableSize(getMemoryTracker()->get()),
            ReadableSize(queryMemoryUsage()));

        stream.local_buffers.assign(num_buckets, Buffer{});
        stream.local_cursors.assign(num_buckets, Cursor{});
        stream.free_blocks = {};
        stream.arena = std::make_unique<Arena>(4096, 2, ARENA_LINEAR_GROWTH_THRESHOLD);
        stream.local_set.reset(INITIAL_LOCAL_SET_CAPACITY);
        stream.num_buffered = 0;
        stream.hot_buckets.clear();
        stream.bytes_at_last_spill_check = keysBytes(stream);
        has_spilled.store(true, std::memory_order_relaxed);
    }

    /// Moves the buffered keys to a new arena, keeping their order, so that the known distinct keys stay the oldest.
    void compact(Stream & stream)
    {
        const auto old_arena = std::move(stream.arena);
        const auto old_buffers = std::move(stream.local_buffers);
        stream.arena = std::make_unique<Arena>(4096, 2, ARENA_LINEAR_GROWTH_THRESHOLD);
        stream.free_blocks = {};
        stream.local_buffers.assign(num_buckets, Buffer{});
        stream.local_cursors.assign(num_buckets, Cursor{});

        VectorWithMemoryTracking<const Block *> blocks;
        for (size_t bucket = 0; bucket < num_buckets; ++bucket)
        {
            blocks.clear();
            for (const Block * block = old_buffers[bucket].head; block; block = block->next)
                blocks.push_back(block);
            for (auto it = blocks.rbegin(); it != blocks.rend(); ++it)
            {
                for (size_t i = 0; i < (*it)->size; ++i)
                    push(stream, bucket, (*it)->keys()[i]);
            }
            syncBuffer(stream, bucket);
            stream.local_buffers[bucket].num_distinct = old_buffers[bucket].num_distinct;
            stream.local_buffers[bucket].hot = old_buffers[bucket].hot;
        }
    }

    /// A frame holds the keys of one bucket, so that its build reads only them. As in `DiskSetImpl::startBlock`, `next` ends
    /// the previous frame and the size of the file gives the position of the next one. A frame never exceeds the buffer of
    /// the file, which would split it.
    void writeSpillFrames(Stream & stream)
    {
        auto & file = *stream.spill_file;
        constexpr size_t frame_keys = SPILL_FRAME_BYTES / sizeof(Key);
        size_t keys_in_frame = 0;
        std::optional<std::pair<size_t, size_t>> last_frame; /// The bucket and the index of the frame that is being written.

        auto end_frame = [&]
        {
            file.next();
            const size_t offset = file.getStat().compressed_size;
            if (last_frame)
                stream.spilled_frames[last_frame->first][last_frame->second].end = offset;
            return offset;
        };
        auto start_frame = [&](size_t bucket)
        {
            const size_t offset = end_frame();
            last_frame.emplace(bucket, stream.spilled_frames[bucket].size());
            stream.spilled_frames[bucket].push_back({.offset = offset, .end = offset});
            keys_in_frame = 0;
        };

        for (size_t bucket = 0; bucket < num_buckets; ++bucket)
        {
            const Buffer & buffer = stream.local_buffers[bucket];
            if (buffer.size == 0)
                continue;

            start_frame(bucket);
            for (const Block * block = buffer.head; block; block = block->next)
            {
                const Key * keys = block->keys();
                size_t num_keys = block->size;
                while (num_keys)
                {
                    if (keys_in_frame == frame_keys)
                        start_frame(bucket);
                    const size_t num_written = std::min(num_keys, frame_keys - keys_in_frame);
                    file.write(reinterpret_cast<const char *>(keys), num_written * sizeof(Key));
                    keys += num_written;
                    num_keys -= num_written;
                    keys_in_frame += num_written;
                }
            }
            stream.spilled_keys[bucket] += buffer.size;
        }
        end_frame();
    }

    /// Deduplicates the keys of the buffer, whose size must be up to date (see `syncBuffer`).
    /// A hot buffer holds the copies of a few keys, so its scratch set starts at its known distinct keys and grows: one
    /// sized for its keys would be cleared and probed out of the cache at each of its deduplications.
    void deduplicateBuffer(Stream & stream, size_t bucket, bool hot = false)
    {
        Buffer & buffer = stream.local_buffers[bucket];
        if (buffer.size == 0)
            return;

        auto & set = stream.local_set;
        if (hot)
            set.reset(std::bit_ceil(std::max<size_t>(buffer.num_distinct * 2, INITIAL_LOCAL_SET_CAPACITY)));
        else
            set.reset(std::bit_ceil(std::min(buffer.size, std::max(buffer.num_distinct, MAX_INITIAL_SET_KEYS)) * 2));

        for (const Block * block = buffer.head; block; block = block->next)
        {
            while ((set.numCellsInUse() + block->size) * 2 > set.capacity())
                growLocalSet(set);
            set.insertMany(block->keys(), block->size);
        }

        /// Return all the blocks to the free lists and push the distinct keys back, reusing the same blocks.
        for (Block * block = buffer.head; block;)
        {
            Block * next = block->next;
            block->next = stream.free_blocks[block->size_class];
            stream.free_blocks[block->size_class] = block;
            block = next;
        }

        buffer.head = nullptr;
        buffer.size = 0;
        stream.local_cursors[bucket] = {};
        set.forEach([&](Key key) { push(stream, bucket, key); });
        syncBuffer(stream, bucket);
        buffer.num_distinct = buffer.size;
    }

    /// The argument is a tuple whose elements are packed into the key (see `packedTupleSize`).
    const bool pack_tuples;
    const size_t bucket_bits;
    const size_t num_buckets;
    VectorWithMemoryTracking<Stream> streams;

    const StatsCollectingParams stats_collecting_params;
    const std::optional<RadixUniqExactEntry> hint;
    std::atomic<size_t> num_built_buckets{0};

    const size_t max_bytes_before_spill;
    /// A trickle of small spills would cost more than the memory it frees.
    const size_t min_bytes_before_spill;
    const size_t min_free_disk_space;
    const bool spill_on_request;
    /// The scope of the files of the streams. Null if the keys are not spilled.
    TemporaryDataOnDiskScopePtr spill_scope;
    std::atomic<bool> has_spilled{false};
};

/// The keys of up to 8 bytes are the values themselves, zero-extended to `UInt32` or `UInt64`. They are compared by
/// their bits, as `uniqExact` does.
template <typename Key, typename T>
void routeFixed(RadixUniqExactState<Key> & state, size_t stream, const IColumn & column, const UInt8 * null_map)
{
    state.template routeValues<T>(stream, column.getRawData().data(), column.size(), null_map); /// NOLINT(bugprone-suspicious-stringview-data-usage)
}

/// The values of the other sizes are zero-padded to the key (e.g. `FixedString(12)` to `UInt128`). All of them have the
/// same size, so equal keys mean equal values.
template <typename Key>
void routePadded(RadixUniqExactState<Key> & state, size_t stream, const IColumn & column, const UInt8 * null_map)
{
    const char * bytes = column.getRawData().data(); /// NOLINT(bugprone-suspicious-stringview-data-usage)
    const size_t size = column.sizeOfValueIfFixed();
    if (!column.isFixedAndContiguous() || size >= sizeof(Key))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected column {} in RadixUniqExactState", column.getName());

    state.routeRows(
        stream, column.size(), null_map,
        [&](size_t row)
        {
            Key key{};
            memcpy(&key, bytes + row * size, size);
            if constexpr (std::is_same_v<Key, UInt128>)
                return mixKey(key);
            else
                return key;
        },
        [&](size_t lhs, size_t rhs) { return memcmp(bytes + lhs * size, bytes + rhs * size, size) == 0; });
}

template <>
void RadixUniqExactState<UInt32>::routeColumn(size_t stream, const IColumn & column, const UInt8 * null_map)
{
    switch (column.sizeOfValueIfFixed())
    {
        case 1: routeFixed<UInt32, UInt8>(*this, stream, column, null_map); return;
        case 2: routeFixed<UInt32, UInt16>(*this, stream, column, null_map); return;
        case 4: routeFixed<UInt32, UInt32>(*this, stream, column, null_map); return;
        default: routePadded(*this, stream, column, null_map); return;
    }
}

template <>
void RadixUniqExactState<UInt64>::routeColumn(size_t stream, const IColumn & column, const UInt8 * null_map)
{
    if (column.sizeOfValueIfFixed() == sizeof(UInt64))
        routeFixed<UInt64, UInt64>(*this, stream, column, null_map);
    else
        routePadded(*this, stream, column, null_map);
}

template <>
void RadixUniqExactState<UInt256>::routeColumn(size_t stream, const IColumn & column, const UInt8 * null_map)
{
    if (column.sizeOfValueIfFixed() != sizeof(UInt256))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected column {} in RadixUniqExactState", column.getName());
    routeFixed<UInt256, UInt256>(*this, stream, column, null_map);
}

/// The fixed-size values of 9 to 16 bytes are represented by a bijection of themselves (zero-padded), the strings of up
/// to 15 bytes by a bijection of their bytes and size (see `packShortString`), the longer strings by the 128-bit
/// `SipHash` of their bytes with the top bit set (see `LONG_STRING_KEY_BIT`), and the values of the other types by the 128-bit `SipHash`
/// of `updateHashWithValue`, as in `uniqExact`. Consecutive duplicates of strings are compared by their bytes before they
/// are hashed, those of the other types by their hashes, as `compareAt` can find equal the values with different hashes
/// (e.g. -0.0 and 0.0 in a `Tuple`).
template <>
void RadixUniqExactState<UInt128>::routeColumn(size_t stream, const IColumn & column, const UInt8 * null_map)
{
    if (column.isFixedAndContiguous() && column.sizeOfValueIfFixed() == sizeof(UInt128))
    {
        routeFixed<UInt128, UInt128>(*this, stream, column, null_map);
    }
    else if (column.isFixedAndContiguous() && column.sizeOfValueIfFixed() > sizeof(UInt64) && column.sizeOfValueIfFixed() < sizeof(UInt128))
    {
        routePadded(*this, stream, column, null_map);
    }
    else if (const auto * column_string = typeid_cast<const ColumnString *>(&column))
    {
        const char * chars = reinterpret_cast<const char *>(column_string->getChars().data());
        const auto * offsets = column_string->getOffsets().data();
        /// When most strings in the first batch are empty, drop repeated offsets without branching on
        /// each string in `routeRows`. Empty strings occupy no bytes, so the remaining offsets still
        /// index the original chars. A null map needs the original row numbers.
        size_t num_rows = column_string->size();
        ColumnString::Offsets compact_offsets;
        if (!null_map && num_rows >= KEYS_BATCH_SIZE)
        {
            size_t num_empty = 0;
            for (size_t i = 0; i < KEYS_BATCH_SIZE; ++i)
                num_empty += column_string->isDefaultAt(i);
            if (num_empty > KEYS_BATCH_SIZE / 2)
            {
                /// Keep one empty string at the front, even if the first string was nonempty.
                size_t count = 1;
                if (!column_string->hasOnlyTypeDefaults())
                {
                    compact_offsets.resize_exact(num_rows + 1);
                    compact_offsets[0] = 0;
                    for (size_t i = 0; i < num_rows; ++i)
                    {
                        compact_offsets[count] = offsets[i];
                        count += !column_string->isDefaultAt(i);
                    }
                    offsets = compact_offsets.data();
                }
                rows.fetch_add(num_rows - count, std::memory_order_relaxed);
                num_rows = count;
            }
        }

        /// The offsets are padded on the left, and the offset before the first row is 0, as in `ColumnString::offsetAt`;
        /// the index is signed so that the row 0 does not wrap around.
        auto start_of = [offsets](size_t row) { return offsets[static_cast<ssize_t>(row) - 1]; };
        auto size_of = [offsets, start_of](size_t row) { return offsets[row] - start_of(row); };
        bool & routed_empty_string = streams[stream].routed_empty_string;
        routeRows(
            stream, num_rows, null_map,
            [&](size_t row)
            {
                const size_t size = size_of(row);
                chassert(size < sizeof(UInt128));
                routed_empty_string |= size == 0;
                return mixKey(packShortString(chars + start_of(row), size));
            },
            [&](size_t lhs, size_t rhs)
            {
                const size_t size = size_of(rhs);
                if (size == 0)
                    return routed_empty_string || size_of(lhs) == 0;
                if (size != size_of(lhs))
                    return false;
                if (size < sizeof(UInt128))
                    return packShortString(chars + start_of(lhs), size) == packShortString(chars + start_of(rhs), size);
                return memcmp(chars + start_of(lhs), chars + start_of(rhs), size) == 0;
            },
            [size_of](size_t row) { return size_of(row) >= sizeof(UInt128); },
            /// Out of line, so that its code does not take registers from the routing loop.
            [chars, offsets](size_t begin, const UInt32 * positions, size_t count, UInt128 * row_keys) NO_INLINE
            {
                sipHash128PaddedStringRows(chars, offsets + begin, positions, count, row_keys);
                for (size_t i = 0; i < count; ++i)
                    row_keys[positions[i]] |= LONG_STRING_KEY_BIT;
            });
    }
    else if (const auto * column_fixed_string = typeid_cast<const ColumnFixedString *>(&column))
    {
        const char * chars = reinterpret_cast<const char *>(column_fixed_string->getChars().data());
        const size_t n = column_fixed_string->getN();
        routeRows(
            stream, column.size(), null_map,
            [](size_t) -> UInt128
            {
                chassert(false);
                return {};
            },
            [&](size_t lhs, size_t rhs) { return memcmp(chars + lhs * n, chars + rhs * n, n) == 0; },
            [](size_t) { return true; },
            [chars, n](size_t begin, const UInt32 * positions, size_t count, UInt128 * row_keys) NO_INLINE
            { sipHash128PaddedFixedStringRows(chars + begin * n, n, positions, count, row_keys); });
    }
    else if (ColumnsHashing::Hash128ManyRows key({&column}); key.hashesRowsInBatches())
    {
        /// The hashes of `uniqExact` (`ColumnsHashing::hash128`), which `Hash128ManyRows` computes for many rows at once for
        /// tuples, `Nullable` values, strings and numbers. The rows that repeat the bytes of the previous routed row are
        /// skipped before they are hashed, as their hash is the same.
        /// Allocated exactly, as `resize` would round it up to a power of two.
        PaddedPODArray<UInt8> skip(column.size());
        if (null_map)
            memcpy(skip.data(), null_map, column.size());
        else
            memset(skip.data(), 0, column.size());
        key.markRepeatedRows(0, column.size(), skip.data());

        PaddedPODArray<UInt128> hashes(column.size());
        key.buildRange(0, column.size(), hashes.data(), skip.data());
        routeRows(
            stream, column.size(), skip.data(),
            [&](size_t row) { return hashes[row]; },
            [&](size_t lhs, size_t rhs) { return hashes[lhs] == hashes[rhs]; });
    }
    else
    {
        routeRows(
            stream, column.size(), null_map,
            [&](size_t row)
            {
                SipHash hash;
                column.updateHashWithValue(row, hash);
                return hash.get128();
            },
            [](size_t, size_t) { return false; });
    }
}

/// With the statistics, there are enough buckets for each bucket set to fit into half of the L2 cache, unless the buffer of a
/// stream would hold less than `MIN_BUFFER_BYTES` of keys: with many streams, the build would then walk many tiny buffers
/// scattered over the memory, and miss the TLB at each of their blocks. For example, 100 million distinct keys in 111
/// streams take 2048 buckets, not 4096.
size_t bucketBits(size_t num_streams, size_t key_size, const std::optional<RadixUniqExactEntry> & hint)
{
    /// The bits of the powers of two at least and at most `n`.
    auto bits_up = [](size_t n) { return static_cast<size_t>(std::bit_width(std::max<size_t>(n, 1) - 1)); };
    auto bits_down = [](size_t n) { return n ? static_cast<size_t>(std::bit_width(n)) - 1 : 0; };

    size_t bits = bits_up(num_streams * BUCKETS_PER_STREAM);
    if (hint)
    {
        const size_t for_cache = hint->num_distinct * 2 * key_size / std::max<size_t>(getL2CacheSize() / 2, 1);
        const size_t for_buffers = hint->num_distinct * key_size / (num_streams * MIN_BUFFER_BYTES);
        bits = std::max(bits, std::min(bits_up(for_cache), bits_down(for_buffers)));
    }
    return std::clamp<size_t>(bits, MIN_BUCKET_BITS, MAX_BUCKET_BITS);
}

/// The memory that a state may take because of the statistics: half of what is available, as for the default spill threshold.
size_t maxHintBytes(const RadixUniqExactSpillParams & spill_params)
{
    size_t max_bytes = std::numeric_limits<size_t>::max();
    if (const auto available = getAvailableMemoryForSpilling())
        max_bytes = *available / 2;
    if (spill_params.max_bytes)
        max_bytes = std::min(max_bytes, spill_params.max_bytes);
    return max_bytes;
}

template <typename Key>
RadixUniqExactStatePtr createState(
    size_t num_streams,
    const StatsCollectingParams & stats_collecting_params,
    const RadixUniqExactSpillParams & spill_params,
    bool pack_tuples)
{
    std::optional<RadixUniqExactEntry> hint;
    const size_t max_hint_bytes = maxHintBytes(spill_params);
    if (stats_collecting_params.isCollectionAndUseEnabled())
    {
        hint = getHashTablesStatistics<RadixUniqExactEntry>().getSizeHint(stats_collecting_params);
        /// The number of streams of a source varies between the runs, e.g. from 88 to 90 for 192 threads, and a hint that
        /// applies only to the same number makes the runs alternate between two modes. The rows of a stream follow the number
        /// of streams, so the numbers of a stream are scaled to it, unless it is too different.
        if (hint && (hint->num_streams > 2 * num_streams || num_streams > 2 * hint->num_streams))
            hint.reset();
        if (hint && hint->num_streams != num_streams)
        {
            hint->stream_distinct = hint->stream_distinct * hint->num_streams / num_streams;
            hint->stream_keys = hint->stream_keys * hint->num_streams / num_streams;
            hint->num_streams = num_streams;
        }

        /// As the ordinary aggregation, do not preallocate the sets above `max_size_to_preallocate`: one local set per
        /// stream, then the bucket sets.
        const size_t preallocated = hint ? std::max(hint->num_distinct, hint->stream_distinct * num_streams) : 0;
        if (preallocated > stats_collecting_params.max_size_to_preallocate)
        {
            LOG_TRACE(
                getLogger("HashTablesStatistics"),
                "No space were preallocated in hash tables because 'max_size_to_preallocate' has too small value: {}, should be at "
                "least {}",
                stats_collecting_params.max_size_to_preallocate,
                preallocated);
            hint.reset();
        }

        /// The sets of the streams preallocated from the hint are allocated before a spill can free memory, so a query without
        /// the memory for them does not take them.
        if (hint && RadixUniqExactState<Key>::startSetBytes(*hint, num_streams) > max_hint_bytes)
            hint.reset();
    }

    return std::make_shared<RadixUniqExactState<Key>>(
        num_streams, bucketBits(num_streams, sizeof(Key), hint), stats_collecting_params, hint, max_hint_bytes, spill_params, pack_tuples);
}

}

namespace
{

/// The size of the key of a tuple whose elements are packed into it, as `packFixedBatch` packs the keys of `GROUP BY`: each
/// element is unambiguously represented by its 1, 2, 4, 8 or 16 bytes, and a `Nullable` one by them and a null flag of one
/// byte (see `packedTupleColumns`), and all of them fit into 16 bytes. The packed bytes of the elements are then the value,
/// as for the other fixed-size values. Other tuples are hashed.
std::optional<size_t> packedTupleSize(const IDataType & type)
{
    const auto * tuple = typeid_cast<const DataTypeTuple *>(&type);
    if (!tuple || tuple->getElements().empty())
        return {};

    size_t size = 0;
    for (const auto & element : tuple->getElements())
    {
        /// A `LowCardinality` column holds indexes into a dictionary, not its values.
        const auto values = removeNullable(element);
        if (values->lowCardinality() || !values->isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion())
            return {};
        const size_t element_size = values->getSizeOfValueInMemory();
        if (!std::has_single_bit(element_size) || element_size > sizeof(UInt128))
            return {};
        size += element_size + (element->isNullable() ? sizeof(UInt8) : 0);
    }
    if (size > sizeof(UInt128))
        return {};
    return size;
}

/// The size of the key of the type (see the `routeColumn` of each key). The values of up to 16 and of 32 bytes that are
/// unambiguously represented by their bytes (packed for a tuple, see `packedTupleSize`) are the keys themselves, zero-extended, as equal bytes mean equal values.
/// Other values are represented by a 128-bit hash, which is smaller than a padded 32-byte key. `uniqExact` keeps the values themselves for numbers and the 128-bit `SipHash` for the
/// others (e.g. `Decimal`), so the radix partitioning counts the same values or more, if the hashes collide.
size_t keySize(const IDataType & type)
{
    std::optional<size_t> value_size = packedTupleSize(type);
    if (!value_size && type.isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion())
        value_size = type.getSizeOfValueInMemory();

    if (value_size)
    {
        const size_t size = *value_size;
        for (size_t key_size : {sizeof(UInt32), sizeof(UInt64), sizeof(UInt128)})
        {
            if (size <= key_size)
                return key_size;
        }
        if (size == sizeof(UInt256))
            return size;
    }
    return sizeof(UInt128);
}

}

RadixUniqExactStatePtr createRadixUniqExactState(
    const IDataType & argument_type,
    size_t num_streams,
    const StatsCollectingParams & stats_collecting_params,
    const RadixUniqExactSpillParams & spill_params,
    std::optional<RadixUniqExactGroupParams> grouping)
{
    if (grouping)
    {
        auto state = createState<UInt128>(num_streams, stats_collecting_params, spill_params, false);
        state->grouping = std::make_shared<RadixUniqExactGrouping>(*grouping);
        return state;
    }
    const auto type = removeNullable(removeLowCardinality(argument_type.getPtr()));
    const bool pack_tuples = packedTupleSize(*type).has_value();
    switch (keySize(*type))
    {
        case sizeof(UInt32): return createState<UInt32>(num_streams, stats_collecting_params, spill_params, pack_tuples);
        case sizeof(UInt64): return createState<UInt64>(num_streams, stats_collecting_params, spill_params, pack_tuples);
        case sizeof(UInt128): return createState<UInt128>(num_streams, stats_collecting_params, spill_params, pack_tuples);
        case sizeof(UInt256): return createState<UInt256>(num_streams, stats_collecting_params, spill_params, pack_tuples);
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unsupported argument type {} for the radix partitioned uniqExact", argument_type.getName());
    }
}


bool IRadixUniqExactState::useOwnTracker() const
{
    return memory_tracker && CurrentThread::getMemoryTracker()
        && CurrentThread::getMemoryTracker()->getParent() == memory_tracker->getParent();
}

std::optional<UInt64> IRadixUniqExactState::getPeakMemoryUsage() const
{
    if (!memory_tracker)
        return std::nullopt;
    return std::max<Int64>(memory_tracker->getPeak(), 0);
}


RadixUniqExactRouteTransform::RadixUniqExactRouteTransform(
    SharedHeader input_header, SharedHeader output_header, RadixUniqExactStatePtr state_, size_t stream_, size_t key_position_)
    : IProcessor(InputPorts{input_header}, OutputPorts{output_header})
    , state(std::move(state_))
    , stream(stream_)
    , key_position(key_position_)
{
}

IProcessor::Status RadixUniqExactRouteTransform::prepare()
{
    auto & input = inputs.front();
    auto & output = outputs.front();

    if (output.isFinished())
    {
        input.close();
        return Status::Finished;
    }

    if (pass_through)
    {
        if (!output.canPush())
        {
            input.setNotNeeded();
            return Status::PortFull;
        }
        output.push(std::move(current_chunk));
        pass_through = false;
        return Status::PortFull;
    }

    if (has_chunk)
        return Status::Ready;

    if (input.isFinished())
    {
        if (!stream_finished)
            return Status::Ready;

        output.finish();
        return Status::Finished;
    }

    input.setNeeded();
    if (!input.hasData())
        return Status::NeedData;

    current_chunk = input.pull();
    has_chunk = true;
    return Status::Ready;
}

std::span<ISpillable * const> RadixUniqExactRouteTransform::getSpillables()
{
    if (!state->canSpillOnRequest())
        return {};
    return {&spillable_ptr, 1};
}

size_t RadixUniqExactRouteTransform::spill(size_t /*at_least_bytes*/)
{
    return state->spillStream(stream);
}

void RadixUniqExactRouteTransform::work()
{
    if (!has_chunk)
    {
        RADIX_UNIQ_EXACT_TRACK_MEMORY(state);
        state->finishStream(stream);
        stream_finished = true;
        return;
    }

    /// An ordinary aggregation downstream counts the input rows itself.
    const bool forward = state->grouping && state->grouping->params.has_other_aggregates;
    if (!forward && rows_before_aggregation)
        rows_before_aggregation->add(current_chunk.getNumRows());

    if (state->grouping)
    {
        const auto & columns = current_chunk.getColumns();
        const auto groups = columns[state->grouping->params.key_position]->convertToFullIfWrapped();
        const auto values = columns[key_position]->convertToFullIfWrapped();
        {
            RADIX_UNIQ_EXACT_TRACK_MEMORY(state);
            state->routePairs(stream, *groups, *values);
        }
        pass_through = forward;
        if (!forward)
            current_chunk.clear();
        has_chunk = false;
        return;
    }

    ColumnPtr column = current_chunk.getColumns()[key_position];
    /// A constant is routed once. An empty chunk of it routes nothing, so that the rows stay at zero.
    if (const auto * column_const = typeid_cast<const ColumnConst *>(column.get()))
        column = column_const->empty() ? column_const->getDataColumnPtr()->cloneEmpty() : column_const->getDataColumnPtr();
    /// Only the values that the rows of a replicated column refer to are routed, each of them once,
    /// if the rows repeat enough for it to pay off. Otherwise the column is converted to a full one below.
    if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(column.get());
        column_replicated && column_replicated->hasManyRepeatedRows(0, column_replicated->size()))
    {
        const size_t num_rows = column_replicated->size();
        column = column_replicated->getUsedValues(0, num_rows);
        ProfileEvents::increment(ProfileEvents::ReplicatedColumnsRepeatedRowsSkipped, num_rows - column->size());
    }
    /// Only the values of a sparse column are routed: the default value is at position 0, followed by the other ones.
    if (const auto * column_sparse = typeid_cast<const ColumnSparse *>(column.get()))
    {
        const auto & values = column_sparse->getValuesPtr();
        column = column_sparse->getNumberOfDefaultRows() ? values : values->cut(1, values->size() - 1);
    }
    column = column->convertToFullIfWrapped();
    /// Only the distinct values of the dictionary that the rows use are routed: a shared dictionary can be much larger
    /// than the chunk. They are `Nullable` for `LowCardinality(Nullable)`.
    if (const auto * column_low_cardinality = typeid_cast<const ColumnLowCardinality *>(column.get()))
        column = column_low_cardinality->getMinimalDictionary(0, column_low_cardinality->size());
    {
        RADIX_UNIQ_EXACT_TRACK_MEMORY(state);
        if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(column.get()))
        {
            auto null_map = column_nullable->tryGetNullMapData();
            state->route(stream, column_nullable->getNestedColumn(), null_map ? null_map->data() : nullptr);
        }
        else
            state->route(stream, *column, nullptr);
    }

    current_chunk.clear();
    has_chunk = false;
}


RadixUniqExactBarrierTransform::RadixUniqExactBarrierTransform(
    SharedHeader input_header, SharedHeader output_header, size_t num_inputs, size_t num_outputs, RadixUniqExactStatePtr state_)
    : IProcessor(InputPorts(num_inputs, input_header), OutputPorts(num_outputs, output_header))
    , state(std::move(state_))
{
}

IProcessor::Status RadixUniqExactBarrierTransform::prepare()
{
    bool all_outputs_finished = true;
    for (const auto & output : outputs)
        all_outputs_finished &= output.isFinished();

    if (all_outputs_finished)
    {
        for (auto & input : inputs)
            input.close();
        return Status::Finished;
    }

    bool all_inputs_finished = true;
    for (auto & input : inputs)
    {
        if (input.isFinished())
            continue;

        /// Only the grouped aggregation sends data.
        all_inputs_finished = false;
        input.setNeeded();
        if (input.hasData())
            state->grouping->results.push_back(input.pull());
    }

    if (!all_inputs_finished)
        return Status::NeedData;

    for (auto & output : outputs)
        output.finish();
    return Status::Finished;
}


RadixUniqExactBuildTransform::RadixUniqExactBuildTransform(SharedHeader header, RadixUniqExactStatePtr state_)
    : IProcessor(InputPorts{header}, OutputPorts{header})
    , state(std::move(state_))
{
    if (state->grouping)
    {
        builder = state->grouping->counts.size();
        state->grouping->counts.emplace_back();
    }
}

IProcessor::Status RadixUniqExactBuildTransform::prepare()
{
    auto & input = inputs.front();
    auto & output = outputs.front();

    if (output.isFinished())
    {
        input.close();
        return Status::Finished;
    }

    if (built)
    {
        if (!output.canPush())
            return Status::PortFull;

        if (result)
        {
            output.push(std::move(result));
            return Status::PortFull;
        }

        output.finish();
        return Status::Finished;
    }

    /// The input finishes once all the streams are routed.
    if (!input.isFinished())
    {
        input.setNeeded();
        if (input.hasData())
            input.pull();
        return Status::NeedData;
    }

    return Status::Ready;
}

void RadixUniqExactBuildTransform::work()
{
    built = true;

    UInt64 count = 0;
    {
        RADIX_UNIQ_EXACT_TRACK_MEMORY(state);
        for (size_t bucket = state->claimBucket(); bucket < state->numBuckets(); bucket = state->claimBucket())
        {
            /// A partial count must not reach the result.
            if (isCancelled())
                return;
            count += state->buildBucket(bucket, builder);
        }
    }

    auto column = ColumnUInt64::create();
    column->insertValue(count);
    result = Chunk(Columns{std::move(column)}, 1);
}


RadixUniqExactSumTransform::RadixUniqExactSumTransform(
    SharedHeader input_header, SharedHeader output_header, RadixUniqExactStatePtr state_, bool empty_result_for_empty_set_)
    : IAccumulatingTransform(input_header, output_header)
    , state(std::move(state_))
    , empty_result_for_empty_set(empty_result_for_empty_set_)
{
}

void RadixUniqExactSumTransform::consume(Chunk chunk)
{
    const auto & column = assert_cast<const ColumnUInt64 &>(*chunk.getColumns().front());
    for (UInt64 value : column.getData())
        total += value;
}

void RadixUniqExactGrouping::merge(UInt64 total)
{
    auto & merged = counts.front();
    for (size_t i = 1; i < counts.size(); ++i)
        for (const auto & cell : counts[i])
            merged[cell.getKey()] += cell.getMapped();
    position = merged.begin();

    /// A query can keep the same cache key while its data changes. Ask the ordinary aggregation
    /// to measure its tables again if the sets have become small. Too many groups are remembered:
    /// the per-producer tables of the ordinary aggregation do not show them when every producer
    /// sees only a part of the groups, so the next ordinary run would choose this plan again.
    const bool too_many_groups = merged.size() > RadixUniqExactGroupParams::MAX_GROUPS;
    if (too_many_groups || !total || total < 128 * merged.size())
    {
        auto & statistics = getHashTablesStatistics<AggregationEntry>();
        if (auto hint = statistics.getSizeHint(params.stats))
        {
            hint->large_aggregate_states = false;
            hint->grouped_radix_too_many_groups |= too_many_groups;
            statistics.update(*hint, params.stats);
        }
    }
}

Chunk RadixUniqExactGrouping::next(const Block & header)
{
    auto & merged = counts.front();
    if (params.has_other_aggregates)
    {
        if (results.empty())
            return {};
        auto chunk = std::move(results.back());
        results.pop_back();
        const auto & groups = *chunk.getColumns().front();
        auto column = ColumnUInt64::create(chunk.getNumRows());
        for (size_t row = 0; row < chunk.getNumRows(); ++row)
        {
            /// Like the raw loads in `routePairsImpl`, `get64` zero-extends signed 32-bit keys.
            const auto * it = merged.find(groups.get64(row));
            if (!it)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Missing group in the distinct counts of radix uniqExact");
            column->getData()[row] = it->getMapped();
        }
        if (params.result_position == chunk.getNumColumns())
            chunk.addColumn(std::move(column));
        else
            chunk.addColumn(params.result_position, std::move(column));
        return chunk;
    }

    if (position == merged.end())
        return {};
    auto groups = header.getByPosition(0).type->createColumn();
    auto column = ColumnUInt64::create();
    for (; position != merged.end() && column->size() < params.max_block_size; ++position)
    {
        const UInt64 key = position->getKey();
        if (groups->sizeOfValueIfFixed() == sizeof(UInt32))
        {
            const auto narrow = static_cast<UInt32>(key);
            groups->insertData(reinterpret_cast<const char *>(&narrow), sizeof(narrow));
        }
        else
            groups->insertData(reinterpret_cast<const char *>(&key), sizeof(key));
        column->insertValue(position->getMapped());
    }
    const size_t num_rows = column->size();
    return Chunk(Columns{std::move(groups), std::move(column)}, num_rows);
}

Chunk RadixUniqExactSumTransform::generate()
{
    if (!generated)
    {
        state->recordStatistics(total);
        if (state->grouping)
        {
            RADIX_UNIQ_EXACT_TRACK_MEMORY(state);
            state->grouping->merge(total);
        }
        generated = true;
    }
    else if (!state->grouping)
        return {};

    if (state->grouping)
        return state->grouping->next(output.getHeader());

    /// Like the aggregation without keys, return a single row even for an empty input, unless asked otherwise.
    if (empty_result_for_empty_set && state->numRows() == 0)
        return {};

    auto column = ColumnUInt64::create();
    column->insertValue(total);
    return Chunk(Columns{std::move(column)}, 1);
}

}
