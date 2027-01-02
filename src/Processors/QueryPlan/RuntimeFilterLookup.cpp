#include <algorithm>
#include <array>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <bit>
#include <cmath>
#include <limits>
#include <mutex>
#include <optional>
#include <ranges>
#include <unordered_map>
#include <utility>
#include <vector>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/replaceNegativeZeros.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/IColumn.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeSet.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/NullableUtils.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/hasNullable.h>
#include <Formats/NativeReader.h>
#include <Formats/NativeWriter.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/castTypeToEither.h>
#include <IO/LimitReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/HashTablesStatistics.h>
#include <Interpreters/RuntimeBloomFilterHash.h>
#include <Interpreters/PreparedSets.h>
#include <Processors/QueryPlan/RuntimeFilterBloomSizing.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/FailPoint.h>
#include <Common/MergeLock.h>
#include <Common/ProfileEvents.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>

#include <city.h>
#include <xxhash.h>

namespace ProfileEvents
{
    extern const Event RuntimeFiltersCreated;
    extern const Event RuntimeFilterBlocksProcessed;
    extern const Event RuntimeFilterBlocksSkipped;
    extern const Event RuntimeFilterRowsChecked;
    extern const Event RuntimeFilterRowsPassed;
    extern const Event RuntimeFilterRowsSkipped;
    extern const Event RuntimeFilterBloomFilterBuildsSkipped;
    extern const Event RuntimeFilterBloomFilterBuildsStopped;
    extern const Event RuntimeFilterDenseBitsetsBuilt;
    extern const Event RuntimeFiltersLeftToJoinBloomFilter;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char runtime_filter_skip_finish_insert[];
}

namespace detail
{

void RuntimeFilterBuildState::assertCanInsert() const
{
    if (inserts_are_finished)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to insert into runtime filter after it was marked as finished");
}

void RuntimeFilterBuildState::assertCanFind() const
{
    if (!inserts_are_finished)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to lookup values in runtime filter before building it was finished");
}

void RuntimeFilterBuildState::assertCanMerge() const
{
    assertCanInsert();
    if (filters_to_merge == 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to merge more runtime filters than expected");
}

void RuntimeFilterBuildState::finishMerge()
{
    assertCanMerge();
    --filters_to_merge;
}

void RuntimeFilterSkipBudget::replenish(UInt64 rows, UInt64 multiplier)
{
    if (rows == 0 || multiplier == 0)
        return;

    const Int64 max_rows_to_skip = std::numeric_limits<Int64>::max();
    const UInt64 max_rows_to_skip_unsigned = static_cast<UInt64>(max_rows_to_skip);
    const UInt64 rows_to_add = rows > max_rows_to_skip_unsigned / multiplier ? max_rows_to_skip_unsigned : rows * multiplier;
    const Int64 increment = static_cast<Int64>(rows_to_add);

    Int64 current_rows_to_skip = rows_to_skip.load(std::memory_order_relaxed);
    while (current_rows_to_skip < max_rows_to_skip)
    {
        const Int64 available = max_rows_to_skip - current_rows_to_skip;
        const Int64 updated_rows_to_skip = increment >= available ? max_rows_to_skip : current_rows_to_skip + increment;
        if (rows_to_skip.compare_exchange_weak(
                current_rows_to_skip, updated_rows_to_skip, std::memory_order_relaxed, std::memory_order_relaxed))
            return;
    }
}

bool RuntimeFilterSkipBudget::consume(size_t rows)
{
    Int64 current_rows_to_skip = rows_to_skip.load(std::memory_order_relaxed);
    while (current_rows_to_skip > 0)
    {
        const bool should_skip = rows < static_cast<UInt64>(current_rows_to_skip);
        const Int64 remaining_rows_to_skip = should_skip ? current_rows_to_skip - static_cast<Int64>(rows) : 0;
        if (rows_to_skip.compare_exchange_weak(
                current_rows_to_skip, remaining_rows_to_skip, std::memory_order_relaxed, std::memory_order_relaxed))
            return should_skip;
    }

    return false;
}
}

std::string_view toString(RuntimeFilterKind kind)
{
    switch (kind)
    {
        case RuntimeFilterKind::Incomplete: return "incomplete";
        case RuntimeFilterKind::Empty: return "empty";
        case RuntimeFilterKind::SingleValue: return "single value";
        case RuntimeFilterKind::ExactSet: return "exact set";
        case RuntimeFilterKind::PartialExactSet: return "partial exact set";
        case RuntimeFilterKind::DenseBitset: return "dense bitset";
        case RuntimeFilterKind::BloomFilter: return "bloom filter";
        case RuntimeFilterKind::SharedFixedHashMap: return "shared fixed hash map";
        case RuntimeFilterKind::JoinBloomFilter: return "bloom filter built by join";
        case RuntimeFilterKind::Disabled: return "disabled";
    }
}

std::string_view toString(RuntimeFilterDisabledReason reason)
{
    switch (reason)
    {
        case RuntimeFilterDisabledReason::None: return "";
        case RuntimeFilterDisabledReason::ExactSetOverflow: return "too many keys for exact set";
        case RuntimeFilterDisabledReason::BloomFilterPredictedSaturated: return "bloom filter predicted saturated";
        case RuntimeFilterDisabledReason::BloomFilterSaturated: return "bloom filter saturated";
        case RuntimeFilterDisabledReason::LeftToJoinBloomFilter: return "bloom filter left to the join";
    }
}

RuntimeFilterEvaluationState::RuntimeFilterEvaluationState(RuntimeFilterConfig config_)
    : config(std::move(config_))
{
}

void RuntimeFilterEvaluationState::updateStats(UInt64 rows_checked, UInt64 rows_passed, UInt64 values_looked_up) const
{
    stats->blocks_processed++;
    stats->rows_checked += rows_checked;
    stats->rows_passed += rows_passed;

    ProfileEvents::increment(ProfileEvents::RuntimeFilterBlocksProcessed);
    ProfileEvents::increment(ProfileEvents::RuntimeFilterRowsChecked, rows_checked);
    ProfileEvents::increment(ProfileEvents::RuntimeFilterRowsPassed, rows_passed);

    /// Skip the configured number of blocks if too few rows got filtered out per lookup.
    /// With a lookup per row, this compares the ratio of passed rows to checked rows with the threshold.
    const Int64 rows_without_a_lookup = static_cast<Int64>(rows_checked) - static_cast<Int64>(values_looked_up);
    const double rows_passed_with_a_lookup = static_cast<double>(static_cast<Int64>(rows_passed) - rows_without_a_lookup);
    const double rows_passed_threshold = config.pass_ratio_threshold_for_disabling * static_cast<double>(values_looked_up);
    if (rows_passed_with_a_lookup > rows_passed_threshold)
        skip_budget.replenish(rows_checked, config.blocks_to_skip_before_reenabling);
}

void RuntimeFilterEvaluationState::recordSkippedBlock(size_t rows_skipped) const
{
    stats->rows_skipped += rows_skipped;
    stats->blocks_skipped++;
    ProfileEvents::increment(ProfileEvents::RuntimeFilterRowsSkipped, rows_skipped);
    ProfileEvents::increment(ProfileEvents::RuntimeFilterBlocksSkipped);
}

bool RuntimeFilterEvaluationState::shouldSkip(size_t next_block_rows) const
{
    if (!key_set_dropped.load() && !skip_budget.consume(next_block_rows))
        return false;

    recordSkippedBlock(next_block_rows);
    return true;
}

static void mergeBloomFilters(BloomFilter & destination, const BloomFilter & source)
{
    auto & destination_words = destination.getFilter();
    const auto & source_words = source.getFilter();
    constexpr size_t word_size = sizeof(source_words.front());
    if (destination_words.size() != source_words.size())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Cannot merge Bloom Filters of different sizes: {} and {}",
            destination_words.size() * word_size, source_words.size() * word_size);

    for (size_t i = 0; i < destination_words.size(); ++i)
        destination_words[i] |= source_words[i];
}

static constexpr UInt64 CLASSIC_BLOOM_FILTER_SEED = 42;
static constexpr size_t HASH_BATCH_SIZE = 1024;

/// A check of `RuntimeBloomFilterSaturation` reads the whole Bloom filter, which takes about as long as the inserts
/// of one key per this many bytes of the filter. So the filter takes at least that many keys between two checks,
/// and no less than a batch of hashes.
static constexpr size_t BLOOM_FILTER_BYTES_PER_ROW_BETWEEN_SATURATION_CHECKS = 32;
/// The filter takes at most this many times more keys between two checks: the bits of the other filters are known
/// only as of their last checks, and the keys they take since then are not. So the checks of a filter that never
/// gets saturated, such as one of a build side that repeats a few keys, add about 1/16 to the time of its inserts.
static constexpr size_t MAX_SLOWDOWN_OF_SATURATION_CHECKS = 16;
/// A block is inserted in parts only if it has more rows left after the check that is due than this share of the
/// rows between two checks: a short tail of a block is not worth a part of its own.
static constexpr size_t MAX_SHARE_OF_ROWS_PAST_SATURATION_CHECK = 4;
/// Keeps the number of rows until the next check in the range of `size_t`.
static constexpr Float64 MAX_ROWS_UNTIL_SATURATION_CHECK = 1e18;

static size_t minRowsBetweenSaturationChecks(UInt64 bloom_filter_bytes)
{
    return std::max<size_t>(HASH_BATCH_SIZE, bloom_filter_bytes / BLOOM_FILTER_BYTES_PER_ROW_BETWEEN_SATURATION_CHECKS);
}

bool detail::RuntimeFilterIndexAnalysis::supportsDataType(const DataTypePtr & data_type)
{
    return runtimeFilterKeySupportsMinMaxRange(data_type);
}

bool runtimeFilterKeySupportsMinMaxRange(const DataTypePtr & data_type)
{
    if (!data_type)
        return false;

    DataTypePtr inner = removeNullable(recursiveRemoveLowCardinality(data_type));
    WhichDataType which(inner);
    return which.isInteger() || which.isDateOrDate32OrDateTimeOrDateTime64();
}

detail::RuntimeFilterIndexAnalysis::RuntimeFilterIndexAnalysis(const DataTypePtr & data_type, bool positive_filter_)
    : range_supported(supportsDataType(data_type))
    , positive_filter(positive_filter_)
{
}

void detail::RuntimeFilterIndexAnalysis::setRange(const Range & range)
{
    if (!range_supported || !positive_filter)
        return;

    range_min = range.left;
    range_max = range.right;
    has_range = true;
}

void detail::RuntimeFilterIndexAnalysis::extendRange(const Field & new_min, const Field & new_max)
{
    if (!has_range)
    {
        range_min = new_min;
        range_max = new_max;
        has_range = true;
        return;
    }

    if (accurateLess(new_min, range_min))
        range_min = new_min;
    if (accurateLess(range_max, new_max))
        range_max = new_max;
}

void detail::RuntimeFilterIndexAnalysis::insert(const IColumn & values)
{
    if (!enabled || !range_supported || !positive_filter || values.empty())
        return;

    Field column_min;
    Field column_max;
    values.getExtremes(column_min, column_max, 0, values.size());
    if (!column_min.isNull() && !column_max.isNull())
        extendRange(column_min, column_max);
}

void detail::RuntimeFilterIndexAnalysis::mergeFrom(const RuntimeFilterIndexAnalysis & source)
{
    if (enabled && range_supported && positive_filter && source.has_range)
        extendRange(source.range_min, source.range_max);
}

std::optional<Range> detail::RuntimeFilterIndexAnalysis::getRange() const
{
    if (!enabled || !range_supported || !positive_filter || !has_range || range_min.isNull() || range_max.isNull())
        return {};
    return Range(range_min, true, range_max, true);
}

namespace
{

/// Whether `equals` can answer differently from the bitwise comparison a hash table performs on keys:
/// NaN is not equal to itself, -0.0 is equal to 0.0, and a `Nothing` element makes a tuple comparison NULL.
/// A JSON column counts as a whole, because a float can appear on a path discovered while reading,
/// which is not among the type's static children.
bool equalsCanDisagreeWithHashTable(const IDataType & type)
{
    return anyInTypeTree(type, [](const IDataType & nested) { return isFloat(nested) || isObject(nested) || isNothing(nested); });
}

/// The JOIN compares the bytes, while `Set` converts a key to a `Bool` member type, turning every nonzero byte into 1.
DataTypePtr setTypeComparingBytes(const DataTypePtr & type)
{
    if (!isBool(removeLowCardinalityAndNullable(type)))
        return type;
    return rewriteTypeTree(
        type,
        [](const DataTypePtr & nested) -> DataTypePtr { return isBool(nested) ? make_intrusive<DataTypeUInt8>() : nested; },
        CustomizationPolicy::Keep);
}

/// A runtime filter key comes from an `=` predicate, which never matches NULL, so a `Nullable` integer key keeps
/// only its non-NULL values, in the set of the nested type.
bool canDropNullKeys(const DataTypePtr & type)
{
    if (!type->isNullable())
        return false;
    const auto nested = removeNullable(type);
    return nested->isValueRepresentedByInteger() && nested->getSizeOfValueInMemory() <= 16;
}

/// The hashes of `BloomFilter`.
struct HashPairPolicy
{
    using Hash = BloomFilterHashPair;

    static Hash hash(const char * data, size_t size) { return BloomFilter::computeHashPair(data, size, CLASSIC_BLOOM_FILTER_SEED); }

    static void hashFixedSize(const char * raw_data, size_t value_size, size_t row_count, Hash * out_hashes)
    {
        const char * position = raw_data;
        for (size_t row = 0; row < row_count; ++row)
        {
            out_hashes[row] = hash(position, value_size);
            position += value_size;
        }
    }
};

struct SingleHashPolicy
{
    using Hash = UInt64;

    static Hash hash(const char * data, size_t size) { return RuntimeBloomFilterHash::ofBytes(data, size); }

    static void hashFixedSize(const char * raw_data, size_t value_size, size_t row_count, Hash * out_hashes)
    {
        const auto hash_integers = [&]<typename T>()
        {
            for (size_t row = 0; row < row_count; ++row)
                out_hashes[row] = RuntimeBloomFilterHash::ofInteger<T>(raw_data + row * sizeof(T));
        };

        switch (value_size)
        {
            case 1: hash_integers.template operator()<UInt8>(); return;
            case 2: hash_integers.template operator()<UInt16>(); return;
            case 4: hash_integers.template operator()<UInt32>(); return;
            case 8: hash_integers.template operator()<UInt64>(); return;
            default:
                for (size_t row = 0; row < row_count; ++row)
                    out_hashes[row] = RuntimeBloomFilterHash::cityHash(raw_data + row * value_size, value_size);
        }
    }
};

/// The column whose values a Bloom filter hashes or a dense bitset keeps, and the NULL map of its rows (null if it has none).
struct ColumnInternals
{
    ColumnPtr column;
    ColumnPtr null_map_holder;
    const IColumn * keys = nullptr;
    std::optional<NullMapView> null_map;
};

ColumnInternals getColumnInternals(const ColumnPtr & column)
{
    ColumnInternals result;
    result.column = column->convertToFullIfWrapped();
    if (isColumnLowCardinalityNullable(*result.column))
        result.column = result.column->convertToFullColumnIfLowCardinality();
    ColumnRawPtrs key_columns{result.column.get()};
    result.null_map_holder = extractNestedColumnsAndNullMap(key_columns, result.null_map);
    result.keys = key_columns[0];
    return result;
}

template <typename Hash>
size_t keepHashesOfNonNullRows(Hash * hashes, size_t count, size_t start_row, const std::optional<NullMapView> & null_map)
{
    if (!null_map || memoryIsZero(null_map->data(), start_row, start_row + count))
        return count;
    size_t kept = 0;
    for (size_t i = 0; i < count; ++i)
    {
        hashes[kept] = hashes[i];
        kept += !(*null_map)[start_row + i];
    }
    return kept;
}

/// Clears the `mask` bits of the NULL rows and returns how many of them were set.
size_t rejectNullRows(UInt8 * mask, const std::optional<NullMapView> & null_map)
{
    if (!null_map || memoryIsZero(null_map->data(), 0, null_map->size()))
        return 0;
    size_t rejected = 0;
    for (size_t row = 0; row < null_map->size(); ++row)
    {
        const UInt8 is_null = !!(*null_map)[row];
        rejected += mask[row] & is_null;
        mask[row] &= !is_null;
    }
    return rejected;
}

/// A hash that reads only some bytes of a long value: it asks for these bytes of the values a few rows ahead.
template <typename HashPolicy>
concept HashPolicyWithPrefetch = requires(const char * data, size_t size) { HashPolicy::prefetch(data, size); };

/// Hashes the rows of the column from `first_row` on, at most `max_rows` of them, and calls `process_batch` with the
/// hashes of every batch of rows, their number and the number of the first row of the batch in the column.
template <typename HashPolicy, typename ProcessBatch>
void forEachColumnHashBatch(
    const IColumn & original_column,
    ProcessBatch && process_batch,
    size_t first_row = 0,
    size_t max_rows = std::numeric_limits<size_t>::max())
{
    /// The join matches `-0.` and `0.` as equal keys, so the Bloom filter has to hash them identically,
    /// both when inserting and when probing.
    const ColumnPtr normalized_column = replaceNegativeZeros(original_column);
    const IColumn & column = normalized_column ? *normalized_column : original_column;

    if (column.size() <= first_row || max_rows == 0)
        return;

    /// The row after the last one to hash.
    const size_t row_count = first_row + std::min(max_rows, column.size() - first_row);

    VectorWithMemoryTracking<typename HashPolicy::Hash> hashes(std::min(HASH_BATCH_SIZE, row_count - first_row));

    if (!isColumnConst(column) && column.isFixedAndContiguous())
    {
        const size_t value_size = column.sizeOfValueIfFixed();
        const std::string_view raw_data = column.getRawData();

        chassert(value_size == 0 || raw_data.size() / value_size >= row_count);

        size_t start_row = first_row;
        while (start_row < row_count)
        {
            const size_t batch_size = std::min(hashes.size(), row_count - start_row);
            const char * batch_data = raw_data.data() + start_row * value_size;
            HashPolicy::hashFixedSize(batch_data, value_size, batch_size, hashes.data());
            process_batch(hashes.data(), batch_size, start_row);
            start_row += batch_size;
        }
        return;
    }

    size_t rows_to_prefetch_ahead = 0;
    if constexpr (HashPolicyWithPrefetch<HashPolicy>)
    {
        if (HashPolicy::isWorthPrefetching(column.byteSize(), column.size()))
            rows_to_prefetch_ahead = HashPolicy::ROWS_TO_PREFETCH_AHEAD;
    }

    size_t start_row = first_row;
    while (start_row < row_count)
    {
        const size_t batch_size = std::min(hashes.size(), row_count - start_row);
        for (size_t index = 0; index < batch_size; ++index)
        {
            if constexpr (HashPolicyWithPrefetch<HashPolicy>)
            {
                const size_t row_ahead = start_row + index + rows_to_prefetch_ahead;
                if (rows_to_prefetch_ahead && row_ahead < row_count)
                {
                    const auto value_ahead = column.getDataAt(row_ahead);
                    HashPolicy::prefetch(value_ahead.data(), value_ahead.size());
                }
            }

            const auto value = column.getDataAt(start_row + index);
            hashes[index] = HashPolicy::hash(value.data(), value.size());
        }
        process_batch(hashes.data(), batch_size, start_row);
        start_row += batch_size;
    }
}

/// Whether the Bloom filter can hash the keys of the type by their elements, see `toBloomFilterKeys`: a tuple of
/// elements that have a hash of their own, possibly `Nullable`.
bool isTupleHashedByElements(const DataTypePtr & data_type)
{
    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(data_type.get());
    if (!tuple_type || tuple_type->getElements().empty())
        return false;

    return std::ranges::all_of(tuple_type->getElements(), [](const DataTypePtr & element_type)
    {
        return removeNullable(removeLowCardinality(element_type))->isValueUnambiguouslyRepresentedInContiguousMemoryRegion();
    });
}

/// The hash of a NULL element of a tuple key. It has to be the same for every NULL: the value under a NULL is arbitrary,
/// and the join matches a NULL inside a tuple to another NULL at the same position.
constexpr UInt64 NULL_TUPLE_ELEMENT_HASH = 0x9E3779B97F4A7C15ULL;

/// The hash of an element of a tuple key, see `hashTupleKeys`.
///
/// A long element is hashed by its size, its first bytes and its last bytes instead of all its bytes. Equal elements
/// still get equal hashes, so the filter never rejects a row that has a match; elements that differ only in the middle
/// get the same hash, which can only make the filter pass more rows. The filter on the tuple is built in addition to
/// the filters on the single keys, which do hash every byte, so without this a JOIN on a long `String` and another
/// key would read every long value twice on each side.
struct TupleElementHashPolicy
{
    using Hash = UInt64;

    /// Longer elements are not hashed in full.
    static constexpr size_t MAX_BYTES_HASHED_IN_FULL = 256;
    /// What is hashed of them. A column of long values does not stay in the processor cache, so the time of the hash
    /// is the time to load these bytes. The last bytes of a value and the first bytes of the next one are side by
    /// side and take two or three cache lines.
    static constexpr size_t BYTES_HASHED_AT_EACH_END = 64;

    static Hash hash(const char * data, size_t size)
    {
        if (size <= MAX_BYTES_HASHED_IN_FULL)
            return SingleHashPolicy::hash(data, size);

/// With `XXH_INLINE_ALL` (from `contrib/xxHash`) every `XXH` function is marked as unused, so any actual use triggers
/// this warning.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wused-but-marked-unused"
        /// `XXH3` takes a few nanoseconds for an input of this size, several times less than `CityHash64`.
        const UInt64 first_bytes_hash = XXH_INLINE_XXH3_64bits_withSeed(data, BYTES_HASHED_AT_EACH_END, RuntimeBloomFilterHash::seed);
        /// The size is the seed of the second hash.
        const UInt64 last_bytes_hash
            = XXH_INLINE_XXH3_64bits_withSeed(data + size - BYTES_HASHED_AT_EACH_END, BYTES_HASHED_AT_EACH_END, size);
#pragma clang diagnostic pop
        return CityHash_v1_0_2::Hash128to64(CityHash_v1_0_2::uint128(first_bytes_hash, last_bytes_hash));
    }

    static void hashFixedSize(const char * raw_data, size_t value_size, size_t row_count, Hash * out_hashes)
    {
        if (value_size <= MAX_BYTES_HASHED_IN_FULL)
        {
            SingleHashPolicy::hashFixedSize(raw_data, value_size, row_count, out_hashes);
            return;
        }

        for (size_t row = 0; row < row_count; ++row)
            out_hashes[row] = hash(raw_data + row * value_size, value_size);
    }

    /// The bytes that are hashed of long values of variable size are apart from each other by the sizes of the values,
    /// so the processor does not load them ahead by itself. Without the prefetch, the hash waits for the memory on
    /// every value.
    static constexpr size_t ROWS_TO_PREFETCH_AHEAD = 8;
    static constexpr size_t CACHE_LINE_SIZE = 64;

    static bool isWorthPrefetching(size_t column_bytes, size_t column_rows)
    {
        return column_rows && column_bytes / column_rows > MAX_BYTES_HASHED_IN_FULL;
    }

    static void prefetch(const char * data, size_t size)
    {
        if (size <= MAX_BYTES_HASHED_IN_FULL)
            return;

        const char * last_bytes = data + size - BYTES_HASHED_AT_EACH_END;
        for (size_t offset = 0; offset < BYTES_HASHED_AT_EACH_END; offset += CACHE_LINE_SIZE)
        {
            __builtin_prefetch(data + offset);
            __builtin_prefetch(last_bytes + offset);
        }
        __builtin_prefetch(data + BYTES_HASHED_AT_EACH_END - 1);
        __builtin_prefetch(last_bytes + BYTES_HASHED_AT_EACH_END - 1);
    }
};

/// The rows of an element of a tuple key: the rows of `column` from `first_row` on. The column is full, and no value
/// of it has to be replaced before it is hashed (see `replaceNegativeZeros`).
struct TupleElementRows
{
    ColumnPtr column;
    size_t first_row = 0;
};

using TupleElementsRows = VectorWithMemoryTracking<TupleElementRows>;

/// Whether the values of the column are hashed where they are: strings and numbers other than floating point ones,
/// possibly `Nullable`, in a full column.
bool isTupleElementHashedInPlace(const IColumn & column)
{
    const IColumn * values = &column;
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(values))
        values = &nullable->getNestedColumn();

    if (typeid_cast<const ColumnString *>(values))
        return true;

    return !isColumnConst(*values) && values->isFixedAndContiguous() && !WhichDataType(values->getDataType()).isFloat();
}

/// `rows` rows of an element of a tuple key from `first_row` on. A column that cannot be hashed where it is, is
/// converted, but only these rows of it: a filter that takes a block in parts must not convert the whole block
/// for every part.
TupleElementRows toTupleElementRows(const ColumnPtr & element, size_t first_row, size_t rows)
{
    if (isTupleElementHashedInPlace(*element))
        return {element, first_row};

    const ColumnPtr part = first_row == 0 && rows == element->size() ? element : element->cut(first_row, rows);
    /// The join matches `-0.` and `0.` as equal keys. `LowCardinality` is removed also inside of the element, such as
    /// in `Array(LowCardinality(UInt64))`: an array of a dictionary column has no contiguous values to hash.
    return {replaceNegativeZeros(recursiveRemoveLowCardinality(part->convertToFullIfWrapped())), 0};
}

/// The keys of a tuple whose elements all have a fixed size, as one fixed-size value per tuple: the elements side by
/// side. Equal tuples give equal values, and different tuples different ones. Returns nullptr if an element has no
/// fixed size, or if the values would be long. What is returned depends only on the type of the tuple: the elements
/// are full columns. The values are of `rows` tuples.
ColumnPtr tryPackTupleKeys(const TupleElementsRows & elements, size_t rows)
{
    size_t packed_size = 0;
    for (const auto & element : elements)
    {
        if (!element.column->isFixedAndContiguous() || element.column->sizeOfValueIfFixed() == 0)
            return nullptr;
        packed_size += element.column->sizeOfValueIfFixed();
    }

    /// Long values (of `FixedString` elements) are not copied and hashed as a whole, see `TupleElementHashPolicy`.
    if (packed_size > TupleElementHashPolicy::MAX_BYTES_HASHED_IN_FULL)
        return nullptr;

    /// Up to 8 bytes make a number, which is hashed as an integer; more bytes make a fixed string.
    const bool is_number = packed_size <= sizeof(UInt64);
    const size_t row_size = is_number ? sizeof(UInt64) : packed_size;

    MutableColumnPtr packed;
    char * packed_data = nullptr;
    if (is_number)
    {
        auto numbers = ColumnUInt64::create(rows, 0);
        packed_data = reinterpret_cast<char *>(numbers->getData().data());
        packed = std::move(numbers);
    }
    else
    {
        auto strings = ColumnFixedString::create(packed_size);
        strings->getChars().resize(rows * packed_size);
        packed_data = reinterpret_cast<char *>(strings->getChars().data());
        packed = std::move(strings);
    }

    size_t offset = 0;
    for (const auto & element : elements)
    {
        const size_t value_size = element.column->sizeOfValueIfFixed();
        const char * values = element.column->getRawData().data() + element.first_row * value_size;
        char * destination = packed_data + offset;

        const auto copy_values = [&]<typename T>()
        {
            for (size_t row = 0; row < rows; ++row)
                unalignedStore<T>(destination + row * row_size, unalignedLoad<T>(values + row * sizeof(T)));
        };

        switch (value_size)
        {
            case 1: copy_values.template operator()<UInt8>(); break;
            case 2: copy_values.template operator()<UInt16>(); break;
            case 4: copy_values.template operator()<UInt32>(); break;
            case 8: copy_values.template operator()<UInt64>(); break;
            case 16: copy_values.template operator()<UInt128>(); break;
            default:
                for (size_t row = 0; row < rows; ++row)
                    memcpy(destination + row * row_size, values + row * value_size, value_size);
        }

        offset += value_size;
    }

    return packed;
}

/// The keys of a tuple with an element of variable size or a `Nullable` one, as one 64-bit value per tuple: the hashes
/// of the elements, combined in the order of the elements. Equal tuples give equal values. The values are of `rows`
/// tuples.
ColumnPtr hashTupleKeys(const TupleElementsRows & elements, size_t rows)
{
    auto combined_hashes = ColumnUInt64::create(rows, 0);
    auto & combined = combined_hashes->getData();

    for (const auto & element : elements)
    {
        const auto * nullable_element = typeid_cast<const ColumnNullable *>(element.column.get());
        std::optional<NullMapView> null_map;
        if (nullable_element)
            null_map = nullable_element->tryGetNullMapData();
        const IColumn & element_keys = nullable_element ? nullable_element->getNestedColumn() : *element.column;

        forEachColumnHashBatch<TupleElementHashPolicy>(
            element_keys,
            [&](const UInt64 * hashes, size_t count, size_t start_row)
            {
                for (size_t index = 0; index < count; ++index)
                {
                    const size_t row = start_row + index;
                    const UInt64 element_hash = null_map && (*null_map)[row] ? NULL_TUPLE_ELEMENT_HASH : hashes[index];
                    UInt64 & tuple_hash = combined[row - element.first_row];
                    tuple_hash = CityHash_v1_0_2::Hash128to64(CityHash_v1_0_2::uint128(tuple_hash, element_hash));
                }
            },
            element.first_row,
            rows);
    }

    return combined_hashes;
}

/// The rows of a column that the Bloom filter hashes for the keys.
struct BloomFilterKeys
{
    ColumnPtr column;
    size_t first_row = 0;
    size_t rows = 0;
};

/// What the Bloom filter hashes for the keys of the rows of `values` from `first_row` on, at most `max_rows` of them:
/// these rows of the keys themselves, or, as a tuple key has no contiguous representation, a column with one
/// fixed-size value per tuple, which is calculated only for these rows. Both sides of the join get the same values
/// for equal tuples: the elements are full columns, so the values depend on the type of the tuple and on its
/// elements only.
BloomFilterKeys toBloomFilterKeys(const ColumnPtr & values, size_t first_row = 0, size_t max_rows = std::numeric_limits<size_t>::max())
{
    const size_t rows = values->size() > first_row ? std::min(max_rows, values->size() - first_row) : 0;

    if (values->getDataType() != TypeIndex::Tuple)
        return {values, first_row, rows};

    if (rows == 0)
        return {ColumnUInt64::create(), 0, 0};

    /// A tuple inside a wrapper, such as a constant one: only its rows are converted, as in `toTupleElementRows`.
    ColumnPtr tuple_holder = values;
    if (!typeid_cast<const ColumnTuple *>(values.get()))
    {
        const ColumnPtr part = first_row == 0 && rows == values->size() ? values : values->cut(first_row, rows);
        tuple_holder = part->convertToFullIfWrapped();
        first_row = 0;
    }
    const auto & tuple = assert_cast<const ColumnTuple &>(*tuple_holder);

    TupleElementsRows elements;
    elements.reserve(tuple.tupleSize());
    for (const auto & element : tuple.getColumns())
        elements.push_back(toTupleElementRows(element, first_row, rows));

    if (ColumnPtr packed = tryPackTupleKeys(elements, rows))
        return {packed, 0, rows};
    return {hashTupleKeys(elements, rows), 0, rows};
}

/// Whether the set of a filter can take the elements of a tuple key as its keys, instead of the tuple as one key.
/// The set then packs fixed-size elements into one fixed-size key instead of hashing every tuple with `SipHash`,
/// and has the same members: a NULL element is a value of the key either way. The types that the set handles
/// specially as a key stay inside the tuple.
bool canUseTupleElementsAsSetKeys(const DataTypePtr & data_type)
{
    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(data_type.get());
    if (!tuple_type || tuple_type->getElements().empty())
        return false;

    return !anyInTypeTree(*data_type, [](const IDataType & nested)
    {
        return isNothing(nested) || isObject(nested) || isVariant(nested) || isDynamic(nested);
    });
}

using DenseBitsetKeyDataTypes = TypeList<DataTypeUInt8, DataTypeUInt16, DataTypeInt8, DataTypeInt16>;

/// Calls `op` with the keys of `column`, which must be a column of `type`, and with their NULL map (null if they have none).
template <typename Op>
void visitDenseBitsetKeys(const DataTypePtr & type, const ColumnPtr & column, Op && op)
{
    const ColumnPtr full_column = column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
    const auto internals = getColumnInternals(full_column);
    const auto key_type = removeNullable(type);
    const bool visited = castTypeToEither(DenseBitsetKeyDataTypes{}, key_type.get(), [&](const auto & data_type)
    {
        const auto * typed_column = typeid_cast<const typename std::decay_t<decltype(data_type)>::ColumnType *>(internals.keys);
        if (!typed_column)
            return false;
        op(typed_column->getData(), internals.null_map);
        return true;
    });
    if (!visited)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Unexpected column {} of type {} in a dense bitset runtime filter", column->getName(), type->getName());
}

/// The bit of a key is its value as an unsigned integer of the same width.
template <typename T>
size_t denseBitsetIndex(T key)
{
    return static_cast<std::make_unsigned_t<T>>(key);
}

template <typename... Ts>
struct Overloaded : Ts...
{
    using Ts::operator()...;
};

template <typename... Ts>
Overloaded(Ts...) -> Overloaded<Ts...>;

}

static size_t countPassedStats(ColumnPtr values);

template <bool negate>
ExactSetRuntimeFilter<negate>::ExactSetRuntimeFilter(
    const DataTypePtr & filter_column_target_type_, UInt64 bytes_limit_, UInt64 exact_values_limit_)
    : filter_column_target_type(filter_column_target_type_)
    , argument_can_have_nulls(hasTypeThatCanContainNulls(filter_column_target_type_))
    , drop_null_keys(canDropNullKeys(filter_column_target_type_))
    , unpack_tuple(!negate && canUseTupleElementsAsSetKeys(filter_column_target_type_))
    , bytes_limit(bytes_limit_)
    , exact_values_limit(exact_values_limit_)
    , lookup_state(Many{std::make_shared<Set>(SizeLimits{}, -1, argument_can_have_nulls && !drop_null_keys)})
{
    ColumnsWithTypeAndName set_header;
    if (unpack_tuple)
    {
        for (const auto & element_type : assert_cast<const DataTypeTuple &>(*filter_column_target_type_).getElements())
            set_header.emplace_back(setTypeComparingBytes(element_type), String());
    }
    else
    {
        set_header.emplace_back(setTypeComparingBytes(filter_column_target_type_), String());
    }
    getExactValues().setHeader(set_header);
    getExactValues().fillSetElements(); /// Save the values, not just hashes.
}

template <bool negate>
Set & ExactSetRuntimeFilter<negate>::getExactValues()
{
    auto * many = std::get_if<Many>(&lookup_state);
    if (!many || !many->exact_values)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Runtime filter exact values are not available");
    return *many->exact_values;
}

template <bool negate>
const Set & ExactSetRuntimeFilter<negate>::getExactValues() const
{
    const auto * many = std::get_if<Many>(&lookup_state);
    if (!many || !many->exact_values)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Runtime filter exact values are not available");
    return *many->exact_values;
}

template <bool negate>
ColumnPtr ExactSetRuntimeFilter<negate>::fromSetElements(const Columns & set_elements) const
{
    if (unpack_tuple)
        return ColumnTuple::create(set_elements);
    return drop_null_keys ? makeNullable(set_elements.front()) : set_elements.front();
}

template <bool negate>
Columns ExactSetRuntimeFilter<negate>::toSetKeys(const ColumnPtr & values) const
{
    if (!unpack_tuple)
        return {values};

    const ColumnPtr full_values = values->convertToFullIfWrapped();
    return assert_cast<const ColumnTuple &>(*full_values).getColumnsCopy();
}

template <bool negate>
ColumnsWithTypeAndName ExactSetRuntimeFilter<negate>::toSetKeys(const ColumnWithTypeAndName & values) const
{
    if (!unpack_tuple)
        return {values};

    const Columns elements = toSetKeys(values.column);
    const auto & element_types = assert_cast<const DataTypeTuple &>(*values.type).getElements();
    if (elements.size() != element_types.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Runtime filter got a tuple key of {} elements with type {}",
            elements.size(),
            values.type->getName());

    ColumnsWithTypeAndName keys;
    keys.reserve(elements.size());
    for (size_t i = 0; i < elements.size(); ++i)
        keys.emplace_back(elements[i], element_types[i], String());
    return keys;
}

template <bool negate>
size_t ExactSetRuntimeFilter<negate>::insert(ColumnPtr values)
{
    if (is_finished)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to insert into runtime filter exact set after it was marked as finished");

    if (is_full)
        return 0;

    auto & set = getExactValues();

    /// The keys as the set stores them, as full columns: the set makes these conversions otherwise, and the bytes
    /// of a `LowCardinality` column would count its whole dictionary, which may have more keys than the block.
    Columns keys = toSetKeys(values);
    for (auto & key : keys)
        key = recursiveRemoveLowCardinality(key->convertToFullIfWrapped());

    /// A full positive set is dropped, while `NOT IN` filters by every key it took.
    size_t max_keys = negate ? std::numeric_limits<size_t>::max() : exact_values_limit;

    if constexpr (!negate)
    {
        /// The bytes of the set are known only after a block is inserted, so a block of long keys could put up to
        /// `exact_values_limit` of them into the set before the set is found to be full, and a full set is dropped:
        /// all these keys would be hashed and copied in vain. So the set takes no more keys of a block than the
        /// bytes it has left can hold, by the average size of a key in the block.
        const size_t rows = values->size();
        size_t block_bytes = 0;
        for (const auto & key : keys)
            block_bytes += key->byteSize();

        const size_t set_bytes = getSetBytes();
        const size_t bytes_left = bytes_limit > set_bytes ? bytes_limit - set_bytes : 0;
        if (rows && block_bytes > bytes_left)
        {
            const size_t average_key_bytes = std::max<size_t>(1, block_bytes / rows);
            max_keys = std::min<size_t>(max_keys, set.getTotalRowCount() + bytes_left / average_key_bytes);
        }
    }

    size_t rows_taken = 0;
    set.insertFromColumns(keys, max_keys, rows_taken);
    is_full = set.getTotalRowCount() > std::min<size_t>(max_keys, exact_values_limit) || getSetBytes() > bytes_limit;
    return rows_taken;
}

template <bool negate>
size_t ExactSetRuntimeFilter<negate>::getSetBytes() const
{
    const auto & set = getExactValues();
    if (bound_key_bytes)
        return set.getSetElementsBytes();

    /// The hash table of a set with a key per element of a tuple can hold the hashes of the keys instead of the keys.
    /// Long keys take no room in such a table, but they do in the elements that the set keeps.
    if (unpack_tuple)
        return std::max(set.getTotalByteCount(), set.getSetElementsBytes());

    return set.getTotalByteCount();
}

template <bool negate>
void ExactSetRuntimeFilter<negate>::finishInsert()
{
    if (is_finished)
        return;

    auto & set = getExactValues();
    set.finishInsert();
    is_finished = true;

    /// If the set is empty just return a constant false column.
    if (set.getTotalRowCount() == 0)
    {
        lookup_state = Empty{fromSetElements(set.getSetElements())};
        return;
    }

    /// If only one element is in the set then use `equals` instead of set lookup.
    /// If the argument is `Nullable`, use `Set` because it can handle `NULL` values.
    /// If `equals` can disagree with the hash table, use `Set`: this filter must not reject a row the join matches.
    /// If the set has one key per element of a tuple, use `Set` as well: it compares the packed elements at once.
    if (set.getTotalRowCount() == 1 && !unpack_tuple && !argument_can_have_nulls
        && !equalsCanDisagreeWithHashTable(*filter_column_target_type))
    {
        lookup_state = Single{set.getSetElements().front()};
        return;
    }

    /// Keep the set-backed state for normal set lookups.
}

template <bool negate>
void ExactSetRuntimeFilter<negate>::finishInsert(RuntimeFilterEvaluationState & evaluation_state)
{
    finishInsert();

    if constexpr (!negate)
    {
        if (isFull())
        {
            /// Some keys were dropped so we cannot filter by a partial set of keys.
            evaluation_state.markKeySetDropped();
            releaseExactValues();
        }
    }
}

template <bool negate>
ColumnPtr ExactSetRuntimeFilter<negate>::find(const ColumnWithTypeAndName & values, std::optional<size_t> & /*rows_passed*/) const
{
    if (!is_finished)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Runtime filter set is not ready for lookups");

    return std::visit(
        Overloaded{
            [&](const Empty &) -> ColumnPtr { return DataTypeUInt8().createColumnConst(values.column->size(), negate); },
            [&](const Single & single) -> ColumnPtr
            {
                /// If only one element is in the set then use `equals` instead of set lookup.
                /// Use the column directly from `Set` to avoid lossy `Field` roundtrip.
                ColumnPtr const_column = ColumnConst::create(single.column, values.column->size());
                ColumnsWithTypeAndName arguments = {values, ColumnWithTypeAndName(const_column, values.type, String())};
                auto single_element_equals_function
                    = FunctionFactory::instance().get(negate ? "notEquals" : "equals", nullptr)->build(arguments);
                return single_element_equals_function->execute(
                    arguments, single_element_equals_function->getResultType(), values.column->size(), /* dry_run = */ false);
            },
            [&](const Many & many) -> ColumnPtr
            {
                if (!many.exact_values)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Runtime filter exact values are not available");

                return many.exact_values->execute(toSetKeys(values), negate);
            },
        },
        lookup_state);
}

template <bool negate>
ColumnPtr ExactSetRuntimeFilter<negate>::getValuesColumn() const
{
    return std::visit(
        Overloaded{
            [](const Empty & empty) -> ColumnPtr { return empty.column; },
            [](const Single & single) -> ColumnPtr { return single.column; },
            [this](const Many & many) -> ColumnPtr
            {
                if (!many.exact_values)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Runtime filter exact values are not available");

                many.exact_values->finishInsert();
                return fromSetElements(many.exact_values->getSetElements());
            },
        },
        lookup_state);
}

template <bool negate>
void ExactSetRuntimeFilter<negate>::releaseExactValues()
{
    if (auto * many = std::get_if<Many>(&lookup_state))
        many->exact_values.reset();
}

template <bool negate>
ColumnPtr ExactSetRuntimeFilter<negate>::getRecordedKeyValues() const
{
    if constexpr (negate)
        return nullptr;
    if (is_full || !is_finished)
        return nullptr;
    return getValuesColumn();
}

template <bool negate>
void ExactSetRuntimeFilter<negate>::mergeFrom(const ExactSetRuntimeFilter & source)
{
    insert(source.getValuesColumn());

    /// A full set did not take all the keys it was given, so the merged set did not either. The keys that the source
    /// took do not make this set full by themselves: a positive set stops in the middle of a block by the bytes it has
    /// left for the keys of that block, see `insert`, so it can be full with few short keys.
    if (source.is_full)
        is_full = true;
}

template <bool negate>
RuntimeFilterDescription ExactSetRuntimeFilter<negate>::describe() const
{
    RuntimeFilterDescription description;

    /// `finishInsert` released the keys of a positive filter that overflowed.
    if (is_full && !negate)
    {
        description.kind = RuntimeFilterKind::Disabled;
        description.disabled_reason = RuntimeFilterDisabledReason::ExactSetOverflow;
        return description;
    }

    std::visit(
        Overloaded{
            [&](const Empty &)
            {
                description.kind = RuntimeFilterKind::Empty;
                description.keys = 0;
            },
            [&](const Single &)
            {
                description.kind = RuntimeFilterKind::SingleValue;
                description.keys = 1;
            },
            [&](const Many &)
            {
                const auto & set = getExactValues();
                description.kind = is_full ? RuntimeFilterKind::PartialExactSet : RuntimeFilterKind::ExactSet;
                description.keys = set.getTotalRowCount();
                description.bytes = set.getTotalByteCount();
            },
        },
        lookup_state);

    return description;
}

bool ApproximateSetRuntimeFilter::isDataTypeSupported(const DataTypePtr & data_type)
{
    /// A `Nullable` key is hashed by its nested value, see `getColumnInternals`.
    /// `LowCardinality` is stripped first because it reports a contiguous value unconditionally.
    /// A tuple, which is the key of a filter on several join keys, is hashed by its elements.
    const auto without_low_cardinality = removeLowCardinality(data_type);
    const auto key_type = removeNullable(without_low_cardinality);
    return key_type->isValueUnambiguouslyRepresentedInContiguousMemoryRegion() || isTupleHashedByElements(data_type);
}

ApproximateSetRuntimeFilter::ApproximateSetRuntimeFilter(UInt64 bytes_limit_, UInt64 bloom_filter_hash_functions_, Layout layout)
    : bloom_filter(
          layout == Layout::SplitBlock
              ? decltype(bloom_filter)(std::in_place_type<SplitBlockBloomFilter>, bytes_limit_)
              : decltype(bloom_filter)(
                    std::in_place_type<BloomFilter>, bytes_limit_, bloom_filter_hash_functions_, CLASSIC_BLOOM_FILTER_SEED))
{
}

void ApproximateSetRuntimeFilter::insert(ColumnPtr values, size_t first_row, size_t max_rows)
{
    insertIntoBloomFilter(values, first_row, max_rows);
}

void ApproximateSetRuntimeFilter::insertIntoBloomFilter(const ColumnPtr & values, size_t first_row, size_t max_rows)
{
    const BloomFilterKeys bloom_filter_keys = toBloomFilterKeys(values, first_row, max_rows);
    const auto keys = getColumnInternals(bloom_filter_keys.column);
    std::visit(
        Overloaded{
            [&](SplitBlockBloomFilter & filter)
            {
                forEachColumnHashBatch<SingleHashPolicy>(
                    *keys.keys,
                    [&](UInt64 * hashes, size_t count, size_t start_row)
                    {
                        const size_t kept = keepHashesOfNonNullRows(hashes, count, start_row, keys.null_map);
                        filter.insertHashes(hashes, kept);
                    },
                    bloom_filter_keys.first_row,
                    bloom_filter_keys.rows);
            },
            [&](BloomFilter & filter)
            {
                forEachColumnHashBatch<HashPairPolicy>(
                    *keys.keys,
                    [&](BloomFilterHashPair * hash_pairs, size_t count, size_t start_row)
                    {
                        const size_t kept = keepHashesOfNonNullRows(hash_pairs, count, start_row, keys.null_map);
                        filter.addHashPairs(hash_pairs, kept);
                    },
                    bloom_filter_keys.first_row,
                    bloom_filter_keys.rows);
            },
        },
        bloom_filter);
}

ApproximateSetRuntimeFilter::KeyHashes ApproximateSetRuntimeFilter::hashKeys(const ColumnPtr & values, Layout layout)
{
    KeyHashes result;
    result.layout = layout;
    const BloomFilterKeys bloom_filter_keys = toBloomFilterKeys(values);
    const auto keys = getColumnInternals(bloom_filter_keys.column);
    if (layout == Layout::SplitBlock)
    {
        result.hashes.reserve(bloom_filter_keys.rows);
        forEachColumnHashBatch<SingleHashPolicy>(
            *keys.keys,
            [&](UInt64 * hashes, size_t count, size_t start_row)
            {
                const size_t kept = keepHashesOfNonNullRows(hashes, count, start_row, keys.null_map);
                result.hashes.insert(hashes, hashes + kept);
            },
            bloom_filter_keys.first_row,
            bloom_filter_keys.rows);
    }
    else
    {
        result.hash_pairs.reserve(bloom_filter_keys.rows);
        forEachColumnHashBatch<HashPairPolicy>(
            *keys.keys,
            [&](BloomFilterHashPair * hash_pairs, size_t count, size_t start_row)
            {
                const size_t kept = keepHashesOfNonNullRows(hash_pairs, count, start_row, keys.null_map);
                result.hash_pairs.insert(hash_pairs, hash_pairs + kept);
            },
            bloom_filter_keys.first_row,
            bloom_filter_keys.rows);
    }
    return result;
}

ApproximateSetRuntimeFilter::Layout ApproximateSetRuntimeFilter::getLayout() const
{
    return std::holds_alternative<SplitBlockBloomFilter>(bloom_filter) ? Layout::SplitBlock : Layout::Classic;
}

void ApproximateSetRuntimeFilter::insertHashes(const KeyHashes & key_hashes)
{
    if (key_hashes.layout != getLayout())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The hashes of the keys are for a Bloom filter of another layout");
    std::visit(
        Overloaded{
            [&](SplitBlockBloomFilter & filter) { filter.insertHashes(key_hashes.hashes.data(), key_hashes.hashes.size()); },
            [&](BloomFilter & filter) { filter.addHashPairs(key_hashes.hash_pairs.data(), key_hashes.hash_pairs.size()); },
        },
        bloom_filter);
}

ColumnPtr ApproximateSetRuntimeFilter::find(const ColumnWithTypeAndName & values, std::optional<size_t> & rows_passed) const
{
    const auto keys = getColumnInternals(toBloomFilterKeys(values.column).column);
    auto dst = ColumnVector<UInt8>::create();
    auto & dst_data = dst->getData();
    dst_data.resize(values.column->size());

    /// The probe counts the matches while filling the mask; report that count through
    /// `rows_passed` so the caller does not rescan the mask to collect stats.
    size_t found_count = 0;
    std::visit(
        Overloaded{
            [&](const SplitBlockBloomFilter & filter)
            {
                forEachColumnHashBatch<SingleHashPolicy>(
                    *keys.keys,
                    [&](const UInt64 * hashes, size_t count, size_t start_row)
                    { found_count += filter.findHashes(hashes, count, dst_data.data() + start_row); });
            },
            [&](const BloomFilter & filter)
            {
                forEachColumnHashBatch<HashPairPolicy>(
                    *keys.keys,
                    [&](const BloomFilterHashPair * hash_pairs, size_t count, size_t start_row)
                    { found_count += filter.findHashPairs(hash_pairs, count, dst_data.data() + start_row); });
            },
        },
        bloom_filter);

    found_count -= rejectNullRows(dst_data.data(), keys.null_map);

    rows_passed = found_count;
    return dst;
}

void ApproximateSetRuntimeFilter::mergeFrom(const ApproximateSetRuntimeFilter & source)
{
    std::visit(
        Overloaded{
            [](SplitBlockBloomFilter & destination, const SplitBlockBloomFilter & source_filter) { destination.mergeFrom(source_filter); },
            [](BloomFilter & destination, const BloomFilter & source_filter) { mergeBloomFilters(destination, source_filter); },
            /// Unreachable: the partials of one filter are either all transported or all local.
            [](auto &, const auto &)
            { throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot merge runtime Bloom filters of different layouts"); },
        },
        bloom_filter,
        source.bloom_filter);
}

using BloomFilterBitCounts = ApproximateSetRuntimeFilter::BitCounts;

static BloomFilterBitCounts countBloomFilterBits(const BloomFilter & bloom_filter)
{
    const auto & raw_filter_words = bloom_filter.getFilter();
    const size_t total_bits = raw_filter_words.size() * sizeof(raw_filter_words[0]) * 8;
    size_t set_bits = 0;
    for (auto word : raw_filter_words)
        set_bits += std::popcount(word);
    return {set_bits, total_bits};
}

static BloomFilterBitCounts countBloomFilterBits(const SplitBlockBloomFilter & bloom_filter)
{
    return {bloom_filter.countSetBits(), bloom_filter.getFilterSizeBytes() * 8};
}

static BloomFilterBitCounts countBloomFilterBits(const std::variant<SplitBlockBloomFilter, BloomFilter> & bloom_filter)
{
    return std::visit([](const auto & filter) { return countBloomFilterBits(filter); }, bloom_filter);
}

ApproximateSetRuntimeFilter::BitCounts ApproximateSetRuntimeFilter::countBits() const
{
    return countBloomFilterBits(bloom_filter);
}

bool ApproximateSetRuntimeFilter::isWorthUsing(Float64 max_ratio_of_set_bits_in_bloom_filter) const
{
    /// If too many bits are set then it is likely that the filter will not filter out much.
    return !countBits().exceed(max_ratio_of_set_bits_in_bloom_filter);
}

RuntimeFilterDescription ApproximateSetRuntimeFilter::describe() const
{
    const auto [set_bits, total_bits] = countBloomFilterBits(bloom_filter);

    RuntimeFilterDescription description;
    description.kind = RuntimeFilterKind::BloomFilter;
    description.bytes = std::visit([](const auto & filter) -> UInt64 { return filter.getFilterSizeBytes(); }, bloom_filter);
    if (total_bits != 0)
        description.set_bits_ratio = static_cast<Float64>(set_bits) / static_cast<Float64>(total_bits);
    return description;
}

void ApproximateSetRuntimeFilter::serialize(WriteBuffer & out) const
{
    /// Unreachable: a transported partial keeps the classic layout, see `AdaptiveSetRuntimeFilter::boundExactSetByKeyBytes`.
    const auto * classic_filter = std::get_if<BloomFilter>(&bloom_filter);
    if (!classic_filter)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to serialize a runtime filter with a split block Bloom filter");

    writeVarUInt(classic_filter->getFilterSizeBytes(), out);
    writeVarUInt(classic_filter->getHashes(), out);
    writeVarUInt(classic_filter->getSeed(), out);
    const auto & words = classic_filter->getFilter();
    out.write(reinterpret_cast<const char *>(words.data()), words.size() * sizeof(words[0]));
}

ApproximateSetRuntimeFilter ApproximateSetRuntimeFilter::deserialize(ReadBuffer & in, const RuntimeFilterGeometry & geometry)
{
    UInt64 size_bytes{};
    UInt64 hash_functions{};
    UInt64 seed{};
    readVarUInt(size_bytes, in);
    readVarUInt(hash_functions, in);
    readVarUInt(seed, in);
    /// The bloom size comes from `bloom_filter_bytes`, never from the exact-phase byte bound: the
    /// sender may have been allowed a bigger exact set than the plain settings geometry, but every
    /// receiver of the same exchange has to allocate the same bits or the merged bits are garbage.
    if (size_bytes != geometry.bloom_filter_bytes || hash_functions != geometry.bloom_filter_hash_functions
        || seed != CLASSIC_BLOOM_FILTER_SEED)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Runtime filter bloom parameters ({}, {}, {}) do not match the expected ({}, {}, {})",
            size_bytes,
            hash_functions,
            seed,
            geometry.bloom_filter_bytes,
            geometry.bloom_filter_hash_functions,
            CLASSIC_BLOOM_FILTER_SEED);

    ApproximateSetRuntimeFilter filter(size_bytes, hash_functions, Layout::Classic);
    auto & words = std::get<BloomFilter>(filter.bloom_filter).getFilter();
    in.readStrict(reinterpret_cast<char *>(words.data()), words.size() * sizeof(words[0]));
    return filter;
}

bool DenseBitsetRuntimeFilter::isDataTypeSupported(const DataTypePtr & data_type)
{
    /// A `Nullable` key keeps the bits of its non-NULL values, see `getColumnInternals`.
    const auto key_type = removeNullable(data_type);
    return castTypeToEither(DenseBitsetKeyDataTypes{}, key_type.get(), [](const auto &) { return true; });
}

DenseBitsetRuntimeFilter::DenseBitsetRuntimeFilter(const DataTypePtr & filter_column_target_type_)
    : filter_column_target_type(filter_column_target_type_)
{
    chassert(isDataTypeSupported(filter_column_target_type));
    const auto key_type = removeNullable(filter_column_target_type);
    words.assign((1ULL << (8 * key_type->getSizeOfValueInMemory())) / 64, 0);
}

void DenseBitsetRuntimeFilter::insert(const ColumnPtr & values, size_t first_row)
{
    visitDenseBitsetKeys(filter_column_target_type, values, [&](const auto & keys, const std::optional<NullMapView> & null_map)
    {
        for (size_t row = first_row; row < keys.size(); ++row)
        {
            if (null_map && (*null_map)[row])
                continue;
            const size_t index = denseBitsetIndex(keys[row]);
            words[index / 64] |= 1ULL << (index % 64);
        }
    });
}

void DenseBitsetRuntimeFilter::mergeFrom(const DenseBitsetRuntimeFilter & source)
{
    chassert(words.size() == source.words.size());
    for (size_t i = 0; i < words.size(); ++i)
        words[i] |= source.words[i];
}

ColumnPtr DenseBitsetRuntimeFilter::find(const ColumnWithTypeAndName & values, std::optional<size_t> & rows_passed) const
{
    auto result = ColumnUInt8::create(values.column->size());
    auto & result_data = result->getData();
    size_t passed = 0;
    visitDenseBitsetKeys(filter_column_target_type, values.column, [&](const auto & keys, const std::optional<NullMapView> & null_map)
    {
        for (size_t row = 0; row < keys.size(); ++row)
        {
            const size_t index = denseBitsetIndex(keys[row]);
            /// A NULL key never matches, whatever the bit of the default value under it says.
            const UInt8 found = ((words[index / 64] >> (index % 64)) & 1) & !(null_map && (*null_map)[row]);
            result_data[row] = found;
            passed += found;
        }
    });
    rows_passed = passed;
    return result;
}

ColumnPtr DenseBitsetRuntimeFilter::getValuesColumn() const
{
    ColumnPtr result;
    const auto key_type = removeNullable(filter_column_target_type);
    castTypeToEither(DenseBitsetKeyDataTypes{}, key_type.get(), [&](const auto & data_type)
    {
        using DataType = std::decay_t<decltype(data_type)>;
        auto keys = DataType::ColumnType::create();
        for (size_t word_index = 0; word_index < words.size(); ++word_index)
            for (UInt64 word = words[word_index]; word != 0; word &= word - 1)
                keys->insertValue(static_cast<typename DataType::FieldType>(word_index * 64 + std::countr_zero(word)));
        result = std::move(keys);
        return true;
    });
    /// The values have the type of the filter, as the exact set that a merge builds from them expects.
    if (filter_column_target_type->isNullable())
        result = makeNullable(result);
    return result;
}

RuntimeFilterDescription DenseBitsetRuntimeFilter::describe() const
{
    UInt64 set_bits = 0;
    for (const auto word : words)
        set_bits += std::popcount(word);

    RuntimeFilterDescription description;
    description.kind = RuntimeFilterKind::DenseBitset;
    /// One bit per key value, so the set bits are the distinct keys.
    description.keys = set_bits;
    description.bytes = words.size() * sizeof(words[0]);
    return description;
}

RuntimeBloomFilterSaturation::RuntimeBloomFilterSaturation(size_t filters_)
    : filters(std::max<size_t>(1, filters_))
{
}

std::optional<size_t> RuntimeBloomFilterSaturation::add(
    const ApproximateSetRuntimeFilter & partial, Float64 max_ratio_of_set_bits, UInt64 bits_set_per_key, size_t rows_since_last_add)
{
    std::lock_guard lock(mutex);
    if (reached.load(std::memory_order_relaxed))
        return std::nullopt;

    if (bits)
        bits->mergeFrom(partial);
    else
        bits.emplace(partial);

    /// The same condition as in `ApproximateSetRuntimeFilter::isWorthUsing`: the merged filter has all these bits, so
    /// `AdaptiveSetRuntimeFilter::checkApproximateFilterWorthiness` would drop it as well.
    const auto counts = bits->countBits();
    if (counts.exceed(max_ratio_of_set_bits))
    {
        /// Nothing is added from now on.
        bits.reset();
        reached.store(true, std::memory_order_relaxed);
        ProfileEvents::increment(ProfileEvents::RuntimeFilterBloomFilterBuildsStopped);
        return std::nullopt;
    }

    if (max_ratio_of_set_bits >= 1 || counts.total_bits == 0 || bits_set_per_key == 0)
        return std::numeric_limits<size_t>::max();

    /// A filter of `m` bits where every key sets `k` of them has the share `r` of its bits set by about
    /// `-m / k * ln(1 - r)` different keys.
    const auto keys_by_ratio_of_set_bits = [&](Float64 ratio)
    {
        return -static_cast<Float64>(counts.total_bits) / static_cast<Float64>(bits_set_per_key) * std::log1p(-ratio);
    };

    const Float64 keys_before = keys;
    keys = keys_by_ratio_of_set_bits(static_cast<Float64>(counts.set_bits) / static_cast<Float64>(counts.total_bits));
    const Float64 keys_until_reached = std::max(0.0, keys_by_ratio_of_set_bits(max_ratio_of_set_bits) - keys);

    /// The keys that the bits got from `partial` now are the keys of its `rows_since_last_add` rows that neither it
    /// nor another filter had added before. The keys that it had when it left the exact set are among them the first
    /// time, so they may be more than the rows.
    const Float64 new_keys = std::max(1.0, keys - keys_before);
    const Float64 rows_per_new_key = std::max(1.0, static_cast<Float64>(rows_since_last_add) / new_keys);

    return static_cast<size_t>(
        std::min(MAX_ROWS_UNTIL_SATURATION_CHECK, keys_until_reached / static_cast<Float64>(filters) * rows_per_new_key));
}

bool AdaptiveSetRuntimeFilter::isDataTypeSupported(const DataTypePtr & data_type)
{
    return ApproximateSetRuntimeFilter::isDataTypeSupported(data_type);
}

AdaptiveSetRuntimeFilter::AdaptiveSetRuntimeFilter(
    const DataTypePtr & filter_column_target_type_,
    const RuntimeFilterGeometry & geometry_,
    std::optional<UInt64> distinct_keys_hint_,
    bool distinct_keys_hint_matches_filter_key_)
    : filter_column_target_type(filter_column_target_type_)
    , bloom_filter_bytes(geometry_.bloom_filter_bytes)
    , bloom_filter_hash_functions(geometry_.bloom_filter_hash_functions)
    , max_ratio_of_set_bits_in_bloom_filter(geometry_.max_ratio_of_set_bits_in_bloom_filter)
    , distinct_keys_hint(distinct_keys_hint_)
    , distinct_keys_hint_matches_filter_key(distinct_keys_hint_matches_filter_key_)
    , key_range(filter_column_target_type_, /*positive_filter_=*/true)
    , filter(std::in_place_type<ExactFilter>, filter_column_target_type_, geometry_.exact_bytes_limit, geometry_.exact_values_limit)
{
}

void AdaptiveSetRuntimeFilter::boundExactSetByKeyBytes()
{
    dense_bitset_allowed = false;
    split_block_bloom_allowed = false;
    if (auto * exact_filter = std::get_if<ExactFilter>(&filter))
        exact_filter->boundKeyBytes();
}

void AdaptiveSetRuntimeFilter::boundBloomFilterBuild(RuntimeBloomFilterSaturationPtr saturation)
{
    bloom_filter_growth_allowed = false;
    bloom_filter_saturation = std::move(saturation);
    rows_between_saturation_checks = minRowsBetweenSaturationChecks(bloom_filter_bytes);
    rows_since_saturation_check = 0;
}

void AdaptiveSetRuntimeFilter::insert(ColumnPtr values)
{
    if (state_serialized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to insert into runtime filter after its state was serialized");

    key_range.insert(*values);
    if (bloom_filter_saturation)
        insertUntilBloomFilterSaturated(values);
    else
        insert(std::move(values), filter);
}

void AdaptiveSetRuntimeFilter::insertUntilBloomFilterSaturated(const ColumnPtr & values)
{
    const size_t min_rows_between_saturation_checks = minRowsBetweenSaturationChecks(bloom_filter_bytes);
    const size_t max_rows_between_saturation_checks = min_rows_between_saturation_checks * MAX_SLOWDOWN_OF_SATURATION_CHECKS;

    const size_t rows = values->size();
    size_t first_row = 0;

    /// The exact set takes the keys of a whole block, and stops by itself when it is full. The Bloom filter that
    /// replaces it gets the rest of the rows below, by the rule of the checks.
    if (auto * exact_filter = std::get_if<ExactFilter>(&filter); exact_filter && !bloom_filter_saturation->isReached())
    {
        /// A full exact set here means that the switch from it threw, see `insert`.
        if (!exact_filter->isFull())
            first_row = exact_filter->insert(values);
        if (exact_filter->isFull())
            switchFromExactFilter(filter);
    }

    while (first_row < rows)
    {
        if (std::holds_alternative<KeySetDropped>(filter))
            return;

        /// The filters of the other streams are saturated already, and this one is going to be merged with them.
        if (bloom_filter_saturation->isReached())
        {
            dropKeySet(filter, RuntimeFilterDisabledReason::BloomFilterSaturated);
            return;
        }

        /// It is exact, and its size does not depend on the keys.
        if (auto * bitset_filter = std::get_if<DenseBitsetRuntimeFilter>(&filter))
        {
            bitset_filter->insert(values, first_row);
            return;
        }

        auto & approximate_filter = std::get<ApproximateSetRuntimeFilter>(filter);

        /// The check is due after `rows_until_check` rows. The rest of a block is taken at once if it does not go
        /// far beyond that, and otherwise only the rows until the check are: a block of millions of rows, such as
        /// one of a `Memory` table, must not be hashed to the end before the first check. The rows of a part are
        /// hashed where they are: a copy of them would cost more than the hashes when the keys are long.
        const size_t rows_until_check = rows_between_saturation_checks - rows_since_saturation_check;
        const size_t max_rows_past_check
            = std::max(min_rows_between_saturation_checks, rows_between_saturation_checks / MAX_SHARE_OF_ROWS_PAST_SATURATION_CHECK);
        size_t part_rows = rows - first_row;
        if (part_rows > rows_until_check + max_rows_past_check)
            part_rows = rows_until_check;

        approximate_filter.insert(values, first_row, part_rows);
        first_row += part_rows;

        rows_since_saturation_check += part_rows;
        if (rows_since_saturation_check < rows_between_saturation_checks)
            continue;

        const auto rows_until_next_check = bloom_filter_saturation->add(
            approximate_filter, maxRatioOfSetBits(), bitsSetPerKey(), rows_since_saturation_check);
        if (!rows_until_next_check)
        {
            dropKeySet(filter, RuntimeFilterDisabledReason::BloomFilterSaturated);
            return;
        }

        rows_between_saturation_checks
            = std::clamp(*rows_until_next_check, min_rows_between_saturation_checks, max_rows_between_saturation_checks);
        rows_since_saturation_check = 0;
    }
}

void AdaptiveSetRuntimeFilter::insert(ColumnPtr values, Filter & filter_)
{
    /// A full exact set means the switch from it threw and the caller went on inserting. It holds the keys it took, so retry.
    if (const auto * exact_filter = std::get_if<ExactFilter>(&filter_); exact_filter && exact_filter->isFull())
        switchFromExactFilter(filter_);

    if (std::holds_alternative<KeySetDropped>(filter_))
        return;

    if (auto * approximate_filter = std::get_if<ApproximateSetRuntimeFilter>(&filter_))
    {
        approximate_filter->insert(std::move(values));
        return;
    }

    if (auto * bitset_filter = std::get_if<DenseBitsetRuntimeFilter>(&filter_))
    {
        bitset_filter->insert(values);
        return;
    }

    auto * exact_filter = std::get_if<ExactFilter>(&filter_);
    if (!exact_filter || exact_filter->isFull())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected state of AdaptiveSetRuntimeFilter");

    const size_t rows_taken = exact_filter->insert(values);

    if (exact_filter->isFull())
        switchFromExactFilter(filter_, values, rows_taken);
}

void AdaptiveSetRuntimeFilter::switchFromExactFilter(Filter & filter_, const ColumnPtr & block, size_t first_row)
{
    if (dense_bitset_allowed && DenseBitsetRuntimeFilter::isDataTypeSupported(filter_column_target_type))
        switchToDenseBitset(filter_, block, first_row);
    else
        switchToApproximateFilter(filter_, block, first_row);
}

void AdaptiveSetRuntimeFilter::switchToDenseBitset(Filter & filter_, const ColumnPtr & block, size_t first_row)
{
    DenseBitsetRuntimeFilter bitset_filter(filter_column_target_type);
    bitset_filter.insert(std::get<ExactFilter>(filter_).getValuesColumn());
    if (block)
        bitset_filter.insert(block, first_row);
    filter_.emplace<DenseBitsetRuntimeFilter>(std::move(bitset_filter));
    ProfileEvents::increment(ProfileEvents::RuntimeFilterDenseBitsetsBuilt);
}

void AdaptiveSetRuntimeFilter::finishInsert(RuntimeFilterEvaluationState & evaluation_state)
{
    std::visit(
        Overloaded{
            [](ExactFilter & exact_filter) { exact_filter.finishInsert(); },
            [](DenseBitsetRuntimeFilter &) {},
            [&](ApproximateSetRuntimeFilter & approximate_filter)
            { checkApproximateFilterWorthiness(evaluation_state, approximate_filter); },
            [&](KeySetDropped &) { evaluation_state.markKeySetDropped(); },
        },
        filter);
}

RuntimeFilterDescription AdaptiveSetRuntimeFilter::describe() const
{
    return std::visit(
        Overloaded{
            [](const ExactFilter & exact_filter) { return exact_filter.describe(); },
            [](const DenseBitsetRuntimeFilter & bitset_filter) { return bitset_filter.describe(); },
            [](const ApproximateSetRuntimeFilter & approximate_filter) { return approximate_filter.describe(); },
            [](const KeySetDropped & dropped)
            {
                RuntimeFilterDescription description;
                description.kind = RuntimeFilterKind::Disabled;
                description.disabled_reason = dropped.reason;
                return description;
            },
        },
        filter);
}

/// `values` is a `UInt8` mask or a constant.
static size_t countPassedStats(ColumnPtr values)
{
    if (const auto * column_const = typeid_cast<const ColumnConst *>(values.get()))
    {
        const bool all_true = column_const->getValue<UInt8>();
        return all_true ? values->size() : 0;
    }
    return countBytesInFilter(assert_cast<const ColumnUInt8 &>(*values).getData());
}

ColumnPtr AdaptiveSetRuntimeFilter::find(const ColumnWithTypeAndName & values, std::optional<size_t> & rows_passed) const
{
    return std::visit(
        Overloaded{
            [&](const ExactFilter & exact_filter) -> ColumnPtr { return exact_filter.find(values, rows_passed); },
            [&](const DenseBitsetRuntimeFilter & bitset_filter) -> ColumnPtr { return bitset_filter.find(values, rows_passed); },
            [&](const ApproximateSetRuntimeFilter & approximate_filter) -> ColumnPtr
            { return approximate_filter.find(values, rows_passed); },
            [&](const KeySetDropped &) -> ColumnPtr
            {
                rows_passed = values.column->size();
                return DataTypeUInt8().createColumnConst(values.column->size(), true);
            },
        },
        filter);
}

bool AdaptiveSetRuntimeFilter::waitsForJoinBloomFilter() const
{
    const auto * dropped = std::get_if<KeySetDropped>(&filter);
    return dropped && dropped->reason == RuntimeFilterDisabledReason::LeftToJoinBloomFilter;
}

ColumnPtr AdaptiveSetRuntimeFilter::getRecordedKeyValues() const
{
    if (const auto * exact_filter = std::get_if<ExactFilter>(&filter))
        return exact_filter->getRecordedKeyValues();
    return nullptr;
}

void AdaptiveSetRuntimeFilter::mergeFrom(const AdaptiveSetRuntimeFilter & source)
{
    if (state_serialized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to merge into runtime filter after its state was serialized");

    /// An empty destination stream must inherit `leave_bloom_filter_to_join` before merging keys that may overflow its exact set.
    leave_bloom_filter_to_join |= source.leave_bloom_filter_to_join;

    /// Without a range from the source, the merged range would miss its keys.
    if (source.key_range.isEnabled())
        key_range.mergeFrom(source.key_range);
    else
        key_range.disable();

    std::visit(
        Overloaded{
            [&](const ExactFilter & source_exact_filter)
            {
                /// The hashes are for the layout of the Bloom filter that this filter switches to, see `prepareForMerge`.
                auto * approximate_filter = std::get_if<ApproximateSetRuntimeFilter>(&filter);
                if (approximate_filter && source.key_hashes_for_merge && source.key_hashes_for_merge->layout == approximate_filter->getLayout())
                    approximate_filter->insertHashes(*source.key_hashes_for_merge);
                else
                    insert(source_exact_filter.getValuesColumn(), filter);
            },
            [&](const DenseBitsetRuntimeFilter & source_bitset_filter)
            {
                if (auto * bitset_filter = std::get_if<DenseBitsetRuntimeFilter>(&filter))
                    bitset_filter->mergeFrom(source_bitset_filter);
                else
                    insert(source_bitset_filter.getValuesColumn(), filter);
            },
            [&](const ApproximateSetRuntimeFilter & source_approximate_filter)
            {
                if (auto * destination_approximate_filter = switchToApproximateFilter(filter))
                    destination_approximate_filter->mergeFrom(source_approximate_filter);
            },
            [&](const KeySetDropped & dropped) { dropKeySet(filter, dropped.reason); },
        },
        source.filter);
}

void AdaptiveSetRuntimeFilter::prepareForMerge()
{
    /// A filter that leaves its Bloom filter to the join drops the keys instead of switching to a Bloom filter.
    const auto * exact_filter = std::get_if<ExactFilter>(&filter);
    if (!exact_filter || leave_bloom_filter_to_join || key_hashes_for_merge)
        return;

    /// The same layout as `switchToApproximateFilter` chooses: the filters that are merged have the same settings.
    const auto layout
        = split_block_bloom_allowed ? ApproximateSetRuntimeFilter::Layout::SplitBlock : ApproximateSetRuntimeFilter::Layout::Classic;
    key_hashes_for_merge = ApproximateSetRuntimeFilter::hashKeys(exact_filter->getValuesColumn(), layout);
}

void AdaptiveSetRuntimeFilter::dropKeySet(Filter & filter_, RuntimeFilterDisabledReason reason)
{
    filter_.emplace<KeySetDropped>(reason);
}

ApproximateSetRuntimeFilter * AdaptiveSetRuntimeFilter::switchToApproximateFilter(Filter & filter_, const ColumnPtr & block, size_t first_row)
{
    if (auto * approximate_filter = std::get_if<ApproximateSetRuntimeFilter>(&filter_))
        return approximate_filter;
    if (std::holds_alternative<KeySetDropped>(filter_))
        return nullptr;

    if (leave_bloom_filter_to_join)
    {
        ProfileEvents::increment(ProfileEvents::RuntimeFiltersLeftToJoinBloomFilter);
        dropKeySet(filter_, RuntimeFilterDisabledReason::LeftToJoinBloomFilter);
        return nullptr;
    }

    ColumnPtr values;
    if (const auto * exact_filter = std::get_if<ExactFilter>(&filter_))
        values = exact_filter->getValuesColumn();
    else if (const auto * bitset_filter = std::get_if<DenseBitsetRuntimeFilter>(&filter_))
        values = bitset_filter->getValuesColumn();
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected state of AdaptiveSetRuntimeFilter");

    /// Only a filter that stays in one pipeline grows its bloom from statistics. A transported
    /// partial carries no hint: its bloom must match the plan geometry on every receiver and must
    /// not cost more on the wire than the settings-sized bloom.
    UInt64 grown_bloom_filter_bytes = bloom_filter_bytes;
    const auto layout
        = split_block_bloom_allowed ? ApproximateSetRuntimeFilter::Layout::SplitBlock : ApproximateSetRuntimeFilter::Layout::Classic;
    const UInt64 bits_set_per_key = bitsSetPerKey();
    const Float64 max_ratio_of_set_bits = maxRatioOfSetBits();

    if (distinct_keys_hint)
    {
        if (bloom_filter_growth_allowed)
            grown_bloom_filter_bytes = growRuntimeBloomFilterBytesFromStats(
                *distinct_keys_hint, bits_set_per_key, bloom_filter_bytes, max_ratio_of_set_bits);

        /// The filter size is capped, so a build side with more distinct keys would produce a Bloom filter
        /// that `checkApproximateFilterWorthiness` discards. Predict that fill rate before constructing it.
        if (distinct_keys_hint_matches_filter_key)
        {
            const double least_distinct_keys
                = static_cast<double>(*distinct_keys_hint) / HashJoinEntry::MAX_OVERESTIMATION_FACTOR;
            const double predicted_fill_rate = estimateRuntimeBloomFilterSetBitsRatio(
                least_distinct_keys, RuntimeBloomFilterParameters{grown_bloom_filter_bytes, bits_set_per_key});
            if (predicted_fill_rate > max_ratio_of_set_bits)
            {
                ProfileEvents::increment(ProfileEvents::RuntimeFilterBloomFilterBuildsSkipped);
                dropKeySet(filter_, RuntimeFilterDisabledReason::BloomFilterPredictedSaturated);
                return nullptr;
            }
        }
    }

    /// Filled before it replaces the keys, so a refused allocation leaves the filter as it was.
    ApproximateSetRuntimeFilter approximate_filter(grown_bloom_filter_bytes, bloom_filter_hash_functions, layout);
    approximate_filter.insert(values);
    if (block)
        approximate_filter.insert(block, first_row);
    static_assert(std::is_nothrow_move_constructible_v<ApproximateSetRuntimeFilter>);
    return &filter_.emplace<ApproximateSetRuntimeFilter>(std::move(approximate_filter));
}

void AdaptiveSetRuntimeFilter::checkApproximateFilterWorthiness(
    RuntimeFilterEvaluationState & evaluation_state, const ApproximateSetRuntimeFilter & approximate_filter) const
{
    if (!approximate_filter.isWorthUsing(maxRatioOfSetBits()))
        evaluation_state.markKeySetDropped();
}

UInt64 AdaptiveSetRuntimeFilter::bitsSetPerKey() const
{
    return split_block_bloom_allowed ? SplitBlockBloomFilter::BITS_PER_KEY : bloom_filter_hash_functions;
}

Float64 AdaptiveSetRuntimeFilter::maxRatioOfSetBits() const
{
    return maxRatioOfSetBitsAtBitsPerKey(max_ratio_of_set_bits_in_bloom_filter, bloom_filter_hash_functions, bitsSetPerKey());
}

static constexpr UInt64 RUNTIME_FILTER_STATE_VERSION = 1;

void AdaptiveSetRuntimeFilter::serialize(WriteBuffer & out, UInt64 native_revision)
{
    state_serialized = true;

    writeVarUInt(RUNTIME_FILTER_STATE_VERSION, out);

    /// 0: the range is not tracked, 1: tracked, but no keys yet, 2: tracked, followed by min and max.
    const auto range = key_range.getRange();
    writeBinary(UInt8(!key_range.isEnabled() ? 0 : (range ? 2 : 1)), out);
    if (range)
    {
        writeFieldBinary(range->left, out);
        writeFieldBinary(range->right, out);
    }

    /// Unreachable: a transported partial never builds a dense bitset (see `boundExactSetByKeyBytes`).
    if (std::holds_alternative<DenseBitsetRuntimeFilter>(filter))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to serialize a runtime filter with a dense bitset");

    if (const auto * approximate_filter = std::get_if<ApproximateSetRuntimeFilter>(&filter))
    {
        writeBinary(UInt8(1), out);
        approximate_filter->serialize(out);
        return;
    }

    /// Transported partials receive neither distinct-key hints nor the mark of a join Bloom filter, so they keep their key set.
    const auto * exact_filter = std::get_if<ExactFilter>(&filter);
    if (!exact_filter)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to serialize a runtime filter that gave up its key set");

    writeBinary(UInt8(0), out);

    /// Set elements have `LowCardinality` removed, so the block uses the same type. The row count goes
    /// first so the reader can reject it before allocating.
    auto values = exact_filter->getValuesColumn();
    writeVarUInt(values->size(), out);
    Block block({ColumnWithTypeAndName(values, recursiveRemoveLowCardinality(filter_column_target_type), "values")});
    NativeWriter writer(out, native_revision, std::make_shared<const Block>(block.cloneEmpty()));
    writer.write(block);
}

AdaptiveSetRuntimeFilter AdaptiveSetRuntimeFilter::deserialize(
    ReadBuffer & in, const DataTypePtr & filter_column_target_type_, const RuntimeFilterGeometry & geometry_, UInt64 native_revision)
{
    UInt64 version{};
    readVarUInt(version, in);
    if (version != RUNTIME_FILTER_STATE_VERSION)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown runtime filter state version {}", version);

    UInt8 key_range_state{};
    readBinary(key_range_state, in);
    if (key_range_state > 2)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed runtime filter key range");
    std::optional<Range> range;
    if (key_range_state == 2)
    {
        Field range_min = readFieldBinary(in);
        Field range_max = readFieldBinary(in);
        if (range_min.isNull() || range_max.isNull() || range_min.getType() != range_max.getType() || accurateLess(range_max, range_min))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed runtime filter key range");
        range = Range(std::move(range_min), true, std::move(range_max), true);
    }

    UInt8 has_bloom_filter{};
    readBinary(has_bloom_filter, in);
    if (has_bloom_filter > 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed runtime filter state");

    AdaptiveSetRuntimeFilter filter(
        filter_column_target_type_,
        geometry_,
        /*distinct_keys_hint_=*/std::nullopt,
        /*distinct_keys_hint_matches_filter_key_=*/false);
    filter.boundExactSetByKeyBytes();
    if (key_range_state != 0)
        filter.key_range.enable();
    if (range)
        filter.key_range.setRange(*range);

    if (has_bloom_filter)
    {
        filter.filter.emplace<ApproximateSetRuntimeFilter>(ApproximateSetRuntimeFilter::deserialize(in, geometry_));
    }
    else
    {
        UInt64 rows{};
        readVarUInt(rows, in);
        if (rows > geometry_.exact_values_limit)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Runtime filter declares {} exact values, more than the limit {}",
                rows,
                geometry_.exact_values_limit);

        /// The row count does not bound variable-width keys. Without this check a sender could make
        /// us parse far more than `exact_bytes_limit`. The slack covers the Native block header and
        /// the type name.
        const auto element_type = recursiveRemoveLowCardinality(filter_column_target_type_);
        constexpr size_t native_framing_slack_bytes = 64 * 1024;
        const size_t max_state_bytes = geometry_.exact_bytes_limit + element_type->getName().size() + native_framing_slack_bytes;
        if (in.available() > max_state_bytes)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Runtime filter exact state of {} bytes exceeds the limit of {} bytes",
                in.available(),
                max_state_bytes);

        Block block;
        {
            LimitReadBuffer limited(in, {.read_no_more = max_state_bytes});
            block = NativeReader(limited, native_revision).read();
        }
        if (block.columns() != 1 || block.rows() != rows || !block.getByPosition(0).type->equals(*element_type))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Runtime filter values have unexpected structure: {}", block.dumpStructure());
        filter.insert(block.getByPosition(0).column);
    }

    if (!in.eof())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected data after the runtime filter state");

    return filter;
}

SharedFixedHashTableRuntimeFilter::SharedFixedHashTableRuntimeFilter(
    const DataTypePtr & filter_column_target_type_, ProbeFn probe_fn_, std::optional<Range> key_range_, ColumnPtr recorded_key_values_)
    : filter_column_target_type(filter_column_target_type_)
    , probe_fn(std::move(probe_fn_))
    , key_range(std::move(key_range_))
    , recorded_key_values(std::move(recorded_key_values_))
{
}

RuntimeFilterDescription SharedFixedHashTableRuntimeFilter::describe() const
{
    RuntimeFilterDescription description;
    description.kind = RuntimeFilterKind::SharedFixedHashMap;
    return description;
}

ColumnPtr SharedFixedHashTableRuntimeFilter::find(const ColumnWithTypeAndName & values, std::optional<size_t> & /*rows_passed*/) const
{
    return probe_fn(values);
}

JoinBloomFilter::JoinBloomFilter(
    DataTypePtr filter_column_target_type_,
    KeyHashing key_hashing_,
    std::shared_ptr<const SplitBlockBloomFilter> bloom_filter_,
    std::optional<Range> key_range_)
    : filter_column_target_type(std::move(filter_column_target_type_))
    , key_hashing(key_hashing_)
    , bloom_filter(std::move(bloom_filter_))
    , key_range(std::move(key_range_))
{
}

ColumnPtr JoinBloomFilter::find(const ColumnWithTypeAndName & values, std::optional<size_t> & rows_passed) const
{
    const auto keys = getColumnInternals(values.column->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality());
    const size_t rows = keys.keys->size();
    auto result = ColumnUInt8::create(rows);
    UInt8 * mask = result->getData().data();
    size_t found_count = 0;

    if (key_hashing == KeyHashing::Bytes)
    {
        forEachColumnHashBatch<SingleHashPolicy>(
            *keys.keys,
            [&](const UInt64 * hashes, size_t count, size_t start_row)
            { found_count += bloom_filter->findHashes(hashes, count, mask + start_row); });
    }
    else
    {
        const auto & strings = assert_cast<const ColumnString &>(*keys.keys);
        /// Each batch writes the first `count` hashes before reading them.
        std::array<UInt64, RuntimeBloomFilterHash::max_packed_strings> hashes; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
        for (size_t begin = 0; begin < rows; begin += hashes.size())
        {
            const size_t count = std::min(hashes.size(), rows - begin);
            RuntimeBloomFilterHash::ofPackedStrings(strings, begin, count, hashes.data());
            found_count += bloom_filter->findHashes(hashes.data(), count, mask + begin);
        }
    }
    found_count -= rejectNullRows(mask, keys.null_map);

    rows_passed = found_count;
    return result;
}

PaddedPODArray<UInt64> JoinBloomFilter::hashKeys(const IColumn & keys)
{
    const auto internals = getColumnInternals(keys.convertToFullIfWrapped()->convertToFullColumnIfLowCardinality());
    PaddedPODArray<UInt64> hashes;
    hashes.reserve(internals.keys->size());
    forEachColumnHashBatch<SingleHashPolicy>(
        *internals.keys,
        [&](UInt64 * batch, size_t count, size_t start_row)
        {
            const size_t kept = keepHashesOfNonNullRows(batch, count, start_row, internals.null_map);
            hashes.insert(batch, batch + kept);
        });
    return hashes;
}

RuntimeFilterDescription JoinBloomFilter::describe() const
{
    const auto [set_bits, total_bits] = countBloomFilterBits(*bloom_filter);

    RuntimeFilterDescription description;
    description.kind = RuntimeFilterKind::JoinBloomFilter;
    /// No `keys`: a hash join knows the distinct key tuples, not the values of this column, and `grace_hash` only an estimate.
    description.bytes = bloom_filter->getFilterSizeBytes();
    if (total_bits != 0)
        description.set_bits_ratio = static_cast<Float64>(set_bits) / static_cast<Float64>(total_bits);
    return description;
}

RuntimeFilter::RuntimeFilter(RuntimeFilterConfig config_, Data data_)
    : filter_column_target_type(std::visit([](const auto & filter) { return filter.getTargetType(); }, data_.filter))
    , evaluation_state(std::move(config_))
    , data(std::move(data_))
{
}

void RuntimeFilter::insert(ColumnPtr values)
{
    std::lock_guard lock(mutex);
    std::visit(
        [&](auto & filter) TSA_REQUIRES(mutex)
        {
            using FilterType = std::decay_t<decltype(filter)>;
            if constexpr (!FilterType::is_prebuilt)
            {
                data.build_state.assertCanInsert();
                data.index_analysis.insert(*values);
                filter.insert(std::move(values));
            }
        },
        data.filter);
}

void RuntimeFilter::finishInsert()
{
    std::lock_guard lock(mutex);
    if (data.build_state.hasPendingMerges() || data.build_state.isFinished())
        return;

    std::visit([&](auto & filter) { filter.finishInsert(evaluation_state); }, data.filter);
    data.build_state.finishInserts();
}

namespace
{

/// The result of a lookup: the mask over the rows and its statistics.
struct RowsMask
{
    ColumnPtr mask;
    size_t rows_passed = 0;
    size_t values_looked_up = 0;
};

RowsMask constantRowsMask(bool passed, size_t rows, size_t values_looked_up)
{
    ColumnPtr mask = DataTypeUInt8().createColumnConst(rows, passed);
    return {mask, passed ? rows : 0, values_looked_up};
}

/// A filter returns a `UInt8` mask over the rows, or a constant.
void checkRowsMask(const IColumn & mask, size_t rows)
{
    const IColumn * data = &mask;
    if (const auto * mask_const = typeid_cast<const ColumnConst *>(data))
        data = &mask_const->getDataColumn();

    if (!typeid_cast<const ColumnUInt8 *>(data) || mask.size() != rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Runtime filter returned the mask {} for {} rows", mask.dumpStructure(), rows);
}

/// Expands a mask over the values that a column stores to a mask over its rows.
template <typename Expand>
RowsMask expandRowsMask(const RowsMask & values_mask, size_t rows, Expand && expand)
{
    if (const auto * mask_const = typeid_cast<const ColumnConst *>(values_mask.mask.get()))
        return constantRowsMask(mask_const->getBool(0), rows, values_mask.values_looked_up);

    auto mask = expand(values_mask.mask);
    const size_t rows_passed = countPassedStats(mask);
    return {std::move(mask), rows_passed, values_mask.values_looked_up};
}

/// Looks up a constant, `LowCardinality`, sparse or replicated column by the values that it stores, like the default
/// implementations of `IFunction` do, but counts the rows. `probe` looks up a full column.
template <typename Probe>
RowsMask findRows(const ColumnWithTypeAndName & values, Probe && probe)
{
    const auto & column = values.column;
    const size_t rows = column->size();

    if (const auto * column_const = typeid_cast<const ColumnConst *>(column.get()))
    {
        const auto & value_column = column_const->getDataColumnPtr();
        const auto value_mask = findRows({value_column, values.type, values.name}, probe);
        return constantRowsMask(value_mask.rows_passed != 0, rows, value_mask.values_looked_up);
    }

    if (const auto * column_low_cardinality = typeid_cast<const ColumnLowCardinality *>(column.get()))
    {
        auto nested_type = removeLowCardinality(values.type);

        /// A shared or filtered dictionary can have more values than the block has rows.
        if (column_low_cardinality->getDictionary().size() > rows)
        {
            auto full_column = column_low_cardinality->convertToFullColumn();
            return findRows({full_column, nested_type, values.name}, probe);
        }

        const auto & dictionary_column = column_low_cardinality->getDictionary().getNestedColumn();
        const auto dictionary_mask = findRows({dictionary_column, nested_type, values.name}, probe);
        auto expand = [&](const ColumnPtr & mask) { return mask->index(column_low_cardinality->getIndexes(), 0); };
        return expandRowsMask(dictionary_mask, rows, expand);
    }

    if (const auto * column_sparse = typeid_cast<const ColumnSparse *>(column.get()))
    {
        /// The first value is the default.
        const auto & values_column = column_sparse->getValuesPtr();
        const auto values_mask = findRows({values_column, values.type, values.name}, probe);
        auto expand = [&](const ColumnPtr & mask)
        {
            auto default_mask = createColumnConst(mask, 0);
            return mask->createWithOffsets(column_sparse->getOffsetsData(), *default_mask, rows, /*shift=*/1);
        };
        return expandRowsMask(values_mask, rows, expand);
    }

    if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(column.get()))
    {
        const auto & nested_column = column_replicated->getNestedColumn();

        /// The nested column can have more rows than the block as well.
        if (nested_column->size() > rows)
        {
            auto full_column = column_replicated->convertToFullColumnIfReplicated();
            return findRows({full_column, values.type, values.name}, probe);
        }

        const auto nested_mask = findRows({nested_column, values.type, values.name}, probe);
        auto expand = [&](const ColumnPtr & mask) { return mask->index(*column_replicated->getIndexesColumn(), 0); };
        return expandRowsMask(nested_mask, rows, expand);
    }

    /// The elements of a `Tuple` key can be `LowCardinality` or sparse.
    auto full_column = recursiveRemoveSparse(column);
    full_column = recursiveRemoveLowCardinality(full_column);
    auto full_type = recursiveRemoveLowCardinality(values.type);
    return probe(ColumnWithTypeAndName(full_column, full_type, values.name));
}

}

ColumnPtr RuntimeFilter::find(const ColumnWithTypeAndName & values) const
{
    SharedLockGuard lock(mutex);
    data.build_state.assertCanFind();

    const size_t rows_in_block = values.column->size();
    if (evaluation_state.shouldSkip(rows_in_block))
        return DataTypeUInt8().createColumnConst(rows_in_block, true);

    auto find_rows = [&](const auto & filter)
    {
        auto probe = [&](const ColumnWithTypeAndName & full_values)
        {
            const size_t full_rows = full_values.column->size();
            std::optional<size_t> full_rows_passed;
            ColumnPtr full_mask = filter.find(full_values, full_rows_passed);
            checkRowsMask(*full_mask, full_rows);
            if (!full_rows_passed)
                full_rows_passed = countPassedStats(full_mask);
            return RowsMask{std::move(full_mask), *full_rows_passed, full_rows};
        };
        return findRows(values, probe);
    };
    auto [mask, rows_passed, values_looked_up] = std::visit(find_rows, data.filter);
    evaluation_state.updateStats(rows_in_block, rows_passed, values_looked_up);
    return mask;
}

void RuntimeFilter::merge(const RuntimeFilter & source)
{
    if (&source == this)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to merge a runtime filter with itself");

    MergeLock lock(source.mutex, mutex);

    /// `HashJoin::publishSharedRuntimeFilters` may have already replaced this lookup entry with a
    /// prebuilt shared fixed-hash-table filter: the publication step can run as soon as the last
    /// build-side port is closed, while `BuildRuntimeFilterTransform::finish()` (which reaches this
    /// merge via `IRuntimeFilterLookup::add`) only runs afterwards in `prepare()`. The shared filter
    /// probes the complete build-side hash table, i.e. a superset of anything a late set/bloom
    /// filter could contribute, so ignore the merge (the pre-refactor no-op behavior of
    /// `SharedFixedHashTableRuntimeFilter::merge`) instead of failing the query.
    if (std::holds_alternative<SharedFixedHashTable>(data.filter))
        return;

    if (data.filter.index() != source.data.filter.index())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to merge runtime filters with different types");

    data.build_state.assertCanMerge();
    std::visit(
        [](auto & destination_filter, const auto & source_filter)
        {
            using DestinationFilter = std::decay_t<decltype(destination_filter)>;
            using SourceFilter = std::decay_t<decltype(source_filter)>;
            if constexpr (std::is_same_v<DestinationFilter, SourceFilter>)
            {
                destination_filter.mergeFrom(source_filter);
            }
            else
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to merge runtime filters with different types");
            }
        },
        data.filter,
        source.data.filter);
    data.index_analysis.mergeFrom(source.data.index_analysis);
    data.build_state.finishMerge();
}

void RuntimeFilter::prepareForMerge()
{
    std::lock_guard lock(mutex);
    if (auto * adaptive = std::get_if<Adaptive>(&data.filter))
        adaptive->prepareForMerge();
}

void RuntimeFilter::leaveBloomFilterToJoin()
{
    std::lock_guard lock(mutex);
    data.build_state.assertCanInsert();
    auto * adaptive = std::get_if<Adaptive>(&data.filter);
    if (!adaptive)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Runtime filter that leaves its bloom filter to the join is not adaptive");
    adaptive->leaveBloomFilterToJoin();
}

bool RuntimeFilter::waitsForJoinBloomFilter() const
{
    SharedLockGuard lock(mutex);
    const auto * adaptive = std::get_if<Adaptive>(&data.filter);
    return data.build_state.isFinished() && adaptive && adaptive->waitsForJoinBloomFilter();
}

Float64 RuntimeFilter::maxRatioOfSetBitsInBloomFilter() const
{
    SharedLockGuard lock(mutex);
    const auto * adaptive = std::get_if<Adaptive>(&data.filter);
    if (!adaptive)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Runtime filter that left its bloom filter to the join is not adaptive");
    return adaptive->maxRatioOfSetBits();
}

void RuntimeFilter::enableIndexAnalysis()
{
    std::lock_guard lock(mutex);
    data.build_state.assertCanInsert();
    data.index_analysis.enable();
}

ColumnPtr RuntimeFilter::getRecordedKeyValues() const
{
    SharedLockGuard lock(mutex);
    if (!data.index_analysis.canUseExactValues() || !data.build_state.isFinished())
        return nullptr;
    return std::visit([](const auto & filter) { return filter.getRecordedKeyValues(); }, data.filter);
}

std::optional<Range> RuntimeFilter::getRecordedKeyRanges() const
{
    SharedLockGuard lock(mutex);
    if (!data.build_state.isFinished())
        return {};
    return data.index_analysis.getRange();
}

RuntimeFilterDescription RuntimeFilter::describe() const
{
    SharedLockGuard lock(mutex);
    RuntimeFilterDescription description;
    if (data.build_state.isFinished())
        description = std::visit([](const auto & filter) { return filter.describe(); }, data.filter);

    /// `finishInsert` drops a saturated Bloom filter.
    if (description.kind == RuntimeFilterKind::BloomFilter && evaluation_state.isKeySetDropped())
    {
        description.kind = RuntimeFilterKind::Disabled;
        description.disabled_reason = RuntimeFilterDisabledReason::BloomFilterSaturated;
    }

    description.replaced_kind = replaced_kind;
    return description;
}

void RuntimeFilter::supersede(const RuntimeFilter & replaced)
{
    evaluation_state.shareStatsWith(replaced.evaluation_state);
    replaced_kind = replaced.describe().kind;
}

template class ExactSetRuntimeFilter<false>;
template class ExactSetRuntimeFilter<true>;

class RuntimeFilterLookup : public IRuntimeFilterLookup
{
public:
    void add(const String & key, const String & display_name, UniqueRuntimeFilterPtr runtime_filter) override
    {
        /// The lock of the lookup is held only to find or register the filter. Merging a partial and finishing
        /// the inserts are under the lock of the filter: every build stream of every filter of the query comes here,
        /// and while one of them merges a large filter, the others would wait for the lock of the lookup.
        SharedRuntimeFilterPtr filter;
        {
            std::lock_guard lock(mutex);
            auto & registered = filters_by_name[key];
            if (!registered)
            {
                ProfileEvents::increment(ProfileEvents::RuntimeFiltersCreated);
                registered.reset(runtime_filter.release()); /// Save new filter.
                /// Record the readable structural name once because the map is keyed by the opaque rendezvous key.
                display_names.emplace(key, display_name);
                LOG_TRACE(getLogger("RuntimeFilter"), "Registered runtime filter '{}' under key '{}'", display_name, key);
            }
            filter = registered;
        }

        if (runtime_filter)
        {
            runtime_filter->prepareForMerge();
            filter->merge(*runtime_filter); /// Add all new keys to an existing filter.
            LOG_TRACE(getLogger("RuntimeFilter"), "Merged a partial into runtime filter '{}' under key '{}'", display_name, key);
        }
        /// The registration above already makes the filter findable by the probe side, so skipping
        /// the call below holds it in the registered-but-unfinished state that is otherwise transient.
        fiu_do_on(FailPoints::runtime_filter_skip_finish_insert, { return; });
        /// The stream that registered the filter may come here after the last merge, so this finishes the inserts
        /// of a filter that has no merges pending, at most once.
        filter->finishInsert();
    }

    void replace(const String & name, UniqueRuntimeFilterPtr runtime_filter) override
    {
        std::lock_guard lock(mutex);
        auto & filter = filters_by_name[name];
        if (!filter)
            ProfileEvents::increment(ProfileEvents::RuntimeFiltersCreated);
        else
            runtime_filter->supersede(*filter);
        filter.reset(runtime_filter.release());
    }

    RuntimeFilterConstPtr find(const String & name) const override
    {
        SharedLockGuard lock(mutex);
        auto it = filters_by_name.find(name);
        if (it == filters_by_name.end())
            return nullptr;
        return it->second;
    }

    void leaveBloomFilterToJoin(const String & key) override
    {
        std::lock_guard lock(keys_left_to_join_mutex);
        keys_left_to_join.insert(key);
    }

    bool isLeftToJoinBloomFilter(const String & key) const override
    {
        SharedLockGuard lock(keys_left_to_join_mutex);
        return keys_left_to_join.contains(key);
    }

    void logStats() const override
    {
        SharedLockGuard lock(mutex);
        for (const auto & [filter_key, filter] : filters_by_name)
        {
            const auto & stats = filter->getStats();
            /// Several filters can share one display name, so the key is logged too.
            auto name_it = display_names.find(filter_key);
            const String & name = (name_it != display_names.end() && !name_it->second.empty()) ? name_it->second : filter_key;
            LOG_TRACE(
                getLogger("RuntimeFilter"),
                "Stats for '{}' (key '{}'): rows skipped {}, rows checked {}, rows passed {}, blocks skipped {}, blocks processed {}",
                name,
                filter_key,
                stats.rows_skipped.load(),
                stats.rows_checked.load(),
                stats.rows_passed.load(),
                stats.blocks_skipped.load(),
                stats.blocks_processed.load());
        }
    }

private:
    mutable SharedMutex mutex;
    UnorderedMapWithMemoryTracking<String, SharedRuntimeFilterPtr> filters_by_name TSA_GUARDED_BY(mutex);
    /// Readable structural name per rendezvous key, for logging. Kept under the same lock and
    /// preserved across `replace` because the replacement keeps the original registration's name.
    UnorderedMapWithMemoryTracking<String, String> display_names TSA_GUARDED_BY(mutex);
    /// Every build stream checks it on its first block, so it does not wait for the registrations of the filters.
    mutable SharedMutex keys_left_to_join_mutex;
    UnorderedSetWithMemoryTracking<String> keys_left_to_join TSA_GUARDED_BY(keys_left_to_join_mutex);
};

RuntimeFilterLookupPtr createRuntimeFilterLookup()
{
    return std::make_shared<RuntimeFilterLookup>();
}

/// Build a pruning predicate on the column: exact IN values when available, otherwise a range.
/// The input of the DAG with this name, added if there is none: the predicates of several descriptors may read the same column.
static const ActionsDAG::Node & findOrAddInput(ActionsDAG & dag, const String & name, const DataTypePtr & type)
{
    for (const auto * input : dag.getInputs())
        if (input->result_name == name && input->result_type->equals(*type))
            return *input;
    return dag.addInput(name, type);
}

/// Whether `CAST` returns the values unchanged, as `FunctionCast::prepareImpl` decides: the types are `equals` and have the
/// same custom name, and it is not a cast from `UInt8` to `Bool`, which converts 2 to 1.
static bool isIdentityCast(const DataTypePtr & from, const DataTypePtr & to)
{
    const auto from_nested = removeLowCardinalityAndNullable(from);
    const auto to_nested = removeLowCardinalityAndNullable(to);
    if (isUInt8(from_nested) && (isBool(to_nested) || isSimpleAggregateFunctionOfBool(*to_nested)))
        return false;
    const auto * from_name = from_nested->getCustomName();
    const auto * to_name = to_nested->getCustomName();
    const bool same_custom_name = from_name ? to_name && from_name->getName() == to_name->getName() : !to_name;
    return same_custom_name && from->equals(*to);
}

static bool isCast(const ActionsDAG::Node & node)
{
    return node.type == ActionsDAG::ActionType::FUNCTION && node.function_base
        && (node.function_base->getName() == "CAST" || node.function_base->getName() == "_CAST");
}

/// The key without the cast to the type of the filter.
static const ActionsDAG::Node * withoutCast(const ActionsDAG::Node * node)
{
    return isCast(*node) ? node->children.front() : node;
}

bool isRuntimeFilterGlobalRowIndex(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base || node.function_base->getName() != "plus")
        return false;

    /// the name of a column of the read, empty for another expression
    auto column_name = [](const ActionsDAG::Node * argument) -> std::string_view
    {
        while (argument->type == ActionsDAG::ActionType::ALIAS)
            argument = argument->children.front();
        return argument->type == ActionsDAG::ActionType::INPUT ? argument->result_name : std::string_view{};
    };
    static constexpr std::array<std::string_view, 2> columns{"_part_offset", "_part_starting_offset"};
    return std::ranges::is_permutation(node.children | std::views::transform(column_name), columns);
}

RuntimeFilterIndexAnalysisDescriptor::RuntimeFilterIndexAnalysisDescriptor(String filter_id_, ActionsDAG key_)
    : filter_id(std::move(filter_id_))
    , key(std::make_shared<const ActionsDAG>(std::move(key_)))
{
    if (key->getOutputs().size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The key of runtime filter {} must have one output, it has {}", filter_id, key->getOutputs().size());
}

bool RuntimeFilterIndexAnalysisDescriptor::readsAnyOf(const Names & columns) const
{
    return std::ranges::any_of(
        getKeyInputs(), [&](const String & name) { return std::ranges::contains(columns, name); }, &ActionsDAG::Node::result_name);
}

const ActionsDAG::Node * RuntimeFilterIndexAnalysisDescriptor::tryGetKeyColumn() const
{
    const auto * node = withoutCast(&getKeyNode());
    return node->type == ActionsDAG::ActionType::INPUT ? node : nullptr;
}

bool RuntimeFilterIndexAnalysisDescriptor::isTupleOfKeys() const
{
    const auto & node = getKeyNode();
    return node.type == ActionsDAG::ActionType::FUNCTION && node.function_base && node.function_base->getName() == "tuple";
}

bool RuntimeFilterIndexAnalysisDescriptor::isGlobalRowIndex() const
{
    return isRuntimeFilterGlobalRowIndex(*withoutCast(&getKeyNode()));
}

/// Adds the key of a descriptor to the DAG with the same names. The functions are reused, so that a cast converts with the
/// settings it was resolved with, e.g. `date_time_overflow_behavior`.
static const ActionsDAG::Node & addKeyExpression(ActionsDAG & dag, const ActionsDAG::Node & node)
{
    using enum ActionsDAG::ActionType;

    switch (node.type)
    {
        case INPUT:
            return findOrAddInput(dag, node.result_name, node.result_type);
        case COLUMN:
            return dag.addColumn(node.column, node.result_type, node.result_name);
        case FUNCTION:
        {
            auto children = node.children
                | std::views::transform([&](const auto * child) { return &addKeyExpression(dag, *child); })
                | std::ranges::to<ActionsDAG::NodeRawConstPtrs>();
            return dag.addFunction(node.function_base, std::move(children), node.result_name);
        }
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected node {} in the key of a runtime filter", node.result_name);
    }
}

static const ActionsDAG::Node * convertRuntimeFilterToKeyConditionDAG(
    const RuntimeFilter & filter,
    const RuntimeFilterIndexAnalysisDescriptor & descriptor,
    ActionsDAG & dag,
    const ContextPtr & context)
{
    auto exact_values = filter.getRecordedKeyValues();
    auto range = exact_values ? std::optional<Range>{} : filter.getRecordedKeyRanges();
    if (!exact_values && !range)
        return nullptr;

    const auto target_type = filter.getFilterColumnTargetType();

    /// A key of a type with a dynamic structure (e.g. a `Dynamic` common type of the join keys) cannot be an argument
    /// of `in`, and the indexes cannot use it either.
    if (target_type->hasDynamicStructure())
        return nullptr;

    /// A cast that keeps the values (e.g. a `DateTime` time zone change) is left out, so the indexes can use the key.
    const auto * key = &descriptor.getKeyNode();
    if (isCast(*key) && isIdentityCast(key->children.front()->result_type, key->result_type))
        key = key->children.front();
    const auto & key_casted = addKeyExpression(dag, *key);
    const String & key_name = key_casted.result_name;
    chassert(key_casted.result_type->equals(*target_type));

    if (exact_values)
    {
        const String set_values_name = "__runtime_filter_in_values_" + key_name;
        ColumnsWithTypeAndName set_values;
        /// The tuple of several key columns is checked as `(key1, key2, ...) IN (tuples)`: the set gets one column per
        /// element, so that the primary key condition compares each key column with its element of the tuples.
        /// A NULL element is a value of the tuple, as it is for the filter.
        const bool is_tuple_of_keys = descriptor.isTupleOfKeys();
        if (is_tuple_of_keys)
        {
            const ColumnPtr full_values = exact_values->convertToFullIfWrapped();
            const auto & elements = assert_cast<const ColumnTuple &>(*full_values).getColumns();
            const auto & element_types = assert_cast<const DataTypeTuple &>(*key_casted.result_type).getElements();
            chassert(elements.size() == element_types.size());
            for (size_t i = 0; i < elements.size(); ++i)
                set_values.emplace_back(elements[i], setTypeComparingBytes(element_types[i]), fmt::format("{}_{}", set_values_name, i + 1));
        }
        else
        {
            set_values.emplace_back(exact_values, setTypeComparingBytes(key_casted.result_type), set_values_name);
        }
        auto future_set = std::make_shared<FutureSetFromTuple>(
            CityHash_v1_0_2::uint128{}, ASTPtr{}, std::move(set_values), /*transform_null_in=*/is_tuple_of_keys, SizeLimits{});
        auto set_column = ColumnConst::create(ColumnSet::create(1, std::move(future_set)), 0);
        const auto & set_node
            = dag.addColumn(std::move(set_column), make_intrusive<DataTypeSet>(), "__runtime_filter_in_set_" + key_name);
        LOG_DEBUG(
            getLogger("JoinRuntimeFilterIndexAnalysis"),
            "Index analysis engaged on join key '{}': pruning by exact IN-set of {} value(s)",
            key_name,
            exact_values->size());
        return &dag.addFunction(FunctionFactory::instance().get("in", context), {&key_casted, &set_node}, {});
    }

    if (range)
    {
        const auto & min_node
            = dag.addColumn(target_type->createColumnConst(1, range->left), target_type, "__runtime_filter_min_" + key_name);
        const auto & max_node
            = dag.addColumn(target_type->createColumnConst(1, range->right), target_type, "__runtime_filter_max_" + key_name);
        const auto & ge_node = dag.addFunction(FunctionFactory::instance().get("greaterOrEquals", context), {&key_casted, &min_node}, {});
        const auto & le_node = dag.addFunction(FunctionFactory::instance().get("lessOrEquals", context), {&key_casted, &max_node}, {});
        LOG_DEBUG(
            getLogger("JoinRuntimeFilterIndexAnalysis"),
            "Index analysis engaged on join key '{}': pruning by range {}",
            key_name,
            range->toString());
        FunctionOverloadResolverPtr and_func = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());
        return &dag.addFunction(and_func, {&ge_node, &le_node}, {});
    }

    return nullptr;
}

const ActionsDAG::Node * buildRuntimeRangePredicate(
    const IRuntimeFilterLookup & lookup,
    const VectorWithMemoryTracking<RuntimeFilterIndexAnalysisDescriptor> & descriptors,
    ActionsDAG & dag,
    const ContextPtr & context)
{
    ActionsDAG::NodeRawConstPtrs and_args;
    for (const auto & descriptor : descriptors)
    {
        auto filter = lookup.find(descriptor.filter_id);
        if (!filter)
            continue;
        if (const auto * predicate
            = convertRuntimeFilterToKeyConditionDAG(*filter, descriptor, dag, context))
            and_args.push_back(predicate);
    }

    if (and_args.empty())
        return nullptr;
    if (and_args.size() == 1)
        return and_args.front();

    FunctionOverloadResolverPtr and_func = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());
    return &dag.addFunction(and_func, std::move(and_args), {});
}

RuntimeFilterPruningPredicate::RuntimeFilterPruningPredicate(
    RuntimeFilterIndexAnalysisDescriptors descriptors_, RuntimeFilterLookupPtr lookup_, ContextPtr context_)
    : descriptors(std::move(descriptors_))
    , lookup(std::move(lookup_))
    , context(std::move(context_))
{
}

std::optional<std::shared_ptr<const ActionsDAG>> RuntimeFilterPruningPredicate::tryGet() const
{
    std::lock_guard lock(mutex);
    if (built)
        return predicate_dag;

    for (const auto & descriptor : descriptors)
    {
        auto filter = lookup->find(descriptor.filter_id);
        if (!filter || !filter->isReady())
            return std::nullopt;
    }

    built = true;
    auto dag = std::make_shared<ActionsDAG>();
    if (const auto * predicate = buildRuntimeRangePredicate(*lookup, descriptors, *dag, context))
    {
        dag->getOutputs() = {predicate};
        predicate_dag = std::move(dag);
    }
    return predicate_dag;
}

}
