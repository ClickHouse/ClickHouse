#include <algorithm>
#include <array>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <bit>
#include <limits>
#include <mutex>
#include <optional>
#include <ranges>
#include <unordered_map>
#include <utility>
#include <vector>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/replaceNegativeZeros.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/IColumn.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeSet.h>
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

namespace ProfileEvents
{
    extern const Event RuntimeFiltersCreated;
    extern const Event RuntimeFilterBlocksProcessed;
    extern const Event RuntimeFilterBlocksSkipped;
    extern const Event RuntimeFilterRowsChecked;
    extern const Event RuntimeFilterRowsPassed;
    extern const Event RuntimeFilterRowsSkipped;
    extern const Event RuntimeFilterBloomFilterBuildsSkipped;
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

template <typename HashPolicy, typename ProcessBatch>
void forEachColumnHashBatch(const IColumn & original_column, ProcessBatch && process_batch, size_t first_row = 0)
{
    /// The join matches `-0.` and `0.` as equal keys, so the Bloom filter has to hash them identically,
    /// both when inserting and when probing.
    const ColumnPtr normalized_column = replaceNegativeZeros(original_column);
    const IColumn & column = normalized_column ? *normalized_column : original_column;

    const size_t row_count = column.size();
    if (row_count <= first_row)
        return;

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

    size_t start_row = first_row;
    while (start_row < row_count)
    {
        const size_t batch_size = std::min(hashes.size(), row_count - start_row);
        for (size_t index = 0; index < batch_size; ++index)
        {
            const auto value = column.getDataAt(start_row + index);
            hashes[index] = HashPolicy::hash(value.data(), value.size());
        }
        process_batch(hashes.data(), batch_size, start_row);
        start_row += batch_size;
    }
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

/// Split the range into blocks of 128 keys. Empty blocks share a zero bitmap, so a sparse
/// range needs only a two-byte index per block and a probe takes two indexed loads.
struct detail::UInt32RangeBitmap
{
    using Block = std::array<UInt64, 2>;
    static constexpr size_t keys_per_block = sizeof(Block) * 8;

    ColumnPtr column;
    size_t first_block = 0;
    VectorWithMemoryTracking<UInt16> indices;
    VectorWithMemoryTracking<Block> blocks;

    static std::shared_ptr<const UInt32RangeBitmap> tryBuild(const ColumnPtr & values, UInt64 bytes_limit)
    {
        const auto & keys = assert_cast<const ColumnUInt32 &>(*values).getData();
        if (keys.empty() || keys.size() > std::numeric_limits<UInt16>::max())
            return {};

        const auto [min_key, max_key] = std::minmax_element(keys.begin(), keys.end());
        const auto first = *min_key / keys_per_block;
        const auto num_blocks = *max_key / keys_per_block - first + 1;
        const size_t max_blocks = std::min(num_blocks, keys.size()) + 1;

        /// Bound the directory by the space for one block per key, even with a large filter budget.
        if (num_blocks * sizeof(UInt16) > keys.size() * sizeof(Block)
            || (num_blocks + 1) * sizeof(UInt16) + max_blocks * sizeof(Block) > bytes_limit)
            return {};

        auto bitmap = std::make_shared<UInt32RangeBitmap>();
        bitmap->column = values;
        bitmap->first_block = first;
        bitmap->indices.resize(num_blocks + 1);
        bitmap->blocks.reserve(max_blocks);
        bitmap->blocks.emplace_back();
        for (UInt32 key : keys)
        {
            auto & index = bitmap->indices[key / keys_per_block - first];
            if (!index)
            {
                index = static_cast<UInt16>(bitmap->blocks.size());
                bitmap->blocks.emplace_back();
            }
            bitmap->blocks[index][key / 64 % 2] |= 1ULL << (key % 64);
        }
        return bitmap;
    }

    ColumnPtr find(const ColumnPtr & values, std::optional<size_t> & rows_passed) const
    {
        auto full_column = values->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality();
        const auto & keys = assert_cast<const ColumnUInt32 &>(*full_column).getData();
        auto result = ColumnUInt8::create(keys.size());
        auto & mask = result->getData();
        size_t passed = 0;
        for (size_t i = 0; i < keys.size(); ++i)
        {
            const UInt32 key = keys[i];
            /// Unsigned subtraction also maps keys below the range to the trailing empty entry.
            const size_t offset = std::min(key / keys_per_block - first_block, indices.size() - 1);
            const UInt64 word = blocks[indices[offset]][key / 64 % 2];
            mask[i] = (word >> (key % 64)) & 1;
            passed += mask[i];
        }
        rows_passed = passed;
        return result;
    }

    [[nodiscard]] size_t bytes() const { return indices.capacity() * sizeof(UInt16) + blocks.capacity() * sizeof(Block); }
};

static size_t countPassedStats(ColumnPtr values);

template <bool negate>
ExactSetRuntimeFilter<negate>::ExactSetRuntimeFilter(
    const DataTypePtr & filter_column_target_type_, UInt64 bytes_limit_, UInt64 exact_values_limit_)
    : filter_column_target_type(filter_column_target_type_)
    , argument_can_have_nulls(hasTypeThatCanContainNulls(filter_column_target_type_))
    , drop_null_keys(canDropNullKeys(filter_column_target_type_))
    , bytes_limit(bytes_limit_)
    , exact_values_limit(exact_values_limit_)
    , lookup_state(Many{std::make_shared<Set>(SizeLimits{}, -1, argument_can_have_nulls && !drop_null_keys)})
{
    ColumnsWithTypeAndName set_header = {ColumnWithTypeAndName(setTypeComparingBytes(filter_column_target_type_), String())};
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
ColumnPtr ExactSetRuntimeFilter<negate>::toFilterColumnType(const ColumnPtr & set_elements) const
{
    return drop_null_keys ? makeNullable(set_elements) : set_elements;
}

template <bool negate>
size_t ExactSetRuntimeFilter<negate>::insert(ColumnPtr values)
{
    if (is_finished)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to insert into runtime filter exact set after it was marked as finished");

    if (is_full)
        return 0;

    auto & set = getExactValues();
    size_t rows_taken = 0;
    /// A full positive set is dropped, while `NOT IN` filters by every key it took.
    set.insertFromColumns({values}, negate ? std::numeric_limits<size_t>::max() : exact_values_limit, rows_taken);
    const size_t set_bytes = bound_key_bytes ? set.getSetElementsBytes() : set.getTotalByteCount();
    is_full = set.getTotalRowCount() > exact_values_limit || set_bytes > bytes_limit;
    return rows_taken;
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
        lookup_state = Empty{toFilterColumnType(set.getSetElements().front())};
        return;
    }

    /// If only one element is in the set then use `equals` instead of set lookup.
    /// If the argument is `Nullable`, use `Set` because it can handle `NULL` values.
    /// If `equals` can disagree with the hash table, use `Set`: this filter must not reject a row the join matches.
    if (set.getTotalRowCount() == 1 && !argument_can_have_nulls
        && !equalsCanDisagreeWithHashTable(*filter_column_target_type))
    {
        lookup_state = Single{set.getSetElements().front()};
        return;
    }

    /// Keep the original keys for index analysis and merging, but release the hash table.
    if constexpr (!negate)
    {
        if (!is_full && !bound_key_bytes && WhichDataType(filter_column_target_type).isUInt32())
        {
            if (auto bitmap = detail::UInt32RangeBitmap::tryBuild(set.getSetElements().front(), bytes_limit))
                lookup_state = std::move(bitmap);
        }
    }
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
ColumnPtr ExactSetRuntimeFilter<negate>::find(const ColumnWithTypeAndName & values, std::optional<size_t> & rows_passed) const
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
            [&](const BitmapPtr & bitmap) -> ColumnPtr { return bitmap->find(values.column, rows_passed); },
            [&](const Many & many) -> ColumnPtr
            {
                if (!many.exact_values)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Runtime filter exact values are not available");

                return many.exact_values->execute({values}, negate);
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
            [](const BitmapPtr & bitmap) -> ColumnPtr { return bitmap->column; },
            [this](const Many & many) -> ColumnPtr
            {
                if (!many.exact_values)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Runtime filter exact values are not available");

                many.exact_values->finishInsert();
                return toFilterColumnType(many.exact_values->getSetElements().front());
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
            [&](const BitmapPtr & bitmap)
            {
                description.kind = RuntimeFilterKind::ExactSet;
                description.keys = bitmap->column->size();
                description.bytes = bitmap->bytes();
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
    const auto without_low_cardinality = removeLowCardinality(data_type);
    const auto key_type = removeNullable(without_low_cardinality);
    return key_type->isValueUnambiguouslyRepresentedInContiguousMemoryRegion();
}

ApproximateSetRuntimeFilter::ApproximateSetRuntimeFilter(UInt64 bytes_limit_, UInt64 bloom_filter_hash_functions_, Layout layout)
    : bloom_filter(
          layout == Layout::SplitBlock
              ? decltype(bloom_filter)(std::in_place_type<SplitBlockBloomFilter>, bytes_limit_)
              : decltype(bloom_filter)(
                    std::in_place_type<BloomFilter>, bytes_limit_, bloom_filter_hash_functions_, CLASSIC_BLOOM_FILTER_SEED))
{
}

void ApproximateSetRuntimeFilter::insert(ColumnPtr values, size_t first_row)
{
    insertIntoBloomFilter(values, first_row);
}

void ApproximateSetRuntimeFilter::insertIntoBloomFilter(const ColumnPtr & values, size_t first_row)
{
    const auto keys = getColumnInternals(values);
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
                    first_row);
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
                    first_row);
            },
        },
        bloom_filter);
}

ColumnPtr ApproximateSetRuntimeFilter::find(const ColumnWithTypeAndName & values, std::optional<size_t> & rows_passed) const
{
    const auto keys = getColumnInternals(values.column);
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

struct BloomFilterBitCounts
{
    size_t set_bit_count{0};
    size_t total_bit_count{0};
};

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

bool ApproximateSetRuntimeFilter::isWorthUsing(Float64 max_ratio_of_set_bits_in_bloom_filter) const
{
    const auto [set_bits, total_bits] = countBloomFilterBits(bloom_filter);

    /// If too many bits are set then it is likely that the filter will not filter out much.
    return static_cast<double>(set_bits) <= max_ratio_of_set_bits_in_bloom_filter * static_cast<double>(total_bits);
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

void AdaptiveSetRuntimeFilter::insert(ColumnPtr values)
{
    if (state_serialized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to insert into runtime filter after its state was serialized");

    key_range.insert(*values);
    insert(std::move(values), filter);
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
            [&](const ExactFilter & source_exact_filter) { insert(source_exact_filter.getValuesColumn(), filter); },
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
    if (data.build_state.hasPendingMerges())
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
        std::lock_guard lock(mutex);
        auto & filter = filters_by_name[key];
        if (!filter)
        {
            ProfileEvents::increment(ProfileEvents::RuntimeFiltersCreated);
            filter.reset(runtime_filter.release()); /// Save new filter.
            /// Record the readable structural name once because the map is keyed by the opaque rendezvous key.
            display_names.emplace(key, display_name);
            LOG_TRACE(getLogger("RuntimeFilter"), "Registered runtime filter '{}' under key '{}'", display_name, key);
        }
        else
        {
            filter->merge(*runtime_filter); /// Add all new keys to an existing filter.
            LOG_TRACE(getLogger("RuntimeFilter"), "Merged a partial into runtime filter '{}' under key '{}'", display_name, key);
        }
        /// The registration above already makes the filter findable by the probe side, so skipping
        /// the call below holds it in the registered-but-unfinished state that is otherwise transient.
        fiu_do_on(FailPoints::runtime_filter_skip_finish_insert, { return; });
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
        std::lock_guard lock(mutex);
        keys_left_to_join.insert(key);
    }

    bool isLeftToJoinBloomFilter(const String & key) const override
    {
        SharedLockGuard lock(mutex);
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
    UnorderedSetWithMemoryTracking<String> keys_left_to_join TSA_GUARDED_BY(mutex);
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
        ColumnWithTypeAndName set_values(
            exact_values, setTypeComparingBytes(key_casted.result_type), "__runtime_filter_in_values_" + key_name);
        auto future_set = std::make_shared<FutureSetFromTuple>(
            CityHash_v1_0_2::uint128{}, ASTPtr{}, ColumnsWithTypeAndName{set_values}, false, SizeLimits{});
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
