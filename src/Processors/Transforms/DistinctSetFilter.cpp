#include <Processors/Transforms/DistinctSetFilter.h>
#include <base/scope_guard.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnSparse.h>
#include <Columns/IndexedBlockView.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/replaceNegativeZeros.h>
#include <Core/Block.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NullableUtils.h>
#include <Common/BitHelpers.h>
#include <Common/ColumnsHashing.h>
#include <Common/ProfileEvents.h>
#include <Common/assert_cast.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <limits>
#include <unordered_map>

namespace ProfileEvents
{
    extern const Event ReplicatedColumnsRepeatedRowsSkipped;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int SET_SIZE_LIMIT_EXCEEDED;
    extern const int LOGICAL_ERROR;
}

ColumnNumbers calculateDistinctKeyColumnsPositions(const Block & header, const Names & columns)
{
    const size_t num_columns = columns.empty() ? header.columns() : columns.size();
    ColumnNumbers key_columns_pos;
    key_columns_pos.reserve(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
    {
        const auto pos = columns.empty() ? i : header.getPositionByName(columns[i]);
        const auto & col = header.getByPosition(pos).column;
        if (col && !isColumnConst(*col))
            key_columns_pos.emplace_back(pos);
    }
    return key_columns_pos;
}

void LCOptimizationController::update(size_t num_rows, size_t new_indices_in_chunk)
{
    if (state != State::Observing)
        return;

    ++chunks_observed;
    rows_observed += num_rows;
    new_indices_observed += new_indices_in_chunk;

    if (chunks_observed >= OBSERVATION_CHUNK_COUNT)
    {
        double new_index_rate = static_cast<double>(new_indices_observed) / static_cast<double>(rows_observed);

        /// Disable when the mask is almost a no-op: nearly every row introduces
        /// a new dictionary index, so the bitmap bookkeeping is pure overhead.
        if (new_index_rate >= NEW_INDEX_RATE_THRESHOLD)
            state = State::Disabled;
        else
            state = State::Enabled;
    }
}

struct DistinctLowCardinalityFilter::DictionariesState
{
    using LCDictionaryKey = ColumnsHashing::LowCardinalityDictionaryCache::DictionaryKey;
    using LCDictionaryKeyHash = ColumnsHashing::LowCardinalityDictionaryCache::DictionaryKeyHash;

    struct LCDictState
    {
        explicit LCDictState(size_t dictionary_size) : seen_indices(dictionary_size, UInt8{0})
        {
        }

        /// `seen_indices[idx] == 1` means dictionary index `idx` has been seen at least once for this
        /// dictionary identity.
        PODArray<UInt8> seen_indices;

        /// Number of dictionary indices we have seen at least once. When this
        /// reaches the dictionary size, any future row for the parent chunk cannot
        /// introduce a new distinct value.
        UInt64 seen_count = 0;
    };

    /// Per-dictionary state which may cover multiple `IColumn` instances.
    UnorderedMapWithMemoryTracking<LCDictionaryKey, LCDictState, LCDictionaryKeyHash> lc_dict_states;
};

DistinctLowCardinalityFilter::DistinctLowCardinalityFilter()
    : dictionaries_state(std::make_unique<DictionariesState>())
{
}

DistinctLowCardinalityFilter::~DistinctLowCardinalityFilter() = default;

std::optional<IColumn::Filter> DistinctLowCardinalityFilter::buildMaskIfApplicable(const IColumn & column, size_t num_rows)
{
    if (!lc_optimization_controller.isEnabled())
        return std::nullopt;

    const auto * lc = typeid_cast<const ColumnLowCardinality *>(&column);
    if (!lc)
        return std::nullopt;

    auto [mask, new_indices_count] = buildMask(*lc, num_rows);
    lc_optimization_controller.update(num_rows, new_indices_count);

    if (!lc_optimization_controller.isEnabled())
    {
        dictionaries_state.reset();
        total_byte_count = 0;
    }

    return std::optional<IColumn::Filter>(std::move(mask));
}

size_t DistinctLowCardinalityFilter::estimateGrowthMemory(const IColumn & column) const
{
    if (!lc_optimization_controller.isEnabled() || column.empty())
        return 0;

    const auto * lc = typeid_cast<const ColumnLowCardinality *>(&column);
    if (!lc)
        return 0;

    const auto & dictionary = lc->getDictionary();
    const DictionariesState::LCDictionaryKey dict_key{dictionary.getHash(), dictionary.size()};
    if (dictionaries_state->lc_dict_states.contains(dict_key))
        return 0;

    return dictionary.size();
}

std::pair<IColumn::Filter, size_t> DistinctLowCardinalityFilter::buildMask(const ColumnLowCardinality & column, size_t num_rows)
{
    const auto & dictionary = column.getDictionary();
    const auto dict_size = dictionary.size();

    const DictionariesState::LCDictionaryKey dict_key{dictionary.getHash(), dict_size};

    /// The dictionary identity includes its size, so each bitmap is allocated once and never resized.
    auto [it, inserted] = dictionaries_state->lc_dict_states.try_emplace(dict_key, dict_size);
    auto & state = it->second;
    chassert(state.seen_indices.size() == dict_size);
    chassert(state.seen_count <= dict_size);
    if (inserted)
        total_byte_count += state.seen_indices.allocated_bytes();

    /// If we've already seen all dictionary indices for this dictionary, then no row in this chunk
    /// (and also other chunks with the same dictionary) can produce a new distinct value.
    if (state.seen_count == dict_size)
        return {{}, 0};

    const auto seen_count_before = state.seen_count;
    auto & seen = state.seen_indices;

    const auto index_type_size = column.getSizeOfIndexType();
    const IColumn & indexes_column = *column.getIndexesPtr();

    IColumn::Filter mask;

    auto handle_index = [&](size_t idx, size_t row)
    {
        chassert(idx < dict_size);
        if (!seen[idx])
        {
            seen[idx] = 1;
            ++state.seen_count;

            if (mask.empty())
                mask.resize_fill(num_rows);

            mask[row] = 1;
        }
    };

    switch (index_type_size)
    {
        case sizeof(UInt8):
        {
            const auto & col = assert_cast<const ColumnUInt8 &>(indexes_column).getData();
            for (size_t row = 0; row < num_rows; ++row)
                handle_index(static_cast<size_t>(col[row]), row);
            break;
        }
        case sizeof(UInt16):
        {
            const auto & col = assert_cast<const ColumnUInt16 &>(indexes_column).getData();
            for (size_t row = 0; row < num_rows; ++row)
                handle_index(static_cast<size_t>(col[row]), row);
            break;
        }
        case sizeof(UInt32):
        {
            const auto & col = assert_cast<const ColumnUInt32 &>(indexes_column).getData();
            for (size_t row = 0; row < num_rows; ++row)
                handle_index(static_cast<size_t>(col[row]), row);
            break;
        }
        case sizeof(UInt64):
        {
            const auto & col = assert_cast<const ColumnUInt64 &>(indexes_column).getData();
            for (size_t row = 0; row < num_rows; ++row)
                handle_index(static_cast<size_t>(col[row]), row);
            break;
        }
        default:
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Unexpected size of index type for LowCardinality column in DistinctLowCardinalityFilter");
    }

    return {std::move(mask), state.seen_count - seen_count_before};
}

namespace
{

using FirstReferenceRows = PaddedPODArray<size_t>;

/// Builds the `DISTINCT` filter for a chunk: `filter[i] == 1` for rows whose key was not in the set yet (the
/// rows are inserted into the set). `mask[i] == 0` marks rows excluded from the deduplication - known
/// duplicates by the `LowCardinality` dictionary index, or `NULL`-key rows in the `skip_null_keys` mode -
/// which are never inserted; `mask` may be `nullptr`.
template <typename Method, typename State>
void buildDistinctFilter(
    Method & method,
    const ColumnRawPtrs & key_columns,
    const Sizes & key_sizes,
    IColumn::Filter & filter,
    const size_t rows,
    SetVariants & variants,
    const IColumn::Filter * mask,
    bool asks_few_rows)
{
    State state(key_columns, key_sizes, /*context=*/ nullptr, {.skips_rows = mask != nullptr, .asks_few_rows = asks_few_rows});

    if (mask)
    {
        for (size_t i = 0; i < rows; ++i)
        {
            if (!(*mask)[i])
            {
                /// The row is excluded from the deduplication, skip insertion.
                filter[i] = 0;
                continue;
            }

            auto emplace_result = state.emplaceKey(method.data, i, variants.string_pool);
            filter[i] = emplace_result.isInserted();
        }
    }
    else
    {
        for (size_t i = 0; i < rows; ++i)
        {
            auto emplace_result = state.emplaceKey(method.data, i, variants.string_pool);

            /// Emit the record if there is no such key in the current set yet.
            /// Skip it otherwise.
            filter[i] = emplace_result.isInserted();
        }
    }
}

/// Keep checked insertion out of line to leave the bulk-insertion loop's generated code compact.
template <typename Method>
NO_INLINE size_t buildDistinctFilterWithInsertionCheck(
    Method & method,
    const ColumnRawPtrs & key_columns,
    const Sizes & key_sizes,
    IColumn::Filter & filter,
    const size_t rows,
    SetVariants & variants,
    const DistinctSetFilter::InsertionCheck & can_insert,
    const ColumnIndex * value_indexes = nullptr)
{
    typename Method::State state(
        key_columns, key_sizes, /*context=*/ nullptr, {.skips_rows = value_indexes != nullptr, .asks_few_rows = value_indexes != nullptr});
    for (size_t i = 0; i < rows; ++i)
    {
        const size_t position = value_indexes ? value_indexes->getIndexAt(i) : i;
        if (state.findKey(method.data, position, variants.string_pool).isFound())
        {
            filter[i] = 0;
            continue;
        }

        if (!can_insert(variants.estimateGrowthMemory(key_columns, position, 1)))
        {
            std::fill(filter.begin() + i, filter.end(), 0);
            return i;
        }

        const auto emplace_result = state.emplaceKey(method.data, position, variants.string_pool);
        chassert(emplace_result.isInserted());
        filter[i] = 1;
    }
    return rows;
}

/// Mark rows whose `LowCardinality` index is the dictionary's `NULL` entry with 0 in `keep`, allocating the
/// filter lazily on the first such row.
void markLowCardinalityNullRows(const ColumnLowCardinality & column, IColumn::Filter & keep, size_t num_rows)
{
    const size_t null_index = column.getDictionary().getNullValueIndex();
    const IColumn & indexes_column = *column.getIndexesPtr();

    auto process = [&](const auto & indexes)
    {
        for (size_t row = 0; row < num_rows; ++row)
        {
            if (static_cast<size_t>(indexes[row]) == null_index)
            {
                if (keep.empty())
                    keep.assign(num_rows, static_cast<UInt8>(1));
                keep[row] = 0;
            }
        }
    };

    switch (column.getSizeOfIndexType())
    {
        case sizeof(UInt8): process(assert_cast<const ColumnUInt8 &>(indexes_column).getData()); break;
        case sizeof(UInt16): process(assert_cast<const ColumnUInt16 &>(indexes_column).getData()); break;
        case sizeof(UInt32): process(assert_cast<const ColumnUInt32 &>(indexes_column).getData()); break;
        case sizeof(UInt64): process(assert_cast<const ColumnUInt64 &>(indexes_column).getData()); break;
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of index type for LowCardinality column in DistinctSetFilter");
    }
}

}

DistinctSetFilter::DistinctSetFilter(
    const Block & header, const Names & columns, const SizeLimits & set_size_limits_, bool skip_null_keys_)
    : key_columns_pos(calculateDistinctKeyColumnsPositions(header, columns))
    , data(std::make_unique<SetVariants>())
    , set_size_limits(set_size_limits_)
    , skip_null_keys(skip_null_keys_)
{
    key_types.reserve(key_columns_pos.size());
    for (const auto pos : key_columns_pos)
        key_types.push_back(header.getByPosition(pos).type);

    if (skip_null_keys)
    {
        /// A constant `NULL` key component is not a key column (constants are excluded above), but it makes
        /// every key contain a `NULL`, so with the skipping enabled nothing can be emitted at all.
        const size_t num_columns = columns.empty() ? header.columns() : columns.size();
        for (size_t i = 0; i < num_columns; ++i)
        {
            const auto pos = columns.empty() ? i : header.getPositionByName(columns[i]);
            const auto & col = header.getByPosition(pos).column;
            if (col && isColumnConst(*col) && col->isNullAt(0))
                has_const_null_key = true;
        }
    }
}

size_t DistinctSetFilter::getTotalRowCount() const
{
    return data->getTotalRowCount();
}

size_t DistinctSetFilter::getTotalByteCount() const
{
    return data->getTotalByteCount() + lc_filter.getTotalByteCount();
}

namespace
{

/// Keeps the set alive while its reader materializes owning columns one batch at a time.
template <typename Method>
class KeyExtractorImpl final : public SeenGroupExtractor
{
public:
    KeyExtractorImpl(
        const Method & method, std::unique_ptr<SetVariants> data_, DataTypes key_types, Sizes key_sizes)
        : data(std::move(data_))
        , reader(method, std::move(key_types), std::move(key_sizes))
    {
    }

    SeenGroups next(size_t max_rows, size_t max_bytes) override
    {
        if (!data)
            return {};

        auto columns = reader.read(max_rows, max_bytes);

        /// Returned columns own their values, including strings extracted from the arena.
        if (reader.atEnd())
            data.reset();

        /// A set retains each key once; the merge sees every key as one row seen before spilling.
        const size_t rows = columns.front()->size();
        auto seen_rows = ColumnConst::create(ColumnUInt8::create(1, UInt8{1}), rows);
        return {.keys = std::move(columns), .seen_rows = std::move(seen_rows)};
    }

    [[nodiscard]] size_t getTotalByteCount() const override
    {
        return data ? data->getTotalByteCount() : 0;
    }

private:
    std::unique_ptr<SetVariants> data;
    SetMethodKeyReader<Method> reader;
};

}

SpillKeyRepresentation DistinctSetFilter::getKeyRepresentation() const
{
    chassert(!data->empty());
    return data->type == SetVariants::Type::hashed ? SpillKeyRepresentation::Hash128 : SpillKeyRepresentation::Columns;
}

std::unique_ptr<SeenGroupExtractor> DistinctSetFilter::extractSeenGroups() &&
{
    chassert(!skip_null_keys);
    chassert(getTotalRowCount() > 0);

    if (getKeyRepresentation() == SpillKeyRepresentation::Hash128)
        key_types = {make_intrusive<DataTypeUInt128>()};

    auto create_extractor = [this]<typename Method>(const Method & method) -> std::unique_ptr<SeenGroupExtractor>
    {
        return std::make_unique<KeyExtractorImpl<Method>>(
            method, std::move(data), std::move(key_types), std::move(key_sizes));
    };

    return data->callOnMethod(create_extractor);
}

DistinctSetFilter::HashedKeyColumns DistinctSetFilter::getHashedKeyColumns(const Columns & columns) const
{
    HashedKeyColumns keys;
    keys.columns.reserve(key_columns_pos.size());
    for (const auto pos : key_columns_pos)
        keys.columns.push_back(columns[pos].get());

    /// Hash tables compare floating point keys bitwise, but `-0.` is equal to `0.`.
    replaceNegativeZeros(keys.columns, keys.holder);

    if (skip_null_keys)
        keys.null_map_holder = extractNestedColumnsAndNullMap(keys.columns, keys.null_map);
    return keys;
}

void DistinctSetFilter::initialize(const ColumnRawPtrs & key_columns)
{
    data->init(SetVariants::chooseMethod(key_columns, key_sizes));
}

const IndexedValues * DistinctSetFilter::getIndexedKeys(const Columns & columns) const
{
    return skip_null_keys ? nullptr : indexed_keys.find(columns, key_columns_pos);
}

void DistinctSetFilter::prepareForInsert(Chunk & chunk)
{
    chassert(hasKeyColumns());

    /// Expand only the keys the hash set will read by row. Indexed keys can
    /// reuse their mapping, and the remaining columns only need to support filtering.
    const auto * keys = getIndexedKeys(chunk.getColumns());
    if (!keys)
        materializeChunk(chunk, key_columns_pos);

    if (data->empty())
        initialize(keys ? getRawColumnPointers(keys->values) : getHashedKeyColumns(chunk.getColumns()).columns);
}

size_t DistinctSetFilter::estimateGrowthMemory(const Chunk & chunk) const
{
    /// All rows at one stored position contribute at most one new set entry.
    size_t growth_memory = 0;
    if (const auto * keys = getIndexedKeys(chunk.getColumns()))
        growth_memory = data->estimateGrowthMemory(getRawColumnPointers(keys->values), 0, keys->values.front()->size());
    else
        growth_memory = data->estimateGrowthMemory(getHashedKeyColumns(chunk.getColumns()).columns, 0, chunk.getNumRows());
    if (key_columns_pos.size() == 1)
    {
        const size_t bitmap_growth = lc_filter.estimateGrowthMemory(*chunk.getColumns()[key_columns_pos.front()]);
        if (common::addOverflow(growth_memory, bitmap_growth, growth_memory))
            return std::numeric_limits<size_t>::max();
    }
    return growth_memory;
}

size_t DistinctSetFilter::estimateFilteringMemory(const Chunk & chunk) const
{
    /// The output filter and the optional `LowCardinality` mask can coexist with the copied columns. In
    /// `skip_null_keys` mode, so can the mask of the rows without a `NULL` key and the null map that combines
    /// several `Nullable` key columns. Round up all masks to cover the allocation rounding of those that are
    /// resized.
    const size_t mask_bytes = roundUpToPowerOfTwoOrZero(
        chunk.getNumRows() * sizeof(IColumn::Filter::value_type) + IColumn::Filter::pad_left + IColumn::Filter::pad_right);
    const size_t num_masks = skip_null_keys ? 4 : 2;

    /// Indexed hash keys reserve one first row per stored position. Like packed keys, these
    /// row numbers are released before filtering copies the columns.
    const auto * indexed_hash_keys = data->type == SetVariants::Type::hashed ? getIndexedKeys(chunk.getColumns()) : nullptr;
    const size_t insertion_bytes = indexed_hash_keys
        ? PODArrayDetails::minimum_memory_for_elements(
            indexed_hash_keys->values.front()->size(), sizeof(FirstReferenceRows::value_type),
            FirstReferenceRows::pad_left, FirstReferenceRows::pad_right)
        : data->estimatePreparedKeysMemory(chunk.getNumRows(), key_sizes);
    return std::max<size_t>(chunk.allocatedBytes(), insertion_bytes) + num_masks * mask_bytes;
}

Chunk DistinctSetFilter::filter(Chunk chunk)
{
    return filterImpl(std::move(chunk), nullptr).chunk;
}

DistinctSetFilter::FilterResult DistinctSetFilter::filterWithInsertionCheck(Chunk chunk, const InsertionCheck & can_insert)
{
    chassert(!skip_null_keys);
    chassert(!data->empty());
    return filterImpl(std::move(chunk), &can_insert);
}

/// `ExternalDistinctTransform` uses `can_insert` when the estimate for inserting a whole chunk would
/// exceed the spill threshold. That estimate assumes every row adds a new key, but duplicates need
/// no set growth. Checking actual new keys one at a time can therefore postpone or avoid spilling.
/// Before each new key is inserted, the callback receives the estimated additional bytes for hash
/// table growth and storage of string keys. The caller checks whether this fits the remaining memory
/// budget while leaving room for temporary allocations and starting a spill. Existing keys skip the
/// callback. Returning `true` permits insertion; `false` stops before that row so the caller can emit
/// the accepted prefix and spill the unprocessed suffix. The result contains the newly inserted rows
/// and the number of input rows processed, including duplicates. A null pointer selects bulk insertion
/// of the whole chunk without per-key budget checks.
DistinctSetFilter::FilterResult DistinctSetFilter::filterImpl(Chunk chunk, const InsertionCheck * can_insert)
{
    if (const auto * keys = getIndexedKeys(chunk.getColumns()))
    {
        SCOPE_EXIT({ indexed_keys.clear(); });
        return filterIndexedKeys(std::move(chunk), *keys, can_insert);
    }

    /// The indexed path returned above. Expand the remaining keys for the hash
    /// set, leaving payload columns and header constants untouched.
    materializeChunk(chunk, key_columns_pos);

    const auto num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();

    /// The consumer skips rows with a `NULL` in any key component, so they carry no value downstream.
    /// Instead of pre-filtering the chunk, the `NULL` rows are masked out of the deduplication: they are
    /// neither inserted into the set nor selected for the output, and they leave the chunk together with
    /// the duplicates in the single filtering at the end. `getHashedKeyColumns` also replaces the nullable
    /// key pointers with their nested columns, so the keys are hashed by the nested values, the same way
    /// the set fill hashes them (the values at the masked rows are never read).
    auto keys = getHashedKeyColumns(columns);
    auto & column_ptrs = keys.columns;

    /// Declared outside of the branch: the deduplication mask below may point at it.
    IColumn::Filter keep;
    if (skip_null_keys)
    {
        if (keys.null_map && !memoryIsZero(keys.null_map->data(), 0, num_rows))
        {
            keep.resize(num_rows);
            for (size_t i = 0; i < num_rows; ++i)
                keep[i] = !(*keys.null_map)[i];
        }

        /// `LowCardinality(Nullable)` keys are not unwrapped by `extractNestedColumnsAndNullMap`: their
        /// `NULL` rows are the rows referencing the dictionary's `NULL` entry.
        for (const auto * column : column_ptrs)
            if (const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(column);
                low_cardinality && low_cardinality->nestedIsNullable())
                markLowCardinalityNullRows(*low_cardinality, keep, num_rows);
    }

    std::optional<IColumn::Filter> lc_mask;

    if (!can_insert && key_columns_pos.size() == 1)
    {
        lc_mask = lc_filter.buildMaskIfApplicable(*column_ptrs[0], num_rows);

        /// An empty mask means that this chunk contains no candidate rows.
        if (lc_mask && lc_mask->empty())
            return {{}, num_rows};
    }

    /// The `NULL`-key rows and the rows that are known duplicates by their `LowCardinality` index are
    /// masked out of the deduplication the same way.
    const IColumn::Filter * mask = nullptr;
    if (lc_mask && !keep.empty())
    {
        for (size_t i = 0; i < num_rows; ++i)
            (*lc_mask)[i] &= keep[i];
        mask = &*lc_mask;
    }
    else if (lc_mask)
        mask = &*lc_mask;
    else if (!keep.empty())
        mask = &keep;

    if (data->empty())
        initialize(column_ptrs);

    const auto old_set_size = data->getTotalRowCount();
    IColumn::Filter filter_values(num_rows);
    size_t processed_rows = num_rows;

    data->callOnMethod([&](auto & method)
    {
        if (can_insert)
            processed_rows = buildDistinctFilterWithInsertionCheck(
                method, column_ptrs, key_sizes, filter_values, num_rows, *data, *can_insert);
        else
        {
            using Method = std::decay_t<decltype(method)>;
            ColumnsHashing::withStateForAskedRows<typename Method::State>(
                num_rows,
                mask != nullptr,
                [&] { return countBytesInFilter(*mask); },
                [&]<typename State>(bool asks_few_rows) ALWAYS_INLINE
                {
                    buildDistinctFilter<Method, State>(
                        method, column_ptrs, key_sizes, filter_values, num_rows, *data, mask, asks_few_rows);
                });
        }
    });

    chunk.setColumns(std::move(columns), num_rows);
    return keepNewRows(std::move(chunk), filter_values, old_set_size, processed_rows);
}

DistinctSetFilter::FilterResult DistinctSetFilter::filterIndexedKeys(
    Chunk chunk, const IndexedValues & keys, const InsertionCheck * can_insert)
{
    const size_t num_rows = chunk.getNumRows();

    /// Hash tables compare floating point keys bitwise, but `-0.` is equal to `0.`.
    auto values = getRawColumnPointers(keys.values);
    Columns normalized_keys;
    replaceNegativeZeros(values, normalized_keys);

    if (data->empty())
        initialize(values);

    const auto old_set_size = data->getTotalRowCount();
    size_t processed_rows = num_rows;
    IColumn::Filter filter_values(num_rows, 0);
    data->callOnMethod([&](auto & method)
    {
        if (can_insert)
        {
            processed_rows = buildDistinctFilterWithInsertionCheck(
                method, values, key_sizes, filter_values, num_rows, *data, *can_insert, &keys.indexes);
            return;
        }

        /// Different positions can hold equal keys, so insert them in first occurrence order.
        using Method = std::decay_t<decltype(method)>;
        const size_t num_values = values.front()->size();
        size_t visited = 0;
        if constexpr (std::is_same_v<Method, SetMethodHashed<typename Method::Data>>)
        {
            /// After `ARRAY JOIN`, first occurrences often visit positions 0, 1, ... in order.
            /// Give `HashMethodHashed` that exact range so it can prepare the hashes in batches.
            FirstReferenceRows first_rows;
            first_rows.reserve_exact(num_values);
            bool is_prefix = true;
            keys.indexes.forEachFirstReference(num_values, 0, num_rows, [&](size_t row, size_t position)
            {
                is_prefix &= position == first_rows.size();
                first_rows.push_back(row);
            });
            visited = first_rows.size();
            typename Method::State state(values, key_sizes, nullptr,
                {.end = is_prefix ? visited : num_values, .skips_rows = !is_prefix, .asks_few_rows = !is_prefix});
            const ColumnIndexView indexes(keys.indexes);
            for (size_t i = 0; i < visited; ++i)
            {
                const size_t row = first_rows[i];
                const size_t position = is_prefix ? i : indexes[row];
                filter_values[row] = state.emplaceKey(method.data, position, data->string_pool).isInserted();
            }
        }
        else
        {
            typename Method::State state(values, key_sizes, nullptr, {.skips_rows = true, .asks_few_rows = true});
            keys.indexes.forEachFirstReference(num_values, 0, num_rows, [&](size_t row, size_t position)
            {
                filter_values[row] = state.emplaceKey(method.data, position, data->string_pool).isInserted();
                ++visited;
            });
        }
        ProfileEvents::increment(ProfileEvents::ReplicatedColumnsRepeatedRowsSkipped, num_rows - visited);
    });

    return keepNewRows(std::move(chunk), filter_values, old_set_size, processed_rows);
}

DistinctSetFilter::FilterResult DistinctSetFilter::keepNewRows(
    Chunk chunk, const IColumn::Filter & filter_values, size_t old_set_size, size_t processed_rows)
{
    const auto new_set_size = data->getTotalRowCount();
    const size_t num_selected = new_set_size - old_set_size;

    /// A `LowCardinality` dictionary can grow the retained bitmap memory without adding new keys. With the
    /// 'throw' overflow mode `check` throws; with 'break' it returns false: the limit is recorded (see
    /// `isLimitReached`), but the new rows of the current chunk are still returned - their keys are already
    /// in the set, and 'break' means return a partial result as if the source data ran out, not discard it.
    if (!set_size_limits.check(new_set_size, getTotalByteCount(), "DISTINCT", ErrorCodes::SET_SIZE_LIMIT_EXCEEDED))
        limit_reached = true;

    if (num_selected == 0)
        return {{}, processed_rows};

    chunk.filter(filter_values, num_selected);
    return {std::move(chunk), processed_rows};
}

}
