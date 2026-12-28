#include <Processors/Transforms/DistinctSetFilter.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/replaceNegativeZeros.h>
#include <Core/Block.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NullableUtils.h>
#include <Common/BitHelpers.h>
#include <Common/ColumnsHashing.h>
#include <Common/FailPoint.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <limits>
#include <unordered_map>

namespace DB
{

namespace ErrorCodes
{
    extern const int SET_SIZE_LIMIT_EXCEEDED;
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
extern const char distinct_transform_pause[];
extern const char distinct_transform_null_pause[];
extern const char distinct_transform_lc_pause[];
}

namespace
{

/// The cancellation flag is polled once per this many processed rows, between blocks of rows.
/// Keeping the poll out of the row loops leaves their per-row code exactly as it was before
/// polling was added (no extra branch and no call per row) while bounding the latency of a loop
/// to one block of rows.
constexpr size_t CANCELLATION_POLL_ROWS = 0x1000;

bool isCancelled(const std::atomic<bool> * cancellation_flag)
{
    return cancellation_flag && cancellation_flag->load(std::memory_order_acquire);
}

/// Fires `failpoint` (unless it is `nullptr`) and reports whether the query has been cancelled,
/// logging `cancel_message` when it has. Deliberately out of line: the `FailPointInjection` call,
/// the logging and the exception-handling padding around them must not end up inside a per-row
/// loop. When the check was written directly into a per-row lambda, the compiler stopped inlining
/// that lambda and turned its body into a real function call - with a stack frame and a stack
/// canary - executed once per processed row.
NO_INLINE bool pollCancellation(
    const std::atomic<bool> * cancellation_flag, const char * failpoint, const char * cancel_message)
{
    if (failpoint)
        FailPointInjection::pauseFailPoint(failpoint);

    if (isCancelled(cancellation_flag))
    {
        LOG_TEST(getLogger("DistinctSetFilter"), "{}", cancel_message);
        return true;
    }

    return false;
}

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

std::optional<IColumn::Filter> DistinctLowCardinalityFilter::buildMaskIfApplicable(
    const IColumn & column, size_t num_rows, const std::atomic<bool> * cancellation_flag)
{
    if (!lc_optimization_controller.isEnabled())
        return std::nullopt;

    const auto * lc = typeid_cast<const ColumnLowCardinality *>(&column);
    if (!lc)
        return std::nullopt;

    auto [mask, new_indices_count] = buildMask(*lc, num_rows, cancellation_flag);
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

std::pair<IColumn::Filter, size_t> DistinctLowCardinalityFilter::buildMask(
    const ColumnLowCardinality & column, size_t num_rows, const std::atomic<bool> * cancellation_flag)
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

    /// Scans the whole index column for new dictionary entries, setting `mask[row]` for the rows
    /// that introduce one.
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

    /// The scan is polled for cancellation once per block of rows. On cancellation it stops early:
    /// the partially built mask keeps its unset tail, whose rows are then treated as not-new, and
    /// the caller above drops the whole chunk once it observes the same cancellation.
    auto process = [&](const auto & col)
    {
        for (size_t begin = 0; begin < num_rows; begin += CANCELLATION_POLL_ROWS)
        {
            if (pollCancellation(
                    cancellation_flag,
                    begin ? FailPoints::distinct_transform_lc_pause : nullptr,
                    "Cancelled while building the LowCardinality mask"))
                return;

            const size_t end = std::min(begin + CANCELLATION_POLL_ROWS, num_rows);
            for (size_t row = begin; row < end; ++row)
                handle_index(static_cast<size_t>(col[row]), row);
        }
    };

    switch (index_type_size)
    {
        case sizeof(UInt8):
            process(assert_cast<const ColumnUInt8 &>(indexes_column).getData());
            break;
        case sizeof(UInt16):
            process(assert_cast<const ColumnUInt16 &>(indexes_column).getData());
            break;
        case sizeof(UInt32):
            process(assert_cast<const ColumnUInt32 &>(indexes_column).getData());
            break;
        case sizeof(UInt64):
            process(assert_cast<const ColumnUInt64 &>(indexes_column).getData());
            break;
        default:
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Unexpected size of index type for LowCardinality column in DistinctLowCardinalityFilter");
    }

    return {std::move(mask), state.seen_count - seen_count_before};
}

namespace
{

/// Builds the `DISTINCT` filter for a chunk: `filter[i] == 1` for rows whose key was not in the set yet (the
/// rows are inserted into the set). `mask[i] == 0` marks rows excluded from the deduplication - known
/// duplicates by the `LowCardinality` dictionary index, or `NULL`-key rows in the `skip_null_keys` mode -
/// which are never inserted; `mask` may be `nullptr`.
/// Returns the number of input rows processed: all of them, or the prefix before the observed cancellation.
/// On cancellation the unprocessed tail of `filter` is left uninitialized: the only caller that passes a
/// cancellation flag (`filterImpl`) discards the filter together with the rest of the chunk.
/// The hashing state is built once for the chunk so `withStateForAskedRows` keeps the upstream
/// key-preparation behavior of the selected state (lazy chunked packing for wide or cache-outgrowing
/// fixed keys, whole-block packing otherwise).
template <typename Method, typename State>
size_t buildDistinctFilter(
    Method & method,
    const ColumnRawPtrs & key_columns,
    const Sizes & key_sizes,
    IColumn::Filter & filter,
    const size_t rows,
    SetVariants & variants,
    const IColumn::Filter * mask,
    bool asks_few_rows,
    const std::atomic<bool> * cancellation_flag)
{
    /// Poll before constructing the state so a query cancelled before this chunk does not pay for
    /// key preparation. The failpoint is not fired here: the test oracle expects it inside the loops.
    if (pollCancellation(
            cancellation_flag,
            nullptr,
            mask ? "Cancelled while hashing rows with a mask"
                 : "Cancelled while hashing rows without a mask"))
        return 0;

    State state(
        key_columns,
        key_sizes,
        /*context=*/ nullptr,
        {.skips_rows = mask != nullptr, .asks_few_rows = asks_few_rows});

    if (mask)
    {
        for (size_t begin = 0; begin < rows; begin += CANCELLATION_POLL_ROWS)
        {
            if (begin
                && pollCancellation(
                    cancellation_flag,
                    FailPoints::distinct_transform_pause,
                    "Cancelled while hashing rows with a mask"))
                return begin;

            const size_t end = std::min(begin + CANCELLATION_POLL_ROWS, rows);
            for (size_t i = begin; i < end; ++i)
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
    }
    else
    {
        for (size_t begin = 0; begin < rows; begin += CANCELLATION_POLL_ROWS)
        {
            if (begin
                && pollCancellation(
                    cancellation_flag,
                    FailPoints::distinct_transform_pause,
                    "Cancelled while hashing rows without a mask"))
                return begin;

            const size_t end = std::min(begin + CANCELLATION_POLL_ROWS, rows);
            for (size_t i = begin; i < end; ++i)
            {
                auto emplace_result = state.emplaceKey(method.data, i, variants.string_pool);

                /// Emit the record if there is no such key in the current set yet.
                /// Skip it otherwise.
                filter[i] = emplace_result.isInserted();
            }
        }
    }

    return rows;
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
    const DistinctSetFilter::InsertionCheck & can_insert)
{
    typename Method::State state(key_columns, key_sizes, /*context=*/ nullptr);
    for (size_t i = 0; i < rows; ++i)
    {
        if (state.findKey(method.data, i, variants.string_pool).isFound())
        {
            filter[i] = 0;
            continue;
        }

        if (!can_insert(variants.estimateGrowthMemory(key_columns, i, 1)))
        {
            std::fill(filter.begin() + i, filter.end(), 0);
            return i;
        }

        const auto emplace_result = state.emplaceKey(method.data, i, variants.string_pool);
        chassert(emplace_result.isInserted());
        filter[i] = 1;
    }
    return rows;
}

/// Mark rows whose `LowCardinality` index is the dictionary's `NULL` entry with 0 in `keep`, allocating the
/// filter lazily on the first such row. The scan is polled for cancellation like the other row loops; when
/// the query is cancelled mid-scan it returns with `keep` partially built, and the caller above abandons the
/// chunk once it observes the same cancellation.
void markLowCardinalityNullRows(
    const ColumnLowCardinality & column, IColumn::Filter & keep, size_t num_rows, const std::atomic<bool> * cancellation_flag)
{
    const size_t null_index = column.getDictionary().getNullValueIndex();
    const IColumn & indexes_column = *column.getIndexesPtr();

    auto process = [&](const auto & indexes)
    {
        for (size_t begin = 0; begin < num_rows; begin += CANCELLATION_POLL_ROWS)
        {
            if (pollCancellation(
                    cancellation_flag,
                    begin ? FailPoints::distinct_transform_null_pause : nullptr,
                    "Cancelled while marking LowCardinality NULL rows"))
                return;

            const size_t end = std::min(begin + CANCELLATION_POLL_ROWS, num_rows);
            for (size_t row = begin; row < end; ++row)
            {
                if (static_cast<size_t>(indexes[row]) == null_index)
                {
                    if (keep.empty())
                        keep.assign(num_rows, static_cast<UInt8>(1));
                    keep[row] = 0;
                }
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
    const Block & header, const Names & columns, const SizeLimits & set_size_limits_, bool skip_null_keys_,
    const std::atomic<bool> * cancellation_flag_)
    : key_columns_pos(calculateDistinctKeyColumnsPositions(header, columns))
    , non_constant_columns_pos(calculateDistinctKeyColumnsPositions(header, {}))
    , data(std::make_unique<SetVariants>())
    , set_size_limits(set_size_limits_)
    , skip_null_keys(skip_null_keys_)
    , cancellation_flag(cancellation_flag_)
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

void DistinctSetFilter::dropRepeatedRows(Chunk & chunk) const
{
    const size_t num_rows = chunk.getNumRows();
    const auto groups = groupRowsOfReplicatedColumns(chunk.getColumns(), num_rows, key_columns_pos);
    if (!groups || groups->num_groups == num_rows)
        return;

    auto columns = chunk.detachColumns();
    const size_t rows_left = filterRowsOfGroups(columns, *groups, 1);
    chunk.setColumns(std::move(columns), rows_left);
}

void DistinctSetFilter::prepareForInsert(Chunk & chunk)
{
    chassert(hasKeyColumns());

    dropRepeatedRows(chunk);
    materializeChunk(chunk, non_constant_columns_pos);
    if (data->empty())
        initialize(getHashedKeyColumns(chunk.getColumns()).columns);
}

size_t DistinctSetFilter::estimateGrowthMemory(const Chunk & chunk) const
{
    size_t growth_memory = data->estimateGrowthMemory(getHashedKeyColumns(chunk.getColumns()).columns, 0, chunk.getNumRows());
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
    /// Packed keys live through insertion but are released before filtering copies the columns.
    const size_t prepared_keys_bytes = data->estimatePreparedKeysMemory(chunk.getNumRows(), key_sizes);
    return std::max<size_t>(chunk.allocatedBytes(), prepared_keys_bytes) + num_masks * mask_bytes;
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
    /// The number of processed rows is about the chunk of the caller, and the chunk of a checked insertion
    /// is prepared: `prepareForInsert` has dropped the repeated rows of it already.
    const size_t num_input_rows = chunk.getNumRows();
    if (!can_insert)
        dropRepeatedRows(chunk);

    /// The hash-set methods require materialized keys. Header constants are excluded from the keys
    /// and can remain compact when filtering the output.
    materializeChunk(chunk, non_constant_columns_pos);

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
            for (size_t begin = 0; begin < num_rows; begin += CANCELLATION_POLL_ROWS)
            {
                if (pollCancellation(
                        cancellation_flag,
                        begin ? FailPoints::distinct_transform_null_pause : nullptr,
                        "Cancelled while scanning the NULL map"))
                {
                    /// `keep` is local to this call, so the partially scanned filter can be
                    /// dropped right away together with the rest of the chunk.
                    return {{}, begin};
                }

                /// `num_rows` is `UInt64` while the loop bound is `size_t`: on platforms where the two
                /// are not the same type the deduction of `std::min` would fail, so convert explicitly.
                const size_t end = std::min(begin + CANCELLATION_POLL_ROWS, static_cast<size_t>(num_rows));
                for (size_t i = begin; i < end; ++i)
                    keep[i] = !(*keys.null_map)[i];
            }
        }

        /// `LowCardinality(Nullable)` keys are not unwrapped by `extractNestedColumnsAndNullMap`: their
        /// `NULL` rows are the rows referencing the dictionary's `NULL` entry.
        for (const auto * column : column_ptrs)
        {
            const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(column);
            if (!low_cardinality || !low_cardinality->nestedIsNullable())
                continue;

            markLowCardinalityNullRows(*low_cardinality, keep, num_rows, cancellation_flag);
            if (isCancelled(cancellation_flag))
                return {{}, 0};
        }
    }

    std::optional<IColumn::Filter> lc_mask;

    if (!can_insert && key_columns_pos.size() == 1)
    {
        lc_mask = lc_filter.buildMaskIfApplicable(*column_ptrs[0], num_rows, cancellation_flag);
        if (isCancelled(cancellation_flag))
            return {{}, 0};

        /// An empty mask means that this chunk contains no candidate rows.
        if (lc_mask && lc_mask->empty())
            return {{}, num_input_rows};
    }

    /// The `NULL`-key rows and the rows that are known duplicates by their `LowCardinality` index are
    /// masked out of the deduplication the same way.
    const IColumn::Filter * mask = nullptr;
    if (lc_mask && !keep.empty())
    {
        for (size_t begin = 0; begin < num_rows; begin += CANCELLATION_POLL_ROWS)
        {
            if (pollCancellation(
                    cancellation_flag,
                    begin ? FailPoints::distinct_transform_pause : nullptr,
                    "Cancelled while intersecting the LowCardinality mask"))
                return {{}, 0};

            const size_t end = std::min(begin + CANCELLATION_POLL_ROWS, static_cast<size_t>(num_rows));
            for (size_t i = begin; i < end; ++i)
                (*lc_mask)[i] &= keep[i];
        }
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
    size_t processed_rows = num_input_rows;

    data->callOnMethod([&](auto & method)
    {
        /// The insertion-check path serves `ExternalDistinctTransform`, which passes no cancellation
        /// flag, so only the bulk path below is polled.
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
                    processed_rows = buildDistinctFilter<Method, State>(
                        method, column_ptrs, key_sizes, filter_values, num_rows, *data, mask, asks_few_rows, cancellation_flag);
                });
        }
    });

    /// The bulk path abandons the rest of the chunk once it observes a cancellation. Its caller
    /// (`DistinctTransform`) drops the returned chunk as soon as it sees the same flag, so filtering the
    /// columns here would only allocate copies that are thrown away. The insertion-check path has no
    /// cancellation flag: `ExternalDistinctTransform` must keep the accepted prefix to spill it.
    /// Because the filter is discarded here too, `buildDistinctFilter` leaves its unprocessed tail
    /// uninitialized instead of zeroing it.
    if (isCancelled(cancellation_flag))
        return {{}, processed_rows};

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

    /// When every row is a new distinct value, the columns are kept unchanged, without copying.
    if (num_selected != num_rows)
    {
        for (auto & column : columns)
            column = column->filter(filter_values, num_selected);
    }

    chunk.setColumns(std::move(columns), num_selected);
    return {std::move(chunk), processed_rows};
}

}
