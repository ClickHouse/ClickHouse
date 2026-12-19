#include <Interpreters/RowRefs.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnVector.h>
#include <Columns/IColumn.h>
#include <Core/Joins.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/HashJoin/ScatteredBlock.h>
#include <Interpreters/HashJoin/gatherJoinOutputColumns.h>
#include <Interpreters/RowDataStore.h>
#include <base/Decimal.h>
#include <base/sort.h>
#include <base/types.h>
#include <Common/CacheLine.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/RadixSort.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <algorithm>
#include <limits>
#include <mutex>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_TYPE_OF_FIELD;
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace FailPoints
{
extern const char stored_columns_index_throw_on_add[];
}

namespace
{

/// maps enum values to types
template <typename F>
void callWithType(TypeIndex type, F && f)
{
    WhichDataType which(type);

#define DISPATCH(TYPE) \
    if (which.idx == TypeIndex::TYPE) \
        return f(TYPE());

    FOR_NUMERIC_TYPES(DISPATCH)
    DISPATCH(Decimal32)
    DISPATCH(Decimal64)
    DISPATCH(Decimal128)
    DISPATCH(Decimal256)
    DISPATCH(Decimal512)
    DISPATCH(DateTime64)
#undef DISPATCH

    UNREACHABLE();
}

/// Entries are sorted by the ASOF key in ascending order with a stable sort, so equal keys keep the insertion order.
/// Among equal keys the lookup returns the row adjacent to the searched value:
/// the last inserted one for `>` and `>=`, the first inserted one for `<` and `<=`.
template <typename TKey, ASOFJoinInequality inequality>
class SortedLookupVector : public SortedLookupVectorBase
{
    struct Entry
    {
        TKey value;
        uint32_t row_ref_index;

        Entry() = delete;
        Entry(TKey value_, uint32_t row_ref_index_)
            : value(value_)
            , row_ref_index(row_ref_index_)
        { }

    };

    struct LessEntryOperator
    {
        ALWAYS_INLINE bool operator()(const Entry & lhs, const Entry & rhs) const
        {
            return lhs.value < rhs.value;
        }
    };

    /// Decimal and DateTime64 wrap an integer, radix sort works on it.
    using KeyNative = NativeType<TKey>;
    static constexpr bool can_radix_sort = std::is_arithmetic_v<KeyNative> && !is_floating_point<KeyNative>;

public:
    using Entries = PODArrayWithStackMemory<Entry, sizeof(Entry)>;
    using RowRefs = PODArrayWithStackMemory<RowRef, sizeof(RowRef)>;

    /// Greater and GreaterOrEquals take the last entry before the boundary found by `boundSearch`, the other two take the boundary itself.
    static constexpr bool take_last = (inequality == ASOFJoinInequality::Greater || inequality == ASOFJoinInequality::GreaterOrEquals);
    /// Less and GreaterOrEquals need the first entry greater than the value, the other two the first entry not less than it.
    static constexpr bool use_upper_bound = (inequality == ASOFJoinInequality::Less || inequality == ASOFJoinInequality::GreaterOrEquals);

    void insert(const IColumn & asof_column, UInt32 block_no, size_t row_num) override
    {
        using ColumnType = ColumnVectorOrDecimal<TKey>;
        const auto & column = assert_cast<const ColumnType &>(asof_column);
        TKey key = column.getElement(row_num);

        chassert(!sorted.load(std::memory_order_acquire));

        entries.emplace_back(key, static_cast<UInt32>(row_refs.size()));
        row_refs.emplace_back(RowRef(block_no, row_num));
    }

    /// The entries that a value skips are a prefix of the vector, and the boundary is its end:
    /// upper_bound skips the entries not greater than the value, lower_bound skips the entries less than it.
    static ALWAYS_INLINE bool skips(TKey value, const TKey & entry)
    {
        if constexpr (use_upper_bound)
            return value >= entry;
        else
            return value > entry;
    }

    ALWAYS_INLINE bool skipsEntry(TKey value, size_t pos) const
    {
        chassert(pos < entries.size());
        return skips(value, entries[pos].value);
    }

    /// Unrolled version of upper_bound and lower_bound
    /// Loosely based on https://web.archive.org/web/20190917063426/https://academy.realm.io/posts/how-we-beat-cpp-stl-binary-search/
    /// In the future it'd interesting to replace it with a B+Tree Layout as described
    /// at https://en.algorithmica.org/hpc/data-structures/s-tree/
    size_t boundSearch(TKey value, size_t low, size_t size) const
    {
        /// This is a single binary search iteration as a macro to unroll.
#define BOUND_ITERATION \
    { \
        size_t half = size / 2; \
        size_t other_half = size - half; \
        size_t probe = low + half; \
        size_t other_low = low + other_half; \
        size = half; \
        low = skipsEntry(value, probe) ? other_low : low; \
    }

        while (size >= 8)
        {
            BOUND_ITERATION
            BOUND_ITERATION
            BOUND_ITERATION
        }

        while (size > 0)
        {
            BOUND_ITERATION
        }

#undef BOUND_ITERATION
        return low;
    }

    static constexpr size_t max_gallop_step = 16;
    /// The distance that galloping covers: 1 + 2 + ... + `max_gallop_step`.
    static constexpr size_t max_near_distance = 2 * max_gallop_step - 1;
    static constexpr size_t near_distance_fraction = 64;

    /// The same boundary as `boundSearch(value, 0, size)`: gallops from `hint` towards it, then binary-searches the remaining range.
    size_t boundSearchFrom(TKey value, size_t hint) const
    {
        const size_t size = entries.size();
        chassert(hint <= size);

        if (hint < size && skipsEntry(value, hint))
        {
            size_t low = hint + 1;
            for (size_t step = 1; step <= max_gallop_step; step *= 2)
            {
                const size_t probe = low + step - 1;
                if (probe >= size)
                    break;
                if (!skipsEntry(value, probe))
                    return boundSearch(value, low, probe - low);
                low = probe + 1;
            }
            return boundSearch(value, low, size - low);
        }

        if (hint > 0 && !skipsEntry(value, hint - 1))
        {
            size_t high = hint - 1;
            for (size_t step = 1; step <= max_gallop_step; step *= 2)
            {
                if (high < step)
                    break;
                const size_t probe = high - step;
                if (skipsEntry(value, probe))
                    return boundSearch(value, probe + 1, high - probe - 1);
                high = probe;
            }
            return boundSearch(value, 0, high);
        }

        return hint;
    }

    void prefetchSearch() const override
    {
        __builtin_prefetch(entries.data() + entries.size() / 2, 0, 3);
        /// Only the search knows which `RowRef` matches, so prefetch the start only for short arrays.
        if (row_refs.size() <= CH_CACHE_LINE_SIZE / sizeof(RowRef))
            __builtin_prefetch(row_refs.data(), 0, 3);
    }

    const RowRef * findAsof(const IColumn & asof_column, size_t row_num) override
    {
        sort();

        using ColumnType = ColumnVectorOrDecimal<TKey>;
        const auto & column = assert_cast<const ColumnType &>(asof_column);
        return rowRefAt(boundSearch(column.getElement(row_num), 0, entries.size()));
    }

    const RowRef * findAsof(const IColumn & asof_column, size_t row_num, AsofLookupHint & hint) override
    {
        sort();

        using ColumnType = ColumnVectorOrDecimal<TKey>;
        const auto & column = assert_cast<const ColumnType &>(asof_column);
        const TKey k = column.getElement(row_num);

        size_t pos = 0;
        if constexpr (is_floating_point<KeyNative>)
        {
            /// NaN entries break the prefix property, so a search from the hint could find another boundary.
            pos = boundSearch(k, 0, entries.size());
        }
        else
        {
            const bool same_vector = hint.vector == this;
            if (same_vector && hint.near)
                pos = boundSearchFrom(k, hint.position);
            else
                pos = boundSearch(k, 0, entries.size());

            const size_t distance = pos > hint.position ? pos - hint.position : hint.position - pos;
            const size_t near_distance = std::min(max_near_distance, entries.size() / near_distance_fraction);
            hint.near = same_vector && distance <= near_distance;
            hint.vector = this;
            hint.position = pos;
        }

        return rowRefAt(pos);
    }

    ALWAYS_INLINE const RowRef * rowRefAt(size_t pos) const
    {
        if constexpr (take_last)
        {
            /// The last entry before the boundary
            if (pos == 0)
                return nullptr;
            --pos;
        }
        else
        {
            if (pos == entries.size())
                return nullptr;
        }

        size_t row_ref_index = entries[pos].row_ref_index;
        return &row_refs[row_ref_index];
    }

private:
    std::atomic<bool> sorted = false;
    mutable std::mutex lock;
    Entries entries;
    RowRefs row_refs;

    // Double checked locking with SC atomics works in C++
    // https://preshing.com/20130930/double-checked-locking-is-fixed-in-cpp11/
    // The first thread that calls one of the lookup methods sorts the data
    // After calling the first lookup method it is no longer allowed to insert any data
    // the array becomes immutable
    ALWAYS_INLINE void sort()
    {
        if (sorted.load(std::memory_order_acquire))
            return;

        sortOnce();
    }

    NO_INLINE void sortOnce()
    {
        std::lock_guard<std::mutex> l(lock);

        if (sorted.load(std::memory_order_relaxed))
            return;

        sortEntries();
        sorted.store(true, std::memory_order_release);
    }

    /// Stable sort in ascending order: the order of equal values decides which of the tied rows is returned.
    void sortEntries()
    {
        /// The right side is often already sorted by the ASOF key (e.g. it is in the table ORDER BY)
        if (std::is_sorted(entries.begin(), entries.end(), LessEntryOperator()))
            return;

        if constexpr (can_radix_sort)
        {
            /// LSD radix sort is stable. For small arrays comparison sort is faster.
            if (likely(entries.size() > 256))
            {
                struct RadixSortTraits : RadixSortNumTraits<KeyNative>
                {
                    using Element = Entry;
                    using Result = Element;

                    static KeyNative & extractKey(Element & elem)
                    {
                        if constexpr (is_decimal<TKey>)
                            return elem.value.value;
                        else
                            return elem.value;
                    }
                    static Result extractResult(Element & elem) { return elem; }
                };

                RadixSort<RadixSortTraits>::executeLSD(entries.data(), entries.size());
                return;
            }
        }

        ::stableSort(entries.begin(), entries.end(), LessEntryOperator());
    }
};

}

StoredBlock::StoredBlock(Columns columns_, RowDataStorePtr row_store_)
    : columns(std::move(columns_)), row_store(std::move(row_store_))
{
    rebuildReplicatedColumns();
}

StoredBlock::StoredBlock(Columns columns_, detail::Selector selector_, RowDataStorePtr row_store_)
    : columns(std::move(columns_)), selector(std::move(selector_)), row_store(std::move(row_store_))
{
    rebuildReplicatedColumns();
}

void StoredBlock::rebuildReplicatedColumns()
{
    replicated_columns.resize(columns.size());
    for (size_t i = 0; i != columns.size(); ++i)
        replicated_columns[i] = typeid_cast<const ColumnReplicated *>(columns[i].get());
}

bool StoredBlock::hasRowStore() const { return row_store != nullptr; }

size_t StoredBlock::blockRows() const
{
    if (!columns.empty())
        return columns.at(0)->size();
    return hasRowStore() ? row_store->size() : 0;
}

size_t StoredBlock::allocatedBytes() const
{
    size_t row_nums = blockRows();
    if (row_nums == 0)
        return 0;

    size_t allocated_bytes = 0;
    if (hasRowStore())
        allocated_bytes = row_store->allocatedBytes();

    /// Aliases can retain the same column at several positions. Avoid allocating a set here:
    /// `HashJoin` also recomputes this size when shrinking a block fails under memory pressure.
    for (auto it = columns.begin(); it != columns.end(); ++it)
        if (std::find(columns.begin(), it, *it) == it)
            allocated_bytes += (*it)->allocatedBytes();

    return allocated_bytes * selector.size() / row_nums;
}

void throwRowRefPointerTooLarge()
{
    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "Arena pointer does not fit in 48 bits; RowRefList pointer+count packing is invalid on this platform");
}

void throwRowRefRangeOutOfRange(size_t row_no, size_t rows)
{
    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "RowRefList range out of range: a run of {} rows from row_no {} does not end in the same block",
        rows, row_no);
}

void throwRowRefOutOfRange(size_t block_no, size_t row_no)
{
    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "RowRef out of range: block_no {} must fit in 31 bits and row_no {} in 32 bits",
        block_no, row_no);
}

UInt32 StoredColumnsIndex::add(const StoredBlock * block)
{
    std::lock_guard guard(mutex);
    if (blocks.size() > RowRef::BLOCK_NO_MASK)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Too many stored blocks in HashJoin: {}", blocks.size());
    fiu_do_on(FailPoints::stored_columns_index_throw_on_add,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure while registering a stored block");
    });
    /// `blocks` and `row_stores` are indexed by the same block number, so grow both before either is
    /// appended to: both appends are then non-allocating and cannot leave the two different lengths.
    /// The target doubles the shared size, so growth is amortised constant per block, and a reserve
    /// that threw after growing only one vector is retried at the same target.
    chassert(blocks.size() == row_stores.size());
    if (blocks.size() == blocks.capacity() || row_stores.size() == row_stores.capacity())
    {
        const size_t new_capacity = 2 * blocks.size() + 1;
        blocks.reserve(new_capacity);
        row_stores.reserve(new_capacity);
    }
    blocks.push_back(block);
    row_stores.push_back(block->row_store.get());
    ++blocks_generation; /// Invalidate any previously built emit table (StorageJoin can insert between joins).
    return static_cast<UInt32>(blocks.size() - 1);
}

void StoredColumnsIndex::clearEntry(UInt32 block_no)
{
    std::lock_guard guard(mutex);
    chassert(block_no < blocks.size());
    blocks[block_no] = nullptr;
    row_stores[block_no] = nullptr;
    ++blocks_generation;
}

void StoredColumnsIndex::invalidateEmitTable()
{
    std::lock_guard guard(mutex);
    ++blocks_generation;
}

namespace
{

/// Bytes of a column's rows, a `LowCardinality` counting its indexes, and of one dictionary value per index.
struct EmitByteSize
{
    size_t rows = 0;
    size_t dictionary_values = 0;
};

/// The dictionary values `indexes` indexes can point to, each counted once.
size_t getDictionaryValuesBytes(const IColumnUnique & dictionary, size_t indexes)
{
    const size_t values = dictionary.size();
    return values ? dictionary.byteSize() / values * std::min(values, indexes) : 0;
}

/// Calls `on_dictionary(dictionary, indexes)` for every `LowCardinality` in `column`.
template <typename OnDictionary>
EmitByteSize getEmitByteSize(const IColumn & column, OnDictionary & on_dictionary)
{
    if (const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(&column))
    {
        const IColumnUnique & dictionary = low_cardinality->getDictionary();
        on_dictionary(dictionary, low_cardinality->size());
        return {
            .rows = low_cardinality->getIndexes().byteSize(),
            .dictionary_values = dictionary.byteSize() / std::max<size_t>(1, dictionary.size()) * low_cardinality->size()};
    }

    if (const auto * sparse = typeid_cast<const ColumnSparse *>(&column))
    {
        /// Row 0 of the values is the default, the other rows are the non-default rows.
        const IColumn & sparse_values = sparse->getValuesColumn();
        const size_t values_bytes = getEmitByteSize(sparse_values, on_dictionary).rows;
        const size_t default_bytes = std::min(values_bytes, sparse_values.byteSizeAt(0));
        return {.rows = values_bytes - default_bytes + default_bytes * sparse->getNumberOfDefaultRows()};
    }

    const IColumn * values = nullptr;
    if (const auto * replicated = typeid_cast<const ColumnReplicated *>(&column))
        values = replicated->getNestedColumn().get();
    else if (const auto * const_column = typeid_cast<const ColumnConst *>(&column))
        values = &const_column->getDataColumn();
    else
    {
        const size_t bytes = column.byteSize();
        size_t subcolumns_bytes = 0;
        EmitByteSize subcolumns_size;
        column.forEachSubcolumn(
            [&](const auto & subcolumn)
            {
                subcolumns_bytes += subcolumn->byteSize();
                const EmitByteSize subcolumn_size = getEmitByteSize(*subcolumn, on_dictionary);
                subcolumns_size.rows += subcolumn_size.rows;
                subcolumns_size.dictionary_values += subcolumn_size.dictionary_values;
            });
        subcolumns_size.rows += bytes - std::min(bytes, subcolumns_bytes);
        return subcolumns_size;
    }
    if (values->empty())
        return {.rows = column.byteSize()};

    const EmitByteSize values_size = getEmitByteSize(*values, on_dictionary);
    return {
        .rows = values_size.rows / values->size() * column.size(),
        .dictionary_values = values_size.dictionary_values / values->size() * column.size()};
}

}

size_t getMaterializedByteSize(const IColumn & column)
{
    size_t dictionaries_bytes = 0;
    auto on_dictionary = [&](const IColumnUnique & dictionary, size_t indexes)
    { dictionaries_bytes += getDictionaryValuesBytes(dictionary, indexes); };
    const size_t rows_bytes = getEmitByteSize(column, on_dictionary).rows;
    return rows_bytes + dictionaries_bytes;
}

void StoredColumnsIndex::resolveEmitColumns(
    size_t saved_columns_count, const std::vector<EmitColumnRequest> & requests, std::vector<GatherColumn> & out_gather)
{
    std::lock_guard guard(mutex);

    if (emit_generation != blocks_generation)
    {
        /// Blocks changed since the table was last built: every cached plane pointer is stale. Drop
        /// the whole table; positions other queries still need will be rebuilt when they ask for them.
        emit_columns.clear();
        emit_columns.resize(saved_columns_count); /// value-initializes to null unique_ptrs (no copy)
        emit_generation = blocks_generation;
    }
    else if (emit_columns.size() < saved_columns_count)
    {
        emit_columns.resize(saved_columns_count); /// defensive; saved_columns_count is fixed per join
    }

    const size_t num_blocks = blocks.size();
    out_gather.assign(saved_columns_count, {});
    for (const EmitColumnRequest & request : requests)
    {
        const size_t pos = request.position;
        chassert(pos < saved_columns_count);
        /// `resolveGatherNode` catches a differing shape. Two types of the same shape can still have
        /// different defaults - `Enum8` and `Int8` - and would otherwise share one `default_pattern`.
        if (emit_columns[pos] && !emit_columns[pos]->request_type->equals(*request.type))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Join emit column {} was resolved for type {} and is now asked for as {}",
                pos, emit_columns[pos]->request_type->getName(), request.type->getName());

        if (!emit_columns[pos]) /// not built yet for this generation: build this requested position
        {
            auto emit_column = std::make_unique<EmitColumn>();
            emit_column->request_type = request.type;
            /// The share of the bytes held by the rows the block's selector keeps, as `StoredBlock::allocatedBytes` counts.
            auto add_live_rows_bytes = [&](const StoredBlock & block, EmitByteSize size)
            {
                const size_t block_rows = block.blockRows();
                if (block_rows == 0)
                    return;
                emit_column->emit_bytes += size.rows * block.selector.size() / block_rows;
                emit_column->emit_dictionary_values_bytes += size.dictionary_values * block.selector.size() / block_rows;
                emit_column->emit_rows += block.selector.size();
            };
            /// A shared dictionary is one dictionary for all the blocks pointing to it.
            UnorderedMapWithMemoryTracking<const IColumnUnique *, size_t> dictionary_indexes;
            auto on_dictionary = [&](const IColumnUnique & dictionary, size_t indexes) { dictionary_indexes[&dictionary] += indexes; };
            /// Sized on the first replicated block; most columns never have one and skip it.
            VectorWithMemoryTracking<GatherRowRemap> remap;
            for (size_t b = 0; b < num_blocks; ++b)
            {
                /// A cleared/popped slot is skipped: no live ref points to it (mirrors `at()`).
                const StoredBlock * block = blocks[b];
                if (!block)
                    continue;

                if (request.access.type == ColumnAccessIndex::Type::RowStore)
                {
                    const RowDataStore * row_store = row_stores[b];
                    if (!row_store)
                        throw Exception(
                            ErrorCodes::LOGICAL_ERROR,
                            "Join emit column {} is a row store field, but stored block {} has no row store", pos, b);
                    resolveRowStoreGatherNode(
                        emit_column->gather_root, request.type, *row_store, row_store->getFieldLayout(request.access.index), b, num_blocks);
                    emit_column->in_row_store = true;
                    add_live_rows_bytes(*block, {.rows = row_store->fieldByteSize(request.access.index)});
                    continue;
                }

                const IColumn * column = block->columns[request.access.index].get();
                /// `row' = indexes[row]` addresses the nested column, so the planes come from there
                /// and the remap entry carries the indexes plane.
                if (const ColumnReplicated * replicated = block->replicated_columns[request.access.index])
                {
                    const IColumn & indexes = *replicated->getIndexes().getIndexes();
                    const size_t index_width = indexes.isFixedAndContiguous() ? indexes.sizeOfValueIfFixed() : 0;
                    if (index_width != 1 && index_width != 2 && index_width != 4 && index_width != 8)
                        throw Exception(
                            ErrorCodes::LOGICAL_ERROR, "Replicated join column has indexes of {} bytes", index_width);
                    const std::string_view indexes_raw = indexes.getRawData();
                    /// A column that delegates `getRawData` hands back a buffer that is not its own rows.
                    if (indexes_raw.size() != indexes.size() * index_width)
                        throw Exception(
                            ErrorCodes::LOGICAL_ERROR, "Replicated join column indexes do not hold exactly their own rows");
                    if (remap.empty())
                        remap.resize(num_blocks);
                    remap[b] = {.indexes_data = indexes_raw.data(), .index_width = static_cast<UInt8>(index_width)};
                    column = replicated->getNestedColumn().get();
                    /// `remapFlatWord` puts `indexes[row]` back in a 32-bit row field, so the nested
                    /// column has to fit a block's row limit as well. It can be larger than the block
                    /// when rows replicate to nothing.
                    if (column->size() > std::numeric_limits<UInt32>::max())
                        throw Exception(
                            ErrorCodes::NOT_IMPLEMENTED,
                            "Too many deduplicated rows in right table block for HashJoin: {}",
                            column->size());
                    add_live_rows_bytes(*block, getEmitByteSize(*replicated, on_dictionary));
                }
                else
                    add_live_rows_bytes(*block, getEmitByteSize(*column, on_dictionary));

                resolveGatherNode(emit_column->gather_root, request.type, *column, b, num_blocks);
            }
            /// With no live block to decide the shape - an empty right side, or one whose blocks
            /// were all cleared - the join still emits, every row a default, so a column of the
            /// output type stands in. It stays alive to keep the plane pointers valid. No ref word
            /// can name a block, so none is read.
            if (!emit_column->gather_root.column_type)
            {
                emit_column->shape_prototype = request.type->createColumn();
                resolveGatherNode(emit_column->gather_root, request.type, *emit_column->shape_prototype, 0, 1);
            }
            if (!remap.empty())
                emit_column->gather_remap_by_block = std::move(remap);
            for (const auto & [dictionary, indexes] : dictionary_indexes)
                emit_column->emit_dictionary_bytes += getDictionaryValuesBytes(*dictionary, indexes);
            emit_columns[pos] = std::move(emit_column);
        }
        const EmitColumn & emit_column = *emit_columns[pos];
        out_gather[pos]
            = {.node = &emit_column.gather_root,
               .remap_by_block = emit_column.gather_remap_by_block.empty() ? nullptr : emit_column.gather_remap_by_block.data(),
               .in_row_store = emit_column.in_row_store,
               .emit_bytes = emit_column.emit_bytes,
               .emit_rows = emit_column.emit_rows,
               .emit_dictionary_bytes = emit_column.emit_dictionary_bytes,
               .emit_dictionary_values_bytes = emit_column.emit_dictionary_values_bytes};
    }
}

AsofRowRefs createAsofRowRef(TypeIndex type, ASOFJoinInequality inequality)
{
    AsofRowRefs result;
    auto call = [&](const auto & t)
    {
        using T = std::decay_t<decltype(t)>;
        switch (inequality)
        {
            case ASOFJoinInequality::LessOrEquals:
                result = std::make_unique<SortedLookupVector<T, ASOFJoinInequality::LessOrEquals>>();
                break;
            case ASOFJoinInequality::Less:
                result = std::make_unique<SortedLookupVector<T, ASOFJoinInequality::Less>>();
                break;
            case ASOFJoinInequality::GreaterOrEquals:
                result = std::make_unique<SortedLookupVector<T, ASOFJoinInequality::GreaterOrEquals>>();
                break;
            case ASOFJoinInequality::Greater:
                result = std::make_unique<SortedLookupVector<T, ASOFJoinInequality::Greater>>();
                break;
            default:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid ASOF Join order");
        }
    };

    callWithType(type, call);
    return result;
}

std::optional<TypeIndex> SortedLookupVectorBase::getTypeSize(const IColumn & asof_column, size_t & size)
{
    WhichDataType which(asof_column.getDataType());
#define DISPATCH(TYPE) \
    if (which.idx == TypeIndex::TYPE) \
    { \
        size = sizeof(TYPE); \
        return asof_column.getDataType(); \
    }


    FOR_NUMERIC_TYPES(DISPATCH)
    DISPATCH(Decimal32)
    DISPATCH(Decimal64)
    DISPATCH(Decimal128)
    DISPATCH(Decimal256)
    DISPATCH(Decimal512)
    DISPATCH(DateTime64)
#undef DISPATCH

    throw Exception(ErrorCodes::BAD_TYPE_OF_FIELD, "ASOF join not supported for type: {}", std::string(asof_column.getFamilyName()));
}

}
