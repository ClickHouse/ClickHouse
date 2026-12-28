#include <Columns/ColumnArray.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashMap.h>
#include <Common/ProfileEvents.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/iota.h>
#include <Common/typeid_cast.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>

namespace ProfileEvents
{
    extern const Event ReplicatedIndexesComparedByContent;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
    extern const int LOGICAL_ERROR;
}

std::atomic<UInt64> ColumnReplicated::global_id_counter = 0;

struct ColumnReplicated::InsertionCache
{
    using Rows = HashMap<UInt128, UInt64>;

    /// A lookup in `rows` costs about as much as copying a value of this size, and it saves memory only
    /// when copies of a row meet in the same destination, so smaller values are copied instead.
    static constexpr size_t MIN_VALUE_SIZE_TO_DEDUPLICATE = 1024;

    /// Returns the destination row for row `src_row` of the nested column of `src`. A new row is mapped
    /// to `new_row` and sets `inserted`: the caller must copy the value there.
    UInt64 findOrAdd(const ColumnReplicated & src, UInt64 src_row, UInt64 new_row, bool & inserted)
    {
        const UInt128 key = (static_cast<UInt128>(src.id) << 64) | src_row;
        if (has_last_key && key == last_key)
        {
            inserted = false;
            return last_row;
        }

        if (deduplicates(src))
        {
            if (!rows)
                rows.emplace();

            Rows::LookupResult it = nullptr;
            rows->emplace(key, it, inserted);
            if (inserted)
                it->getMapped() = new_row;
            last_row = it->getMapped();
        }
        else
        {
            inserted = true;
            last_row = new_row;
        }

        has_last_key = true;
        last_key = key;
        return last_row;
    }

    /// Whether rows of `src` go through `rows`. The sources of one destination can hold values of very
    /// different sizes, so this is decided for each source.
    bool deduplicates(const ColumnReplicated & src)
    {
        if (has_last_source && src.id == last_source_id)
            return last_source_deduplicates;

        HashMap<UInt64, bool>::LookupResult it = nullptr;
        bool inserted = false;
        source_deduplicates.emplace(src.id, it, inserted);
        if (inserted)
            it->getMapped() = src.insertsKeepOneCopyOfNestedRows();

        has_last_source = true;
        last_source_id = src.id;
        last_source_deduplicates = it->getMapped();
        return last_source_deduplicates;
    }

    /// (source column id, row of its nested column) -> row of the destination nested column holding its copy.
    /// Created for the first source with large values; other sources only deduplicate consecutive inserts of a row.
    std::optional<Rows> rows;
    /// The last looked up key, so runs of the same source row skip the hash table.
    bool has_last_key = false;
    UInt128 last_key = 0;
    UInt64 last_row = 0;

    /// Source column id -> whether its rows go through `rows`.
    HashMap<UInt64, bool> source_deduplicates;
    bool has_last_source = false;
    UInt64 last_source_id = 0;
    bool last_source_deduplicates = false;
};

namespace
{

/// The supported wrapper order is `Const`, then `Replicated`, then `Sparse`.
/// `SerializationInfo::checkKindStack` enforces the same order on the wire.
void checkNestedColumnKind(const IColumn & nested_column)
{
    if (nested_column.isConst() || nested_column.isReplicated())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ColumnReplicated cannot hold {}", nested_column.getName());
}

}

ColumnReplicated::ColumnReplicated(MutableColumnPtr && nested_column_)
    : nested_column(std::move(nested_column_)), id(global_id_counter.fetch_add(1))
{
    /// Use `std::as_const` for the read-only calls: a non-const
    /// `WrappedPtr::operator->` goes through `assumeMutableRef`, which
    /// `chassert(use_count() == 1)`. This constructor is reached from
    /// `ColumnReplicated::create(const ColumnPtr &)` where the caller still
    /// keeps a reference to `nested_column_`, so `use_count()` is `> 1` and
    /// the assertion would fire.
    checkNestedColumnKind(*std::as_const(nested_column));
    indexes.insertIndexesRange(0, std::as_const(nested_column)->size());
}

ColumnReplicated::ColumnReplicated(MutableColumnPtr && nested_column_, MutableColumnPtr && indexes_)
    : nested_column(std::move(nested_column_))
    , indexes(std::move(indexes_))
    , id(global_id_counter.fetch_add(1))
{
    checkNestedColumnKind(*std::as_const(nested_column));
}

ColumnReplicated::ColumnReplicated(MutableColumnPtr && nested_column_, ColumnIndex && indexes_)
    : nested_column(std::move(nested_column_))
    , indexes(std::move(indexes_))
    , id(global_id_counter.fetch_add(1))
{
    checkNestedColumnKind(*std::as_const(nested_column));
}

ColumnReplicated::ColumnReplicated(const ColumnReplicated & other)
    : Base(other)
    , nested_column(other.nested_column)
    , indexes(other.indexes)
    , id(global_id_counter.fetch_add(1))
{
}

ColumnReplicated::~ColumnReplicated() = default;

ColumnReplicated::InsertionCache & ColumnReplicated::getInsertionCache()
{
    if (!insertion_cache)
        insertion_cache = std::make_unique<InsertionCache>();
    return *insertion_cache;
}

void ColumnReplicated::dropInsertionCache()
{
    insertion_cache.reset();
}

size_t ColumnReplicated::getOrInsertSourceRow(const ColumnReplicated & src, size_t src_row)
{
    auto & cache = getInsertionCache();
    bool inserted = false;
    size_t row = cache.findOrAdd(src, src_row, nested_column->size(), inserted);
    if (inserted)
    {
        try
        {
            nested_column->insertFrom(*src.nested_column, src_row);
        }
        catch (...)
        {
            /// The cache already maps the row that was not copied.
            dropInsertionCache();
            throw;
        }
    }

    return row;
}

ColumnIndex::Compaction ColumnReplicated::buildCompaction(size_t offset, size_t length) const
{
    chassert(offset <= size() && length <= size() - offset);
    if (length == size())
        return buildCompaction();

    const ColumnIndex slice(indexes.getIndexes()->cut(offset, length));
    return slice.buildCompaction(nested_column->size());
}

MutableColumnPtr ColumnReplicated::cloneResized(size_t new_size) const
{
    if (new_size == 0)
        return cloneEmpty();

    /// Even a same-size copy for `Block::shrinkToFit` should release unused values.
    /// A previous filter may have kept only a few rows from a large dictionary.
    auto compact = buildCompaction(0, std::min(new_size, size()));
    auto new_nested_column = mutate(compact.apply(nested_column));
    auto new_indexes = ColumnIndex(mutate(std::move(compact.compact_indexes)));

    /// The rows beyond the current size get the default value of the nested column.
    if (new_size > size())
    {
        new_nested_column->insertDefault();
        new_indexes.insertManyIndexes(new_nested_column->size() - 1, new_size - size());
    }
    return create(std::move(new_nested_column), std::move(new_indexes));
}

MutableColumnPtr ColumnReplicated::cloneEmpty() const
{
    return create(nested_column->cloneEmpty(), indexes.getIndexes()->cloneEmpty());
}

bool ColumnReplicated::isDefaultAt(size_t n) const
{
    return nested_column->isDefaultAt(indexes.getIndexAt(n));
}

bool ColumnReplicated::isNullAt(size_t n) const
{
    return nested_column->isNullAt(indexes.getIndexAt(n));
}

Field ColumnReplicated::operator[](size_t n) const
{
    return (*nested_column)[indexes.getIndexAt(n)];
}

void ColumnReplicated::get(size_t n, Field & res) const
{
    nested_column->get(indexes.getIndexAt(n), res);
}

void ColumnReplicated::getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const IColumn::Options & options) const
{
    nested_column->getValueNameImpl(name_buf, indexes.getIndexAt(n), options);
}

bool ColumnReplicated::getBool(size_t n) const
{
    return nested_column->getBool(indexes.getIndexAt(n));
}

Float64 ColumnReplicated::getFloat64(size_t n) const
{
    return nested_column->getFloat64(indexes.getIndexAt(n));
}

Float32 ColumnReplicated::getFloat32(size_t n) const
{
    return nested_column->getFloat32(indexes.getIndexAt(n));
}

UInt64 ColumnReplicated::getUInt(size_t n) const
{
    return nested_column->getUInt(indexes.getIndexAt(n));
}

Int64 ColumnReplicated::getInt(size_t n) const
{
    return nested_column->getInt(indexes.getIndexAt(n));
}

UInt64 ColumnReplicated::get64(size_t n) const
{
    return nested_column->get64(indexes.getIndexAt(n));
}

std::string_view ColumnReplicated::getDataAt(size_t n) const
{
    return nested_column->getDataAt(indexes.getIndexAt(n));
}

namespace
{

/// Used on ColumnReplicated::convertToFullColumnIfReplicated to check whether the fast path is worth
/// Break-even is around 8 elements per row
constexpr uint8_t ELEMENTS_PER_ROW_THRESHOLD = 8;

/// Materializes Replicated(Array) into a full ColumnArray: Each array row is appended as one contiguous element range
/// via a single insertRangeFrom, instead of gathering the nested data element by element as the generic path
template <typename T>
ColumnPtr convertToFullColumnArrayImpl(const ColumnArray & src, PaddedSpan<const T> row_indexes)
{
    const auto & src_offsets = src.getOffsets();
    const IColumn & src_data = src.getData();
    size_t num_rows = row_indexes.size();

    auto res_offsets_column = ColumnArray::ColumnOffsets::create(num_rows);
    auto & res_offsets = res_offsets_column->getData();

     size_t total_elements = 0;
    for (size_t i = 0; i < num_rows; ++i)
    {
        ssize_t row = row_indexes[i];
        /// src_offsets[row] == ColumnArray::sizeAt(row) and src_offsets[row - 1] == ColumnArray::OffsetAt(row)
        total_elements += src_offsets[row] - src_offsets[row - 1];
        res_offsets[i] = total_elements;
    }
    auto res_data = src_data.cloneEmpty();
    res_data->reserve(total_elements);
    for (size_t i = 0; i < num_rows; ++i)
    {
        ssize_t row = row_indexes[i];
        res_data->insertRangeFrom(src_data,/*start*/src_offsets[row - 1], /*length*/src_offsets[row] - src_offsets[row - 1]);
    }

    return ColumnArray::create(std::move(res_data), std::move(res_offsets_column));
}


ColumnPtr convertToFullColumnArray(const ColumnArray & src, const IColumn & row_indexes)
{
    if (const auto * indexes_uint8 = typeid_cast<const ColumnUInt8 *>(&row_indexes))
        return convertToFullColumnArrayImpl(src, indexes_uint8->getData());
    if (const auto * indexes_uint16 = typeid_cast<const ColumnUInt16 *>(&row_indexes))
        return convertToFullColumnArrayImpl(src, indexes_uint16->getData());
    if (const auto * indexes_uint32 = typeid_cast<const ColumnUInt32 *>(&row_indexes))
        return convertToFullColumnArrayImpl(src, indexes_uint32->getData());
    if (const auto * indexes_uint64 = typeid_cast<const ColumnUInt64 *>(&row_indexes))
        return convertToFullColumnArrayImpl(src, indexes_uint64->getData());

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected indexes column type {} in ColumnReplicated", row_indexes.getName());
}

}

/// The generic index path (nested_column->index()) builds a UInt64 index per nested element which is inefficient for nested ColumnArray.
/// For ColumnArray, the convertToFullColumnArray is called instead, so each array is copied once per row instead of per-element
/// Range copying pays one virtual call to insertRangeFrom per row; the generic path pays 8 bytes of scratch memory and one write element
ColumnPtr ColumnReplicated::convertToFullColumnIfReplicated() const
{
    if (const auto * src_array = typeid_cast<const ColumnArray *>(nested_column.get()))
    {
        /// Per-array materialization
        size_t src_rows_count = src_array->size();
        size_t src_elements = src_array->getOffsets().back();
        if (src_rows_count != 0 && src_elements >= src_rows_count * ELEMENTS_PER_ROW_THRESHOLD)
            return convertToFullColumnArray(*src_array, *indexes.getIndexes());
    }
    /// Per-element materialization
    return nested_column->index(*indexes.getIndexes(), 0);
}

void ColumnReplicated::insertData(const char * pos, size_t length)
{
    nested_column->insertData(pos, length);
    indexes.insertIndex(nested_column->size() - 1);
}

std::string_view ColumnReplicated::serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const
{
    return nested_column->serializeValueIntoArena(indexes.getIndexAt(n), arena, begin, settings);
}

char * ColumnReplicated::serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const
{
    return nested_column->serializeValueIntoMemory(indexes.getIndexAt(n), memory, settings);
}

std::optional<size_t> ColumnReplicated::getSerializedValueSize(size_t n, const IColumn::SerializationSettings * settings) const
{
    return nested_column->getSerializedValueSize(indexes.getIndexAt(n), settings);
}

void ColumnReplicated::collectSerializedValueSizes(
    PaddedPODArray<UInt64> & sizes, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const
{
    const size_t rows = size();
    if (sizes.empty())
        sizes.resize_fill(rows);
    else if (sizes.size() != rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Size of sizes: {} doesn't match rows_num: {}. It is a bug", sizes.size(), rows);

    /// Use the nested type's serialization size. For example, `byteSizeAt` omits
    /// the trailing zero that a serialized string needs. Precompute sizes when
    /// there are fewer stored values than rows, or just as many. For a short
    /// slice of a large dictionary, size only the entries the rows actually read.
    PaddedPODArray<UInt64> nested_sizes;
    const bool sizes_nested_rows = nested_column->size() <= rows;
    if (sizes_nested_rows)
        nested_column->collectSerializedValueSizes(nested_sizes, nullptr, settings);

    indexes.visitIndexes([&](const auto & data)
    {
        for (size_t row = 0; row < rows; ++row)
        {
            if (is_null)
            {
                /// A null takes only its null flag.
                sizes[row] += 1;
                if (is_null[row])
                    continue;
            }

            if (sizes_nested_rows)
            {
                sizes[row] += nested_sizes[data[row]];
                continue;
            }

            /// Types such as `Dynamic` cannot precompute a serialized size. Match the estimate used by
            /// `IColumn::collectSerializedValueSizes` for those types, also when a filter left very few rows.
            const auto value_size = nested_column->getSerializedValueSize(data[row], settings);
            sizes[row] += value_size ? *value_size : nested_column->byteSizeAt(data[row]);
        }
    });
}

void ColumnReplicated::deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings)
{
    nested_column->deserializeAndInsertFromArena(in, settings);
    indexes.insertIndex(nested_column->size() - 1);
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnReplicated::insertRangeFrom(const IColumn & src, size_t start, size_t length)
#else
void ColumnReplicated::doInsertRangeFrom(const IColumn & src, size_t start, size_t length)
#endif
{
    if (length == 0)
        return;

    if (start + length > src.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Parameter out of bound in ColumnReplicated::insertRangeFrom method.");

    if (const auto * src_replicated = typeid_cast<const ColumnReplicated *>(&src))
    {
        const bool whole_column = start == 0 && length == src_replicated->size();

        /// The insertion reallocates the array of indexes of this column, and it replaces the column of indexes
        /// when their type has to be widened. So if the column is inserted into itself,
        /// the rows are read from a copy of its indexes.
        MutableColumnPtr src_indexes_copy;
        const IColumn * src_indexes = src_replicated->getIndexesColumn().get();
        size_t src_start = start;
        if (src_replicated == this)
        {
            src_indexes_copy = src_indexes->cloneEmpty();
            src_indexes_copy->insertRangeFrom(*src_indexes, start, length);
            src_indexes = src_indexes_copy.get();
            src_start = 0;
        }

        /// Optimization for case when we insert the whole column (may happen in squashing).
        if (whole_column)
        {
            indexes.insertIndexesRangeWithShift(*src_indexes, src_start, length, nested_column->size(), nested_column->size() + src_replicated->getNestedColumn()->size());
            nested_column->insertRangeFrom(*src_replicated->getNestedColumn(), 0, src_replicated->getNestedColumn()->size());
        }
        else
        {
            /// Use insertion_cache to avoid copying of values from source nested column if
            /// we already inserted them earlier and can use indexes of already inserted values.
            /// Rows replicated by `ARRAY JOIN` come in runs of the same source row: each run is looked up once.
            auto insert_rows = [&]<typename IndexType>(PaddedSpan<const IndexType> src_indexes_data)
            {
                const size_t end = src_start + length;
                size_t i = src_start;
                while (i != end)
                {
                    const IndexType src_row = src_indexes_data[i];
                    size_t run_end = i + 1;
                    while (run_end != end && src_indexes_data[run_end] == src_row)
                        ++run_end;
                    const size_t row = getOrInsertSourceRow(*src_replicated, src_row);
                    if (run_end - i == 1)
                        indexes.insertIndex(row);
                    else
                        indexes.insertManyIndexes(row, run_end - i);
                    i = run_end;
                }
            };

            if (const auto * indexes_uint8 = typeid_cast<const ColumnUInt8 *>(src_indexes))
                insert_rows(indexes_uint8->getData());
            else if (const auto * indexes_uint16 = typeid_cast<const ColumnUInt16 *>(src_indexes))
                insert_rows(indexes_uint16->getData());
            else if (const auto * indexes_uint32 = typeid_cast<const ColumnUInt32 *>(src_indexes))
                insert_rows(indexes_uint32->getData());
            else if (const auto * indexes_uint64 = typeid_cast<const ColumnUInt64 *>(src_indexes))
                insert_rows(indexes_uint64->getData());
            else
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected indexes column type {} in ColumnReplicated", src_indexes->getName());
        }
    }
    else
    {
        size_t old_size = nested_column->size();
        nested_column->insertRangeFrom(src, start, length);
        indexes.insertIndexesRange(old_size, length);
    }
}

void ColumnReplicated::insert(const Field & x)
{
    nested_column->insert(x);
    indexes.insertIndex(nested_column->size() - 1);
}

bool ColumnReplicated::tryInsert(const Field & x)
{
    if (nested_column->tryInsert(x))
    {
        indexes.insertIndex(nested_column->size() - 1);
        return true;
    }

    return false;
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnReplicated::insertFrom(const IColumn & src, size_t n)
#else
void ColumnReplicated::doInsertFrom(const IColumn & src, size_t n)
#endif
{
    if (const auto * src_replicated = typeid_cast<const ColumnReplicated *>(&src))
    {
        /// Use insertion_cache to avoid copying of values from source nested column if
        /// we already inserted them earlier and can use indexes of already inserted values.
        indexes.insertIndex(getOrInsertSourceRow(*src_replicated, src_replicated->indexes.getIndexAt(n)));
    }
    else
    {
        nested_column->insertFrom(src, n);
        indexes.insertIndex(nested_column->size() - 1);
    }
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnReplicated::insertManyFrom(const IColumn & src, size_t n, size_t length)
#else
void ColumnReplicated::doInsertManyFrom(const IColumn & src, size_t n, size_t length)
#endif
{
    if (const auto * src_replicated = typeid_cast<const ColumnReplicated *>(&src))
    {
        /// Use insertion_cache to avoid copying of values from source nested column if
        /// we already inserted them earlier and can use indexes of already inserted values.
        indexes.insertManyIndexes(getOrInsertSourceRow(*src_replicated, src_replicated->indexes.getIndexAt(n)), length);
    }
    else
    {
        nested_column->insertFrom(src, n);
        indexes.insertManyIndexes(nested_column->size() - 1, length);
    }
}

void ColumnReplicated::insertDefault()
{
    nested_column->insertDefault();
    indexes.insertIndex(nested_column->size() - 1);
}

void ColumnReplicated::insertManyDefaults(size_t length)
{
    nested_column->insertDefault();
    indexes.insertManyIndexes(nested_column->size() - 1, length);
}

void ColumnReplicated::popBack(size_t n)
{
    indexes.popBack(n);
}

ColumnPtr ColumnReplicated::cut(size_t start, size_t length) const
{
    if (start == 0 && length == size())
        return getPtr();

    /// The range shares the nested column, as `ColumnLowCardinality::cut` shares the dictionary.
    return create(nested_column, ColumnIndex(indexes.getIndexes()->cut(start, length)));
}

ColumnPtr ColumnReplicated::filter(FilterView filt, ssize_t result_size_hint) const
{
    if (size() != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filt.size(), size());

    auto filtered_indexes = ColumnIndex(indexes.getIndexes()->filter(filt, result_size_hint));
    return create(nested_column, std::move(filtered_indexes));
}

void ColumnReplicated::filter(FilterView filt)
{
    if (size() != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filt.size(), size());

    indexes.getIndexesPtr()->filter(filt);
    dropInsertionCache();
}

void ColumnReplicated::expand(FilterView mask, bool inverted)
{
    indexes.expand(mask, inverted);
}

ColumnPtr ColumnReplicated::permute(PermutationView perm, size_t limit) const
{
    /// Do not require perm.size() == size(): the general IColumn::permute contract
    /// (see getLimitForPermutation) allows a shorter permutation when limit is set.
    /// The indexes column has the same size as this column, so its permute below
    /// performs the correct contract check and throws SIZES_OF_COLUMNS_DOESNT_MATCH
    /// when the permutation is actually too short.
    auto permuted_indexes = ColumnIndex(indexes.getIndexes()->permute(perm, limit));
    return create(nested_column, std::move(permuted_indexes));
}

ColumnPtr ColumnReplicated::tryOrderValuesByRuns() const
{
    return indexes.visitIndexes([&](const auto & data) -> ColumnPtr
    {
        if (std::is_sorted(data.begin(), data.end()))
            return {};

        /// Indexes `[1, 1, 0, 0]` over `[Rome, Paris]` become `[0, 0, 1, 1]` over `[Paris, Rome]`.
        Permutation positions;
        Offsets offsets;
        PaddedPODArray<UInt8> seen(nested_column->size(), 0);
        for (size_t row = 0; row < data.size(); ++row)
        {
            const auto position = data[row];
            if (row && position == data[row - 1])
                continue;

            /// Equal values can interleave positions. Avoid copying a stored value twice.
            if (seen[position])
                return {};
            seen[position] = 1;
            positions.push_back(position);
            if (row)
                offsets.push_back(row);
        }
        offsets.push_back(data.size());

        /// A filter can leave some stored values unused, so the permutation can be shorter.
        return create(nested_column->permute(positions, positions.size()), ColumnIndex::createFromOffsets(offsets));
    });
}

ColumnPtr ColumnReplicated::index(const IColumn & res_indexes, size_t limit) const
{
    auto indexed_indexes = ColumnIndex(indexes.getIndexes()->index(res_indexes, limit));
    return create(nested_column, std::move(indexed_indexes));
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
int ColumnReplicated::compareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const
#else
int ColumnReplicated::doCompareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const
#endif
{
    if (const auto * rhs_replicated = typeid_cast<const ColumnReplicated *>(&rhs))
        return nested_column->compareAt(indexes.getIndexAt(n), rhs_replicated->indexes.getIndexAt(m), *rhs_replicated->nested_column, nan_direction_hint);

    return nested_column->compareAt(indexes.getIndexAt(n), m, rhs, nan_direction_hint);
}

int ColumnReplicated::compareAtWithCollation(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint, const Collator & collator) const
{
    if (const auto * rhs_replicated = typeid_cast<const ColumnReplicated *>(&rhs))
        return nested_column->compareAtWithCollation(indexes.getIndexAt(n), rhs_replicated->indexes.getIndexAt(m), *rhs_replicated->nested_column, nan_direction_hint, collator);

    return nested_column->compareAtWithCollation(indexes.getIndexAt(n), m, rhs, nan_direction_hint, collator);
}

void ColumnReplicated::compareColumn(
    const IColumn & rhs,
    size_t rhs_row_num,
    PaddedPODArray<UInt64> * row_indexes,
    PaddedPODArray<Int8> & compare_results,
    int direction,
    int nan_direction_hint) const
{
    /// The value to compare with, in the representation of the nested column.
    const IColumn * rhs_column = &rhs;
    size_t rhs_row = rhs_row_num;
    if (const auto * rhs_replicated = typeid_cast<const ColumnReplicated *>(&rhs))
    {
        rhs_column = rhs_replicated->nested_column.get();
        rhs_row = rhs_replicated->indexes.getIndexAt(rhs_row_num);
    }

    const size_t rows = size();
    if (compare_results.empty())
        compare_results.resize(rows);
    else if (compare_results.size() != rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Size of compare_results: {} doesn't match rows_num: {}", compare_results.size(), rows);

    /// If there are enough rows, compare each stored value to the right-hand
    /// side once and reuse the result. For a small selection, follow the indexes
    /// directly to avoid comparing the entire dictionary.
    const size_t rows_to_compare = row_indexes ? row_indexes->size() : rows;
    PaddedPODArray<Int8> nested_results;
    const bool compares_nested_rows = nested_column->size() <= rows_to_compare;
    if (compares_nested_rows)
        nested_column->compareColumn(*rhs_column, rhs_row, nullptr, nested_results, direction, nan_direction_hint);

    indexes.visitIndexes([&](const auto & data)
    {
        auto result_at = [&](size_t row) -> Int8
        {
            if (compares_nested_rows)
                return nested_results[data[row]];
            const int res = nested_column->compareAt(data[row], rhs_row, *rhs_column, nan_direction_hint);
            const Int8 sign = static_cast<Int8>((res > 0) - (res < 0));
            return direction < 0 ? -sign : sign;
        };

        if (!row_indexes)
        {
            for (size_t row = 0; row < rows; ++row)
                compare_results[row] = result_at(row);
            return;
        }

        /// Only the rows of `row_indexes` are compared, and it keeps the rows that compare equal.
        UInt64 * next_index = row_indexes->data();
        for (auto row : *row_indexes)
        {
            compare_results[row] = result_at(row);
            if (compare_results[row] == 0)
            {
                *next_index = row;
                ++next_index;
            }
        }
        row_indexes->resize(next_index - row_indexes->data());
    });
}

bool ColumnReplicated::hasEqualValues() const
{
    /// Equal positions imply equal values. Two different positions can also hold the same value.
    return indexes.getIndexes()->hasEqualValues() || Base::hasEqualValues();
}

/// Sorting compares two rows from this column. Read both positions through
/// one `ColumnIndexView` so each comparison avoids checking the other column's
/// type and calling `getIndexAt` twice.
struct ColumnReplicated::ComparatorBase
{
    const IColumn & nested;
    ColumnIndexView index_of;
    int nan_direction_hint;

    ComparatorBase(const ColumnReplicated & parent, int nan_direction_hint_)
        : nested(*parent.nested_column), index_of(parent.indexes), nan_direction_hint(nan_direction_hint_)
    {
    }

    [[nodiscard]] ALWAYS_INLINE int compare(size_t lhs, size_t rhs) const
    {
        const size_t lhs_index = index_of[lhs];
        const size_t rhs_index = index_of[rhs];
        /// Rows that refer to the same row of the nested column are equal, whatever the cost of comparing its values is.
        if (lhs_index == rhs_index)
            return 0;

        return nested.compareAt(lhs_index, rhs_index, nested, nan_direction_hint);
    }
};

struct ColumnReplicated::ComparatorCollationBase
{
    const IColumn & nested;
    ColumnIndexView index_of;
    int nan_direction_hint;
    const Collator * collator;

    ComparatorCollationBase(const ColumnReplicated & parent, int nan_direction_hint_, const Collator * collator_)
        : nested(*parent.nested_column), index_of(parent.indexes), nan_direction_hint(nan_direction_hint_), collator(collator_)
    {
    }

    [[nodiscard]] ALWAYS_INLINE int compare(size_t lhs, size_t rhs) const
    {
        const size_t lhs_index = index_of[lhs];
        const size_t rhs_index = index_of[rhs];
        if (lhs_index == rhs_index)
            return 0;

        return nested.compareAtWithCollation(lhs_index, rhs_index, nested, nan_direction_hint, *collator);
    }
};

namespace
{

/// Selecting a short prefix saves comparisons. For larger prefixes, the extra selection
/// pass can cost more than it saves. A zero limit requests the full order.
bool worthPartialSort(size_t limit, size_t rows)
{
    constexpr size_t prefix_divisor = 16;
    return limit && limit < (rows + prefix_divisor - 1) / prefix_divisor;
}

}

bool ColumnReplicated::sortsByNestedRanks(size_t limit) const
{
    /// A small `limit` costs less to satisfy with a partial sort than by ranking all referenced values.
    const size_t nested_size = nested_column->size();
    return nested_size <= size() && nested_size <= std::numeric_limits<UInt32>::max()
        && !worthPartialSort(limit, nested_size);
}

ColumnReplicated::NestedRanks ColumnReplicated::getNestedRanks(
    PermutationSortDirection direction, int nan_direction_hint, const Collator * collator, bool merge_equal) const
{
    /// A skewed join can leave nearly all the stored rows unmatched.
    const size_t nested_size = nested_column->size();
    Permutation nested_permutation;
    nested_permutation.reserve(nested_size);
    indexes.forEachFirstReference(nested_size, 0, size(), [&](size_t, size_t position)
    {
        nested_permutation.push_back(position);
    });

    constexpr auto stability = PermutationSortStability::Unstable;
    const size_t used = nested_permutation.size();
    if (used == nested_size)
    {
        if (collator)
            nested_column->getPermutationWithCollation(*collator, direction, stability, 0, nan_direction_hint, nested_permutation);
        else
            nested_column->getPermutation(direction, stability, 0, nan_direction_hint, nested_permutation);
    }
    else if (used > 1)
    {
        EqualRanges ranges{{0, used}};
        if (collator)
            nested_column->updatePermutationWithCollation(*collator, direction, stability, 0, nan_direction_hint, nested_permutation, ranges);
        else
            nested_column->updatePermutation(direction, stability, 0, nan_direction_hint, nested_permutation, ranges);
    }

    if (nested_permutation.size() != used)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "The permutation of the nested column has {} rows, but {} positions are referenced. It is a bug",
            nested_permutation.size(),
            used);

    NestedRanks ranks{PaddedPODArray<UInt32>(nested_size), used};
    if (!merge_equal)
    {
        /// A single unstable key needs only the order of the stored positions.
        for (size_t i = 0; i < used; ++i)
            ranks.by_position[nested_permutation[i]] = static_cast<UInt32>(i);
        return ranks;
    }

    UInt32 rank = 0;
    for (size_t i = 0; i < used; ++i)
    {
        if (i != 0)
        {
            const int res = collator
                ? nested_column->compareAtWithCollation(
                      nested_permutation[i - 1], nested_permutation[i], *nested_column, nan_direction_hint, *collator)
                : nested_column->compareAt(nested_permutation[i - 1], nested_permutation[i], *nested_column, nan_direction_hint);
            rank += res != 0;
        }
        ranks.by_position[nested_permutation[i]] = rank;
    }
    ranks.count = used ? rank + 1 : 0;
    return ranks;
}

void ColumnReplicated::getPermutationByRanks(const NestedRanks & ranks, Permutation & res, EqualRanges * equal_ranges) const
{
    /// Keep the bound local so writes to the prefix sums cannot alias it.
    const size_t num_ranks = ranks.count;
    indexes.visitIndexes([&](const auto & data)
    {
        /// Fill each rank's output range in input order to keep the sort stable.
        PaddedPODArray<UInt64> starts(num_ranks + 1, 0);
        for (auto index : data)
            ++starts[ranks.by_position[index] + 1];
        for (size_t rank = 1; rank <= num_ranks; ++rank)
            starts[rank] += starts[rank - 1];

        res.resize(data.size());
        for (size_t row = 0; row < data.size(); ++row)
        {
            auto & slot = starts[ranks.by_position[data[row]]];
            res[slot] = row;
            ++slot;
        }

        /// After filling, each cursor is the end of its range, including ties across a limit.
        if (equal_ranges)
        {
            equal_ranges->clear();
            size_t begin = 0;
            for (size_t rank = 0; rank < num_ranks; ++rank)
            {
                const size_t end = starts[rank];
                if (end - begin > 1)
                    equal_ranges->emplace_back(begin, end);
                begin = end;
            }
        }
    });
}

void ColumnReplicated::getPartialPermutation(
    PermutationSortDirection direction, size_t limit, int nan_direction_hint, Permutation & res) const
{
    const size_t nested_size = nested_column->size();

    PaddedPODArray<UInt32> counts(nested_size, 0);
    indexes.countRowsInIndexedData(counts);

    /// If each referenced position supplies at least four rows, the first 250 positions
    /// in sort order suffice for `LIMIT 1000`. Unused positions could displace a candidate,
    /// so exclude them from both the minimum and the sort.
    Permutation positions;
    UInt32 min_count = std::ranges::min(counts);
    const bool all_referenced = min_count != 0;
    if (!all_referenced)
    {
        min_count = std::numeric_limits<UInt32>::max();
        positions.reserve(nested_size);
        for (size_t i = 0; i < nested_size; ++i)
        {
            if (!counts[i])
                continue;

            positions.push_back(i);
            min_count = std::min(min_count, counts[i]);
        }
    }

    constexpr auto stability = PermutationSortStability::Unstable;
    const size_t max_positions = 1 + (limit - 1) / min_count;
    const size_t used_positions = all_referenced ? nested_size : positions.size();
    const size_t nested_limit = worthPartialSort(max_positions, used_positions) ? max_positions : 0;
    if (all_referenced)
        nested_column->getPermutation(direction, stability, nested_limit, nan_direction_hint, positions);
    else
    {
        EqualRanges ranges{{0, positions.size()}};
        nested_column->updatePermutation(direction, stability, nested_limit, nan_direction_hint, positions, ranges);
    }

    /// Reserve slots only in the requested prefix. A run can cross the limit, so stop
    /// writing its rows when the next slot reaches the limit.
    PaddedPODArray<UInt32> starts(nested_size, static_cast<UInt32>(limit));
    UInt32 offset = 0;
    for (size_t position : positions)
    {
        starts[position] = offset;
        offset += counts[position];
        if (offset >= limit)
            break;
    }

    res.resize(limit);
    indexes.visitIndexes([&](const auto & data)
    {
        size_t written = 0;
        for (size_t row = 0; row < data.size(); ++row)
        {
            auto & slot = starts[data[row]];
            if (slot < limit)
            {
                res[slot] = row;
                ++slot;
                ++written;
                if (written == limit)
                    break;
            }
        }
        chassert(written == limit);
    });
}

void ColumnReplicated::updatePermutationByRanks(
    PermutationSortStability stability, size_t limit, const NestedRanks & ranks, Permutation & res, EqualRanges & equal_ranges) const
{
    /// When all rows are tied, counting sort also gives the ties for the next key.
    if (equal_ranges.size() == 1 && equal_ranges.front().size() == size() && res.size() == size())
    {
        getPermutationByRanks(ranks, res, &equal_ranges);
        return;
    }

    indexes.visitIndexes([&](const auto & data)
    {
        auto rank_at = [&](size_t row) { return ranks.by_position[data[row]]; };
        auto equal = [&](size_t lhs, size_t rhs) { return rank_at(lhs) == rank_at(rhs); };
        if (stability == PermutationSortStability::Stable)
        {
            auto less = [&](size_t lhs, size_t rhs)
            {
                const auto lhs_rank = rank_at(lhs);
                const auto rhs_rank = rank_at(rhs);
                return lhs_rank != rhs_rank ? lhs_rank < rhs_rank : lhs < rhs;
            };
            updatePermutationImpl(limit, res, equal_ranges, less, equal, DefaultSort(), DefaultPartialSort());
        }
        else
        {
            auto less = [&](size_t lhs, size_t rhs) { return rank_at(lhs) < rank_at(rhs); };
            updatePermutationImpl(limit, res, equal_ranges, less, equal, DefaultSort(), DefaultPartialSort());
        }
    });
}

namespace
{

/// Only rows tied on the previous keys need comparing. Ranking needs a slot per stored
/// value, so use it only if the tied ranges together contain at least that many rows.
bool rangesWorthRanking(const EqualRanges & equal_ranges, size_t nested_size)
{
    size_t rows_in_ranges = 0;
    for (const auto & range : equal_ranges)
        rows_in_ranges += range.size();
    return rows_in_ranges >= nested_size;
}

}

void ColumnReplicated::getPermutation(PermutationSortDirection direction, PermutationSortStability stability,
                                size_t limit, int nan_direction_hint, Permutation & res) const
{
    if (stability == PermutationSortStability::Unstable && size() <= std::numeric_limits<UInt32>::max()
        && worthPartialSort(limit, size()) && nested_column->size() <= size() / 2)
    {
        getPartialPermutation(direction, limit, nan_direction_hint, res);
        return;
    }

    /// A full sort of the rows satisfies any `limit`.
    if (sortsByNestedRanks(limit))
    {
        const auto ranks = getNestedRanks(direction, nan_direction_hint, nullptr, stability == PermutationSortStability::Stable);
        getPermutationByRanks(ranks, res);
        return;
    }

    if (direction == PermutationSortDirection::Ascending && stability == PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorAscendingUnstable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
    else if (direction == PermutationSortDirection::Ascending && stability == PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorAscendingStable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
    else if (direction == PermutationSortDirection::Descending && stability == PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorDescendingUnstable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
    else if (direction == PermutationSortDirection::Descending && stability == PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorDescendingStable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
}

void ColumnReplicated::updatePermutation(PermutationSortDirection direction, PermutationSortStability stability,
                                size_t limit, int nan_direction_hint, Permutation & res, EqualRanges & equal_ranges) const
{
    if (sortsByNestedRanks(limit) && rangesWorthRanking(equal_ranges, nested_column->size()))
    {
        const auto ranks = getNestedRanks(direction, nan_direction_hint, nullptr);
        updatePermutationByRanks(stability, limit, ranks, res, equal_ranges);
        return;
    }

    auto comparator_equal = ComparatorEqual(*this, nan_direction_hint);

    if (direction == PermutationSortDirection::Ascending && stability == PermutationSortStability::Unstable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorAscendingUnstable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
    else if (direction == PermutationSortDirection::Ascending && stability == PermutationSortStability::Stable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorAscendingStable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
    else if (direction == PermutationSortDirection::Descending && stability == PermutationSortStability::Unstable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorDescendingUnstable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
    else if (direction == PermutationSortDirection::Descending && stability == PermutationSortStability::Stable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorDescendingStable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
}

void ColumnReplicated::getPermutationWithCollation(const Collator & collator, PermutationSortDirection direction, PermutationSortStability stability,
                                            size_t limit, int nan_direction_hint, Permutation & res) const
{
    if (sortsByNestedRanks(limit))
    {
        const auto ranks = getNestedRanks(direction, nan_direction_hint, &collator, stability == PermutationSortStability::Stable);
        getPermutationByRanks(ranks, res);
        return;
    }

    if (direction == PermutationSortDirection::Ascending && stability == PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorCollationAscendingUnstable(*this, nan_direction_hint, &collator), DefaultSort(), DefaultPartialSort());
    else if (direction == PermutationSortDirection::Ascending && stability == PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorCollationAscendingStable(*this, nan_direction_hint, &collator), DefaultSort(), DefaultPartialSort());
    else if (direction == PermutationSortDirection::Descending && stability == PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorCollationDescendingUnstable(*this, nan_direction_hint, &collator), DefaultSort(), DefaultPartialSort());
    else if (direction == PermutationSortDirection::Descending && stability == PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorCollationDescendingStable(*this, nan_direction_hint, &collator), DefaultSort(), DefaultPartialSort());
}

void ColumnReplicated::updatePermutationWithCollation(const Collator & collator, PermutationSortDirection direction, PermutationSortStability stability,
                                            size_t limit, int nan_direction_hint, Permutation & res, EqualRanges & equal_ranges) const
{
    if (sortsByNestedRanks(limit) && rangesWorthRanking(equal_ranges, nested_column->size()))
    {
        const auto ranks = getNestedRanks(direction, nan_direction_hint, &collator);
        updatePermutationByRanks(stability, limit, ranks, res, equal_ranges);
        return;
    }

    auto comparator_equal = ComparatorCollationEqual(*this, nan_direction_hint, &collator);

    if (direction == PermutationSortDirection::Ascending && stability == PermutationSortStability::Unstable)
        updatePermutationImpl(
            limit,
            res,
            equal_ranges,
            ComparatorCollationAscendingUnstable(*this, nan_direction_hint, &collator),
            comparator_equal,
            DefaultSort(),
            DefaultPartialSort());
    else if (direction == PermutationSortDirection::Ascending && stability == PermutationSortStability::Stable)
        updatePermutationImpl(
            limit,
            res,
            equal_ranges,
            ComparatorCollationAscendingStable(*this, nan_direction_hint, &collator),
            comparator_equal,
            DefaultSort(),
            DefaultPartialSort());
    else if (direction == PermutationSortDirection::Descending && stability == PermutationSortStability::Unstable)
        updatePermutationImpl(
            limit,
            res,
            equal_ranges,
            ComparatorCollationDescendingUnstable(*this, nan_direction_hint, &collator),
            comparator_equal,
            DefaultSort(),
            DefaultPartialSort());
    else if (direction == PermutationSortDirection::Descending && stability == PermutationSortStability::Stable)
        updatePermutationImpl(
            limit,
            res,
            equal_ranges,
            ComparatorCollationDescendingStable(*this, nan_direction_hint, &collator),
            comparator_equal,
            DefaultSort(),
            DefaultPartialSort());
}

size_t ColumnReplicated::byteSize() const
{
    return indexes.getIndexes()->byteSize() + nested_column->byteSize();
}

size_t ColumnReplicated::byteSizeAt(size_t n) const
{
    return nested_column->byteSizeAt(indexes.getIndexAt(n));
}

size_t ColumnReplicated::estimateByteSizeOfFull() const
{
    /// Sample logical rows so a long string read 1,000 times has proportionally
    /// more influence on the estimate than a long string read once.
    static constexpr size_t target_sampled_rows = 256;
    const size_t rows = size();
    if (rows == 0)
        return 0;

    const size_t step = std::max<size_t>(1, rows / target_sampled_rows);
    const ColumnIndexView nested_row_of(indexes);
    double estimate = 0;

    /// Repetition often has the same period as the sampling step. For [short, short, long, long]
    /// repeated across a block, taking every fourth row would see only short strings. Vary the
    /// offset within each interval deterministically so the same input always gets the same estimate.
    for (size_t begin = 0; begin < rows; begin += step)
    {
        const size_t width = std::min(step, rows - begin);
        const size_t row = width == 1 ? begin : begin + intHash64(begin) % width;
        estimate += static_cast<double>(width) * static_cast<double>(nested_column->byteSizeAt(nested_row_of[row]));
    }

    return estimate < static_cast<double>(std::numeric_limits<size_t>::max()) ? static_cast<size_t>(estimate)
                                                                              : std::numeric_limits<size_t>::max();
}

bool ColumnReplicated::insertsKeepOneCopyOfNestedRows() const
{
    const size_t rows = nested_column->size();
    return rows && nested_column->byteSize() / rows >= InsertionCache::MIN_VALUE_SIZE_TO_DEDUPLICATE;
}

size_t ColumnReplicated::byteSizeOfFull() const
{
    /// After filtering a large backing column, visit only the positions still referenced by the block.
    if (nested_column->size() > size())
    {
        return indexes.visitIndexes([&](const auto & positions)
        {
            size_t total = 0;
            for (const auto position : positions)
                if (common::addOverflow(total, nested_column->byteSizeAt(position), total))
                    return std::numeric_limits<size_t>::max();
            return total;
        });
    }

    /// Count references first so each stored value needs just one call to `byteSizeAt`.
    /// The count weights that size by the number of copies in the expanded column.
    ColumnUInt64::Container reference_counts(nested_column->size(), 0);
    indexes.countRowsInIndexedData(reference_counts);

    size_t total = 0;
    for (size_t i = 0; i < reference_counts.size(); ++i)
    {
        size_t row_bytes = 0;
        if (common::mulOverflow(static_cast<size_t>(reference_counts[i]), nested_column->byteSizeAt(i), row_bytes)
            || common::addOverflow(total, row_bytes, total))
            return std::numeric_limits<size_t>::max();
    }
    return total;
}

size_t ColumnReplicated::allocatedBytes() const
{
    return indexes.getIndexes()->allocatedBytes() + nested_column->allocatedBytes();
}

void ColumnReplicated::protect()
{
    indexes.getIndexesPtr()->protect();
    nested_column->protect();
}

ColumnPtr ColumnReplicated::replicate(OffsetsView offsets) const
{
    auto replicated_indexes = ColumnIndex(indexes.getIndexes()->replicate(offsets));
    return create(nested_column, std::move(replicated_indexes));
}

void ColumnReplicated::updateHashWithValue(size_t n, SipHash & hash) const
{
    nested_column->updateHashWithValue(indexes.getIndexAt(n), hash);
}

void ColumnReplicated::computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const
{
    const size_t nested_size = nested_column->size();

    PaddedPODArray<UInt32> nested_hash(nested_size);
    if (nested_size)
        nested_column->computeHashInto(0, nested_size, nested_hash.data(), true);

    indexes.computeHashInto(nested_hash, row_begin, row_end, hash_out, initial);
}

void ColumnReplicated::updateHashFast(SipHash & hash) const
{
    indexes.getIndexes()->updateHashFast(hash);
    nested_column->updateHashFast(hash);
}

void ColumnReplicated::getExtremes(Field & min, Field & max, size_t start, size_t end) const
{
    /// A value outside the requested range can change either extreme. For example,
    /// indexes `[1, 1]` into `[0, 5, 9]` have both minimum and maximum equal to 5.
    const auto & positions = indexes.getIndexes();
    const ColumnIndex range(start == 0 && end == size() ? positions : positions->cut(start, end - start));
    const ColumnPtr values = range.buildSelection(nested_column->size()).apply(nested_column);
    values->getExtremes(min, max, 0, values->size());
}

void ColumnReplicated::getIndicesOfNonDefaultRows(Offsets & result_indexes, size_t from, size_t limit) const
{
    PaddedPODArray<UInt8> default_values_mask(nested_column->size());
    for (size_t i = 0; i != nested_column->size(); ++i)
        default_values_mask[i] = !nested_column->isDefaultAt(i);

    size_t to = limit && from + limit < size() ? from + limit : size();
    indexes.getIndexesByMask(result_indexes, default_values_mask, from, to);
}

UInt64 ColumnReplicated::getNumberOfDefaultRows() const
{
    UnorderedSetWithMemoryTracking<size_t> indexes_of_default_values;
    for (size_t i = 0; i != nested_column->size(); ++i)
    {
        if (nested_column->isDefaultAt(i))
            indexes_of_default_values.insert(i);
    }

    size_t result = 0;
    indexes.visitIndexes([&](const auto & positions)
    {
        for (const size_t position : positions)
            result += indexes_of_default_values.contains(position);
    });
    return result;
}

ColumnPtr ColumnReplicated::compress(bool force_compression) const
{
    auto nested_column_compressed = nested_column->compress(force_compression);
    auto indexes_compressed = indexes.getIndexes()->compress(force_compression);

    size_t byte_size = nested_column_compressed->byteSize() + indexes_compressed->byteSize();

    return ColumnCompressed::create(size(), byte_size,
        [my_nested_column_compressed = std::move(nested_column_compressed), my_indexes_compressed = std::move(indexes_compressed)]
        {
            return ColumnReplicated::create(my_nested_column_compressed->decompress(), my_indexes_compressed->decompress());
        });
}

ColumnCheckpointPtr ColumnReplicated::getCheckpoint() const
{
    return std::make_shared<ColumnCheckpointWithNested>(size(), nested_column->getCheckpoint());
}

void ColumnReplicated::updateCheckpoint(ColumnCheckpoint & checkpoint) const
{
    checkpoint.size = size();
    nested_column->updateCheckpoint(*assert_cast<ColumnCheckpointWithNested &>(checkpoint).nested);
}

void ColumnReplicated::rollback(const ColumnCheckpoint & checkpoint)
{
    const auto & with_nested = assert_cast<const ColumnCheckpointWithNested &>(checkpoint);

    nested_column->rollback(*with_nested.nested);
    indexes.resizeAssumeReserve(with_nested.size);
    /// The cache maps source ids to absolute indexes in nested_column; rolling nested_column back
    /// invalidates them, so it must be cleared (same as filter() does when it mutates the indexes).
    dropInsertionCache();
}

void ColumnReplicated::forEachMutableSubcolumn(MutableColumnCallback callback)
{
    callback(nested_column);
    callback(indexes.getIndexesPtr());
}

void ColumnReplicated::forEachMutableSubcolumnRecursively(RecursiveMutableColumnCallback callback)
{
    callback(*nested_column);
    nested_column->forEachMutableSubcolumnRecursively(callback);
    callback(*indexes.getIndexesPtr());
    indexes.getIndexesPtr()->forEachMutableSubcolumnRecursively(callback);
}

void ColumnReplicated::forEachSubcolumn(ColumnCallback callback) const
{
    callback(nested_column);
    callback(indexes.getIndexes());
}

void ColumnReplicated::forEachSubcolumnRecursively(RecursiveColumnCallback callback) const
{
    callback(*nested_column);
    nested_column->forEachSubcolumnRecursively(callback);
    callback(*indexes.getIndexes());
    indexes.getIndexes()->forEachSubcolumnRecursively(callback);
}

bool ColumnReplicated::structureEquals(const IColumn & rhs) const
{
    if (const auto * rhs_replicated = typeid_cast<const ColumnReplicated *>(&rhs))
        return nested_column->structureEquals(*rhs_replicated->nested_column);
    return false;
}

void ColumnReplicated::chooseDynamicStructureForMerge(const VectorWithMemoryTracking<ColumnPtr> & source_columns, std::optional<size_t> max_dynamic_subcolumns)
{
    VectorWithMemoryTracking<ColumnPtr> source_nested_columns;
    source_nested_columns.reserve(source_columns.size());
    for (const auto & source_column : source_columns)
    {
        if (const auto * rhs_replicated = typeid_cast<const ColumnReplicated *>(source_column.get()))
            source_nested_columns.emplace_back(rhs_replicated->nested_column);
        else
            source_nested_columns.emplace_back(source_column);
    }

    nested_column->chooseDynamicStructureForMerge(source_nested_columns, max_dynamic_subcolumns);
}

void ColumnReplicated::takeExactDynamicStructureFrom(const IColumn & source)
{
    if (const auto * rhs_replicated = typeid_cast<const ColumnReplicated *>(&source))
        nested_column->takeExactDynamicStructureFrom(*rhs_replicated->nested_column);
    else
        nested_column->takeExactDynamicStructureFrom(source);
}


void ColumnReplicated::takeOrCalculateStatisticsFrom(const VectorWithMemoryTracking<ColumnPtr> & source_columns, const CalculateStatisticsSettings & settings)
{
    VectorWithMemoryTracking<ColumnPtr> nested_source_columns;
    nested_source_columns.reserve(source_columns.size());
    for (const auto & source_column : source_columns)
    {
        if (const auto * replicated = typeid_cast<const ColumnReplicated *>(source_column.get()))
            nested_source_columns.push_back(replicated->getNestedColumn());
        else
            nested_source_columns.push_back(source_column);
    }
    nested_column->takeOrCalculateStatisticsFrom(nested_source_columns, settings);
}

bool ColumnReplicated::isUsefulFor(const IColumn & column)
{
    if (const auto * sparse = typeid_cast<const ColumnSparse *>(&column))
        return isUsefulFor(sparse->getValuesColumn());
    return !column.isConst() && !column.isReplicated() && !column.lowCardinality()
        && (!column.isFixedAndContiguous() || column.sizeOfValueIfFixed() > 8);
}

bool ColumnReplicated::referencesAtMost(size_t limit) const
{
    const size_t values = nested_column->size();
    if (size() <= limit || values <= limit)
        return true;

    /// Dictionary indexes can be in any order. Count positions exactly when a bitmap fits in one byte per row
    /// or the dictionary fits in a 16-bit index.
    if (values - 1 <= std::numeric_limits<UInt16>::max() || (values - 1) / 8 < size())
    {
        VectorWithMemoryTracking<bool> seen(values);
        return indexes.visitIndexes([&](const auto & positions)
        {
            size_t count = 0;
            for (const size_t position : positions)
            {
                if (!seen[position])
                {
                    ++count;
                    if (count > limit)
                        return false;
                    seen[position] = true;
                }
            }
            return true;
        });
    }

    Field min;
    Field max;
    getIndexesColumn()->getExtremes(min, max, 0, size());
    const size_t span = max.safeGet<UInt64>() - min.safeGet<UInt64>() + 1;
    if (span <= limit)
        return true;

    /// Each run adds at most one new position. The count is exact for sorted indexes,
    /// as after a filtered `ARRAY JOIN`, but can overestimate when a position reappears.
    return indexes.countRuns(limit + 1) <= limit;
}

bool ColumnReplicated::hasSameIndexesAs(const ColumnReplicated & other) const
{
    if (nested_column->size() != other.nested_column->size())
        return false;
    if (getIndexesColumn() == other.getIndexesColumn())
        return true;

    ProfileEvents::increment(ProfileEvents::ReplicatedIndexesComparedByContent);
    return indexes.equals(other.indexes);
}

ColumnPtr ColumnReplicated::materializeIfNotUseful(const ColumnPtr & column, bool with_size_check)
{
    const auto * replicated = typeid_cast<const ColumnReplicated *>(column.get());
    if (!replicated)
        return column;

    if (!isUsefulFor(*replicated->nested_column)
        || (with_size_check && !replicated->empty() && !replicated->referencesAtMost(replicated->size() - 1)))
        return replicated->convertToFullColumnIfReplicated();

    return column;
}

void ColumnReplicated::finishMerge(MutableColumnPtr & column)
{
    auto * replicated = typeid_cast<ColumnReplicated *>(column.get());
    if (!replicated)
        return;

    replicated->dropInsertionCache();
    if (replicated->getNestedColumn()->size() == replicated->size() && replicated->indexes.isIdentity())
        column = IColumn::mutate(std::move(replicated->nested_column).detach());
}

}
