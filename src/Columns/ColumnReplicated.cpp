#include <Columns/ColumnArray.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnReplicated.h>
#include <Common/HashTable/HashMap.h>
#include <Common/ProfileEvents.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/iota.h>
#include <Common/typeid_cast.h>

namespace ProfileEvents
{
    extern const Event ReplicatedColumnsRepeatedRowsSkipped;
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
        {
            const size_t src_rows = src.nested_column->size();
            it->getMapped() = src_rows && src.nested_column->byteSize() / src_rows >= MIN_VALUE_SIZE_TO_DEDUPLICATE;
        }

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

ColumnReplicated::ColumnReplicated(MutableColumnPtr && nested_column_)
    : nested_column(std::move(nested_column_)), id(global_id_counter.fetch_add(1))
{
    /// Use `std::as_const` for the read-only `size()` call: a non-const
    /// `WrappedPtr::operator->` goes through `assumeMutableRef`, which
    /// `chassert(use_count() == 1)`. This constructor is reached from
    /// `ColumnReplicated::create(const ColumnPtr &)` where the caller still
    /// keeps a reference to `nested_column_`, so `use_count()` is `> 1` and
    /// the assertion would fire.
    indexes.insertIndexesRange(0, std::as_const(nested_column)->size());
}

ColumnReplicated::ColumnReplicated(MutableColumnPtr && nested_column_, MutableColumnPtr && indexes_)
    : nested_column(std::move(nested_column_))
    , indexes(std::move(indexes_))
    , id(global_id_counter.fetch_add(1))
{
}

ColumnReplicated::ColumnReplicated(MutableColumnPtr && nested_column_, ColumnIndex && indexes_)
    : nested_column(std::move(nested_column_))
    , indexes(std::move(indexes_))
    , id(global_id_counter.fetch_add(1))
{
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

MutableColumnPtr ColumnReplicated::cloneResized(size_t new_size) const
{
    if (new_size == 0)
        return cloneEmpty();

    if (new_size == size())
        return create(mutate(nested_column), mutate(indexes.getIndexes()));

    /// If new size is larger than current size, we fill all new rows with default value of nested column.
    if (new_size > size())
    {
        auto new_nested_column = mutate(nested_column);
        new_nested_column->insertDefault();
        auto new_indexes = ColumnIndex(mutate(indexes.getIndexes()));
        new_indexes.insertManyIndexes(new_nested_column->size() - 1, new_size - size());
        return create(std::move(new_nested_column), std::move(new_indexes));
    }

    /// Keep only the nested rows that the remaining indexes refer to.
    ColumnIndex res_indexes(indexes.getIndexes()->cut(0, new_size));
    auto compact = res_indexes.buildCompactIndexedColumns({nested_column});
    return create(mutate(std::move(compact.compact_indexed_columns[0])), mutate(std::move(compact.compact_indexes)));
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

ColumnPtr ColumnReplicated::getUsedValues(size_t start, size_t length) const
{
    auto used = indexes.getUsedRows(start, start + length, nested_column->size());
    if (used.is_identity)
        return nested_column;
    return nested_column->index(*used.rows, 0);
}

ColumnPtr ColumnReplicated::getValuesWithoutPositions() const
{
    if (!hasManyRepeatedRows(0, size()))
        return convertToFullColumnIfReplicated()->getValuesWithoutPositions();

    const auto values = getUsedValues(0, size());
    ProfileEvents::increment(ProfileEvents::ReplicatedColumnsRepeatedRowsSkipped, size() - values->size());
    return values->getValuesWithoutPositions();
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

void ColumnReplicated::deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings)
{
    nested_column->deserializeAndInsertFromArena(in, settings);
    indexes.insertIndex(nested_column->size() - 1);
}

namespace
{

/// The rows of a nested column of `nested_rows` rows that `src_indexes` refer to, if they are at most a quarter of its rows.
std::optional<IColumn::Filter> getReferencedRowsIfFew(const IColumn & src_indexes, size_t nested_rows)
{
    IColumn::Filter referenced(nested_rows, 0);
    size_t referenced_rows = 0;
    auto mark_referenced = [&]<typename IndexType>(PaddedSpan<const IndexType> data)
    {
        for (auto index : data)
        {
            referenced_rows += !referenced[index];
            referenced[index] = 1;
            if (4 * referenced_rows > nested_rows)
                return false;
        }
        return true;
    };

    bool few = false;
    if (const auto * indexes_uint8 = typeid_cast<const ColumnUInt8 *>(&src_indexes))
        few = mark_referenced(indexes_uint8->getData());
    else if (const auto * indexes_uint16 = typeid_cast<const ColumnUInt16 *>(&src_indexes))
        few = mark_referenced(indexes_uint16->getData());
    else if (const auto * indexes_uint32 = typeid_cast<const ColumnUInt32 *>(&src_indexes))
        few = mark_referenced(indexes_uint32->getData());
    else if (const auto * indexes_uint64 = typeid_cast<const ColumnUInt64 *>(&src_indexes))
        few = mark_referenced(indexes_uint64->getData());
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected indexes column type {} in ColumnReplicated", src_indexes.getName());

    if (!few)
        return {};
    return referenced;
}

/// Appends the `referenced` rows of `src_nested` to `nested`, by ranges of consecutive rows, and `src_indexes` remapped to them.
void insertReferencedRows(
    IColumn & nested, ColumnIndex & indexes, const IColumn & src_nested, const IColumn & src_indexes, const IColumn::Filter & referenced)
{
    const size_t nested_rows = referenced.size();
    const size_t shift = nested.size();

    auto insert = [&]<typename IndexType>(PaddedSpan<const IndexType> src_data)
    {
        PaddedPODArray<IndexType> new_index(nested_rows);
        VectorWithMemoryTracking<IColumn::SourceRange> ranges;
        size_t next = 0;
        for (size_t row = 0; row != nested_rows;)
        {
            if (!referenced[row])
            {
                ++row;
                continue;
            }
            const size_t range_start = row;
            while (row != nested_rows && referenced[row])
            {
                new_index[row] = static_cast<IndexType>(next);
                ++row;
                ++next;
            }
            ranges.push_back({.column = &src_nested, .start = range_start, .length = row - range_start});
        }

        nested.insertRangesFrom({ranges.data(), ranges.size()});

        auto remapped = ColumnVector<IndexType>::create(src_data.size());
        auto & remapped_data = remapped->getData();
        for (size_t i = 0; i != src_data.size(); ++i)
            remapped_data[i] = new_index[src_data[i]];
        indexes.insertIndexesRangeWithShift(*remapped, 0, remapped_data.size(), shift, shift + next);
    };

    if (const auto * indexes_uint8 = typeid_cast<const ColumnUInt8 *>(&src_indexes))
        insert(indexes_uint8->getData());
    else if (const auto * indexes_uint16 = typeid_cast<const ColumnUInt16 *>(&src_indexes))
        insert(indexes_uint16->getData());
    else if (const auto * indexes_uint32 = typeid_cast<const ColumnUInt32 *>(&src_indexes))
        insert(indexes_uint32->getData());
    else if (const auto * indexes_uint64 = typeid_cast<const ColumnUInt64 *>(&src_indexes))
        insert(indexes_uint64->getData());
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected indexes column type {} in ColumnReplicated", src_indexes.getName());
}

}

MutableColumnPtr ColumnReplicated::cloneReferencedRowsIfFew() const
{
    auto referenced = getReferencedRowsIfFew(*indexes.getIndexes(), nested_column->size());
    if (!referenced)
        return nullptr;

    auto res = ColumnReplicated::create(nested_column->cloneEmpty(), indexes.getIndexes()->cloneEmpty());
    /// One reservation, so that the copy of the rows range by range does not grow the empty column step by step.
    res->nested_column->prepareForSquashing({getNestedColumn()}, 1);
    insertReferencedRows(*res->nested_column, res->indexes, *nested_column, *indexes.getIndexes(), *referenced);
    return res;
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
        /// Columns cut from one block share its nested column, so if they refer to few of its rows, only those rows are copied.
        std::optional<IColumn::Filter> referenced;
        if (whole_column && src_replicated != this)
            referenced = getReferencedRowsIfFew(*src_indexes, src_replicated->getNestedColumn()->size());

        if (referenced)
        {
            insertReferencedRows(*nested_column, indexes, *src_replicated->getNestedColumn(), *src_indexes, *referenced);
        }
        else if (whole_column)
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

bool ColumnReplicated::hasEqualValues() const
{
    return indexes.getIndexes()->hasEqualValues();
}

struct ColumnReplicated::ComparatorBase
{
    const ColumnReplicated & parent;
    int nan_direction_hint;

    ComparatorBase(const ColumnReplicated & parent_, int nan_direction_hint_)
        : parent(parent_), nan_direction_hint(nan_direction_hint_)
    {
    }

    [[nodiscard]] ALWAYS_INLINE int compare(size_t lhs, size_t rhs) const
    {
        const size_t lhs_index = parent.indexes.getIndexAt(lhs);
        const size_t rhs_index = parent.indexes.getIndexAt(rhs);
        /// Rows that refer to the same row of the nested column are equal, whatever the cost of comparing its values is.
        if (lhs_index == rhs_index)
            return 0;

        return parent.nested_column->compareAt(lhs_index, rhs_index, *parent.nested_column, nan_direction_hint);
    }
};

struct ColumnReplicated::ComparatorCollationBase
{
    const ColumnReplicated & parent;
    int nan_direction_hint;
    const Collator * collator;

    ComparatorCollationBase(const ColumnReplicated & parent_, int nan_direction_hint_, const Collator * collator_)
        : parent(parent_), nan_direction_hint(nan_direction_hint_), collator(collator_)
    {
    }

    [[nodiscard]] ALWAYS_INLINE int compare(size_t lhs, size_t rhs) const
    {
        const size_t lhs_index = parent.indexes.getIndexAt(lhs);
        const size_t rhs_index = parent.indexes.getIndexAt(rhs);
        if (lhs_index == rhs_index)
            return 0;

        return parent.nested_column->compareAtWithCollation(lhs_index, rhs_index, *parent.nested_column, nan_direction_hint, *collator);
    }
};

bool ColumnReplicated::getPermutationByNestedRows(
    const Collator * collator, PermutationSortDirection direction, PermutationSortStability stability,
    size_t limit, int nan_direction_hint, Permutation & res, EqualRanges * equal_ranges) const
{
    const size_t rows = size();
    const size_t nested_rows = nested_column->size();

    /// A stable sort needs the order of the rows of equal values that the nested column holds more than once,
    /// and the order of the nested rows does not tell it. After a filter the nested column may be much larger than
    /// the rows, and a pass over it would cost more than sorting them. The positions below are 32-bit to keep
    /// the memory of the sort low.
    if (stability == PermutationSortStability::Stable || rows == 0 || nested_rows > rows || rows > std::numeric_limits<UInt32>::max())
        return false;

    auto for_index_data = [&](auto && callback)
    {
        const IColumn & index_column = *indexes.getIndexes();
        switch (indexes.getSizeOfIndexType())
        {
            case sizeof(UInt8): callback(assert_cast<const ColumnUInt8 &>(index_column).getData()); break;
            case sizeof(UInt16): callback(assert_cast<const ColumnUInt16 &>(index_column).getData()); break;
            case sizeof(UInt32): callback(assert_cast<const ColumnUInt32 &>(index_column).getData()); break;
            case sizeof(UInt64): callback(assert_cast<const ColumnUInt64 &>(index_column).getData()); break;
            default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of index type: {}", indexes.getSizeOfIndexType());
        }
    };

    /// For every row of the nested column, the number of rows that refer to it.
    PaddedPODArray<UInt32> positions;
    positions.resize_fill(nested_rows);
    for_index_data([&](const auto & index_data)
    {
        for (const auto index : index_data)
            ++positions[index];
    });

    /// A join leaves in the nested column the rows without a match, and they may be most of it:
    /// sorting them as well could take longer than sorting the rows.
    const size_t referenced_rows = nested_rows - static_cast<size_t>(std::ranges::count(positions, 0U));

    /// All the rows refer to one row of the nested column, as the rows of a block that a join made of one row
    /// with many matches: they are equal, and there is nothing to sort.
    if (referenced_rows == 1)
    {
        res.resize(rows);
        iota(res.data(), rows, Permutation::value_type(0));

        if (equal_ranges)
        {
            equal_ranges->clear();
            if (rows > 1)
                equal_ranges->emplace_back(0, rows);
        }

        return true;
    }

    /// With a limit that covers the referenced rows they are sorted as a whole: this takes fewer comparisons
    /// than a partial sort of the rows with this limit.
    size_t nested_limit = 0;
    if (limit && limit < referenced_rows)
    {
        /// The first `limit` referenced rows of the nested column in the sorted order hold the first `limit` rows
        /// of this column, but they do not tell where the rows equal to the last of them are.
        if (equal_ranges)
            return false;

        nested_limit = limit;
    }

    /// The referenced rows alone are sorted through a permutation of them, which also finds the equal rows and
    /// takes about a fifth more time per row than sorting the whole nested column. So this is done when at least
    /// a quarter of the nested column is not referred to, and with a limit, which is in the referenced rows.
    const bool sort_referenced_rows_only = referenced_rows < nested_rows && (nested_limit || referenced_rows <= nested_rows - nested_rows / 4);

    /// The rows of the nested column in the sorted order: all of them, or the referenced ones.
    Permutation nested_permutation;
    if (!sort_referenced_rows_only)
    {
        if (collator)
            nested_column->getPermutationWithCollation(*collator, direction, stability, nested_limit, nan_direction_hint, nested_permutation);
        else
            nested_column->getPermutation(direction, stability, nested_limit, nan_direction_hint, nested_permutation);

        if (nested_limit)
        {
            /// With a limit, only the first `nested_limit` rows of the permutation are defined: a sparse column leaves
            /// the others unset, and a column with a dictionary does not return them. Put the other rows after them.
            PaddedPODArray<UInt8> is_sorted(nested_rows, 0);
            for (size_t i = 0; i < nested_limit; ++i)
                is_sorted[nested_permutation[i]] = 1;

            nested_permutation.resize(nested_rows);
            size_t size = nested_limit;
            for (size_t nested_row = 0; nested_row < nested_rows; ++nested_row)
                if (!is_sorted[nested_row])
                {
                    nested_permutation[size] = nested_row;
                    ++size;
                }
            chassert(size == nested_rows);
        }
    }
    else
    {
        nested_permutation.reserve(referenced_rows);
        for (size_t nested_row = 0; nested_row < nested_rows; ++nested_row)
            if (positions[nested_row])
                nested_permutation.push_back(nested_row);

        /// A range of a permutation is sorted in place, and here the range is all the referenced rows.
        EqualRanges nested_ranges{{0, referenced_rows}};
        if (collator)
            nested_column->updatePermutationWithCollation(*collator, direction, stability, nested_limit, nan_direction_hint, nested_permutation, nested_ranges);
        else
            nested_column->updatePermutation(direction, stability, nested_limit, nan_direction_hint, nested_permutation, nested_ranges);
    }
    const size_t sorted_rows = nested_permutation.size();
    chassert(sorted_rows == (sort_referenced_rows_only ? referenced_rows : nested_rows));

    /// Turn the numbers of rows into the positions of the first of them in the result.
    UInt32 position = 0;
    for (const size_t nested_row : nested_permutation)
    {
        const UInt32 count = positions[nested_row];
        positions[nested_row] = position;
        position += count;
    }
    chassert(position == rows);

    res.resize(rows);
    for_index_data([&](const auto & index_data)
    {
        for (size_t row = 0; row < rows; ++row)
        {
            UInt32 & next_position = positions[index_data[row]];
            res[next_position] = row;
            ++next_position;
        }
    });

    if (equal_ranges)
    {
        /// Equal rows are the rows that refer to one row of the nested column, and to the rows equal to it,
        /// which are next to each other. `positions` has the position after the last row of every row
        /// of the nested column by now, and for a row that is not referred to, the position after the rows before it.
        auto nested_equal = [&](size_t lhs, size_t rhs)
        {
            if (collator)
                return nested_column->compareAtWithCollation(lhs, rhs, *nested_column, nan_direction_hint, *collator) == 0;
            return nested_column->compareAt(lhs, rhs, *nested_column, nan_direction_hint) == 0;
        };

        equal_ranges->clear();
        size_t range_begin = 0;
        for (size_t i = 0; i < sorted_rows;)
        {
            size_t j = i + 1;
            while (j < sorted_rows && nested_equal(nested_permutation[i], nested_permutation[j]))
                ++j;

            const size_t range_end = positions[nested_permutation[j - 1]];
            if (range_end - range_begin > 1)
                equal_ranges->emplace_back(range_begin, range_end);

            range_begin = range_end;
            i = j;
        }
    }

    return true;
}

bool ColumnReplicated::updatePermutationByNestedRows(
    const Collator * collator, PermutationSortDirection direction, PermutationSortStability stability,
    size_t limit, int nan_direction_hint, Permutation & res, EqualRanges & equal_ranges) const
{
    /// One range with all the rows is what the first key of a sort by several keys gets, and a later key
    /// if all the rows are equal by the keys before it. The order of the rows in it does not matter.
    const size_t rows = size();
    if (equal_ranges.size() != 1 || equal_ranges.front().from != 0 || equal_ranges.front().to != rows || res.size() != rows)
        return false;

    if (limit >= rows)
        limit = 0;

    /// The ranges after the limit are of no use to the next keys, and of no harm.
    EqualRanges new_ranges;
    if (!getPermutationByNestedRows(collator, direction, stability, limit, nan_direction_hint, res, &new_ranges))
        return false;

    equal_ranges = std::move(new_ranges);
    return true;
}

void ColumnReplicated::getPermutation(PermutationSortDirection direction, PermutationSortStability stability,
                                size_t limit, int nan_direction_hint, Permutation & res) const
{
    if (getPermutationByNestedRows(nullptr, direction, stability, limit < size() ? limit : 0, nan_direction_hint, res, nullptr))
        return;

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
    if (updatePermutationByNestedRows(nullptr, direction, stability, limit, nan_direction_hint, res, equal_ranges))
        return;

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
    if (getPermutationByNestedRows(&collator, direction, stability, limit < size() ? limit : 0, nan_direction_hint, res, nullptr))
        return;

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
    if (updatePermutationByNestedRows(&collator, direction, stability, limit, nan_direction_hint, res, equal_ranges))
        return;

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
    /// It might happen that some indexes are unused, so we cannot call nested_column->getExtremes.
    auto indexed = nested_column->index(*indexes.getIndexes(), 0);
    indexed->getExtremes(min, max, start, end);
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
    auto add = [&](size_t, size_t index)
    {
        result += indexes_of_default_values.contains(index);
    };

    indexes.callForIndexes(std::move(add), 0, size());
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

namespace
{

template <typename T>
ColumnPtr convertOffsetsToIndexesImpl(IColumn::OffsetsView offsets)
{
    auto result = ColumnVector<T>::create();
    auto & data = result->getData();
    data.reserve_exact(offsets.back());
    for (size_t i = 0; i != offsets.size(); ++i)
        data.resize_fill(data.size() + offsets[i] - offsets[static_cast<ssize_t>(i) - 1], static_cast<T>(i));
    return result;
}

}

ColumnPtr convertOffsetsToIndexes(IColumn::OffsetsView offsets)
{
    size_t max_index = offsets.size();
    if (max_index <= std::numeric_limits<UInt8>::max())
        return convertOffsetsToIndexesImpl<UInt8>(offsets);
    if (max_index <= std::numeric_limits<UInt16>::max())
        return convertOffsetsToIndexesImpl<UInt16>(offsets);
    if (max_index <= std::numeric_limits<UInt32>::max())
        return convertOffsetsToIndexesImpl<UInt32>(offsets);
    return convertOffsetsToIndexesImpl<UInt64>(offsets);
}

bool isLazyReplicationUseful(const ColumnPtr & column)
{
    return !column->isConst() && !column->isReplicated() && !column->lowCardinality() && (!column->isFixedAndContiguous() || column->sizeOfValueIfFixed() > 8);
}

void transformColumnsWithSharedIndex(
    Columns & columns,
    std::function<ColumnPtr(const ColumnPtr &)> index_transform,
    std::function<void(ColumnPtr &)> non_replicated_transform,
    std::span<size_t> positions)
{
    UnorderedMapWithMemoryTracking<const IColumn *, ColumnPtr> transformed_indexes;

    auto transform = [&](size_t pos)
    {
        auto & col = columns[pos];
        if (col->isReplicated())
        {
            const auto & replicated_col = typeid_cast<const ColumnReplicated &>(*col);
            const auto & src_index = replicated_col.getIndexesColumn();
            auto [it, inserted] = transformed_indexes.try_emplace(src_index.get(), nullptr);
            if (inserted)
                it->second = index_transform(src_index);
            col = ColumnReplicated::create(replicated_col.getNestedColumn(), it->second);
        }
        else
            non_replicated_transform(col);
    };

    if (positions.empty())
        for (size_t pos = 0; pos < columns.size(); ++pos)
            transform(pos);
    else
        for (size_t pos : positions)
            transform(pos);
}

void transformColumnsWithSharedIndex(
    Columns & columns,
    std::function<ColumnPtr(const ColumnPtr &)> transform,
    std::span<size_t> positions)
{
    transformColumnsWithSharedIndex(
        columns,
        transform,
        [&](ColumnPtr & col) { col = transform(col); },
        positions);
}

std::optional<ReplicatedRowsGroups> groupRowsOfReplicatedColumns(const Columns & columns, size_t num_rows, std::span<const size_t> key_positions)
{
    /// The groups are numbered with 32 bits.
    if (num_rows == 0 || num_rows >= std::numeric_limits<UInt32>::max())
        return {};

    const ColumnReplicated * replicated = nullptr;
    for (size_t position : key_positions)
    {
        const IColumn & column = *columns[position];
        if (isColumnConst(column))
            continue;

        const auto * replicated_key = typeid_cast<const ColumnReplicated *>(&column);
        if (!replicated_key)
            return {};
        if (replicated && replicated->getIndexesColumn().get() != replicated_key->getIndexesColumn().get())
            return {};
        replicated = replicated_key;
    }

    if (!replicated)
        return {};

    chassert(replicated->size() == num_rows);

    if (!replicated->hasManyRepeatedRows(0, num_rows))
        return {};

    ReplicatedRowsGroups groups;
    const auto used = replicated->getIndexes().getUsedRows(0, num_rows, replicated->getNestedColumn()->size(), &groups.group_of_row);
    groups.num_groups = used.rows->size();
    groups.rows_of_groups = used.rows->getPtr();
    groups.rows_of_groups_are_identity = used.is_identity;
    return groups;
}

ColumnPtr getKeyOfGroups(const ColumnPtr & key, const ReplicatedRowsGroups & groups)
{
    if (isColumnConst(*key))
        return key->cloneResized(groups.num_groups);

    const auto & nested = assert_cast<const ColumnReplicated &>(*key).getNestedColumn();
    if (groups.rows_of_groups_are_identity && nested->size() == groups.num_groups)
        return nested;
    return nested->index(*groups.rows_of_groups, 0);
}

size_t filterRowsOfGroups(Columns & columns, const ReplicatedRowsGroups & groups, UInt64 max_rows_in_group)
{
    const size_t num_rows = groups.group_of_row.size();
    const UInt32 * group_of_row = groups.group_of_row.data();

    IColumn::Filter filter(num_rows);
    size_t rows_left = 0;

    if (max_rows_in_group == 1)
    {
        /// The first row of a group is the row of the next group that was not seen yet.
        UInt32 next_group = 0;
        for (size_t i = 0; i < num_rows; ++i)
        {
            const bool is_first = group_of_row[i] == next_group;
            filter[i] = is_first;
            next_group += is_first;
        }
        rows_left = groups.num_groups;
    }
    else
    {
        PaddedPODArray<UInt32> rows_in_group(groups.num_groups, 0);
        for (size_t i = 0; i < num_rows; ++i)
        {
            const bool is_kept = rows_in_group[group_of_row[i]] < max_rows_in_group;
            ++rows_in_group[group_of_row[i]];
            filter[i] = is_kept;
            rows_left += is_kept;
        }
    }

    if (rows_left == num_rows)
        return num_rows;

    transformColumnsWithSharedIndex(columns, [&](const ColumnPtr & column) { return column->filter(filter, rows_left); });
    ProfileEvents::increment(ProfileEvents::ReplicatedColumnsRepeatedRowsSkipped, num_rows - rows_left);
    return rows_left;
}

namespace
{

/// An upper bound of the nested rows the indexes refer to.
size_t getReferencedRowsBound(const ColumnReplicated & column)
{
    if (column.empty())
        return 0;
    Field min;
    Field max;
    column.getIndexesColumn()->getExtremes(min, max, 0, column.size());
    size_t span = max.safeGet<UInt64>() - min.safeGet<UInt64>() + 1;
    if (span < column.size())
        return span;

    /// the runs of equal indexes are exact for sorted indexes, as after a filtered ARRAY JOIN
    return column.getIndexes().countRuns(span);
}

}

ColumnPtr convertToFullColumnIfReplicationNotUseful(const ColumnPtr & column, bool with_size_check)
{
    if (!column->isReplicated())
        return column;

    const auto & replicated = typeid_cast<const ColumnReplicated &>(*column);
    /// Materialize if the type doesn't benefit from lazy replication, or if the referenced nested data isn't smaller than output.
    if (!isLazyReplicationUseful(replicated.getNestedColumn())
        || (with_size_check && replicated.getNestedColumn()->size() >= replicated.size() && getReferencedRowsBound(replicated) >= replicated.size()))
        return replicated.convertToFullColumnIfReplicated();

    return column;
}

void compactReplicatedColumns(Columns & columns)
{
    /// Step 1: Materialize columns where replication provides no benefit.
    for (auto & col : columns)
        col = convertToFullColumnIfReplicationNotUseful(col);

    /// Step 2: Compact remaining ColumnReplicated columns.
    /// First map shared indexes to the corresponding nested columns and their positions in the original columns.
    struct IndexWithNestedColumns
    {
        ColumnPtr shared_index;
        Columns nested_columns;
        VectorWithMemoryTracking<size_t> positions;
    };

    UnorderedMapWithMemoryTracking<const IColumn *, IndexWithNestedColumns> index_to_nested_cols_map;
    for (size_t i = 0; i < columns.size(); ++i)
    {
        if (!columns[i]->isReplicated())
            continue;

        const auto & rep = typeid_cast<const ColumnReplicated &>(*columns[i]);
        const auto & src_index = rep.getIndexesColumn();
        const auto * src_index_ptr = src_index.get();
        if (auto it = index_to_nested_cols_map.find(src_index_ptr); it != index_to_nested_cols_map.end())
        {
            it->second.nested_columns.push_back(rep.getNestedColumn());
            it->second.positions.push_back(i);
        }
        else
            index_to_nested_cols_map[src_index_ptr] = {src_index, {rep.getNestedColumn()}, {i}};
    }

    /// Second compact the indexes with their nested columns and assign them back to the original columns.
    for (const auto & [_, index_to_nested_cols] : index_to_nested_cols_map)
    {
        const auto & [shared_index, nested_columns, positions] = index_to_nested_cols;

        ColumnIndex column_index(shared_index);
        auto result = column_index.buildCompactIndexedColumns(nested_columns);
        if (result.compact_indexes.get() != shared_index.get())
        {
            for (size_t j = 0; j < positions.size(); ++j)
                columns[positions[j]] = ColumnReplicated::create(
                    result.compact_indexed_columns[j], result.compact_indexes);
        }
    }
}

namespace
{

bool isIdentityIndexes(const IColumn & indexes)
{
    auto check = [&]<typename IndexType>(PaddedSpan<const IndexType> data)
    {
        for (size_t i = 0; i != data.size(); ++i)
        {
            if (static_cast<UInt64>(data[i]) != i)
                return false;
        }
        return true;
    };

    if (const auto * indexes_uint8 = typeid_cast<const ColumnUInt8 *>(&indexes))
        return check(indexes_uint8->getData());
    if (const auto * indexes_uint16 = typeid_cast<const ColumnUInt16 *>(&indexes))
        return check(indexes_uint16->getData());
    if (const auto * indexes_uint32 = typeid_cast<const ColumnUInt32 *>(&indexes))
        return check(indexes_uint32->getData());
    if (const auto * indexes_uint64 = typeid_cast<const ColumnUInt64 *>(&indexes))
        return check(indexes_uint64->getData());

    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected indexes column type {} in ColumnReplicated", indexes.getName());
}

}

void finishMergedReplicatedColumn(MutableColumnPtr & column)
{
    auto * replicated = typeid_cast<ColumnReplicated *>(column.get());
    if (!replicated)
        return;

    replicated->dropInsertionCache();

    if (replicated->getNestedColumn()->size() == replicated->size() && isIdentityIndexes(*replicated->getIndexesColumn()))
        column = IColumn::mutate(std::move(replicated->getNestedColumn()).detach());
}
}
