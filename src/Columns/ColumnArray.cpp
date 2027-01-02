#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/MaskOperations.h>
#include <fmt/format.h>
#include <Common/Exception.h>
#include <Common/Arena.h>
#include <Common/SipHash.h>
#include <base/scope_guard.h>
#include <Common/typeid_cast.h>
#include <Common/assert_cast.h>
#include <Common/HashTable/Hash.h>
#include <base/arithmeticOverflow.h>
#include <base/unaligned.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <algorithm>
#include <cstring> // memcpy
#include <limits>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
    extern const int PARAMETER_OUT_OF_BOUND;
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
    extern const int LOGICAL_ERROR;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace
{
    /// Filter the elements of arrays, which are stored in `nested` and delimited by `offsets`, as
    /// `ColumnArray::filter` does. The filtering goes through a temporary `ColumnArray`, so it dispatches
    /// to the span-based in-place implementations (`filterNumber`, `filterString`, ...) and does not
    /// materialize a filter with one byte per nested element. The temporary array owns both of its
    /// columns exclusively: `nested` is deep-COWed via `IColumn::mutate`, so we never silently mutate
    /// a column that is shared with another owner, and the offsets are copied, because the caller
    /// still needs them. The filtered column is written back to `nested`, which is never left moved-from:
    /// the temporary array is allocated (empty) before `nested` is consumed, the restoration guard exists
    /// before `IColumn::mutate` releases the slot, and handing the result over to the temporary cannot throw.
    void filterNestedArrayElements(ColumnPtr & nested, const ColumnPtr & offsets, IColumn::FilterView filt)
    {
        auto temporary = ColumnArray::create(nested->cloneEmpty(), ColumnArray::ColumnOffsets::create());
        temporary->getOffsetsPtr() = IColumn::mutate(offsets);
        SCOPE_EXIT({ if (!nested) nested = std::move(temporary->getDataPtr()); });
        temporary->getDataPtr() = IColumn::mutate(std::move(nested));
        temporary->filter(filt);
        nested = std::move(temporary->getDataPtr());
    }

    /// Elements of an empty tuple, of a tuple of them, or of a dummy column hold no data: they compare equal, have no size and add nothing to a hash.
    bool elementsHoldNoData(const IColumn & data)
    {
        if (data.isDummy())
            return true;
        const auto * tuple = typeid_cast<const ColumnTuple *>(&data);
        return tuple && std::ranges::all_of(tuple->getColumns(), [](const auto & column) { return elementsHoldNoData(*column); });
    }

    /// Walking a short array costs less than the check, which runs for every row.
    bool elementsCanBeSkipped(size_t array_size, const IColumn & data)
    {
        return array_size > 4 && elementsHoldNoData(data);
    }

    /// Elements of an empty tuple, of a dummy column, of a `Nullable` of them without a null map, or of a tuple of them
    /// take no memory and all serialize to the same bytes.
    bool elementsSerializeToSameBytes(const IColumn & data)
    {
        if (data.isDummy())
            return true;
        if (const auto * nullable = typeid_cast<const ColumnNullable *>(&data))
            return !nullable->hasNullMap() && elementsSerializeToSameBytes(nullable->getNestedColumn());
        const auto * tuple = typeid_cast<const ColumnTuple *>(&data);
        return tuple && std::ranges::all_of(tuple->getColumns(), [](const auto & column) { return elementsSerializeToSameBytes(*column); });
    }
}

/** Obtaining array as Field can be slow for large arrays and consume vast amount of memory.
  * Just don't allow to do it.
  * You can increase the limit if the following query:
  *  SELECT range(10000000)
  * will take less than 500ms on your machine.
  */
static constexpr size_t max_array_size_as_field = 1000000;

static constexpr size_t max_average_array_size_to_gather = 2;
static constexpr size_t max_elements_to_gather_at_once = 65536;
/// From about this many elements per range, one `insertRangeFrom` per range of consecutive rows is cheaper than gathering the elements.
static constexpr size_t RANGE_COPY_MIN_ELEMENTS_PER_RANGE = 8;

namespace
{

/// Gathers `limit` rows of an array column, the row `i` of the result is the row `source_row(i)` of the column.
/// `source_row` is called with non-decreasing `i` in each of the passes over the rows, and every pass starts from 0.
template <typename SourceRow>
ColumnPtr gatherArrayRows(
    const IColumn & data, ColumnArray::OffsetsView offsets, size_t limit, bool for_replication, SourceRow && source_row)
{
    if (limit == 0)
        return ColumnArray::create(data.cloneEmpty());

    auto offset_at = [&](size_t row) -> size_t { return offsets[static_cast<ssize_t>(row) - 1]; };
    auto size_at = [&](size_t row) -> size_t { return offsets[row] - offsets[static_cast<ssize_t>(row) - 1]; };

    auto res_offsets_column = ColumnArray::ColumnOffsets::create(limit);
    ColumnArray::Offsets & res_offsets = res_offsets_column->getData();
    ColumnArray::Offset total_size = 0;
    /// Raw pointers, so the stores do not reload the data pointer of `res_offsets`.
    ColumnArray::Offset * res_offsets_data = res_offsets.data();
    const ColumnArray::Offset * offsets_data = offsets.data();
    for (size_t i = 0; i < limit; ++i)
    {
        const size_t row = source_row(i);
        if (common::addOverflow(total_size, offsets_data[row] - offsets_data[static_cast<ssize_t>(row) - 1], total_size))
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too large total size of arrays: the number of elements overflows");
        res_offsets_data[i] = total_size;
    }
    const size_t current_offset = total_size;

    /// Writes the positions of the elements of the result rows [begin, end) to `out`.
    auto fill_nested_indexes = [&]<typename Index>(size_t begin, size_t end, Index * out)
    {
        for (size_t i = begin; i < end; ++i)
        {
            const size_t row = source_row(i);
            const size_t offset = offsets_data[static_cast<ssize_t>(row) - 1];
            const size_t size = offsets_data[row] - offset;
            if (size == 1)
            {
                *out = static_cast<Index>(offset);
                ++out;
                continue;
            }
            for (size_t j = 0; j < size; ++j)
                out[j] = static_cast<Index>(offset + j);
            out += size;
        }
    };

    /// Fixed-size elements of consecutive source rows are copied as one range each into the exactly reserved result.
    if (current_offset != 0 && data.isFixedAndContiguous())
    {
        size_t num_ranges = 1;
        size_t prev_row = source_row(0);
        for (size_t i = 1; i < limit; ++i)
        {
            const size_t row = source_row(i);
            num_ranges += row != prev_row + 1;
            prev_row = row;
        }

        if (current_offset / num_ranges >= RANGE_COPY_MIN_ELEMENTS_PER_RANGE)
        {
            auto res_data = data.cloneEmpty();
            res_data->reserve(current_offset);
            for (size_t i = 0; i < limit;)
            {
                const size_t first_row = source_row(i);
                size_t last_row = first_row;
                size_t j = i + 1;
                for (; j < limit; ++j)
                {
                    const size_t row = source_row(j);
                    if (row != last_row + 1)
                        break;
                    last_row = row;
                }
                res_data->insertRangeFrom(data, offset_at(first_row), offsets[last_row] - offset_at(first_row));
                i = j;
            }
            return ColumnArray::create(std::move(res_data), std::move(res_offsets_column));
        }
    }

    /// Copying a row as one range beats gathering its elements unless rows are tiny.
    if (for_replication && current_offset > limit * max_average_array_size_to_gather)
    {
        auto res_data = data.cloneEmpty();
        for (size_t i = 0; i < limit; ++i)
        {
            const size_t row = source_row(i);
            res_data->insertRangeFrom(data, offset_at(row), size_at(row));
        }
        return ColumnArray::create(std::move(res_data), std::move(res_offsets_column));
    }

    /// A replicated `LowCardinality` copies only the used values, not a dictionary shared with the source.
    bool copy_dictionaries = false;
    if (for_replication)
    {
        copy_dictionaries = data.lowCardinality();
        data.forEachSubcolumnRecursively([&](const IColumn & subcolumn) { copy_dictionaries |= subcolumn.lowCardinality(); });
    }

    if (current_offset == 0)
        return ColumnArray::create(data.cloneEmpty(), std::move(res_offsets_column));

    /// Gathers with an index of `Index`, the smallest type that holds the positions in `data`.
    auto gather = [&]<typename Index>() -> ColumnPtr
    {
        /// One `index` sizes the result exactly. In replication, only for elements much wider than the index.
        const size_t min_element_bytes = for_replication ? 4 * sizeof(UInt64) : sizeof(UInt64);
        size_t min_bytes = 0;
        const bool wide_elements = !common::mulOverflow(data.size(), min_element_bytes, min_bytes) && data.byteSize() > min_bytes;
        if (!copy_dictionaries && ((!for_replication && data.lowCardinality()) || wide_elements))
        {
            auto nested_indexes_column = ColumnVector<Index>::create(current_offset);
            fill_nested_indexes(0, limit, nested_indexes_column->getData().data());
            return ColumnArray::create(data.index(*nested_indexes_column, current_offset), std::move(res_offsets_column));
        }

        /// Do not `mutate` a chunk: it shares parts of `data`, like a `LowCardinality` dictionary, which would be copied whole.
        /// Clone the first chunk, not `data`: for `Dynamic` an empty clone of `data` is as deep as the data.
        ColumnPtr first_part;
        MutableColumnPtr res_data;
        auto get_res_data = [&]() -> IColumn &
        {
            if (!res_data)
            {
                res_data = first_part ? first_part->cloneEmpty() : data.cloneEmpty();
                if (first_part)
                    res_data->insertRangeFrom(*first_part, 0, first_part->size());
                first_part = nullptr;
            }
            return *res_data;
        };
        auto append = [&](ColumnPtr part)
        {
            if (!res_data && !first_part)
                first_part = std::move(part);
            else
                get_res_data().insertRangeFrom(*part, 0, part->size());
        };

        auto nested_indexes_column = ColumnVector<Index>::create(std::min(current_offset, max_elements_to_gather_at_once));
        Index * nested_indexes = nested_indexes_column->getData().data();

        size_t begin = 0;
        while (begin < limit)
        {
            const size_t chunk_start = res_offsets[static_cast<ssize_t>(begin) - 1];
            const size_t chunk_end = chunk_start + std::min(max_elements_to_gather_at_once, current_offset - chunk_start);
            const size_t end = std::upper_bound(res_offsets.begin() + begin, res_offsets.begin() + limit, chunk_end) - res_offsets.begin();

            if (end == begin)
            {
                const size_t row = source_row(begin);
                get_res_data().insertRangeFrom(data, offset_at(row), size_at(row));
                ++begin;
                continue;
            }

            const size_t chunk_size = res_offsets[end - 1] - chunk_start;
            if (chunk_size != 0)
            {
                fill_nested_indexes(begin, end, nested_indexes);
                append(data.index(*nested_indexes_column, chunk_size));
            }
            begin = end;
        }

        if (first_part && !copy_dictionaries)
            return ColumnArray::create(first_part, std::move(res_offsets_column));
        get_res_data();
        return ColumnArray::create(std::move(res_data), std::move(res_offsets_column));
    };

    const size_t data_size = data.size();
    if (data_size <= std::numeric_limits<UInt8>::max())
        return gather.template operator()<UInt8>();
    if (data_size <= std::numeric_limits<UInt16>::max())
        return gather.template operator()<UInt16>();
    if (data_size <= std::numeric_limits<UInt32>::max())
        return gather.template operator()<UInt32>();
    return gather.template operator()<UInt64>();
}

}


ColumnArray::ColumnArray(MutableColumnPtr && nested_column, MutableColumnPtr && offsets_column)
    : data(std::move(nested_column)), offsets(std::move(offsets_column))
{
    /// Use `std::as_const` for the read-only validation below: a non-const
    /// `WrappedPtr::get`/`operator->` goes through `assumeMutableRef`, which now
    /// `chassert(use_count() == 1)`. This constructor is reached from
    /// `ColumnArray::create(const ColumnPtr &, const ColumnPtr &)` with shared inputs,
    /// so `use_count()` is `> 1` and the assertion would fire.
    const auto & const_offsets = std::as_const(offsets);
    const auto & const_data = std::as_const(data);

    const ColumnOffsets * offsets_concrete = typeid_cast<const ColumnOffsets *>(const_offsets.get());

    if (!offsets_concrete)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "offsets_column must be a ColumnUInt64");

    /// The nested column and the offsets are expected to be fully populated before the array is created,
    /// so the consistency of the offsets is checked for an empty nested column as well:
    /// otherwise a column with, say, offsets = [1] and no elements at all passes unnoticed,
    /// and then sizeAt returns a size that is not there and the consumers read the nested column out of bounds.
    /// Empty offsets mean zero rows, i.e. an implicit last offset of 0, so the nested column must be empty too:
    /// otherwise the column reports zero rows while carrying hidden elements.
    const auto & offsets_data = offsets_concrete->getData();

    if (const_data)
    {
        if (isColumnConst(*const_data))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "ColumnArray cannot have ColumnConst as its nested column");

        Offset last_offset = offsets_data.empty() ? 0 : offsets_data.back();

        /// This will also prevent possible overflow in offset.
        if (const_data->size() != last_offset)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "offsets_column has data inconsistent with nested_column. Data size: {}, last offset: {}",
                const_data->size(), last_offset);
    }

#ifdef DEBUG_OR_SANITIZER_BUILD
    /// Matching the last offset with the size of the nested column is not enough: a decreasing offset
    /// in the middle makes `sizeAt` underflow to a huge value, and the consumers read the nested column
    /// out of bounds even though the last offset is correct. The offsets have to be non-decreasing.
    /// The scan is linear - a heavy assertion, hence debug and sanitizer builds only.
    const auto * non_monotonic = std::adjacent_find(offsets_data.begin(), offsets_data.end(), std::greater<>());
    if (non_monotonic != offsets_data.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "offsets_column is not monotonically increasing: the offset {} at position {} is greater than the next offset {}",
            *non_monotonic, non_monotonic - offsets_data.begin(), *(non_monotonic + 1));
#endif
}

ColumnArray::ColumnArray(MutableColumnPtr && nested_column)
    : data(std::move(nested_column))
{
    /// `data->empty()` would go through `WrappedPtr::operator->` (non-const), which calls
    /// `assumeMutableRef` and `chassert(use_count() == 1)`. Use the const overload via
    /// `std::as_const` so callers like `ColumnArray::create(const ColumnPtr &)` that pass
    /// a shared column (`use_count() > 1`) do not fire the assertion.
    const auto & const_data = std::as_const(data);

    if (isColumnConst(*const_data))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ColumnArray cannot have ColumnConst as its nested column");

    if (!const_data->empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Not empty data passed to ColumnArray, but no offsets passed");

    offsets = ColumnOffsets::create();
}


std::string ColumnArray::getName() const { return "Array(" + getData().getName() + ")"; }


MutableColumnPtr ColumnArray::cloneResized(size_t to_size) const
{
    auto res = ColumnArray::create(getData().cloneEmpty());

    if (to_size == 0)
        return res;

    size_t from_size = size();

    if (to_size <= from_size)
    {
        /// Just cut column.

        res->getOffsets().assign(getOffsets().begin(), getOffsets().begin() + to_size);
        res->getData().insertRangeFrom(getData(), 0, getOffsets()[static_cast<ssize_t>(to_size) - 1]);
    }
    else
    {
        /// Copy column and append empty arrays for extra elements.

        Offset offset = 0;
        if (from_size > 0)
        {
            res->getOffsets().assign(getOffsets().begin(), getOffsets().end());
            res->getData().insertRangeFrom(getData(), 0, getData().size());
            offset = getOffsets().back();
        }

        res->getOffsets().resize_exact(to_size);
        for (size_t i = from_size; i < to_size; ++i)
            res->getOffsets()[i] = offset;
    }

    return res;
}


ColumnPtr ColumnArray::sliceImpl(size_t start, size_t length, const IColumn & owner) const
{
    OffsetsView src_offsets = getOffsets();
    size_t rows = src_offsets.size();

    if (start > rows || length > rows - start)
        throwSliceOutOfBound("ColumnArray", start, length, rows);

    if (start == 0 && length == rows && &owner == this)
        return getPtr();

    size_t nested_offset = offsetAt(start);
    size_t nested_end = offsetAt(start + length);
    if (nested_end < nested_offset)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Offsets of ColumnArray are not monotonic: {} at row {}, {} at row {}", nested_offset, start, nested_end, start + length);

    ColumnPtr res_data = data->sliceImpl(nested_offset, nested_end - nested_offset, owner);

    /// The offsets are counted from the start of the nested column, so only a range from the first row can share them.
    ColumnPtr res_offsets;
    if (start == 0)
    {
        res_offsets = offsets->sliceImpl(0, length, owner);
    }
    else
    {
        auto rebased_offsets = ColumnOffsets::create(length);
        Offsets & res_offsets_data = rebased_offsets->getData();
        for (size_t i = 0; i < length; ++i)
            res_offsets_data[i] = src_offsets[start + i] - nested_offset;
        res_offsets = std::move(rebased_offsets);
    }

    return ColumnArray::create(res_data, res_offsets);
}


size_t ColumnArray::size() const
{
    return getOffsets().size();
}


Field ColumnArray::operator[](size_t n) const
{
    Field res;
    get(n, res);
    return res;
}


void ColumnArray::get(size_t n, Field & res) const
{
    size_t offset = offsetAt(n);
    size_t size = sizeAt(n);

    if (size > max_array_size_as_field)
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Array of size {} is too large to be manipulated as single field, maximum size {}",
            size, max_array_size_as_field);

    res = Array();
    Array & res_arr = res.safeGet<Array>();
    res_arr.reserve(size);

    for (size_t i = 0; i < size; ++i)
        res_arr.push_back(getData()[offset + i]);
}

void ColumnArray::getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const Options & options) const
{
    size_t offset = offsetAt(n);
    size_t size = sizeAt(n);

    if (options.notFull(name_buf))
        name_buf << "[";

    for (size_t i = 0; i < size; ++i)
    {
        if (options.notFull(name_buf) && i > 0)
            name_buf << ", ";
        getData().getValueNameImpl(name_buf, offset + i, options);
        if (!options.notFull(name_buf))
            break;
    }

    if (options.notFull(name_buf))
        name_buf << "]";
}

std::string_view ColumnArray::getDataAt(size_t n) const
{
    chassert(n < size());

    /** Returns the range of memory that covers all elements of the array.
      * Works for arrays of fixed length values.
      */

    /// We are using pointer arithmetic on the addresses of the array elements.
    if (!data->isFixedAndContiguous())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method getDataAt is not supported for {}", getName());

    size_t array_size = sizeAt(n);
    if (array_size == 0)
        return {nullptr, 0};

    size_t offset_of_first_elem = offsetAt(n);
    auto first = getData().getDataAt(offset_of_first_elem);

    return {first.data(), first.size() * array_size};
}


bool ColumnArray::isDefaultAt(size_t n) const
{
    const auto & offsets_data = getOffsets();
    return offsets_data[n] == offsets_data[static_cast<ssize_t>(n) - 1];
}

UInt64 ColumnArray::getNumberOfDefaultRows() const
{
    /// Avoid the per-row cross-TU call to `isDefaultAt` of the IColumnHelper default;
    /// inline the offsets comparison so the loop vectorises.
    const auto & offsets_data = getOffsets();
    const size_t num_rows = offsets_data.size();
    UInt64 result = 0;
    for (size_t i = 0; i < num_rows; ++i)
        result += static_cast<UInt64>(offsets_data[i] == offsets_data[static_cast<ssize_t>(i) - 1]);
    return result;
}

bool ColumnArray::hasOnlyTypeDefaults() const
{
    const auto & offsets_data = getOffsets();
    return offsets_data.empty() || offsets_data.back() == 0;
}

void ColumnArray::insertData(const char * pos, size_t length)
{
    /// Similarly - only for arrays of fixed length values.
    if (!data->isFixedAndContiguous())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method insertData is not supported for {}", getName());

    size_t field_size = data->sizeOfValueIfFixed();
    size_t elems = 0;

    if (length)
    {
        const char * end = pos + length;
        for (; static_cast<size_t>(end - pos) >= field_size; pos += field_size, ++elems)
            data->insertData(pos, field_size);

        if (pos != end)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect length argument for method ColumnArray::insertData");
    }

    getOffsets().push_back(getOffsets().back() + elems);
}


std::string_view
ColumnArray::serializeValueIntoArena(size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const
{
    size_t array_size = sizeAt(n);
    size_t offset = offsetAt(n);

    char * pos = arena.allocContinue(sizeof(array_size), begin);
    unalignedStoreLittleEndian<size_t>(pos, array_size);

    std::string_view res(pos, sizeof(array_size));

    /// An array can hold up to 2^64 - 1 such elements.
    if (array_size > 1 && elementsSerializeToSameBytes(getData()))
    {
        auto element = getData().serializeValueIntoArena(offset, arena, begin, settings);
        size_t rest_size = 0;
        if (common::mulOverflow(array_size - 1, element.size(), rest_size))
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                "Cannot serialize an array of {} elements of {} bytes each: its size does not fit in 64 bits",
                array_size, element.size());

        char * rest = arena.allocContinue(rest_size, begin);
        const char * first = rest - element.size();
        for (size_t copied = 0; copied < rest_size;)
        {
            const size_t bytes = std::min(element.size() + copied, rest_size - copied);
            memcpy(rest + copied, first, bytes);
            copied += bytes;
        }

        const size_t total_size = res.size() + element.size() + rest_size;
        return {rest + rest_size - total_size, total_size};
    }

    for (size_t i = 0; i < array_size; ++i)
    {
        auto value_ref = getData().serializeValueIntoArena(offset + i, arena, begin, settings);
        res = std::string_view{value_ref.data() - res.size(), res.size() + value_ref.size()};
    }

    return res;
}

char * ColumnArray::serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const
{
    size_t array_size = sizeAt(n);
    size_t offset = offsetAt(n);

    unalignedStoreLittleEndian<size_t>(memory, array_size);
    memory += sizeof(array_size);
    for (size_t i = 0; i < array_size; ++i)
        memory = getData().serializeValueIntoMemory(offset + i, memory, settings);
    return memory;
}

std::optional<size_t> ColumnArray::getSerializedValueSize(size_t n, const IColumn::SerializationSettings * settings) const
{
    const auto & offsets_data = getOffsets();

    size_t pos = offsets_data[static_cast<ssize_t>(n) - 1];
    size_t end = offsets_data[n];

    /// Not summed: there can be up to 2^64 - 1 such elements, and `serializeValueIntoArena` writes them at once.
    if (pos != end && elementsSerializeToSameBytes(getData()))
        return std::nullopt;

    size_t res = sizeof(offsets_data[0]);
    for (; pos < end; ++pos)
    {
        auto element_size = getData().getSerializedValueSize(pos, settings);
        if (!element_size)
            return std::nullopt;
        res += *element_size;
    }

    return res;
}


void ColumnArray::deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings)
{
    size_t array_size = 0;
    readBinaryLittleEndian<size_t>(array_size, in);

    for (size_t i = 0; i < array_size; ++i)
        getData().deserializeAndInsertFromArena(in, settings);

    getOffsets().push_back(getOffsets().back() + array_size);
}

void ColumnArray::updateHashWithValue(size_t n, SipHash & hash) const
{
    size_t array_size = sizeAt(n);
    size_t offset = offsetAt(n);

    hash.update(array_size);
    /// An array of empty tuples can hold up to 2^64 - 1 of them in no memory.
    if (elementsCanBeSkipped(array_size, getData()))
        return;
    for (size_t i = 0; i < array_size; ++i)
        getData().updateHashWithValue(offset + i, hash);
}

void ColumnArray::updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const
{
    size_t nested_begin = offsetAt(begin);
    size_t nested_end = offsetAt(end);
    getData().updateHashWithValueRange(nested_begin, nested_end, hash);
    /// Relative offsets so equal data hashes equally regardless of position (insert deduplication).
    for (size_t i = begin; i < end; ++i)
    {
        UInt64 relative_offset = getOffsets()[i] - nested_begin;
        hash.update(relative_offset);
    }
}

void ColumnArray::computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const
{
    const auto & offsets_data = getOffsets();

    /// Hash only the elements that belong to the requested row range.
    const size_t elem_begin = row_begin == 0 ? 0 : offsets_data[static_cast<ssize_t>(row_begin) - 1];
    const size_t elem_end = row_end == row_begin ? elem_begin : offsets_data[static_cast<ssize_t>(row_end) - 1];
    const size_t num_elems = elem_end - elem_begin;

    PaddedPODArray<UInt32> elem_hash(num_elems);
    if (num_elems)
        data->computeHashInto(elem_begin, elem_end, elem_hash.data(), true);

    Offset prev_offset = elem_begin;
    for (size_t i = row_begin; i < row_end; ++i)
    {
        /// Fold all element hashes of this row through a CRC32C chain seeded with
        /// `WEAK_HASH32_INITIAL_VALUE`, self-mixed once. Each element extends the chain, so the
        /// array length is implicitly mixed in and arrays like [], [0], [0, 0], ... do not collide.
        /// See IColumn::computeHashInto.
        UInt32 acc = static_cast<UInt32>(intHashCRC32(WEAK_HASH32_INITIAL_VALUE));
        for (Offset row = prev_offset; row < offsets_data[i]; ++row)
            acc = combineWeakHash32(elem_hash[row - elem_begin], acc);

        UInt32 & out = hash_out[i - row_begin];
        out = initial ? acc : combineWeakHash32(acc, out);

        prev_offset = offsets_data[i];
    }
}

void ColumnArray::updateHashFast(SipHash & hash) const
{
    offsets->updateHashFast(hash);
    data->updateHashFast(hash);
}

void ColumnArray::insert(const Field & x)
{
    const Array & array = x.safeGet<Array>();
    size_t size = array.size();
    for (size_t i = 0; i < size; ++i)
        getData().insert(array[i]);
    getOffsets().push_back(getOffsets().back() + size);
}

bool ColumnArray::tryInsert(const Field & x)
{
    if (x.getType() != Field::Types::Which::Array)
        return false;

    const Array & array = x.safeGet<Array>();
    size_t size = array.size();
    for (size_t i = 0; i < size; ++i)
    {
        if (!getData().tryInsert(array[i]))
        {
            getData().popBack(i);
            return false;
        }
    }

    getOffsets().push_back(getOffsets().back() + size);
    return true;
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnArray::insertFrom(const IColumn & src_, size_t n)
#else
void ColumnArray::doInsertFrom(const IColumn & src_, size_t n)
#endif
{
    const ColumnArray & src = assert_cast<const ColumnArray &>(src_);
    size_t size = src.sizeAt(n);
    size_t offset = src.offsetAt(n);

    if (size > std::numeric_limits<Offset>::max() - getOffsets().back())
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many elements in array column: {} + {}", getOffsets().back(), size);

    getData().insertRangeFrom(src.getData(), offset, size);
    getOffsets().push_back(getOffsets().back() + size);
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnArray::insertManyFrom(const IColumn & src_, size_t position, size_t length)
#else
void ColumnArray::doInsertManyFrom(const IColumn & src_, size_t position, size_t length)
#endif
{
    /// Keep the same no-op behavior as IColumn::insertManyFrom, including for an invalid position.
    if (length == 0)
        return;

    /// A single insertion does not benefit from bulk setup.
    if (length == 1)
    {
        insertFrom(src_, position);
        return;
    }

    const ColumnArray & src = assert_cast<const ColumnArray &>(src_);
    const size_t source_size = src.sizeAt(position);

    auto & offsets_data = getOffsets();
    const size_t old_rows = offsets_data.size();
    if (length > std::numeric_limits<size_t>::max() - old_rows)
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many rows in array column: {} + {}", old_rows, length);

    const size_t new_rows = old_rows + length;
    const size_t old_offset = offsets_data.back();

    auto insert_scalar = [&]
    {
        for (size_t i = 0; i < length; ++i)
            insertFrom(src_, position);
    };

    /// Nested insertManyFrom repeats one value, so it can represent a repeated Array row
    /// directly only when source_size == 1.
    /// Keep the existing scalar implementation outside the narrow fast path.
    if (getDataPtr().get() == src.getDataPtr().get()
        || source_size > 1
        || getData().hasDynamicStructure())
    {
        insert_scalar();
        return;
    }

    if (new_rows > offsets_data.capacity())
        offsets_data.reserve(new_rows);

    if (source_size == 0)
    {
        offsets_data.resize_assume_reserved(new_rows);
        std::fill(offsets_data.begin() + old_rows, offsets_data.end(), old_offset);
        return;
    }

    /// source_size == 1
    if (length > std::numeric_limits<Offset>::max() - old_offset)
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many elements in array column: {} + {}", old_offset, length);

    getData().insertManyFrom(src.getData(), src.offsetAt(position), length);

    offsets_data.resize_assume_reserved(new_rows);
    for (size_t i = 0; i < length; ++i)
        offsets_data[old_rows + i] = old_offset + i + 1;
}


void ColumnArray::insertDefault()
{
    /// NOTE 1: We can use back() even if the array is empty (due to zero -1th element in PODArray).
    /// NOTE 2: We cannot use reference in push_back, because reference get invalidated if array is reallocated.
    auto last_offset = getOffsets().back();
    getOffsets().push_back(last_offset);
}


void ColumnArray::insertManyDefaults(size_t length)
{
    /// Not `IColumn::insertManyDefaults`: its `reserve(size() + length)` would also size the nested column, which a
    /// default array never fills. Only the offsets grow, so only they are pre-sized.
    auto & offsets_data = getOffsets();
    const auto last_offset = offsets_data.back(); /// By value: `resize_fill` may reallocate.
    offsets_data.resize_fill(offsets_data.size() + length, last_offset);
}


void ColumnArray::popBack(size_t n)
{
    if (n > size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot pop {} rows from {}: there are only {} rows", n, getName(), size());

    auto & offsets_data = getOffsets();
    size_t nested_n = offsets_data.back() - offsetAt(offsets_data.size() - n);
    if (nested_n)
        getData().popBack(nested_n);
    offsets_data.resize_assume_reserved(offsets_data.size() - n);
}

ColumnCheckpointPtr ColumnArray::getCheckpoint() const
{
    return std::make_shared<ColumnCheckpointWithNested>(size(), getData().getCheckpoint());
}

void ColumnArray::updateCheckpoint(ColumnCheckpoint & checkpoint) const
{
    checkpoint.size = size();
    getData().updateCheckpoint(*assert_cast<ColumnCheckpointWithNested &>(checkpoint).nested);
}

void ColumnArray::rollback(const ColumnCheckpoint & checkpoint)
{
    getOffsets().resize_assume_reserved(checkpoint.size);
    getData().rollback(*assert_cast<const ColumnCheckpointWithNested &>(checkpoint).nested);
}

int ColumnArray::compareAtImpl(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint, const Collator * collator) const
{
    const ColumnArray & rhs = assert_cast<const ColumnArray &>(rhs_);

    /// Suboptimal
    size_t lhs_size = sizeAt(n);
    size_t rhs_size = rhs.sizeAt(m);
    size_t min_size = std::min(lhs_size, rhs_size);
    if (elementsCanBeSkipped(min_size, getData()))
        min_size = 0;
    for (size_t i = 0; i < min_size; ++i)
    {
        int res = 0;
        if (collator)
            res = getData().compareAtWithCollation(offsetAt(n) + i, rhs.offsetAt(m) + i, *rhs.data.get(), nan_direction_hint, *collator);
        else
            res = getData().compareAt(offsetAt(n) + i, rhs.offsetAt(m) + i, *rhs.data.get(), nan_direction_hint);
        if (res)
            return res;
    }

    return lhs_size < rhs_size
        ? -1
        : (lhs_size == rhs_size
            ? 0
            : 1);
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
int ColumnArray::compareAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const
#else
int ColumnArray::doCompareAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const
#endif
{
    return compareAtImpl(n, m, rhs_, nan_direction_hint);
}

int ColumnArray::compareAtWithCollation(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint, const Collator & collator) const
{
    return compareAtImpl(n, m, rhs_, nan_direction_hint, &collator);
}

struct ColumnArray::ComparatorBase
{
    const ColumnArray & parent;
    int nan_direction_hint;

    ComparatorBase(const ColumnArray & parent_, int nan_direction_hint_)
        : parent(parent_), nan_direction_hint(nan_direction_hint_)
    {
    }

    [[nodiscard]] ALWAYS_INLINE int compare(size_t lhs, size_t rhs) const
    {
        int res = parent.compareAt(lhs, rhs, parent, nan_direction_hint);

        return res;
    }
};

struct ColumnArray::ComparatorCollationBase
{
    const ColumnArray & parent;
    int nan_direction_hint;
    const Collator * collator;

    ComparatorCollationBase(const ColumnArray & parent_, int nan_direction_hint_, const Collator * collator_)
        : parent(parent_), nan_direction_hint(nan_direction_hint_), collator(collator_)
    {
    }

    [[nodiscard]] ALWAYS_INLINE int compare(size_t lhs, size_t rhs) const
    {
        int res = parent.compareAtWithCollation(lhs, rhs, parent, nan_direction_hint, *collator);

        return res;
    }
};

void ColumnArray::reserve(size_t n)
{
    getOffsets().reserve_exact(n);
    getData().reserve(n); /// The average size of arrays is not taken into account here. Or it is considered to be no more than 1.
}

size_t ColumnArray::capacity() const
{
    return getOffsetsColumn().capacity();
}

void ColumnArray::prepareForSquashing(const VectorWithMemoryTracking<ColumnPtr> & source_columns, size_t factor)
{
    size_t new_size = size();
    VectorWithMemoryTracking<ColumnPtr> source_data_columns;
    source_data_columns.reserve(source_columns.size());
    for (const auto & source_column : source_columns)
    {
        const auto * source_array_column = typeid_cast<const ColumnArray *>(source_column.get());
        if (!source_array_column)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Source column for squashing of {} is not Array, but {}", getName(), source_column->getName());

        new_size += source_array_column->size();
        source_data_columns.push_back(source_array_column->getDataPtr());
    }

    getOffsets().reserve_exact(new_size * factor);
    data->prepareForSquashing(source_data_columns, factor);
}

void ColumnArray::shrinkToFit()
{
    /// `shrinkToFit` is best-effort. Skip subcolumns that are still shared
    /// to avoid violating the `assumeMutableRef` deep ownership check.
    if (std::as_const(offsets)->use_count() == 1)
        getOffsets().shrink_to_fit();
    if (std::as_const(data)->use_count() == 1)
        getData().shrinkToFit();
}

void ColumnArray::ensureOwnership()
{
    getData().ensureOwnership();
    getOffsetsColumn().ensureOwnership();
}

size_t ColumnArray::byteSize() const
{
    return getData().byteSize() + getOffsets().size() * sizeof(getOffsets()[0]);
}


size_t ColumnArray::byteSizeAt(size_t n) const
{
    const auto & offsets_data = getOffsets();

    size_t pos = offsets_data[static_cast<ssize_t>(n) - 1];
    size_t end = offsets_data[n];

    size_t res = sizeof(offsets_data[0]);
    const size_t array_size = end - pos;
    /// Avoid the additional virtual call for short arrays.
    if (array_size > 4 && pos < end && getData().isFixedAndContiguous())
    {
        /// Per-value accounting can include overhead beyond the contiguous payload.
        return res + array_size * getData().byteSizeAt(pos);
    }
    if (elementsCanBeSkipped(array_size, getData()))
        return res;

    for (; pos < end; ++pos)
        res += getData().byteSizeAt(pos);

    return res;
}


size_t ColumnArray::allocatedBytes() const
{
    return getData().allocatedBytes() + getOffsetsColumn().allocatedBytes();
}


void ColumnArray::protect()
{
    getData().protect();
    getOffsets().protect();
}


bool ColumnArray::hasEqualOffsets(const ColumnArray & other) const
{
    if (offsets == other.offsets)
        return true;

    OffsetsView offsets1 = getOffsets();
    OffsetsView offsets2 = other.getOffsets();
    return offsets1.size() == offsets2.size()
        && (offsets1.empty() || 0 == memcmp(offsets1.data(), offsets2.data(), sizeof(offsets1[0]) * offsets1.size()));
}


void ColumnArray::getExtremes(Field & min, Field & max, size_t start, size_t end) const
{
    min = Array();
    max = Array();

    if (start >= end)
        return;

    size_t min_idx = start;
    size_t max_idx = start;

    for (size_t i = start + 1; i < end; ++i)
    {
        if (compareAt(i, min_idx, *this, /* nan_direction_hint = */ 1) < 0)
            min_idx = i;
        else if (compareAt(i, max_idx, *this, /* nan_direction_hint = */ -1) > 0)
            max_idx = i;
    }

    get(min_idx, min);
    get(max_idx, max);
}


#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnArray::insertRangeFrom(const IColumn & src, size_t start, size_t length)
#else
void ColumnArray::doInsertRangeFrom(const IColumn & src, size_t start, size_t length)
#endif
{
    if (length == 0)
        return;

    const ColumnArray & src_concrete = assert_cast<const ColumnArray &>(src);

    if (start > src_concrete.getOffsets().size() || length > src_concrete.getOffsets().size() - start)
        throwInsertRangeFromOutOfBound("ColumnArray", start, length, src_concrete.getOffsets().size());

    size_t nested_offset = src_concrete.offsetAt(start);
    size_t nested_length = src_concrete.getOffsets()[static_cast<ssize_t>(start + length) - 1] - nested_offset;

    Offsets & cur_offsets = getOffsets();
    if (nested_length > std::numeric_limits<Offset>::max() - cur_offsets.back())
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too many elements in array column: {} + {}", cur_offsets.back(), nested_length);

    /// Reserve offsets before to make it more exception safe (in case of MEMORY_LIMIT_EXCEEDED)
    cur_offsets.reserve(cur_offsets.size() + length);

    getData().insertRangeFrom(src_concrete.getData(), nested_offset, nested_length);

    OffsetsView src_offsets = src_concrete.getOffsets();
    if (start == 0 && cur_offsets.empty())
    {
        cur_offsets.assign(src_offsets.begin(), src_offsets.begin() + length);
    }
    else
    {
        size_t old_size = cur_offsets.size();
        size_t prev_max_offset = old_size ? cur_offsets.back() : 0;
        cur_offsets.resize(old_size + length);

        for (size_t i = 0; i < length; ++i)
            cur_offsets[old_size + i] = src_offsets[start + i] - nested_offset + prev_max_offset;
    }
}


MutableColumnPtr ColumnArray::getDataInRange(size_t start, size_t length) const
{
    if (start + length > getOffsets().size())
        throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND, "Parameter out of bound in ColumnArray::getDataPtrForRange method. "
            "[start({}) + length({}) > offsets.size({})]", start, length, getOffsets().size());

    size_t start_offset = offsetAt(start);
    size_t end_offset = offsetAt(start + length);

    auto res = getData().cloneEmpty();
    res->insertRangeFrom(getData(), start_offset, end_offset - start_offset);
    return res;
}


void ColumnArray::insertFromEither(
    const IColumn & src_true_, bool src_true_is_const, const IColumn & src_false_, bool src_false_is_const, IColumn::FilterView condition)
{
    /// Above this average number of bytes per row, the elements are copied with one `insertRangeFrom` per row:
    /// its virtual call is cheap compared with the copy, and the gather below would copy every element three times.
    static constexpr size_t max_average_bytes_to_gather = 128;

    const ColumnArray & src_true = assert_cast<const ColumnArray &>(src_true_);
    const ColumnArray & src_false = assert_cast<const ColumnArray &>(src_false_);
    OffsetsView true_offsets = src_true.getOffsets();
    OffsetsView false_offsets = src_false.getOffsets();

    const size_t rows = condition.size();
    const UInt8 * condition_data = condition.data();

    auto true_row = [&](size_t i) -> ssize_t { return src_true_is_const ? 0 : i; };
    auto false_row = [&](size_t i) -> ssize_t { return src_false_is_const ? 0 : i; };

    Offsets & res_offsets = getOffsets();
    const size_t old_rows = res_offsets.size();
    const Offset old_elements = res_offsets[static_cast<ssize_t>(old_rows) - 1];
    res_offsets.resize(old_rows + rows);

    Offset offset = old_elements;
    bool overflow = false;
    for (size_t i = 0; i < rows; ++i)
    {
        const Offset size_true = true_offsets[true_row(i)] - true_offsets[true_row(i) - 1];
        const Offset size_false = false_offsets[false_row(i)] - false_offsets[false_row(i) - 1];
        overflow |= common::addOverflow(offset, condition_data[i] ? size_true : size_false, offset);
        res_offsets[old_rows + i] = offset;
    }

    if (overflow)
    {
        res_offsets.resize(old_rows);
        throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too large total size of arrays: the number of elements overflows");
    }

    const size_t elements = offset - old_elements;
    if (elements == 0)
        return;

    /// The gather below copies all elements of both sources, a constant source contributes the elements of its row.
    const size_t true_begin = src_true_is_const ? true_offsets[-1] : 0;
    const size_t true_end = src_true_is_const ? true_offsets[0] : true_offsets.back();
    const size_t false_begin = src_false_is_const ? false_offsets[-1] : 0;
    const size_t false_end = src_false_is_const ? false_offsets[0] : false_offsets.back();
    const size_t source_elements = true_end - true_begin + false_end - false_begin;

    /// Discarded rows count too: in a `LEFT JOIN` with few matches, the unmatched arrays would be copied only to be dropped.
    /// The size of a value that is not fixed (`String`, `Array`) is unbounded, so such values are not gathered.
    if (!getData().valuesHaveFixedSize()
        || std::max(elements, source_elements) * getData().sizeOfValueIfFixed() > rows * max_average_bytes_to_gather)
    {
        for (size_t i = 0; i < rows; ++i)
        {
            const ColumnArray & src = condition_data[i] ? src_true : src_false;
            const ssize_t row = condition_data[i] ? true_row(i) : false_row(i);
            getData().insertRangeFrom(src.getData(), src.offsetAt(row), src.sizeAt(row));
        }
        return;
    }

    /// The elements of the two sources do not line up with the rows, so the nested column cannot use `insertFromEither`.
    /// Instead, the elements of both sources are concatenated and the result is gathered from them with `index`: a
    /// constant number of virtual calls instead of one per row.
    MutableColumnPtr concatenated = getData().cloneEmpty();
    concatenated->reserve(source_elements);
    concatenated->insertRangeFrom(src_true.getData(), true_begin, true_end - true_begin);
    concatenated->insertRangeFrom(src_false.getData(), false_begin, false_end - false_begin);

    /// Position in `concatenated` of the first element of a row: elements of `src_false` follow those of `src_true`.
    auto true_start = [&](size_t i) { return true_offsets[true_row(i) - 1] - true_begin; };
    auto false_start = [&](size_t i) { return false_offsets[false_row(i) - 1] - false_begin + (true_end - true_begin); };

    auto indexes = ColumnUInt64::create(elements);
    UInt64 * out = indexes->getData().data();
    for (size_t i = 0; i < rows; ++i)
    {
        /// Both are computed so that the select is a `cmov`: a branch on a random condition is mispredicted.
        const size_t start_if_true = true_start(i);
        const size_t start_if_false = false_start(i);
        const size_t start = condition_data[i] ? start_if_true : start_if_false;
        const size_t size = res_offsets[old_rows + i] - res_offsets[static_cast<ssize_t>(old_rows + i) - 1];
        for (size_t k = 0; k < size; ++k)
            out[k] = start + k;
        out += size;
    }

    ColumnPtr gathered = concatenated->index(*indexes, 0);
    if (getData().empty())
        data = std::move(gathered);
    else
        getData().insertRangeFrom(*gathered, 0, elements);
}

ColumnPtr ColumnArray::filter(FilterView filt, ssize_t result_size_hint) const
{
    if (typeid_cast<const ColumnUInt8 *>(data.get()))
        return filterNumber<UInt8>(filt, result_size_hint);
    if (typeid_cast<const ColumnUInt16 *>(data.get()))
        return filterNumber<UInt16>(filt, result_size_hint);
    if (typeid_cast<const ColumnUInt32 *>(data.get()))
        return filterNumber<UInt32>(filt, result_size_hint);
    if (typeid_cast<const ColumnUInt64 *>(data.get()))
        return filterNumber<UInt64>(filt, result_size_hint);
    if (typeid_cast<const ColumnUInt128 *>(data.get()))
        return filterNumber<UInt128>(filt, result_size_hint);
    if (typeid_cast<const ColumnUInt256 *>(data.get()))
        return filterNumber<UInt256>(filt, result_size_hint);
    if (typeid_cast<const ColumnUInt512 *>(data.get()))
        return filterNumber<UInt512>(filt, result_size_hint);
    if (typeid_cast<const ColumnInt8 *>(data.get()))
        return filterNumber<Int8>(filt, result_size_hint);
    if (typeid_cast<const ColumnInt16 *>(data.get()))
        return filterNumber<Int16>(filt, result_size_hint);
    if (typeid_cast<const ColumnInt32 *>(data.get()))
        return filterNumber<Int32>(filt, result_size_hint);
    if (typeid_cast<const ColumnInt64 *>(data.get()))
        return filterNumber<Int64>(filt, result_size_hint);
    if (typeid_cast<const ColumnInt128 *>(data.get()))
        return filterNumber<Int128>(filt, result_size_hint);
    if (typeid_cast<const ColumnInt256 *>(data.get()))
        return filterNumber<Int256>(filt, result_size_hint);
    if (typeid_cast<const ColumnInt512 *>(data.get()))
        return filterNumber<Int512>(filt, result_size_hint);
    if (typeid_cast<const ColumnBFloat16 *>(data.get()))
        return filterNumber<BFloat16>(filt, result_size_hint);
    if (typeid_cast<const ColumnFloat32 *>(data.get()))
        return filterNumber<Float32>(filt, result_size_hint);
    if (typeid_cast<const ColumnFloat64 *>(data.get()))
        return filterNumber<Float64>(filt, result_size_hint);
    if (typeid_cast<const ColumnDecimal<Decimal32> *>(data.get()))
        return filterNumber<Decimal32>(filt, result_size_hint);
    if (typeid_cast<const ColumnDecimal<Decimal64> *>(data.get()))
        return filterNumber<Decimal64>(filt, result_size_hint);
    if (typeid_cast<const ColumnDecimal<Decimal128> *>(data.get()))
        return filterNumber<Decimal128>(filt, result_size_hint);
    if (typeid_cast<const ColumnDecimal<Decimal256> *>(data.get()))
        return filterNumber<Decimal256>(filt, result_size_hint);
    if (typeid_cast<const ColumnDecimal<Decimal512> *>(data.get()))
        return filterNumber<Decimal512>(filt, result_size_hint);
    if (typeid_cast<const ColumnString *>(data.get()))
        return filterString(filt, result_size_hint);
    if (typeid_cast<const ColumnTuple *>(data.get()))
        return filterTuple(filt, result_size_hint);
    if (typeid_cast<const ColumnNullable *>(data.get()))
        return filterNullable(filt, result_size_hint);
    if (typeid_cast<const ColumnLowCardinality *>(data.get()))
        return filterLowCardinality(filt, result_size_hint);
    return filterGeneric(filt, result_size_hint);
}

void ColumnArray::filter(FilterView filt)
{
    /// The offsets are moved in place, so they must not be in the memory of another column (see `slice`).
    /// The same holds for the nested values that are moved here, see `filterNumber`, `filterString` and `filterNullable`.
    /// The other nested columns are filtered by their own methods.
    getOffsetsColumn().copyBorrowedMemory();

    /// `data.get()` from a non-const method goes through `WrappedPtr::operator->` ->
    /// `assumeMutableRef`, which `chassert(use_count() == 1)`. The typeid checks below
    /// are read-only — use the const overload via `std::as_const` so callers passing
    /// a column whose `data` is referenced elsewhere (e.g. via substream cache) do not
    /// fire the assertion.
    const auto * data_ptr = std::as_const(data).get();
    if (typeid_cast<const ColumnUInt8 *>(data_ptr))
    {
        filterNumber<UInt8>(filt);
        return;
    }
    if (typeid_cast<const ColumnUInt16 *>(data_ptr))
    {
        filterNumber<UInt16>(filt);
        return;
    }
    if (typeid_cast<const ColumnUInt32 *>(data_ptr))
    {
        filterNumber<UInt32>(filt);
        return;
    }
    if (typeid_cast<const ColumnUInt64 *>(data_ptr))
    {
        filterNumber<UInt64>(filt);
        return;
    }
    if (typeid_cast<const ColumnUInt128 *>(data_ptr))
    {
        filterNumber<UInt128>(filt);
        return;
    }
    if (typeid_cast<const ColumnUInt256 *>(data_ptr))
    {
        filterNumber<UInt256>(filt);
        return;
    }
    if (typeid_cast<const ColumnInt8 *>(data_ptr))
    {
        filterNumber<Int8>(filt);
        return;
    }
    if (typeid_cast<const ColumnInt16 *>(data_ptr))
    {
        filterNumber<Int16>(filt);
        return;
    }
    if (typeid_cast<const ColumnInt32 *>(data_ptr))
    {
        filterNumber<Int32>(filt);
        return;
    }
    if (typeid_cast<const ColumnInt64 *>(data_ptr))
    {
        filterNumber<Int64>(filt);
        return;
    }
    if (typeid_cast<const ColumnInt128 *>(data_ptr))
    {
        filterNumber<Int128>(filt);
        return;
    }
    if (typeid_cast<const ColumnInt256 *>(data_ptr))
    {
        filterNumber<Int256>(filt);
        return;
    }
    if (typeid_cast<const ColumnBFloat16 *>(data_ptr))
    {
        filterNumber<BFloat16>(filt);
        return;
    }
    if (typeid_cast<const ColumnFloat32 *>(data_ptr))
    {
        filterNumber<Float32>(filt);
        return;
    }
    if (typeid_cast<const ColumnFloat64 *>(data_ptr))
    {
        filterNumber<Float64>(filt);
        return;
    }
    if (typeid_cast<const ColumnDecimal<Decimal32> *>(data_ptr))
    {
        filterNumber<Decimal32>(filt);
        return;
    }
    if (typeid_cast<const ColumnDecimal<Decimal64> *>(data_ptr))
    {
        filterNumber<Decimal64>(filt);
        return;
    }
    if (typeid_cast<const ColumnDecimal<Decimal128> *>(data_ptr))
    {
        filterNumber<Decimal128>(filt);
        return;
    }
    if (typeid_cast<const ColumnDecimal<Decimal256> *>(data_ptr))
    {
        filterNumber<Decimal256>(filt);
        return;
    }
    if (typeid_cast<const ColumnString *>(data_ptr))
    {
        filterString(filt);
        return;
    }
    if (typeid_cast<const ColumnTuple *>(data_ptr))
    {
        filterTuple(filt);
        return;
    }
    if (typeid_cast<const ColumnNullable *>(data_ptr))
    {
        filterNullable(filt);
        return;
    }
    if (typeid_cast<const ColumnLowCardinality *>(data_ptr))
    {
        filterLowCardinality(filt);
        return;
    }
    filterGeneric(filt);
}

void ColumnArray::expand(IColumn::FilterView mask, bool inverted)
{
    /// The offsets are moved in place, so they must not be in the memory of another column (see `slice`).
    getOffsetsColumn().copyBorrowedMemory();
    auto & offsets_data = getOffsets();
    if (mask.size() < offsets_data.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Mask size should be no less than data size.");

    ssize_t index = static_cast<ssize_t>(mask.size()) - 1;
    ssize_t from = static_cast<ssize_t>(offsets_data.size()) - 1;
    offsets_data.resize_exact(mask.size());
    UInt64 last_offset = offsets_data[from];
    while (index >= 0)
    {
        offsets_data[index] = last_offset;
        if (!!mask[index] ^ inverted)
        {
            if (from < 0)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Too many bytes in mask");

            --from;
            last_offset = offsets_data[from];
        }

        --index;
    }

    if (from != -1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Not enough bytes in mask");
}

template <typename T>
ColumnPtr ColumnArray::filterNumber(FilterView filt, ssize_t result_size_hint) const
{
    using ColVecType = ColumnVectorOrDecimal<T>;

    if (getOffsets().empty())
        return ColumnArray::create(data);

    auto res = ColumnArray::create(data->cloneEmpty());

    auto & res_elems = assert_cast<ColVecType &>(res->getData()).getData();
    Offsets & res_offsets = res->getOffsets();

    filterArraysImpl<T>(assert_cast<const ColVecType &>(*data).getData(), getOffsets(), res_elems, res_offsets, filt, result_size_hint);
    return res;
}

ColumnPtr ColumnArray::filterString(FilterView filt, ssize_t result_size_hint) const
{
    size_t col_size = getOffsets().size();
    if (col_size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filt.size(), col_size);

    if (0 == col_size)
        return ColumnArray::create(data);

    auto res = ColumnArray::create(data->cloneEmpty());

    const ColumnString & src_string = typeid_cast<const ColumnString &>(*data);
    ColumnString::CharsView src_chars = src_string.getChars();
    OffsetsView src_string_offsets = src_string.getOffsets();
    OffsetsView src_offsets = getOffsets();

    ColumnString::Chars & res_chars = typeid_cast<ColumnString &>(res->getData()).getChars();
    Offsets & res_string_offsets = typeid_cast<ColumnString &>(res->getData()).getOffsets();
    Offsets & res_offsets = res->getOffsets();

    if (result_size_hint < 0)    /// Other cases are not considered.
    {
        res_chars.reserve_exact(src_chars.size());
        res_string_offsets.reserve_exact(src_string_offsets.size());
        res_offsets.reserve_exact(col_size);
    }

    Offset prev_src_offset = 0;
    Offset prev_src_string_offset = 0;

    Offset prev_res_offset = 0;
    Offset prev_res_string_offset = 0;

    for (size_t i = 0; i < col_size; ++i)
    {
        /// Number of rows in the array.
        size_t array_size = src_offsets[i] - prev_src_offset;

        if (filt[i])
        {
            /// If the array is not empty - copy content.
            if (array_size)
            {
                size_t chars_to_copy = src_string_offsets[static_cast<ssize_t>(array_size + prev_src_offset) - 1] - prev_src_string_offset;
                size_t res_chars_prev_size = res_chars.size();
                res_chars.resize(res_chars_prev_size + chars_to_copy);
                memcpy(&res_chars[res_chars_prev_size], &src_chars[prev_src_string_offset], chars_to_copy);

                for (size_t j = 0; j < array_size; ++j)
                    res_string_offsets.push_back(src_string_offsets[j + prev_src_offset] + prev_res_string_offset - prev_src_string_offset);

                prev_res_string_offset = res_string_offsets.back();
            }

            prev_res_offset += array_size;
            res_offsets.push_back(prev_res_offset);
        }

        if (array_size)
        {
            prev_src_offset += array_size;
            prev_src_string_offset = src_string_offsets[static_cast<ssize_t>(prev_src_offset) - 1];
        }
    }

    return res;
}

ColumnPtr ColumnArray::filterGeneric(FilterView filt, ssize_t result_size_hint) const
{
    size_t size = getOffsets().size();
    if (size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filt.size(), size);

    if (size == 0)
        return ColumnArray::create(data);

    Filter nested_filt(getOffsets().back());
    for (size_t i = 0; i < size; ++i)
    {
        if (filt[i])
            memset(&nested_filt[offsetAt(i)], 1, sizeAt(i));
        else
            memset(&nested_filt[offsetAt(i)], 0, sizeAt(i));
    }

    ssize_t nested_result_size_hint = 0;
    if (result_size_hint < 0)
        nested_result_size_hint = result_size_hint;
    else if (result_size_hint && result_size_hint < 1000000000 && data->size() < 1000000000)    /// Avoid overflow.
         nested_result_size_hint = result_size_hint * data->size() / size;

    /// See the comment in `indexImpl` about building the nested result first.
    ColumnPtr res_data = data->filter(nested_filt, nested_result_size_hint);

    auto res_offsets_column = ColumnOffsets::create();
    Offsets & res_offsets = res_offsets_column->getData();
    if (result_size_hint)
        res_offsets.reserve_exact(result_size_hint > 0 ? result_size_hint : size);

    size_t current_offset = 0;
    for (size_t i = 0; i < size; ++i)
    {
        if (filt[i])
        {
            current_offset += sizeAt(i);
            res_offsets.push_back(current_offset);
        }
    }

    return ColumnArray::create(res_data, std::move(res_offsets_column));
}

ColumnPtr ColumnArray::filterNullable(FilterView filt, ssize_t result_size_hint) const
{
    if (getOffsets().empty())
        return ColumnArray::create(data);

    const ColumnNullable & nullable_elems = assert_cast<const ColumnNullable &>(*data);

    auto array_of_nested = ColumnArray::create(nullable_elems.getNestedColumnPtr(), offsets);
    auto filtered_array_of_nested_owner = array_of_nested->filter(filt, result_size_hint);
    const auto & filtered_array_of_nested = assert_cast<const ColumnArray &>(*filtered_array_of_nested_owner);
    const auto & filtered_offsets = filtered_array_of_nested.getOffsetsPtr();

    auto null_map = nullable_elems.tryGetNullMapData();
    if (!null_map)
        return ColumnArray::create(
            ColumnNullable::create(filtered_array_of_nested.getDataPtr()),
            filtered_offsets);

    auto res_null_map = ColumnUInt8::create();

    filterArraysImplOnlyData<UInt8>(*null_map, getOffsets(), res_null_map->getData(), filt, result_size_hint);

    return ColumnArray::create(
        ColumnNullable::create(
            filtered_array_of_nested.getDataPtr(),
            std::move(res_null_map)),
        filtered_offsets);
}

ColumnPtr ColumnArray::filterLowCardinality(FilterView filt, ssize_t result_size_hint) const
{
    if (getOffsets().empty())
        return ColumnArray::create(data);

    /// Filter the array of indexes as an array of numbers and keep the dictionary.
    const auto & low_cardinality = assert_cast<const ColumnLowCardinality &>(*data);
    auto filtered_indexes_owner = ColumnArray::create(low_cardinality.getIndexesPtr(), offsets)->filter(filt, result_size_hint);
    const auto & filtered_indexes = assert_cast<const ColumnArray &>(*filtered_indexes_owner);

    return ColumnArray::create(
        ColumnLowCardinality::create(low_cardinality.getDictionaryPtr(), filtered_indexes.getDataPtr(), low_cardinality.isSharedDictionary()),
        filtered_indexes.getOffsetsPtr());
}

ColumnPtr ColumnArray::filterTuple(FilterView filt, ssize_t result_size_hint) const
{
    if (getOffsets().empty())
        return ColumnArray::create(data);

    const ColumnTuple & tuple = assert_cast<const ColumnTuple &>(*data);

    /// Make temporary arrays for each components of Tuple, then filter and collect back.

    size_t tuple_size = tuple.tupleSize();

    if (tuple_size == 0)
        return filterGeneric(filt, result_size_hint);

    /// `tuple.getColumns()[i]` is owned by `tuple`, and `getOffsetsPtr()` is owned by
    /// `this` — both have `use_count() > 1`. Build the temporary array via the static
    /// `ColumnArray::create(const ColumnPtr &, const ColumnPtr &)` overload which
    /// bypasses the `assumeMutableRef` assertion on shared inputs, then invoke the
    /// const `filter` overload on it.
    Columns temporary_arrays(tuple_size);
    for (size_t i = 0; i < tuple_size; ++i)
    {
        auto array = ColumnArray::create(tuple.getColumns()[i], getOffsetsPtr());
        temporary_arrays[i] = array->filter(filt, result_size_hint);
    }

    Columns tuple_columns(tuple_size);
    for (size_t i = 0; i < tuple_size; ++i)
        tuple_columns[i] = assert_cast<const ColumnArray &>(*temporary_arrays[i]).getDataPtr();

    return ColumnArray::create(
        ColumnTuple::create(tuple_columns),
        assert_cast<const ColumnArray &>(*temporary_arrays.front()).getOffsetsPtr());
}

template <typename T>
void ColumnArray::filterNumber(FilterView filt)
{
    using ColVecType = ColumnVectorOrDecimal<T>;

    if (getOffsets().empty())
        return;

    getData().copyBorrowedMemory();
    auto & res_elems = assert_cast<ColVecType &>(getData()).getData();
    Offsets & res_offsets = getOffsets();

    filterArraysImplInPlace<T>(res_elems, res_offsets, filt);
}

void ColumnArray::filterString(FilterView filt)
{
    size_t col_size = getOffsets().size();
    if (col_size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filt.size(), col_size);

    if (0 == col_size)
        return;

    ColumnString & src_string = assert_cast<ColumnString &>(*data);
    src_string.copyBorrowedMemory();
    ColumnString::Char * src_chars = src_string.getChars().data();
    Offset * src_string_offsets = src_string.getOffsets().data();
    Offset * src_offsets = getOffsets().data();
    size_t result_chars_size = 0;

    Offset prev_src_offset = 0;
    Offset prev_src_string_offset = 0;

    Offset prev_res_offset = 0;
    Offset prev_res_string_offset = 0;
    Offset prev_res_array_offset = 0;

    for (size_t i = 0; i < col_size; ++i)
    {
        /// Number of rows in the array.
        size_t array_size = src_offsets[i] - prev_src_offset;

        if (filt[i])
        {
            if (array_size)
            {
                size_t chars_to_copy = src_string_offsets[static_cast<ssize_t>(array_size + prev_src_offset) - 1] - prev_src_string_offset;
                if (result_chars_size != prev_src_string_offset)
                    memmove(&src_chars[result_chars_size], &src_chars[prev_src_string_offset], chars_to_copy);
                result_chars_size += chars_to_copy;

                for (size_t j = 0; j < array_size; ++j)
                    src_string_offsets[j + prev_res_offset] = src_string_offsets[j + prev_src_offset] + prev_res_string_offset - prev_src_string_offset;

                prev_res_string_offset = src_string_offsets[static_cast<ssize_t>(prev_res_offset + array_size) - 1];
            }

            prev_res_offset += array_size;
            src_offsets[prev_res_array_offset] = prev_res_offset;
            ++prev_res_array_offset;
        }

        if (array_size)
        {
            prev_src_offset += array_size;
            prev_src_string_offset = src_string_offsets[static_cast<ssize_t>(prev_src_offset) - 1];
        }
    }

    src_string.getChars().resize_assume_reserved(result_chars_size);
    src_string.getOffsets().resize_assume_reserved(prev_res_offset);
    getOffsets().resize_assume_reserved(prev_res_array_offset);
}

void ColumnArray::filterTuple(FilterView filt)
{
    if (getOffsets().empty())
        return;

    /// `data` (the `ColumnTuple`) may itself be shared with another `ColumnArray`
    /// constructed via `ColumnArray::create(const ColumnPtr &, ...)`. In that case
    /// writing back to `tuple_columns[i]` (or filtering a nested element in place)
    /// would leak the mutation to the other owner — and a nested column may have
    /// `use_count() == 1` even when the parent tuple is shared, so the per-element
    /// guard in `filterNestedInPlaceOrReplace` is not enough on its own. Deep-clone
    /// `data` first so subsequent in-place updates stay confined to the local
    /// `ColumnTuple`. Read through `std::as_const` to avoid the non-const
    /// `WrappedPtr::operator->`, which `chassert(use_count() == 1)`. Clone into a
    /// temporary before reassigning so `data` is never moved-from while `mutate`
    /// can still throw.
    if (std::as_const(data)->use_count() > 1)
    {
        auto cloned_data = IColumn::mutate(data);
        data = std::move(cloned_data);
    }

    /// Read the inner tuple via the const path: a non-const `WrappedPtr::operator*`
    /// goes through `assumeMutableRef`, which `chassert(use_count() == 1)`.
    /// The previous implementation built a temporary `ColumnArray` whose `data`
    /// shared ownership with `tuple_columns[i]` (and whose `offsets` shared with
    /// `this->offsets` on the last iteration), and then called non-const methods
    /// on it — every such access tripped the new `assumeMutableRef` assertion.
    const ColumnTuple & tuple = assert_cast<const ColumnTuple &>(*std::as_const(data));

    size_t tuple_size = tuple.tupleSize();

    if (tuple_size == 0)
    {
        filterGeneric(filt);
        return;
    }

    const auto & tuple_columns = tuple.getColumns();
    const Offsets & cur_offsets = getOffsets();
    size_t size = cur_offsets.size();

    if (size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH,
            "Size of filter ({}) doesn't match size of column ({})", filt.size(), size);

    /// Filter each tuple element. `tuple` is owned uniquely by `this->data` (per the
    /// contract of non-const `filter`), but a tuple element may still be shared with
    /// another owner — e.g. when the outer column came from
    /// `ColumnArray::create(const ColumnPtr &, ...)`. `filterNestedArrayElements`
    /// deep-clones such elements before mutating to preserve the COW invariant.
    /// `tuple.getColumns()[i]` returns a reference to a `WrappedPtr`; convert to the
    /// underlying `ColumnPtr &` via `WrappedPtr::operator immutable_ptr<T> &`.
    auto & mutable_tuple_columns = const_cast<std::remove_const_t<std::remove_reference_t<decltype(tuple_columns)>> &>(tuple_columns);
    for (size_t i = 0; i < tuple_size; ++i)
    {
        ColumnPtr & nested_ref = mutable_tuple_columns[i];
        filterNestedArrayElements(nested_ref, std::as_const(offsets), filt);
    }

    /// Update the outer array offsets in place.
    Offsets & res_offsets = getOffsets();
    size_t current_offset = 0;
    size_t prev_offset = 0;
    size_t offset_size = 0;
    for (size_t i = 0; i < size; ++i)
    {
        if (filt[i])
        {
            current_offset += res_offsets[i] - prev_offset;
            res_offsets[offset_size] = current_offset;
            ++offset_size;
        }
        prev_offset = res_offsets[i];
    }
    res_offsets.resize_assume_reserved(offset_size);
}

void ColumnArray::filterNullable(FilterView filt)
{
    if (getOffsets().empty())
        return;

    /// As in `filterTuple` above, `data` itself (the `ColumnNullable`) may be shared
    /// with another `ColumnArray` constructed via `ColumnArray::create(const ColumnPtr &, ...)`.
    /// Filtering the nested column or null map in place — or writing the
    /// cloned null map back through `getNullMapColumnPtr()` — would leak the mutation
    /// to the other owner if the parent nullable is shared (even when the nested
    /// columns have `use_count() == 1`). Deep-clone `data` first, into a temporary,
    /// so `data` is never moved-from while `mutate` can still throw.
    if (std::as_const(data)->use_count() > 1)
    {
        auto cloned_data = IColumn::mutate(data);
        data = std::move(cloned_data);
    }

    /// Read the inner `ColumnNullable` via the const path; see the rationale in
    /// `filterTuple` above. The previous implementation built a temporary
    /// `ColumnArray` whose `data` shared ownership with the nullable's nested
    /// column, tripping the new `assumeMutableRef` assertion.
    const ColumnNullable & nullable_elems = assert_cast<const ColumnNullable &>(*std::as_const(data));

    const Offsets & cur_offsets = getOffsets();
    size_t size = cur_offsets.size();

    if (size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH,
            "Size of filter ({}) doesn't match size of column ({})", filt.size(), size);

    /// `nullable_elems` is owned uniquely by `this->data`, but its nested column and
    /// null map can be shared elsewhere (e.g. when the outer column came from
    /// `ColumnArray::create(const ColumnPtr &, ...)`). `filterNestedArrayElements`
    /// deep-clones in those cases to preserve the COW invariant.
    auto & mutable_nullable = const_cast<ColumnNullable &>(nullable_elems);
    filterNestedArrayElements(mutable_nullable.getNestedColumnPtr(), std::as_const(offsets), filt);

    /// Filter the null map and update outer offsets in place. The null map needs the
    /// same shared-check treatment.
    Offsets & res_offsets = getOffsets();
    ColumnPtr & null_map_ptr = mutable_nullable.getNullMapColumnPtr();
    if (null_map_ptr->use_count() > 1)
    {
        /// Clone and filter into a temporary so `null_map_ptr` is never left moved-from
        /// while `mutate` / `filterArraysImplInPlace` can still throw.
        auto cloned_null_map = IColumn::mutate(null_map_ptr);
        filterArraysImplInPlace<UInt8>(
            assert_cast<ColumnUInt8 &>(*cloned_null_map).getData(), res_offsets, filt);
        null_map_ptr = std::move(cloned_null_map);
    }
    else
    {
        mutable_nullable.getNullMapColumn().copyBorrowedMemory();
        filterArraysImplInPlace<UInt8>(mutable_nullable.getNullMapData(), res_offsets, filt);
    }
}

void ColumnArray::filterLowCardinality(FilterView filt)
{
    size_t size = getOffsets().size();
    if (size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filt.size(), size);

    if (size == 0)
        return;

    /// As in `filterTuple`, `data` may be shared with another `ColumnArray`: clone it first, into a
    /// temporary, so that the filter does not change the other owner and `data` is never moved-from.
    if (std::as_const(data)->use_count() > 1)
    {
        auto cloned_data = IColumn::mutate(data);
        data = std::move(cloned_data);
    }

    /// Filter the indexes as arrays of numbers, directly in the buffers of this column: a temporary
    /// `ColumnArray` over them would share their ownership, and in-place filtering requires it unique.
    assert_cast<ColumnLowCardinality &>(*data).filterArrayElements(getOffsets(), filt);
}

void ColumnArray::filterGeneric(FilterView filt)
{
    size_t size = getOffsets().size();
    if (size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filt.size(), size);

    if (size == 0)
        return;

    Filter nested_filt(getOffsets().back());
    for (size_t i = 0; i < size; ++i)
    {
        if (filt[i])
            memset(&nested_filt[offsetAt(i)], 1, sizeAt(i));
        else
            memset(&nested_filt[offsetAt(i)], 0, sizeAt(i));
    }

    data->filter(nested_filt);

    Offsets & res_offsets = getOffsets();
    size_t current_offset = 0;
    size_t prev_offset = 0;
    size_t offset_size = 0;
    for (size_t i = 0; i < size; ++i)
    {
        if (filt[i])
        {
            current_offset += res_offsets[i] - prev_offset;
            res_offsets[offset_size] = current_offset;
            ++offset_size;
        }

        prev_offset = res_offsets[i];
    }

    res_offsets.resize_assume_reserved(offset_size);
}

ColumnPtr ColumnArray::permute(PermutationView perm, size_t limit) const
{
    return permuteImpl(*this, perm, limit);
}

ColumnPtr ColumnArray::index(const IColumn & indexes, size_t limit) const
{
    return selectIndexImpl(*this, indexes, limit);
}

template <typename T>
ColumnPtr ColumnArray::indexImpl(PaddedSpan<const T> indexes, size_t limit) const
{
    chassert(limit <= indexes.size());
    return gatherArrayRows(*data, getOffsets(), limit, /*for_replication=*/ false, [&](size_t i) -> size_t { return indexes[i]; });
}

INSTANTIATE_INDEX_IMPL(ColumnArray)

void ColumnArray::getPermutation(PermutationSortDirection direction, PermutationSortStability stability,
                                size_t limit, int nan_direction_hint, Permutation & res) const
{
    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorAscendingUnstable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorAscendingStable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorDescendingUnstable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorDescendingStable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
}

void ColumnArray::updatePermutation(PermutationSortDirection direction, PermutationSortStability stability,
                                size_t limit, int nan_direction_hint, Permutation & res, EqualRanges & equal_ranges) const
{
    auto comparator_equal = ComparatorEqual(*this, nan_direction_hint);

    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorAscendingUnstable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorAscendingStable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorDescendingUnstable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Stable)
        updatePermutationImpl(limit, res, equal_ranges, ComparatorDescendingStable(*this, nan_direction_hint), comparator_equal, DefaultSort(), DefaultPartialSort());
}

void ColumnArray::getPermutationWithCollation(const Collator & collator, PermutationSortDirection direction, PermutationSortStability stability,
                                            size_t limit, int nan_direction_hint, Permutation & res) const
{
    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorCollationAscendingUnstable(*this, nan_direction_hint, &collator), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorCollationAscendingStable(*this, nan_direction_hint, &collator), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
        getPermutationImpl(limit, res, ComparatorCollationDescendingUnstable(*this, nan_direction_hint, &collator), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Stable)
        getPermutationImpl(limit, res, ComparatorCollationDescendingStable(*this, nan_direction_hint, &collator), DefaultSort(), DefaultPartialSort());
}

void ColumnArray::updatePermutationWithCollation(const Collator & collator, PermutationSortDirection direction, PermutationSortStability stability,
                                            size_t limit, int nan_direction_hint, Permutation & res, EqualRanges & equal_ranges) const
{
    auto comparator_equal = ComparatorCollationEqual(*this, nan_direction_hint, &collator);

    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
        updatePermutationImpl(
            limit,
            res,
            equal_ranges,
            ComparatorCollationAscendingUnstable(*this, nan_direction_hint, &collator),
            comparator_equal,
            DefaultSort(),
            DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
        updatePermutationImpl(
            limit,
            res,
            equal_ranges,
            ComparatorCollationAscendingStable(*this, nan_direction_hint, &collator),
            comparator_equal,
            DefaultSort(),
            DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
        updatePermutationImpl(
            limit,
            res,
            equal_ranges,
            ComparatorCollationDescendingUnstable(*this, nan_direction_hint, &collator),
            comparator_equal,
            DefaultSort(),
            DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Stable)
        updatePermutationImpl(
            limit,
            res,
            equal_ranges,
            ComparatorCollationDescendingStable(*this, nan_direction_hint, &collator),
            comparator_equal,
            DefaultSort(),
            DefaultPartialSort());
}

ColumnPtr ColumnArray::compress(bool force_compression) const
{
    ColumnPtr data_compressed = data->compress(force_compression);
    ColumnPtr offsets_compressed = offsets->compress(force_compression);

    size_t byte_size = data_compressed->byteSize() + offsets_compressed->byteSize();
    Columns parts{data_compressed, offsets_compressed};

    return ColumnCompressed::create(size(), byte_size,
        [my_data_compressed = std::move(data_compressed), my_offsets_compressed = std::move(offsets_compressed)]
        {
            return ColumnArray::create(my_data_compressed->decompress(), my_offsets_compressed->decompress());
        },
        std::move(parts));
}

ColumnPtr ColumnArray::replicate(OffsetsView replicate_offsets) const
{
    if (replicate_offsets.empty() || replicate_offsets.back() == 0)
        return cloneEmpty();

    /// All arrays are empty, as in a default value materialized from a `ColumnConst`: the result is `replicate_offsets.back()`
    /// empty arrays and no element is copied. The size check keeps a mismatch on the path below, which reports it.
    if (size() == replicate_offsets.size() && data->empty())
        return ColumnArray::create(data->cloneEmpty(), ColumnOffsets::create(replicate_offsets.back(), 0));

    if (typeid_cast<const ColumnUInt8 *>(data.get()))
        return replicateNumber<UInt8>(replicate_offsets);
    if (typeid_cast<const ColumnUInt16 *>(data.get()))
        return replicateNumber<UInt16>(replicate_offsets);
    if (typeid_cast<const ColumnUInt32 *>(data.get()))
        return replicateNumber<UInt32>(replicate_offsets);
    if (typeid_cast<const ColumnUInt64 *>(data.get()))
        return replicateNumber<UInt64>(replicate_offsets);
    if (typeid_cast<const ColumnUInt128 *>(data.get()))
        return replicateNumber<UInt128>(replicate_offsets);
    if (typeid_cast<const ColumnUInt256 *>(data.get()))
        return replicateNumber<UInt256>(replicate_offsets);
    if (typeid_cast<const ColumnUInt512 *>(data.get()))
        return replicateNumber<UInt512>(replicate_offsets);
    if (typeid_cast<const ColumnInt8 *>(data.get()))
        return replicateNumber<Int8>(replicate_offsets);
    if (typeid_cast<const ColumnInt16 *>(data.get()))
        return replicateNumber<Int16>(replicate_offsets);
    if (typeid_cast<const ColumnInt32 *>(data.get()))
        return replicateNumber<Int32>(replicate_offsets);
    if (typeid_cast<const ColumnInt64 *>(data.get()))
        return replicateNumber<Int64>(replicate_offsets);
    if (typeid_cast<const ColumnInt128 *>(data.get()))
        return replicateNumber<Int128>(replicate_offsets);
    if (typeid_cast<const ColumnInt256 *>(data.get()))
        return replicateNumber<Int256>(replicate_offsets);
    if (typeid_cast<const ColumnInt512 *>(data.get()))
        return replicateNumber<Int512>(replicate_offsets);
    if (typeid_cast<const ColumnBFloat16 *>(data.get()))
        return replicateNumber<BFloat16>(replicate_offsets);
    if (typeid_cast<const ColumnFloat32 *>(data.get()))
        return replicateNumber<Float32>(replicate_offsets);
    if (typeid_cast<const ColumnFloat64 *>(data.get()))
        return replicateNumber<Float64>(replicate_offsets);
    if (typeid_cast<const ColumnDecimal<Decimal32> *>(data.get()))
        return replicateNumber<Decimal32>(replicate_offsets);
    if (typeid_cast<const ColumnDecimal<Decimal64> *>(data.get()))
        return replicateNumber<Decimal64>(replicate_offsets);
    if (typeid_cast<const ColumnDecimal<Decimal128> *>(data.get()))
        return replicateNumber<Decimal128>(replicate_offsets);
    if (typeid_cast<const ColumnDecimal<Decimal256> *>(data.get()))
        return replicateNumber<Decimal256>(replicate_offsets);
    if (typeid_cast<const ColumnDecimal<Decimal512> *>(data.get()))
        return replicateNumber<Decimal512>(replicate_offsets);
    if (typeid_cast<const ColumnString *>(data.get()))
        return replicateString(replicate_offsets);
    if (typeid_cast<const ColumnNullable *>(data.get()))
        return replicateNullable(replicate_offsets);
    if (typeid_cast<const ColumnTuple *>(data.get()))
        return replicateTuple(replicate_offsets);
    return replicateGeneric(replicate_offsets);
}


template <typename T>
ColumnPtr ColumnArray::replicateNumber(OffsetsView replicate_offsets) const
{
    using ColVecType = ColumnVectorOrDecimal<T>;

    size_t col_size = size();
    if (col_size != replicate_offsets.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of offsets doesn't match size of column.");

    MutableColumnPtr res = cloneEmpty();

    if (0 == col_size)
        return res;

    ColumnArray & res_arr = typeid_cast<ColumnArray &>(*res);

    typename ColVecType::ContainerView src_data = typeid_cast<const ColVecType &>(*data).getData();
    OffsetsView src_offsets = getOffsets();

    typename ColVecType::Container & res_data = typeid_cast<ColVecType &>(res_arr.getData()).getData();
    Offsets & res_offsets = res_arr.getOffsets();

    size_t res_data_size = 0;
    Offset prev_replicate_offset = 0;
    Offset prev_data_offset = 0;
    for (size_t i = 0; i < col_size; ++i)
    {
        res_data_size += (replicate_offsets[i] - prev_replicate_offset) * (src_offsets[i] - prev_data_offset);
        prev_replicate_offset = replicate_offsets[i];
        prev_data_offset = src_offsets[i];
    }

    res_data.resize_exact(res_data_size);
    res_offsets.resize_exact(replicate_offsets.back());

    prev_replicate_offset = 0;
    prev_data_offset = 0;
    Offset current_new_offset = 0;
    size_t res_row = 0;
    for (size_t i = 0; i < col_size; ++i)
    {
        size_t size_to_replicate = replicate_offsets[i] - prev_replicate_offset;
        size_t value_size = src_offsets[i] - prev_data_offset;
        size_t value_bytes = value_size * sizeof(T);
        const T * src = &src_data[prev_data_offset];

        for (size_t j = 0; j < size_to_replicate; ++j)
        {
            /// memcpySmallAllowReadWriteOverflow15 is slower than memcpy for long values.
            if (value_bytes <= 128)
                memcpySmallAllowReadWriteOverflow15(&res_data[current_new_offset], src, value_bytes);
            else
                memcpy(&res_data[current_new_offset], src, value_bytes);
            current_new_offset += value_size;
            res_offsets[res_row] = current_new_offset;
            ++res_row;
        }

        prev_replicate_offset = replicate_offsets[i];
        prev_data_offset = src_offsets[i];
    }

    return res;
}


ColumnPtr ColumnArray::replicateString(OffsetsView replicate_offsets) const
{
    size_t col_size = size();
    if (col_size != replicate_offsets.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of offsets doesn't match size of column.");

    MutableColumnPtr res = cloneEmpty();

    if (0 == col_size)
        return res;

    ColumnArray & res_arr = assert_cast<ColumnArray &>(*res);

    const ColumnString & src_string = typeid_cast<const ColumnString &>(*data);
    ColumnString::CharsView src_chars = src_string.getChars();
    OffsetsView src_string_offsets = src_string.getOffsets();
    OffsetsView src_offsets = getOffsets();

    ColumnString::Chars & res_chars = typeid_cast<ColumnString &>(res_arr.getData()).getChars();
    Offsets & res_string_offsets = typeid_cast<ColumnString &>(res_arr.getData()).getOffsets();
    Offsets & res_offsets = res_arr.getOffsets();

    res_chars.reserve_exact(src_chars.size() / col_size * replicate_offsets.back());
    res_string_offsets.reserve_exact(src_string_offsets.size() / col_size * replicate_offsets.back());
    res_offsets.reserve_exact(replicate_offsets.back());

    Offset prev_replicate_offset = 0;

    Offset prev_src_offset = 0;
    Offset prev_src_string_offset = 0;

    Offset current_res_offset = 0;
    Offset current_res_string_offset = 0;

    for (size_t i = 0; i < col_size; ++i)
    {
        /// How many times to replicate the array.
        size_t size_to_replicate = replicate_offsets[i] - prev_replicate_offset;
        /// The number of strings in the array.
        size_t value_size = src_offsets[i] - prev_src_offset;
        /// Number of characters in strings of the array.
        size_t sum_chars_size = src_string_offsets[static_cast<ssize_t>(prev_src_offset + value_size) - 1] - prev_src_string_offset;  /// -1th index is Ok, see PaddedPODArray.

        for (size_t j = 0; j < size_to_replicate; ++j)
        {
            current_res_offset += value_size;
            res_offsets.push_back(current_res_offset);

            size_t prev_src_string_offset_local = prev_src_string_offset;
            for (size_t k = 0; k < value_size; ++k)
            {
                /// Size of a single string.
                size_t chars_size = src_string_offsets[k + prev_src_offset] - prev_src_string_offset_local;

                current_res_string_offset += chars_size;
                res_string_offsets.push_back(current_res_string_offset);

                prev_src_string_offset_local += chars_size;
            }

            if (sum_chars_size)
            {
                /// Copies the characters of the array of strings.
                res_chars.resize(res_chars.size() + sum_chars_size);
                memcpySmallAllowReadWriteOverflow15(
                    &res_chars[res_chars.size() - sum_chars_size], &src_chars[prev_src_string_offset], sum_chars_size);
            }
        }

        prev_replicate_offset = replicate_offsets[i];
        prev_src_offset = src_offsets[i];
        prev_src_string_offset += sum_chars_size;
    }

    return res;
}


ColumnPtr ColumnArray::replicateGeneric(OffsetsView replicate_offsets) const
{
    size_t col_size = size();
    if (col_size != replicate_offsets.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of offsets doesn't match size of column.");

    if (0 == col_size)
        return cloneEmpty();

    /// The source row of a replicated row, found by a cursor over `replicate_offsets` that restarts with every pass.
    size_t row = 0;
    size_t last = 0;
    auto source_row = [&](size_t i) -> size_t
    {
        if (i < last)
            row = 0;
        last = i;
        while (replicate_offsets[row] <= i)
            ++row;
        return row;
    };

    return gatherArrayRows(*data, getOffsets(), replicate_offsets.back(), /*for_replication=*/ true, source_row);
}


ColumnPtr ColumnArray::replicateNullable(OffsetsView replicate_offsets) const
{
    const ColumnNullable & nullable = assert_cast<const ColumnNullable &>(*data);

    /// Make temporary arrays for each components of Nullable. Then replicate them independently and collect back to result.
    /// NOTE Offsets are calculated twice and it is redundant.

    /// Construct temporary `ColumnArray` views via the shared-ownership-friendly factory
    /// instead of `assumeMutable`: `this` is `const`, and `nullable`/`offsets` are typically
    /// shared with other holders (use_count > 1), so the assertion in `assumeMutable` would
    /// fire. `replicate` is a `const` method and does not mutate the inputs.
    auto array_of_nested = ColumnArray::create(nullable.getNestedColumnPtr(), getOffsetsPtr())
            ->replicate(replicate_offsets);

    if (!nullable.hasNullMap())
        return ColumnArray::create(
            ColumnNullable::create(assert_cast<const ColumnArray &>(*array_of_nested).getDataPtr()),
            assert_cast<const ColumnArray &>(*array_of_nested).getOffsetsPtr());

    auto array_of_null_map = ColumnArray::create(nullable.tryGetNullMapColumnPtr(), getOffsetsPtr())
            ->replicate(replicate_offsets);

    return ColumnArray::create(
        ColumnNullable::create(
            assert_cast<const ColumnArray &>(*array_of_nested).getDataPtr(),
            assert_cast<const ColumnArray &>(*array_of_null_map).getDataPtr()),
        assert_cast<const ColumnArray &>(*array_of_nested).getOffsetsPtr());
}


ColumnPtr ColumnArray::replicateTuple(OffsetsView replicate_offsets) const
{
    const ColumnTuple & tuple = assert_cast<const ColumnTuple &>(*data);

    /// Make temporary arrays for each components of Tuple. In the same way as for Nullable.

    size_t tuple_size = tuple.tupleSize();

    if (tuple_size == 0)
        return replicateGeneric(replicate_offsets);

    /// See `replicateNullable` for why we use the factory instead of `assumeMutable`.
    Columns temporary_arrays(tuple_size);
    for (size_t i = 0; i < tuple_size; ++i)
        temporary_arrays[i] = ColumnArray::create(tuple.getColumns()[i], getOffsetsPtr())
                ->replicate(replicate_offsets);

    Columns tuple_columns(tuple_size);
    for (size_t i = 0; i < tuple_size; ++i)
        tuple_columns[i] = assert_cast<const ColumnArray &>(*temporary_arrays[i]).getDataPtr();

    return ColumnArray::create(
        ColumnTuple::create(tuple_columns),
        assert_cast<const ColumnArray &>(*temporary_arrays.front()).getOffsetsPtr());
}

size_t ColumnArray::getNumberOfDimensions() const
{
    const auto * nested_array = checkAndGetColumn<ColumnArray>(&*data);
    if (!nested_array)
        return 1;
    return 1 + nested_array->getNumberOfDimensions();   /// Every modern C++ compiler optimizes tail recursion.
}

void ColumnArray::chooseDynamicStructureForMerge(const VectorWithMemoryTracking<ColumnPtr> & source_columns, std::optional<size_t> max_dynamic_subcolumns)
{
    VectorWithMemoryTracking<ColumnPtr> nested_source_columns;
    nested_source_columns.reserve(source_columns.size());
    for (const auto & source_column : source_columns)
    {
        const auto * source_array = typeid_cast<const ColumnArray *>(source_column.get());
        if (!source_array)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Source column for merge of {} is not Array, but {}", getName(), source_column->getName());

        nested_source_columns.push_back(source_array->getDataPtr());
    }

    data->chooseDynamicStructureForMerge(nested_source_columns, max_dynamic_subcolumns);
}

void ColumnArray::takeExactDynamicStructureFrom(const IColumn & source)
{
    const auto * source_array = typeid_cast<const ColumnArray *>(&source);
    if (!source_array)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot take dynamic structure for {} from {}: it is not Array", getName(), source.getName());

    data->takeExactDynamicStructureFrom(source_array->getData());
}

void ColumnArray::takeOrCalculateStatisticsFrom(const VectorWithMemoryTracking<ColumnPtr> & source_columns, const CalculateStatisticsSettings & settings)
{
    VectorWithMemoryTracking<ColumnPtr> nested_source_columns;
    nested_source_columns.reserve(source_columns.size());
    for (const auto & source_column : source_columns)
    {
        if (!source_column)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Source column is invalid");

        const auto * array_column = typeid_cast<const ColumnArray *>(source_column.get());
        if (!array_column)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Source column is not Array, but {}", source_column->getName());

        nested_source_columns.push_back(array_column->getDataPtr());
    }

    if (!data)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Data column is invalid");

    data->takeOrCalculateStatisticsFrom(nested_source_columns, settings);
}

ColumnPlanes ColumnArray::getPlanes() const
{
    ColumnPlanes planes(ColumnPlanes::Shape::Array, getOffsets().data());
    planes.children = {&getData()};
    return planes;
}
}
