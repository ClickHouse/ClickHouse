#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Interpreters/RowDataStore.h>
#include <Core/Block.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/IColumn.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/HashJoin/gatherJoinOutputColumns.h>
#include <Interpreters/JoinSpec.h>
#include <base/types.h>
#include <base/PackedStringRef.h>
#include <base/unaligned.h>
#include <base/getL2CacheSize.h>
#include <Common/CacheLine.h>
#include <Common/assert_cast.h>
#include <Common/Exception.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>

#include <algorithm>
#include <cstring>
#include <optional>


namespace ProfileEvents
{
    extern const Event JoinBuildRowStoreMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
}

namespace
{

void gatherFieldRows(const IColumn & column, const RowDataStore::FieldLayout & field, size_t row_length, size_t start, size_t length, char * dst, char *& overflow_cursor)
{
    if (field.elements.empty())
    {
        column.gatherRangeIntoRows(dst, row_length, field.offset, start, length, overflow_cursor, /*null_map=*/ nullptr);
        return;
    }

    /// A tuple field is its null byte, if any, then the fields of its elements.
    const IColumn * tuple_column = &column;
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(&column))
    {
        if (const auto * null_map = nullable->tryGetNullMapColumn())
        {
            null_map->gatherRangeIntoRows(dst, row_length, field.offset, start, length, overflow_cursor, /*null_map=*/ nullptr);
        }
        else
        {
            /// A column without a null map has no NULLs.
            for (size_t row = 0; row < length; ++row)
                dst[row * row_length + field.offset] = 0;
        }
        tuple_column = &nullable->getNestedColumn();
    }

    const auto & tuple = assert_cast<const ColumnTuple &>(*tuple_column);
    for (size_t i = 0; i < field.elements.size(); ++i)
        gatherFieldRows(tuple.getColumn(i), field.elements[i], row_length, start, length, dst, overflow_cursor);
}

void doGatherRows(const RowDataStore::RowLayout & layout, size_t row_length, const Columns & columns, size_t start, size_t length, char * dst, char *& overflow_cursor)
{
    for (size_t i = 0; i < layout.size(); ++i)
        gatherFieldRows(*columns[i], layout[i], row_length, start, length, dst, overflow_cursor);
}

/// Reads the rows of `row_store` back into columns through the join's gather kernels.
MutableColumns doScatterRows(const RowDataStore & row_store, const RowDataStore::RowLayout & layout, size_t row_length, PaddedSpan<const UInt64> words)
{
    MutableColumns columns(layout.size());
    for (size_t i = 0; i < layout.size(); ++i)
        columns[i] = layout[i].type->createColumn();

    if (words.empty())
        return columns;

    std::vector<GatherNode> nodes(layout.size());
    std::vector<GatherColumn> gather(layout.size());
    for (size_t i = 0; i < layout.size(); ++i)
    {
        resolveRowStoreGatherNode(nodes[i], layout[i].type, row_store, layout[i], /*block_no=*/ 0, /*num_blocks=*/ 1);
        gather[i] = GatherColumn{.node = &nodes[i], .remap_by_block = nullptr, .in_row_store = true};
    }

    gatherJoinOutputColumns(
        columns,
        gather,
        RefWordSelection{.begin = words.data(), .end = words.data() + words.size(), .rows = words.size(), .shape = RefWordShape::Flat},
        row_length);
    return columns;
}

template <typename ColumnsContainer>
RowDataStore::RowLayout doComputeLayout(const ColumnsContainer & columns, const DataTypes & types, size_t offset)
{
    RowDataStore::RowLayout layout;
    layout.reserve(columns.size());

    for (size_t i = 0; i < columns.size(); ++i)
    {
        const auto & column = columns[i];

        bool is_nullable = false;
        size_t field_size = 0;
        const IColumn * check_col = column.get();
        if (const auto * nullable = typeid_cast<const ColumnNullable *>(check_col))
        {
            check_col = &nullable->getNestedColumn();
            is_nullable = true;
            field_size = 1;
        }

        if (const auto * tuple = typeid_cast<const ColumnTuple *>(check_col))
        {
            const auto & tuple_type = assert_cast<const DataTypeTuple &>(*removeNullable(types[i]));
            auto elements = doComputeLayout(tuple->getColumns(), tuple_type.getElements(), offset + field_size);
            if (elements.empty() || std::ranges::any_of(elements, &RowDataStore::FieldLayout::is_string))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "RowDataStore can only store non-empty tuples of fixed-size elements, but got {}.", types[i]->getName());

            field_size = RowDataStore::rowLengthOf(elements) - offset;
            layout.push_back(RowDataStore::FieldLayout{types[i], offset, field_size, is_nullable, false, std::move(elements)});
            offset += field_size;
            continue;
        }

        const bool is_string = typeid_cast<const ColumnString *>(check_col) != nullptr;
        if (!check_col->isFixedAndContiguous() && !is_string)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "RowDataStore can only store fixed-size and contiguous or String columns, but got {}.", column->getFamilyName());

        field_size += is_string ? sizeof(UnhashedPackedStringRef) : check_col->sizeOfValueIfFixed();
        layout.push_back(RowDataStore::FieldLayout{types[i], offset, field_size, is_nullable, is_string, {}});
        offset += field_size;
    }
    return layout;
}

size_t columnarCacheLines(const RowDataStore::RowLayout & layout)
{
    size_t cache_lines = 0;
    for (const auto & field : layout)
    {
        cache_lines += field.is_nullable ? 1 : 0;
        if (field.is_string)
            cache_lines += 2;
        else if (!field.elements.empty())
            cache_lines += columnarCacheLines(field.elements);
        else
            cache_lines += 1;
    }
    return cache_lines;
}

bool isSupportedFixedType(const DataTypePtr & type)
{
    const DataTypePtr nested_type = removeNullable(type);
    if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(nested_type.get()))
        return !tuple_type->getElements().empty() && std::ranges::all_of(tuple_type->getElements(), isSupportedFixedType);
    return nested_type->createColumn()->isFixedAndContiguous() && type->createColumn()->sizeOfValueIfFixed() <= 32;
}

}

RowDataStore::RowLayoutPtr RowDataStore::computeLayout(const Columns & columns, const DataTypes & types)
{
    if (columns.size() != types.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "RowDataStore got {} columns but {} types.", columns.size(), types.size());

    return std::make_shared<const RowLayout>(doComputeLayout(columns, types, 0));
}

size_t RowDataStore::cacheMissReduction(const RowLayout & layout)
{
    const size_t columnar_cache_lines = columnarCacheLines(layout);
    const size_t row_store_cache_lines = (rowLengthOf(layout) + CH_CACHE_LINE_SIZE - 1) / CH_CACHE_LINE_SIZE;
    return columnar_cache_lines - row_store_cache_lines;
}

RowDataStore::RowDataStore(RowLayoutPtr layout_)
    : layout(std::move(layout_))
    , row_length(rowLengthOf(*layout))
{
}

size_t RowDataStore::allocatedBytes() const
{
    size_t bytes = chars.empty() ? 0 : chars.allocated_bytes();
    if (!overflow.empty())
        bytes += overflow.allocated_bytes();
    return bytes;
}

size_t RowDataStore::byteSizeAt(size_t index) const
{
    if (overflow.empty())
        return row_length;

    size_t bytes = row_length;
    const char * row = getRowAt(index);
    for (const auto & field : *layout)
    {
        if (!field.is_string)
            continue;
        const auto value = unalignedLoad<UnhashedPackedStringRef>(row + field.offset + field.is_nullable);
        if (value.isLarge())
            bytes += value.getLargeSize();
    }
    return bytes;
}

std::shared_ptr<RowDataStore> RowDataStore::create(const RowLayoutPtr & layout, const Columns & columns)
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::JoinBuildRowStoreMicroseconds);

    /// Columns are materialized to make sure all blocks have
    /// the same split of columnar and row store columns.
    Columns materialized_columns;
    materialized_columns.reserve(columns.size());
    for (const auto & col : columns)
        materialized_columns.push_back(col->convertToFullIfWrapped()->convertToFullColumnIfLowCardinality());

    auto row_store = std::make_shared<RowDataStore>(layout);
    row_store->field_byte_sizes.reserve(materialized_columns.size());
    for (const auto & col : materialized_columns)
        row_store->field_byte_sizes.push_back(col->byteSize());
    if (!materialized_columns.empty() && !materialized_columns[0]->empty())
        row_store->gatherRows(materialized_columns, 0, materialized_columns[0]->size());
    return row_store;
}

void RowDataStore::gatherRows(const Columns & columns, size_t start, size_t length)
{
    if (columns.size() != layout->size())
        throw Exception(
            ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH,
            "Number of appended columns ({}) does not match the number of columns in the layout ({}).",
            columns.size(),
            layout->size());

    if (length == 0)
        return;

    /// A store is gathered only once, so the overflow buffer is sized exactly here and never moves.
    size_t overflow_bytes = 0;
    for (const auto & column : columns)
        overflow_bytes += column->rowStoreOverflowBytes(start, length);
    overflow.resize_exact(overflow_bytes);
    char * overflow_cursor = overflow.data();

    size_t data_size = chars.size();
    chars.resize_exact(data_size + length * row_length);
    char * dst = chars.data() + data_size;

    const size_t batch_size = rowStoreBatchSize(row_length);
    for (size_t batch_start = 0; batch_start < length; batch_start += batch_size)
    {
        const size_t remaining_batch_size = std::min(batch_size, length - batch_start);
        doGatherRows(*layout, row_length, columns, start + batch_start, remaining_batch_size, dst + batch_start * row_length, overflow_cursor);
    }
}

MutableColumns RowDataStore::scatterRows(size_t start, size_t length) const
{
    PaddedPODArray<UInt64> words(length);
    for (size_t i = 0; i < length; ++i)
        words[i] = RowRef(0, start + i).encode();
    return doScatterRows(*this, *layout, row_length, words);
}

MutableColumns RowDataStore::scatterRows(PaddedSpan<const UInt64> row_nums) const
{
    PaddedPODArray<UInt64> words(row_nums.size());
    for (size_t i = 0; i < row_nums.size(); ++i)
        words[i] = RowRef(0, row_nums[i]).encode();
    return doScatterRows(*this, *layout, row_length, words);
}

const RowDataStore::FieldLayout & RowDataStore::getFieldLayout(size_t input_col_index) const
{
    return (*layout)[input_col_index];
}

RowDataStore::FieldPlanes RowDataStore::getPlanes(const FieldLayout & field) const
{
    const char * const field_data = size() ? getRowAt(0) + field.offset : nullptr;

    FieldPlanes planes;
    if (field.is_nullable)
        planes.null_map = field_data;

    if (!field.elements.empty())
    {
        planes.shape = FieldPlanes::Shape::Tuple;
        for (const auto & element : field.elements)
            planes.children.push_back(&element);
        return planes;
    }

    planes.shape = field.is_string ? FieldPlanes::Shape::String : FieldPlanes::Shape::Fixed;
    planes.data = field_data && field.is_nullable ? field_data + 1 : field_data;
    planes.stride = field.is_nullable ? field.size - 1 : field.size;
    return planes;
}

static constexpr UInt64 MIN_BYTES_IN_BATCH = 32 * 1024;
static constexpr UInt64 MAX_BYTES_IN_BATCH = 512 * 1024;

size_t rowStoreBatchSize(size_t row_length)
{
    chassert(row_length != 0);
    const size_t batch_bytes = std::clamp<size_t>(getL2CacheSize() / 4, MIN_BYTES_IN_BATCH, MAX_BYTES_IN_BATCH);
    return std::max<size_t>(1, batch_bytes / std::max<size_t>(row_length, CH_CACHE_LINE_SIZE));
}

VectorWithMemoryTracking<size_t> computeRowStoreCandidateColumns(
    const JoinSpec & spec, const VectorWithMemoryTracking<Float64> & right_column_avg_bytes, UInt64 right_rows, UInt64 min_string_column_bytes)
{
    /// ANY joins materialize eagerly and don't run the batched fill the row store accelerates.
    if (spec.kind == JoinKind::Cross || spec.strictness == JoinStrictness::Any || spec.clauses.empty() || spec.mixed)
        return {};

    VectorWithMemoryTracking<size_t> columns;
    for (size_t position = 0; position < spec.right_header->columns(); ++position)
    {
        const auto & column = spec.right_header->getByPosition(position);
        const auto nested = removeNullable(column.type)->createColumn();
        if (typeid_cast<const ColumnString *>(nested.get()))
        {
            /// The average comes from the statistics and includes the 8-byte offset. 0 means the average is unknown.
            const Float64 avg_value_bytes = right_column_avg_bytes.empty() ? 0 : right_column_avg_bytes.at(position);
            if (min_string_column_bytes != 0 && avg_value_bytes > 0
                && avg_value_bytes <= UnhashedPackedStringRef::MAX_SMALL_LEN + sizeof(ColumnString::Offset)
                && static_cast<Float64>(right_rows) * avg_value_bytes >= static_cast<Float64>(min_string_column_bytes))
                columns.push_back(position);
        }
        else if (isSupportedFixedType(column.type))
            columns.push_back(position);
    }
    return columns;
}
}
