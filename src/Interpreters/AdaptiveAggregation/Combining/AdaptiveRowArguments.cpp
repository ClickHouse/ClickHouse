#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowArguments.h>

#include <algorithm>

#include <Columns/ColumnIndex.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

bool AdaptiveRowArguments::comparesType(const IDataType & type)
{
    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(&type))
        return comparesType(*nullable->getNestedType());
    if (const auto * low_cardinality = typeid_cast<const DataTypeLowCardinality *>(&type))
        return comparesType(*low_cardinality->getDictionaryType());
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(&type))
        return std::ranges::all_of(tuple->getElements(), [](const DataTypePtr & element) { return comparesType(*element); });
    return isString(type) || type.isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion();
}

void AdaptiveRowArguments::addColumn(const IColumn & column, const ColumnIndex * indexes)
{
    /// Two arguments can share their stored values while reading different rows.
    const auto input = std::pair{&column, indexes};
    if (std::ranges::find(added_columns, input) != added_columns.end())
        return;
    added_columns.push_back(input);

    const auto * sparse = typeid_cast<const ColumnSparse *>(&column);
    if (!sparse && !indexes)
    {
        addParts(column, nullptr);
        return;
    }

    chassert(!sparse || !indexes);
    if (used_indirect_rows == indirect_rows.size())
        indirect_rows.emplace_back();
    IndirectRows & rows = indirect_rows[used_indirect_rows];
    ++used_indirect_rows;
    rows.column = sparse;
    rows.indexes = indexes;
    /// The indexes take their final place now, so that the parts may point to them through the block.
    rows.value_rows.resize(row_end);
    prepared_end = row_begin;
    addParts(sparse ? sparse->getValuesColumn() : column, rows.value_rows.data());
}

void AdaptiveRowArguments::addParts(const IColumn & column, const UInt32 * value_rows)
{
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(&column))
    {
        /// A column without a null map has no NULLs, so its values alone tell its rows apart.
        if (const auto * null_map = nullable->tryGetNullMapColumn())
            addParts(*null_map, value_rows);
        addParts(nullable->getNestedColumn(), value_rows);
    }
    else if (const auto * tuple = typeid_cast<const ColumnTuple *>(&column))
    {
        for (const auto & element : tuple->getColumns())
            addParts(*element, value_rows);
    }
    else if (const auto * string = typeid_cast<const ColumnString *>(&column))
    {
        const Part part{
            .data = reinterpret_cast<const char *>(string->getChars().data()), .width = 0, .offsets = string->getOffsets().data()};
        addPart(part, value_rows);
    }
    else if (column.isFixedAndContiguous())
    {
        const char * raw_data = column.getRawData().data();
        addPart({.data = raw_data, .width = column.sizeOfValueIfFixed(), .offsets = nullptr}, value_rows);
    }
    else
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "The column {} of a compared aggregate argument does not compare by its bytes", column.getName());
}

void AdaptiveRowArguments::addPart(const Part & part, const UInt32 * value_rows)
{
    if (value_rows)
        indirect_parts.push_back({.values = part, .value_rows = value_rows});
    else
        parts.push_back(part);
}

namespace
{
    /// Ands into `marks[i - first]` whether the fixed-size values of `T` at rows `i` and `i - 1` are equal,
    /// for the rows from `first` to `end`, in a loop that the compiler vectorizes.
    template <typename T>
    void markRepeatsOfFixed(const char * data, size_t first, size_t end, UInt8 * marks)
    {
        for (size_t i = first; i < end; ++i)
            marks[i - first] &= unalignedLoad<T>(data + i * sizeof(T)) == unalignedLoad<T>(data + (i - 1) * sizeof(T));
    }
}

void AdaptiveRowArguments::markRepeatedRows(size_t begin, size_t end, UInt8 * marks) const
{
    chassert(row_begin <= begin && begin < end && end <= prepared_end);
    std::fill(marks, marks + (end - begin), UInt8{1});
    if (begin == row_begin)
        marks[0] = 0;
    const size_t first = std::max(begin, row_begin + 1);
    UInt8 * const first_marks = marks + (first - begin);
    for (const Part & part : parts)
    {
        if (!part.offsets && part.width == 8)
            markRepeatsOfFixed<UInt64>(part.data, first, end, first_marks);
        else if (!part.offsets && part.width == 4)
            markRepeatsOfFixed<UInt32>(part.data, first, end, first_marks);
        else if (!part.offsets && part.width == 2)
            markRepeatsOfFixed<UInt16>(part.data, first, end, first_marks);
        else if (!part.offsets && part.width == 1)
            markRepeatsOfFixed<UInt8>(part.data, first, end, first_marks);
        else
        {
            for (size_t i = first; i < end; ++i)
                first_marks[i - first] &= part.equal(i, i - 1);
        }
    }
    for (const IndirectPart & part : indirect_parts)
    {
        for (size_t i = first; i < end; ++i)
            first_marks[i - first] &= part.values.equal(part.value_rows[i], part.value_rows[i - 1]);
    }
}

void AdaptiveRowArguments::prepareIndirectRows(size_t end)
{
    for (size_t i = 0; i < used_indirect_rows; ++i)
    {
        UInt32 * value_rows = indirect_rows[i].value_rows.data();
        if (const auto * indexes = indirect_rows[i].indexes)
        {
            indexes->visitIndexes([&](const auto & positions)
            {
                for (size_t row = prepared_end; row < end; ++row)
                    value_rows[row] = static_cast<UInt32>(positions[row]);
            });
            continue;
        }
        auto iterator = indirect_rows[i].column->getIterator(prepared_end);
        for (size_t row = prepared_end; row < end; ++row, ++iterator)
            value_rows[row] = static_cast<UInt32>(iterator.getValueIndex());
    }
    prepared_end = end;
}

}
