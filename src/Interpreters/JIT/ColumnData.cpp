#include <Interpreters/JIT/ColumnData.h>

#if USE_EXPRESSION_JIT

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <DataTypes/IDataType.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

ColumnData getMutableColumnData(IColumn * column, size_t skip_rows)
{
    if (auto * nullable = typeid_cast<ColumnNullable *>(column))
        nullable->materializeNullMap();
    return getColumnData(column, skip_rows);
}

ColumnData getColumnData(const IColumn * column, size_t skip_rows)
{
    const bool is_const = isColumnConst(*column);

    if (is_const)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Input columns should not be constant");

    ColumnData result;

    if (const auto * nullable = typeid_cast<const ColumnNullable *>(column))
    {
        result.null_data = reinterpret_cast<const char *>(nullable->getNullMapRawDataOrZeros() + skip_rows);
        column = &nullable->getNestedColumn();
    }
    /// skip null key data for one nullable key optimization
    if (WhichDataType(column->getDataType()).isString())
    {
        /// For String columns, use base pointers to chars and offsets arrays directly.
        /// The JIT comparator uses absolute row indices into these arrays, so both
        /// pointers must be to the start of their respective arrays regardless of skip_rows.
        const auto * string_column = assert_cast<const ColumnString *>(column);
        result.data = reinterpret_cast<const char *>(string_column->getChars().data());
        result.offset_data = reinterpret_cast<const char *>(string_column->getOffsets().data());
    }
    else if (WhichDataType(column->getDataType()).isFixedString())
    {
        /// Same as String: the JIT comparator computes byte offsets as row_index * n,
        /// so the data pointer must be to the start of the chars array regardless of skip_rows.
        const auto * fixed_string_column = assert_cast<const ColumnFixedString *>(column);
        result.data = reinterpret_cast<const char *>(fixed_string_column->getChars().data());
    }
    else
    {
        result.data = column->getDataAt(skip_rows).data();
    }

    return result;
}

}

#endif
