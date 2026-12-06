#include <Processors/TTL/TTLColumnAlgorithm.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeArray.h>

namespace DB
{

TTLColumnAlgorithm::TTLColumnAlgorithm(
    const TTLExpressions & ttl_expressions_,
    const TTLDescription & description_,
    const TTLInfo & old_ttl_info_,
    time_t current_time_,
    bool force_,
    const String & column_name_,
    const ExpressionActionsPtr & default_expression_,
    const String & default_column_name_,
    bool is_compact_part_,
    bool shares_nested_offsets_)
    : ITTLAlgorithm(ttl_expressions_, description_, old_ttl_info_, current_time_, force_)
    , column_name(column_name_)
    , default_expression(default_expression_)
    , default_column_name(default_column_name_)
    , is_compact_part(is_compact_part_)
    , shares_nested_offsets(shares_nested_offsets_)
{
    if (!isMinTTLExpired())
    {
        new_ttl_info = old_ttl_info;
        is_fully_empty = false;
    }

    if (isMaxTTLExpired())
        new_ttl_info.ttl_finished = true;
}

ColumnPtr TTLColumnAlgorithm::createArraysOfDefaults(const IDataType & type, const IColumn & column_with_sizes)
{
    const auto & column_array = assert_cast<const ColumnArray &>(column_with_sizes);
    const auto & nested_type = assert_cast<const DataTypeArray &>(type).getNestedType();
    auto data = nested_type->createColumnConstWithDefaultValue(column_array.getData().size());
    return ColumnArray::create(data->convertToFullColumnIfConst(), column_array.getOffsetsPtr());
}

void TTLColumnAlgorithm::execute(Block & block)
{
    if (block.empty())
        return;

    /// If we read not all table columns. E.g. while mutation.
    if (!block.has(column_name))
        return;

    /// Nothing to do
    if (!isMinTTLExpired())
        return;

    auto & column_with_type = block.getByName(column_name);

    /// The whole block is past the column TTL. Reset the column to its default so that
    /// dependent skip indices or projections recalculate against the value the base table
    /// will logically read. Evaluate the DDL `DEFAULT` expression (matching the per-row slow
    /// path below), falling back to the type default only when the column has no `DEFAULT`.
    /// Filling the type default here would make a rebuilt projection materialize the type
    /// default (e.g. `0`) while the base reads the DDL default (e.g. `-1`) via `expired_columns`.
    if (isMaxTTLExpired() && !is_compact_part)
    {
        auto result_column = column_with_type.column->cloneEmpty();
        result_column->reserve(block.rows());

        auto default_column = executeExpressionAndGetColumn(default_expression, block, default_column_name);
        if (!default_column && shares_nested_offsets)
            default_column = createArraysOfDefaults(*column_with_type.type, *column_with_type.column);
        if (default_column)
        {
            default_column = default_column->convertToFullColumnIfConst();
            result_column->insertRangeFrom(*default_column, 0, block.rows());
        }
        else if (column_with_type.type->isDefaultInsertTrivial())
        {
            result_column->insertManyDefaults(block.rows());
        }
        else
        {
            column_with_type.type->insertManyDefaultsInto(*result_column, block.rows());
        }

        column_with_type.column = std::move(result_column);
        return;
    }

    auto ttl_column = executeExpressionAndGetColumn(ttl_expressions.expression, block, description.result_column);

    const size_t rows = block.rows();
    PaddedPODArray<Int64> timestamps;
    extractTimestamps(ttl_column.get(), timestamps);

    const IColumn * values_column = column_with_type.column.get();
    MutableColumnPtr result_column;
    ColumnPtr default_column;
    bool default_column_initialized = false;

    for (size_t i = 0; i < rows; ++i)
    {
        Int64 cur_ttl = timestamps[i];
        if (isTTLExpired(cur_ttl))
        {
            if (!default_column_initialized)
            {
                default_column = executeExpressionAndGetColumn(default_expression, block, default_column_name);
                if (!default_column && shares_nested_offsets)
                    default_column = createArraysOfDefaults(*column_with_type.type, *values_column);
                if (default_column)
                    default_column = default_column->convertToFullColumnIfConst();
                default_column_initialized = true;
            }

            if (!result_column)
            {
                result_column = values_column->cloneEmpty();
                result_column->reserve(rows);
                result_column->insertRangeFrom(*values_column, 0, i);
            }

            if (default_column)
                result_column->insertFrom(*default_column, i);
            else
                column_with_type.type->insertDefaultInto(*result_column);
        }
        else
        {
            new_ttl_info.update(cur_ttl);
            /// A zero TTL never expires but `update` skips it; keep `max` open so a later merge does
            /// not read the column as fully expired and reset every value (whole-column shortcut above).
            if (cur_ttl == 0)
                new_ttl_info.max = std::max<time_t>(new_ttl_info.max, std::numeric_limits<UInt32>::max());
            is_fully_empty = false;
            if (result_column)
                result_column->insertFrom(*values_column, i);
        }
    }

    if (result_column)
        column_with_type.column = std::move(result_column);
}

void TTLColumnAlgorithm::finalize(const MutableDataPartPtr & data_part) const
{
    data_part->ttl_infos.columns_ttl[column_name] = new_ttl_info;
    data_part->ttl_infos.updatePartMinMaxTTL(new_ttl_info);
    if (is_fully_empty && !shares_nested_offsets)
        data_part->expired_columns.insert(column_name);
}

}
