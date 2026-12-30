#include <Processors/TTL/TTLColumnAlgorithm.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeArray.h>
#include <Common/quoteString.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int SIZES_OF_ARRAYS_DONT_MATCH;
}

TTLColumnAlgorithm::TTLColumnAlgorithm(
    const TTLExpressions & ttl_expressions_,
    const TTLDescription & description_,
    const TTLInfo & old_ttl_info_,
    time_t current_time_,
    bool force_,
    const String & column_name_,
    DefaultExpressionBuilder build_default_expression_,
    bool is_compact_part_,
    bool shares_nested_offsets_,
    bool must_keep_array_sizes_)
    : ITTLAlgorithm(ttl_expressions_, description_, old_ttl_info_, current_time_, force_)
    , column_name(column_name_)
    , build_default_expression(std::move(build_default_expression_))
    , is_compact_part(is_compact_part_)
    , shares_nested_offsets(shares_nested_offsets_)
    , must_keep_array_sizes(must_keep_array_sizes_)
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

ColumnPtr TTLColumnAlgorithm::executeDefaultExpression(const Block & block)
{
    if (!default_expression)
        default_expression = build_default_expression();
    return executeExpressionAndGetColumn(default_expression->first, block, default_expression->second);
}

void TTLColumnAlgorithm::replaceColumn(ColumnPtr & column, ColumnPtr new_column) const
{
    if (must_keep_array_sizes)
    {
        const auto old_array = column->convertToFullIfWrapped();
        const auto new_array = new_column->convertToFullIfWrapped();
        if (!assert_cast<const ColumnArray &>(*old_array).hasEqualOffsets(assert_cast<const ColumnArray &>(*new_array)))
            throw Exception(ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                "The TTL of column {} resets it to a DEFAULT of other array sizes than the other arrays of its Nested structure have, "
                "so the part is not written. Remove the DEFAULT with ALTER TABLE ... MODIFY COLUMN ... REMOVE DEFAULT, "
                "or use an expression that takes the sizes of another array of the structure",
                backQuote(column_name));
    }

    column = std::move(new_column);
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

        auto default_column = executeDefaultExpression(block);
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

        replaceColumn(column_with_type.column, std::move(result_column));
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
                default_column = executeDefaultExpression(block);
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
            new_ttl_info.updateZeroAsNever(cur_ttl);
            is_fully_empty = false;
            if (result_column)
                result_column->insertFrom(*values_column, i);
        }
    }

    if (result_column)
        replaceColumn(column_with_type.column, std::move(result_column));
}

void TTLColumnAlgorithm::finalize(const MutableDataPartPtr & data_part) const
{
    data_part->ttl_infos.columns_ttl[column_name] = new_ttl_info;
    data_part->ttl_infos.updatePartMinMaxColumnTTL(new_ttl_info);
    if (is_fully_empty && !shares_nested_offsets)
        data_part->expired_columns.insert(column_name);
}

}
