#pragma once

#include <Processors/TTL/ITTLAlgorithm.h>

#include <functional>
#include <optional>

namespace DB
{

/// Deletes (replaces to default) values in column according to column's TTL description.
/// If all values in column are replaced with defaults, this column won't be written to part,
/// unless it is a `Nested` subcolumn that shares the array sizes with the other subcolumns.
class TTLColumnAlgorithm final : public ITTLAlgorithm
{
public:
    /// Returns the expression of the default of the column and the name of its result, or a null expression if the column has none.
    using DefaultExpressionBuilder = std::function<std::pair<ExpressionActionsPtr, String>()>;

    TTLColumnAlgorithm(
        const TTLExpressions & ttl_expressions_,
        const TTLDescription & description_,
        const TTLInfo & old_ttl_info_,
        time_t current_time_,
        bool force_,
        const String & column_name_,
        DefaultExpressionBuilder build_default_expression_,
        bool is_compact_part_,
        bool shares_nested_offsets_,
        bool must_keep_array_sizes_
    );

    void execute(Block & block) override;
    void finalize(const MutableDataPartPtr & data_part) const override;

    /// The default of a `Nested` subcolumn keeps the array sizes, which it shares with the other subcolumns.
    static ColumnPtr createArraysOfDefaults(const IDataType & type, const IColumn & column_with_sizes);

private:
    ColumnPtr executeDefaultExpression(const Block & block);
    void replaceColumn(ColumnPtr & column, ColumnPtr new_column) const;

    const String column_name;
    /// Called on the first expired value, so a default that cannot be built fails only a merge that resets the column.
    const DefaultExpressionBuilder build_default_expression;
    std::optional<std::pair<ExpressionActionsPtr, String>> default_expression;

    bool is_fully_empty = true;
    bool is_compact_part;
    bool shares_nested_offsets;
    /// The table has another array in the same `Nested`.
    bool must_keep_array_sizes;
};

}
