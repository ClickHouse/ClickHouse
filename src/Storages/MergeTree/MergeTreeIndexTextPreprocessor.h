#pragma once

#include <Interpreters/ExpressionActions.h>
#include <Parsers/IAST_fwd.h>

#include <optional>

namespace DB
{

struct ColumnWithTypeAndName;
struct IndexDescription;

class MergeTreeIndexTextPreprocessor
{
public:
    MergeTreeIndexTextPreprocessor(ASTPtr expression_ast, const IndexDescription & index_description);

    /// Processes n_rows rows of input column, starting at start_row.
    /// The transformation is only applied in the range [start_row, start_row + n_rows)
    /// If the expression is empty this functions is just a no-op.
    /// Returns a pair with the result column and the starting position where results were written.
    [[nodiscard]] std::pair<ColumnPtr, size_t> processColumn(const ColumnWithTypeAndName & column, size_t start_row, size_t n_rows) const;

    /// Applies the preprocessor expression to a constant string. Returns `std::nullopt` if it makes the string NULL.
    [[nodiscard]] std::optional<String> processConstant(const String & input) const;

    [[nodiscard]] bool hasActions() const { return !original_actions.getActions().empty(); }

    /// The preprocessor expression as an AST reading from an identifier named `col_name`, to splice into a larger expression.
    [[nodiscard]] ASTPtr getExpressionAST(const String & col_name) const;

    /// The preprocessor expression over an input column `col_name` of type `col_type`, to merge into a larger DAG.
    [[nodiscard]] ActionsDAG getActionsDAGForColumn(const String & col_name, const DataTypePtr & col_type) const;

    [[nodiscard]] bool isASCIILowerOrUpper() const { return is_ascii_lower_or_upper; }

    /// Whether the preprocessor can make a non-NULL value NULL, e.g. `nullIf(s, '')`. Such a value has no tokens.
    [[nodiscard]] bool canProduceNull() const { return can_produce_null; }

    /// Whether the preprocessor maps a NULL of the index column to NULL, e.g. `lower(s)`, but not `ifNull(s, 'a')`.
    /// Otherwise the index has the tokens of the value it makes for the NULL rows.
    [[nodiscard]] bool keepsNull() const { return keeps_null; }

    /// Copy of the index expression; for an `Array` index the analysis that builds `original_actions` rewrites it in place.
    [[nodiscard]] const ASTPtr & getIndexExpressionAST() const { return index_expression_ast; }

private:
    /// True only when the preprocessor is exactly lower/upper applied directly to the index column
    /// (no nested transformations, and not the UTF-8 variants).
    bool is_ascii_lower_or_upper = false;
    bool can_produce_null = false;
    bool keeps_null = true;
    /// The name of the column on which the index is defined.
    String index_column_name;
    /// The type of the column on which the index is defined.
    DataTypePtr index_column_type;
    /// The preprocessor expression with the index column replaced by a placeholder identifier.
    ASTPtr expression_ast_for_index_column;
    ASTPtr index_expression_ast;
    /// The original expression actions that executes the preprocessor expression
    /// and the index expression from the required index column.
    ExpressionActions original_actions;
    /// The expression actions that executes the preprocessor expression on top the ready index column.
    ExpressionActions actions_for_index_column;
    /// The expression actions that executes the preprocessor expression on top the constant string with needles.
    ExpressionActions actions_for_constant;
};

}
