#pragma once

#include <Interpreters/ExpressionActions.h>
#include <Parsers/IAST_fwd.h>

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

    /// Applies the preprocessor expression to a constant string.
    [[nodiscard]] String processConstant(const String & input) const;

    [[nodiscard]] bool hasActions() const { return !original_actions.getActions().empty(); }

    /// The preprocessor expression as an AST reading from an identifier named `col_name`, to splice into a larger expression.
    [[nodiscard]] ASTPtr getExpressionAST(const String & col_name) const;

    /// The preprocessor expression over an input column `col_name` of type `col_type`, to merge into a larger DAG.
    [[nodiscard]] ActionsDAG getActionsDAGForColumn(const String & col_name, const DataTypePtr & col_type) const;

    /// The preprocessor of one element of an `Array` index column, e.g. a map value of `mapValues(m)`, reading from `col_name`.
    [[nodiscard]] ASTPtr getElementExpressionAST(const String & col_name) const;
    [[nodiscard]] ActionsDAG getActionsDAGForElement(const String & col_name, const DataTypePtr & col_type) const;
    /// The type `arrayMap` passes such an element to the preprocessor as, for an element read as `col_type`.
    [[nodiscard]] DataTypePtr getElementType(const DataTypePtr & col_type) const;

    [[nodiscard]] bool isASCIILowerOrUpper() const { return is_ascii_lower_or_upper; }

    /// Copy of the index expression; for an `Array` index the analysis that builds `original_actions` rewrites it in place.
    [[nodiscard]] const ASTPtr & getIndexExpressionAST() const { return index_expression_ast; }

private:
    /// True only when the preprocessor is exactly lower/upper applied directly to the index column
    /// (no nested transformations, and not the UTF-8 variants).
    bool is_ascii_lower_or_upper = false;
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
    /// The preprocessor expression with the index column replaced by a placeholder identifier for one element.
    ASTPtr expression_ast_for_element;
    /// The expression actions that executes the preprocessor expression on top the constant string with needles.
    ExpressionActions actions_for_constant;
};

}
