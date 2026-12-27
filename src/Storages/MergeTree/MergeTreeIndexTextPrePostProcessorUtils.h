#pragma once

#include <Core/NamesAndTypes.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Parsers/IAST_fwd.h>

namespace DB
{

struct IndexDescription;

/// Replaces all AST subtrees whose canonical name equals `expression_name` with a plain identifier
/// `identifier_name`. Works for both plain identifiers and function-expression nodes.
/// The tree is rewritten in place, so it must be a copy owned by the caller.
void replaceExpressionToIdentifier(ASTPtr & ast, const String & expression_name, const String & identifier_name);

/// Same as above for every name in `expression_names`.
void replaceExpressionToIdentifier(ASTPtr & ast, const Names & expression_names, const String & identifier_name);

/// Names under which a transform expression of a text index (`preprocessor`, `postprocessor`) may refer to
/// the index expression: its current name, and, if different, the name it had while index expressions were
/// compiled through `TreeRewriter`, which folded an `if` with a constant condition (and, depending on the
/// settings, an `if` chain into `multiIf`) before naming the result. Transform expressions persisted by
/// older servers keep that spelling, and the table must keep loading and using them.
Names getIndexExpressionNames(const IndexDescription & index_description);

/// Builds an ActionsDAG for `expression_ast` over `source_columns`, projects to the single output,
/// and removes unused actions.
/// The tree is rewritten in place by the analysis, so it must be a copy owned by the caller.
ActionsDAG buildActionsDAGFromAST(ASTPtr expression_ast, const NamesAndTypesList & source_columns);

/// Validates common text-index transform requirements shared by preprocessor and postprocessor
/// expressions: a single functional output, at least one expression on top of the source column,
/// and absence of non-deterministic functions or `arrayJoin`.
void validateTransformActionsDAG(const ActionsDAG & actions_dag, const String & transform_name, const String & source_name);

/// Executes `actions` on top of a single input column and returns the resulting output column.
ColumnPtr executeUnaryExpressionActions(
    const ExpressionActions & actions,
    ColumnPtr column,
    const DataTypePtr & type,
    const String & column_name,
    size_t n_rows);

}
