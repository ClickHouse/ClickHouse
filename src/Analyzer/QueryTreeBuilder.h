#pragma once

#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Interpreters/Context_fwd.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/ColumnTransformers.h>

namespace DB
{

/** Build query tree from AST.
  * AST that represent query ASTSelectWithUnionQuery, ASTSelectIntersectExceptQuery, ASTSelectQuery.
  * AST that represent a list of expressions ASTExpressionList.
  * AST that represent expression ASTIdentifier, ASTAsterisk, ASTLiteral, ASTFunction.
  *
  * For QUERY and UNION nodes contexts are created with respect to specified SETTINGS.
  */
QueryTreeNodePtr buildQueryTree(ASTPtr query, ContextPtr context);

/// For a view definition: `query` is not copied, so its nodes are the original AST of the query tree.
/// In a parameterized view a query parameter becomes a placeholder, see `makeQueryParameterPlaceholder`.
QueryTreeNodePtr buildQueryTreeOfViewDefinition(const ASTPtr & query, ContextPtr context, bool is_parameterized_view);

/// For table function only
class TableFunctionNode;
std::shared_ptr<TableFunctionNode> buildTableFunctionQueryTree(ASTPtr query, ContextPtr context);
}
