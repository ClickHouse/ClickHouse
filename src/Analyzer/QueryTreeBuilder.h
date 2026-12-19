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
/// Whether `enable_case_insensitive_identifiers` applies to the built tree.
/// Only an entry point that builds text written by the user of the current query asks for it.
enum class IdentifierCaseFolding : uint8_t
{
    Disallowed, /// Identifiers and aliases are read as written.
    Allowed,    /// They are lower-cased if the setting is active for the context.
};

QueryTreeNodePtr buildQueryTree(
    ASTPtr query, ContextPtr context, IdentifierCaseFolding identifier_case_folding = IdentifierCaseFolding::Disallowed);

/// For table function only
class TableFunctionNode;
std::shared_ptr<TableFunctionNode> buildTableFunctionQueryTree(ASTPtr query, ContextPtr context);
}
