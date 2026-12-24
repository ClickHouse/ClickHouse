#pragma once

#include <base/types.h>
#include <unordered_set>
#include <vector>

#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypePtr_fwd.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

class IDataType;

class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;

class Identifier;
struct IdentifierResolveScope;
struct AnalysisTableExpressionData;

struct TypoCorrection
{
    static void collectCompoundExpressionValidIdentifiers(
        const Identifier & unresolved_identifier,
        const DataTypePtr & compound_expression_type,
        const Identifier & valid_identifier_prefix,
        std::unordered_set<Identifier> & valid_identifiers_result);

    static void collectTableExpressionValidIdentifiers(
        const Identifier & unresolved_identifier,
        const ITableExpressionNode & table_expression,
        const AnalysisTableExpressionData & table_expression_data,
        std::unordered_set<Identifier> & valid_identifiers_result);

    static void collectScopeValidIdentifiers(
        const Identifier & unresolved_identifier,
        const IdentifierResolveScope & scope,
        bool allow_expression_identifiers,
        bool allow_function_identifiers,
        bool allow_table_expression_identifiers,
        std::unordered_set<Identifier> & valid_identifiers_result);

    static void collectScopeWithParentScopesValidIdentifiers(
        const Identifier & unresolved_identifier,
        const IdentifierResolveScope & scope,
        bool allow_expression_identifiers,
        bool allow_function_identifiers,
        bool allow_table_expression_identifiers,
        std::unordered_set<Identifier> & valid_identifiers_result);

    static VectorWithMemoryTracking<String> collectIdentifierTypoHints(
        const Identifier & unresolved_identifier,
        const std::unordered_set<Identifier> & valid_identifiers);

    /// Names of the user-defined, ordinary, aggregate and window functions.
    static VectorWithMemoryTracking<String> collectFunctionNames(const ContextPtr & context);

    /// Calls of the functions named as `unresolved_identifier`, ignoring case, e.g. `uptime()` for `uptime`.
    static VectorWithMemoryTracking<String> collectFunctionCallHints(const Identifier & unresolved_identifier, const ContextPtr & context);
};

}
