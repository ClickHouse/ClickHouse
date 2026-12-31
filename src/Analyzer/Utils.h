#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <Storages/IStorage_fwd.h>

#include <Interpreters/Context_fwd.h>

#include <Core/Field.h>
#include <Core/Names.h>
#include <Core/NamesAndTypes.h>

#include <Columns/IColumn_fwd.h>

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <unordered_map>

namespace DB
{

struct StorageID;
class FunctionNode;
class ColumnNode;
using ColumnNodePtr = std::shared_ptr<ColumnNode>;

class TableNode;
using TableNodePtr = std::shared_ptr<TableNode>;

class JoinNode;
class QueryNode;
struct Settings;
class ColumnsDescription;

struct IdentifierResolveScope;

struct NameAndTypePair;
using NamesAndTypes = VectorWithMemoryTracking<NameAndTypePair>;

/// Returns true if node part of root tree, false otherwise
bool isNodePartOfTree(const IQueryTreeNode * node, const IQueryTreeNode * root);

/// Returns true if storage is used in tree, false otherwise
bool isStorageUsedInTree(const StoragePtr & storage, const IQueryTreeNode * root);

/// Returns true if function name is name of IN function or its variations, false otherwise
bool isNameOfInFunction(const std::string & function_name);

/// Returns true if function name is name of local IN function or its variations, false otherwise
bool isNameOfLocalInFunction(const std::string & function_name);

/// Returns true if function name is name of global IN function or its variations, false otherwise
bool isNameOfGlobalInFunction(const std::string & function_name);

/// Returns global IN function name for local IN function name
std::string getGlobalInFunctionNameForLocalInFunctionName(const std::string & function_name);

/// Add unique suffix to names of duplicate columns in block, and of those that carry a name in `taken_names`
void makeUniqueColumnNamesInBlock(Block & block, const NameSet & taken_names = {});

/// Returns true, if node is allowed to be a part of expression
bool isExpressionNodeType(QueryTreeNodeType node_type);

/// Returns true, if node is LAMBDA
bool isFunctionExpressionNodeType(QueryTreeNodeType node_type);

/// Returns true, if node is either QUERY or UNION
bool isSubqueryNodeType(QueryTreeNodeType node_type);

/// Returns true, if node is TABLE, TABLE_FUNCTION, QUERY or UNION
bool isTableExpressionNodeType(QueryTreeNodeType node_type);

/// Returns true, if node has type QUERY or UNION
bool isQueryOrUnionNode(const IQueryTreeNode * node);

/// Returns true, if node has type QUERY or UNION
bool isQueryOrUnionNode(const QueryTreeNodePtr & node);

/// Returns true, if node has type QUERY or UNION and uses any columns from outer scope
bool isCorrelatedQueryOrUnionNode(const QueryTreeNodePtr & node);

/// Returns true, if the node or any node in its subtree is a correlated subquery/union.
/// A correlated subquery must be evaluated exactly once, so optimizations that clone or
/// distribute an expression must not do so when the expression contains one.
bool containsCorrelatedSubquery(const QueryTreeNodePtr & node);

/// Returns the nodes of the clauses of the query other than FROM, PREWHERE and WHERE, not descending into subqueries, and
/// copies PREWHERE or WHERE when it shares a node with them, so that a rewrite of the filter does not change the other clauses.
/// With `keep_subqueries`, the copy shares the subqueries and the lambda arguments of the filter with the original.
UnorderedSetWithMemoryTracking<const IQueryTreeNode *> copyFiltersSharingNodes(QueryNode & query_node, bool keep_subqueries);

/* Checks, if column source is not registered in scopes that appear
 * before nearest query scope.
 * If column appears to be correlated in the scope than it be registered
 * in corresponding QueryNode or UnionNode.
 */
bool checkCorrelatedColumn(
    const IdentifierResolveScope * scope_to_check,
    const QueryTreeNodePtr & column
);

DataTypePtr getExpressionNodeResultTypeOrNull(const QueryTreeNodePtr & query_tree_node);

/** Build cast function that cast expression into type.
  * If resolve = true, then result cast function is resolved during build, otherwise
  * result cast function is not resolved during build.
  */
QueryTreeNodePtr buildCastFunction(const QueryTreeNodePtr & expression,
    const DataTypePtr & type,
    const ContextPtr & context,
    bool resolve = true);

/// Try extract boolean constant from condition node
std::optional<bool> tryExtractConstantFromConditionNode(const QueryTreeNodePtr & condition_node);

/** Add table expression in tables in select query children.
  * If table expression node is not of identifier node, table node, query node, table function node, join node or array join node type throws logical error exception.
  */
void addTableExpressionOrJoinIntoTablesInSelectQuery(ASTPtr & tables_in_select_query_ast, const QueryTreeNodePtr & table_expression, const ConvertToASTOptions & convert_to_ast_options);

/** Return the column alias list `alias(col1, col2, ...)` that a conversion back to AST has to
  * re-emit for a subquery or a CTE, or an empty list when there is nothing to restore.
  * Only an unresolved node has a list to restore.
  */
const Names & getColumnAliasesToRestore(const QueryTreeNodePtr & query_or_union_node);

/// Extract all TableNodes from the query tree.
QueryTreeNodes extractAllTableReferences(const QueryTreeNodePtr & tree);

/** The tables of a query tree, identified by where each was written: a hash of the `SELECT` it is in, together with
  * the path to it under that `SELECT`'s `FROM`, both taken from the AST the tree was built from. Two builds of one
  * query agree on it although the analyzer's `__tableN` names and the join order may differ between them, so it can
  * pair their reads of one table. The `SELECT`'s own `SETTINGS` are left out: a build may drop some of them.
  *
  * A table is found by the AST it was built from, which every clone of the tree keeps. One that is not in the tree's
  * join trees, such as a table read inside a view that is not inlined or inside a table function, is not found, and
  * neither is one that has no AST. Occurrences can share an identity - a CTE or a view expanded twice - and then
  * none of them is kept: only an identity that exactly one table of the tree has can tell that table apart.
  */
struct TableOccurrences
{
    /// Keyed by the AST pointer itself, which also keeps it from being freed and its address reused.
    std::unordered_map<ASTPtr, UInt128> identity_by_ast;
};

TableOccurrences collectTableOccurrences(const QueryTreeNodePtr & tree);

/// Extract table, table function, query, union from join tree.
TableExpressionNodes extractTableExpressions(const TableExpressionNodePtr & join_tree_node, bool add_array_join = false, bool recursive = false);

/// Extract left table expression from join tree.
TableExpressionNodePtr extractLeftTableExpression(const TableExpressionNodePtr & join_tree_node);

/** Build table expressions stack that consists from table, table function, query, union, join, array join from join tree.
  *
  * Example: SELECT * FROM t1 INNER JOIN t2 INNER JOIN t3.
  * Result table expressions stack:
  * 1. t1 INNER JOIN t2 INNER JOIN t3
  * 2. t3
  * 3. t1 INNER JOIN t2
  * 4. t2
  * 5. t1
  */
TableExpressionNodes buildTableExpressionsStack(const QueryTreeNodePtr & join_tree_node);

/// Returns true if the join is GLOBAL, explicitly or through `distributed_product_mode` / `prefer_global_in_and_join`
bool isGlobalJoin(const JoinNode & join_node, const Settings & settings);

/** Assert that there are no function nodes with specified function name in node children.
  * Do not visit subqueries.
  */
void assertNoFunctionNodes(const QueryTreeNodePtr & node,
    std::string_view function_name,
    int exception_code,
    std::string_view exception_function_name,
    std::string_view exception_place_message);

/** Returns true if there is function node with specified function name in node children, false otherwise.
  * Do not visit subqueries.
  */
bool hasFunctionNode(const QueryTreeNodePtr & node, std::string_view function_name);

/** Replace columns in node children.
  * If there is column node and its source is specified table expression node and there is
  * node for column name in map replace column node with node from map.
  * Do not visit subqueries.
  */
void replaceColumns(QueryTreeNodePtr & node,
    const QueryTreeNodePtr & table_expression_node,
    const std::unordered_map<std::string, QueryTreeNodePtr> & column_name_to_node);

/** Resolve function node again using it's content.
  * This function should be called when arguments or parameters are changed.
  */
void rerunFunctionResolve(FunctionNode * function_node, ContextPtr context);

/// Just collect all identifiers from query tree
NameSet collectIdentifiersFullNames(const QueryTreeNodePtr & node);

/// Create and resolve an ordinary function node from already-resolved argument expressions.
QueryTreeNodePtr createResolvedFunction(const ContextPtr & context, const String & name, QueryTreeNodes arguments);

/// Create a resolved `tupleElement` expression using a one-based element index.
QueryTreeNodePtr createTupleElementFunction(const ContextPtr & context, QueryTreeNodePtr argument, UInt64 index);

/// Wrap node into `_CAST` function
QueryTreeNodePtr createCastFunction(QueryTreeNodePtr node, DataTypePtr result_type, ContextPtr context);

/// Constant-fold a resolved function node with constant arguments, exactly as `resolveFunction` would: a
/// `_CAST(<constant>, <type>)`, or a function written without parentheses (`CURRENT_DATABASE`).
/// Passes that create a `_CAST` after normal resolution (e.g. `IfTransformStringsToEnumPass`,
/// `DistanceTransposedPartialReadsPass`) must fold it here so that a remote shard / parallel replica, which
/// re-analyzes the shipped AST and folds the constant on its side, names the resulting `ConstantNode`
/// identically. Otherwise the action-node names on the initiator and the shard diverge and the initiator
/// cannot find the column the shard produced (issues #74716, #110719). If the node cannot be folded (not a
/// resolved function, non-constant arguments, or a value >= 1 MiB, matching `resolveFunction`) the original
/// node is returned unchanged.
QueryTreeNodePtr foldConstantCast(const QueryTreeNodePtr & cast_node);

/// If `node` is `__getScalar('<hash>')` and the query context holds that scalar, returns it as a constant column
/// of one row, the value `resolveFunction` folds with. Otherwise returns nullptr.
ColumnPtr tryGetScalarConstantColumn(const QueryTreeNodePtr & node, const ContextPtr & context);

/// Maps an `in`-family function name to its null-aware counterpart the way `transform_null_in` does
/// (`in` -> `nullIn` and so on). Any other name is returned unchanged.
std::string_view getNullInFunctionName(std::string_view function_name);

/// Returns the name a pass must use when it creates an `in`-family function node after normal resolution,
/// which is the name `resolveFunction` would have produced for it. With `transform_null_in` the resolver
/// renames the `in` family, so a pass running later emits the un-renamed name, a remote shard or parallel
/// replica renames it while re-analyzing the shipped AST, and the two sides then disagree about what the
/// node is called (issue #112032). This is the same divergence `foldConstantCast` above exists for.
/// Returns `std::nullopt` when the renaming would not preserve the node's meaning, in which case the caller
/// must keep the expression it was going to replace: only `in` takes the default implementation for NULLs
/// (`src/Functions/in.cpp`), which is what makes it propagate a NULL argument instead of comparing it and
/// what makes its result `Nullable`. That adaptor examines the top-level argument type, so the two names
/// agree in value and in type exactly when the left argument cannot itself be NULL.
std::optional<String> getInFunctionNameForPassCreatedNode(
    const String & in_function_name, const DataTypePtr & left_argument_type, const ContextPtr & context);

/// Resolves function node as ordinary function with given name.
/// Arguments and parameters are taken from the node.
void resolveOrdinaryFunctionNodeByName(FunctionNode & function_node, const String & function_name, const ContextPtr & context);

/// Resolves function node as aggregate function with given name.
/// Arguments and parameters are taken from the node.
void resolveAggregateFunctionNodeByName(FunctionNode & function_node, const String & function_name);

/// Returns single source of expression node.
/// First element of pair is source node, can be nullptr if there are no sources or multiple sources.
/// Second element of pair is true if there is at most one source, false if there are multiple sources.
std::pair<TableExpressionNodePtr, bool> getExpressionSource(const QueryTreeNodePtr & node);

/** Return the table or table function that a `PREWHERE` expression's columns come from, or nullptr
  * when the expression has no such column (a constant `PREWHERE`). Nested `QUERY` / `UNION` nodes are
  * not visited, so a set subquery does not hide the outer column source.
  */
TableExpressionNodePtr getPrewhereTableExpression(const QueryTreeNodePtr & prewhere);

/// Update mutable context for subquery execution
void updateContextForSubqueryExecution(ContextMutablePtr & mutable_context);

/// Collect every name an identifier of the expression may resolve through: each dot-joined run of
/// the parts of a compound identifier, also with leading parts dropped (a `table.column` or
/// `db.table.column` qualifier). The parts are split on dots again, because an identifier built from
/// a column name (e.g. `my.json.b` for a subcolumn of the column `my.json`) may keep the dots inside a
/// single part, while the analyzer resolves it part by part. Returns false if the expression contains
/// a wildcard, a column matcher, a parameterized identifier, or a call of a SQL UDF - those may reference
/// columns not named in the AST: the body of a SQL UDF can read a column that is not its argument
/// (`u -> u + y`), and the analyzer inlines it only later.
bool collectReferencedNames(const IAST & ast, NameSet & prefixes, NameSet & full_names);

/// Make the subqueries of a row policy complete: the overflow modes become `throw`, `skip_unavailable_shards` and the parallel
/// replicas settings 0, `additional_table_filters` empty, each pinned by a `CONST` constraint. The limits are kept.
void updateContextForRowPolicySubquery(ContextMutablePtr & mutable_context);

/// A copy of `context` with `updateContextForRowPolicySubquery` applied: the context of the subqueries of a row policy.
ContextMutablePtr createRowPolicyContext(const ContextPtr & context);

/// True if `context` has the settings and the constraints of `updateContextForRowPolicySubquery`.
bool isRestrictedForRowPolicySubquery(const Context & context);

/// `_row_policy` if `isRestrictedForRowPolicySubquery`, otherwise empty: the scalars of a row policy are not shared with the query.
String scalarSubqueryKeySuffix(const Context & context);

/// True if an `ALIAS` column of `columns` that `expression` uses, directly or through other `ALIAS` columns, may read a table
/// (see `rowPolicyMayReadTables`). An asterisk or a columns matcher in an expression uses every `ALIAS` column.
bool referencedAliasColumnsMayReadTables(const ASTPtr & expression, const ColumnsDescription & columns);

/// False only if the row policy `filter_expression` cannot read a table: no subquery, no `IN` with a non-literal set and no unknown
/// function (SQL UDF, executable UDF, table function), also in the `ALIAS` columns it uses. A superset of the policies that read a table.
bool rowPolicyMayReadTables(const ASTPtr & filter_expression, const ColumnsDescription & columns);

/** Build query to read specified columns from table expression.
  * Specified mutable context will be used as query context.
  */
TableExpressionNodePtr buildQueryToReadColumnsFromTableExpression(const NamesAndTypes & columns,
    const TableExpressionNodePtr & table_expression,
    ContextMutablePtr & context);

/** Build subquery to read specified columns from table expression.
  * Specified mutable context will be used as query context.
  */
TableExpressionNodePtr buildSubqueryToReadColumnsFromTableExpression(const NamesAndTypes & columns,
    const TableExpressionNodePtr & table_expression,
    ContextMutablePtr & context);

/** Build query to read specified columns from table expression.
  * Specified context will be copied and used as query context.
  */
TableExpressionNodePtr buildQueryToReadColumnsFromTableExpression(const NamesAndTypes & columns,
    const TableExpressionNodePtr & table_expression,
    const ContextPtr & context);

/** Build subquery to read specified columns from table expression.
  * Specified context will be copied and used as query context.
  */
TableExpressionNodePtr buildSubqueryToReadColumnsFromTableExpression(const NamesAndTypes & columns,
    const TableExpressionNodePtr & table_expression,
    const ContextPtr & context);

/** Build subquery to read all columns from table expression.
  * Specified context will be copied and used as query context.
  */
TableExpressionNodePtr buildSubqueryToReadColumnsFromTableExpression(const TableNodePtr & table_node, const ContextPtr & context);

/// The {database, table} of a parameterized view call `name(...)`: `name` split as `db.view`, or, when that is not a parameterized view
/// and the call is not compound (`db.view(...)` as written), a view whose own name is `name` in the current database.
std::pair<String, String> extractDatabaseAndTableNameForParameterizedView(const String & table_function_name, bool is_compound_name, const ContextPtr & context);

/** Does a node or its children have a dependency on column
  * NOT from a specific table expression.
  */
bool hasUnknownColumn(
    const QueryTreeNodePtr & node,
    QueryTreeNodePtr table_expression);

/** Suppose we have a table x with columns a, c, d and
  * a an expression like x.a > 2 AND y.b > 3 AND x.c + 1 == x.d
  * This method will remove the part y.b > 3 from it since it depends
  * on unknown columns from a different table.
  */
void removeExpressionsThatDoNotDependOnTableIdentifiers(
    QueryTreeNodePtr & expression,
    const QueryTreeNodePtr & replacement_table_expression,
    const ContextPtr & context);


/// Recursively clears aliases from `node` and all of its descendants, stopping at
/// nested-scope boundaries (`QUERY`, `UNION`, `LAMBDA`).
///
/// Background: during identifier resolution, when an identifier resolves to an alias
/// (e.g. `cond` in `PREWHERE cond` resolves to the projection alias `cond`), the alias
/// body is deep-cloned and the clone replaces the identifier. Only the clone's root is
/// registered for later alias removal; the clone's descendants — which carry the
/// original inner aliases (clone preserves aliases) — are not. A plain non-recursive
/// `removeAlias` on each registered node therefore leaks inner aliases when the alias
/// body itself contains alias-bearing nodes.
///
/// This walk catches those inner aliases. Nested subqueries / lambdas live in separate
/// scopes that are responsible for their own alias cleanup, so the walk stops at their
/// boundary.
void removeAliasesRecursive(QueryTreeNodePtr & node);

/// With `date_time_as_numbers`, a `DateTime` leaf becomes its raw Unix timestamp instead of local date-time
/// text; valid only where the literal's declared type is re-applied to it.
Field getFieldFromColumnForASTLiteral(const ColumnPtr & column, size_t row, const DataTypePtr & data_type, bool date_time_as_numbers);

/// True if a value of this type needs the exact serialization provided by `columnConstantToExactLiteralAST`:
/// it may contain a decimal-backed leaf (`Decimal`/`Time64`, or a `Dynamic` that can hold one), a
/// `Variant`, whose literal does not keep the active member type, or a `QBit`, whose `Field` is its
/// internal tuple of bit planes.
bool typeNeedsExactLiteralSerialization(const IDataType & type);

/// False if no constant of this type needs `columnConstantToExactLiteralAST`, without looking at its value.
bool typeMayNeedExactLiteralSerialization(const IDataType & type);

/// True if this constant needs `columnConstantToExactLiteralAST`: its type does, or it holds a `Date32` or `Time` past its range.
bool constantNeedsExactLiteralSerialization(const IColumn & column, const IDataType & type);

/// Build a literal AST for a constant column value, serializing decimal-backed leaves (Decimal,
/// DateTime64, Time64, including those nested in Array/Tuple/Map/Variant/Dynamic) exactly so they
/// round-trip across distributed / serialized-plan boundaries without going through Float64 or the
/// `DateTime` text-parsing heuristics. `Date32`/`Time` values past the range of their type are serialized exactly too.
/// Values with none of those types and no `Variant`, `Dynamic`, `QBit`, `Date32` or `Time` use the
/// same representation as `getFieldFromColumnForASTLiteral`. `date_time_as_numbers` is forwarded to it.
/// The active member of a `Variant`, and of a `Dynamic` when `date_time_as_numbers` is set, reached through
/// `Nullable`/`Array`/`Tuple`/`Map`/`Variant`/`Dynamic` is named by its own type; under any other wrapper, and
/// below an `Object` whose JSON text carries no discriminator, it is not.
ASTPtr columnConstantToExactLiteralAST(const ColumnPtr & column, size_t row, const DataTypePtr & type, bool date_time_as_numbers);

/// The same value as `makeCastToTypeNameAST(columnConstantToExactLiteralAST(column, row, type, true), type->getName())`, but
/// carried as one literal where that is exact: within the range of the types, with decimal-backed leaves other than
/// `Decimal512` under `Nullable`, `Array`, `Tuple` and `Map` only, as `Decimal(76, S)`.
ASTPtr columnConstantToCompactExactLiteralAST(const ColumnPtr & column, size_t row, const DataTypePtr & type);

/// A cheaper exact form for a value in which `Decimal` is the only type without an exact literal: the whole value
/// as one `Field` with each `Decimal` as its text, to be cast to `type` as a whole (`String` -> `Decimal` reads the
/// digits exactly). The rest of the value is represented as in `getFieldFromColumnForASTLiteral`.
/// Returns false when a type that needs the exact form is anything but a `Decimal` or `Nullable(Decimal)` under
/// `Array`, `Tuple` or `Map`, when a `Decimal` value has more digits than its precision, which that cast rejects,
/// or when the value holds a `Date32` or `Time` past its range, whose literal saturates.
bool tryGetFieldWithDecimalsAsText(const ColumnPtr & column, size_t row, const DataTypePtr & type, bool date_time_as_numbers, Field & result);

/// Wrap `value` in `_CAST(value, type_name)`, but skip the wrapping when `value` is already a
/// `_CAST(..., type_name)` to the same type (e.g. the exact carrier produced for a scalar
/// Decimal/DateTime64/Time64 constant), avoiding a redundant identity cast in the serialized AST.
ASTPtr makeCastToTypeNameAST(ASTPtr value, const String & type_name);

/// Returns true if the subquery's projection matches the storage schema (column count and
/// types). On mismatch: throws TYPE_MISMATCH when throw_on_mismatch is true, otherwise
/// returns false.
bool verifyMaterializedCTESubqueryMatchesStorage(
    const QueryTreeNodePtr & subquery,
    const StoragePtr & storage,
    const ContextPtr & context,
    const std::string & cte_name,
    const QueryTreeNodePtr & scope_node,
    bool throw_on_mismatch);

/// Returns true if the table is the data inserted into a table function by `INSERT INTO FUNCTION ... RETURNING`,
/// which the RETURNING query reads instead of the table function. The access to the table function is checked when it is executed,
/// and its name is not in the database catalog, so the `SELECT` grants are not checked for it.
bool isInsertedDataOfTableFunction(const StoragePtr & storage, const StorageID & storage_id, const ContextPtr & context);

}
