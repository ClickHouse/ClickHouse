#include <algorithm>
#include <cmath>
#include <functional>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <Analyzer/AggregationUtils.h>
#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/HashUtils.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/Passes/InverseDictionaryLookupPass.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/SetUtils.h>
#include <Analyzer/Resolve/QueryAnalyzer.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/Utils.h>

#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/convertFieldToType.h>
#include <Interpreters/misc.h>
#include <Interpreters/Set.h>

#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/getLeastSupertype.h>

#include <Functions/FunctionFactory.h>
#include <Functions/FunctionsExternalDictionaries.h>
#include <Storages/StorageDictionary.h>
#include <Storages/StorageView.h>
#include <TableFunctions/ITableFunction.h>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTWithElement.h>

#include <Access/Common/AccessType.h>
#include <Access/ContextAccess.h>
#include <Access/EnabledRowPolicies.h>

#include <Core/Settings.h>
#include <DataTypes/TypeTree.h>
#include <Common/checkStackSize.h>
#include <Common/typeid_cast.h>


namespace DB
{

namespace Setting
{
extern const SettingsUInt64 max_bytes_in_set;
extern const SettingsUInt64 max_rows_in_set;
extern const SettingsOverflowMode set_overflow_mode;
extern const SettingsBool make_distributed_plan;
extern const SettingsBool enable_cascades_optimizer;
extern const SettingsBool analyzer_inline_views;
extern const SettingsBool optimize_inverse_dictionary_lookup;
extern const SettingsBool validate_enum_literals_in_operators;
}

namespace ErrorCodes
{
extern const int ACCESS_DENIED;
extern const int LOGICAL_ERROR;
}

namespace
{

struct DictGetFunctionInfo
{
    ConstantNodePtr dict_name_node;
    ConstantNodePtr attr_col_name_node;
    QueryTreeNodePtr key_expr_node;
    String function_name;

    /// Necessary for type casting for functions like `dictGetString`, `dictGetInt32`, etc
    DataTypePtr return_type;
};

bool isConstantString(const ConstantNodePtr & node)
{
    return node && node->getValue().getType() == Field::Types::String;
}


bool isSupportedDictGetFunction(const String & name)
{
    static const std::unordered_set<String> supported_functions
        = {"dictGet",
           "dictGetString",
           "dictGetInt8",
           "dictGetInt16",
           "dictGetInt32",
           "dictGetInt64",
           "dictGetUInt8",
           "dictGetUInt16",
           "dictGetUInt32",
           "dictGetUInt64",
           "dictGetFloat32",
           "dictGetFloat64",
           "dictGetDate",
           "dictGetDateTime",
           "dictGetUUID",
           "dictGetIPv4",
           "dictGetIPv6"};

    return supported_functions.contains(name);
}

bool isSafePassThroughQuery(const QueryNode & query_node)
{
    if (query_node.hasGroupBy() || query_node.isGroupByWithTotals() || query_node.isDistinct() || query_node.hasHaving()
        || query_node.hasWindow() || query_node.hasQualify() || query_node.hasLimit() || query_node.hasOffset() || query_node.hasLimitBy()
        || query_node.hasInterpolate())
        return false;

    /// `WITH FILL` synthesizes rows where the projected columns hold their types' defaults instead of
    /// the result of their defining expressions.
    for (const auto & sort_node : query_node.getOrderBy().getNodes())
    {
        if (sort_node->as<const SortNode &>().withFill())
            return false;
    }

    auto join_tree_node_type = query_node.getJoinTree().getNodeType();
    return join_tree_node_type == QueryTreeNodeType::TABLE || join_tree_node_type == QueryTreeNodeType::QUERY;
}

/// Collect the table expressions of a join tree whose columns hold values read from their source in
/// every output row. The side of an outer join that is extended with defaults (or `NULL`s) for
/// unmatched rows is excluded: there a column defined as `dictGet(..., key)` holds the default
/// value instead of the result of `dictGet` for the default key.
void collectRowPreservingTableExpressions(const QueryTreeNodePtr & node, std::unordered_set<const IQueryTreeNode *> & result)
{
    switch (node->getNodeType())
    {
        case QueryTreeNodeType::TABLE:
        case QueryTreeNodeType::TABLE_FUNCTION:
        case QueryTreeNodeType::QUERY:
        case QueryTreeNodeType::UNION:
            result.insert(node.get());
            return;
        case QueryTreeNodeType::ARRAY_JOIN:
            collectRowPreservingTableExpressions(node->as<const ArrayJoinNode &>().getTableExpressionNode(), result);
            return;
        case QueryTreeNodeType::JOIN:
        {
            const auto & join_node = node->as<const JoinNode &>();
            const auto kind = join_node.getKind();
            if (isInner(kind) || isCrossOrComma(kind) || isLeft(kind))
                collectRowPreservingTableExpressions(join_node.getLeftTableExpressionNode(), result);
            if (isInner(kind) || isCrossOrComma(kind) || isRight(kind))
                collectRowPreservingTableExpressions(join_node.getRightTableExpressionNode(), result);
            return;
        }
        default:
            return;
    }
}

/// Collect the function nodes of an expression, not inside subqueries: the nodes whose arguments a rewrite can replace.
void collectFunctionNodes(const QueryTreeNodePtr & node, std::unordered_set<const IQueryTreeNode *> & result)
{
    if (!node || node->getNodeType() == QueryTreeNodeType::QUERY || node->getNodeType() == QueryTreeNodeType::UNION)
        return;

    if (node->as<FunctionNode>())
        result.insert(node.get());

    for (const auto & child : node->getChildren())
        collectFunctionNodes(child, result);
}

/// An expression with an alias is one node shared by every section of the query that uses the alias, e.g. by `WHERE`
/// and `HAVING` in `WITH name = 'x' AS c ... WHERE c ... HAVING c`. A rewrite of the node in one section changes it in all.
/// A section is identified by its place among the children of the query, as the same node can be the whole of two sections.
bool isSharedWithOtherSections(const QueryNode & query_node, const QueryTreeNodePtr * section)
{
    std::unordered_set<const IQueryTreeNode *> section_nodes;
    std::unordered_set<const IQueryTreeNode *> other_nodes;
    for (const auto & child : query_node.getChildren())
        collectFunctionNodes(child, &child == section ? section_nodes : other_nodes);

    return std::ranges::any_of(section_nodes, [&](const IQueryTreeNode * function_node) { return other_nodes.contains(function_node); });
}

/// A view's inner query is resolved for inspection only (`QueryAnalyzer` with `only_analyze`), separately
/// from the analysis done when the view is read. The definition is usable only if both agree on which
/// dictionary and attribute every `dictGet` reads, and this is decided by the definition itself, before
/// it is resolved. Two things make it unusable:
///
/// - A scalar subquery. It is not executed for inspection, but replaced by a placeholder holding the
///   default value of its type (see `evaluateScalarSubqueryIfNeeded`). The placeholder does not describe
///   what the view reads, and resolving an expression that depends on it can even throw: generic `dictGet`
///   needs the dictionary to infer its return type, and fails on the placeholder dictionary name.
///   A subquery is not scalar if it is a table expression, a CTE, or the set of an `IN` operator.
///
/// - A `dictGet` whose dictionary or attribute name is not a string literal. Each analysis folds such
///   an expression on its own, so if it is not deterministic (`randConstant`, `now`) the rewritten filter
///   can select the keys by another attribute than the one the view projects. The resolved tree cannot
///   tell this reliably: the analyzer replaces a dictionary name by its database-qualified form, which
///   drops the expression the name was folded from.
bool dependsOnInspectionTimeValue(const ASTPtr & ast)
{
    if (const auto * function = ast->as<ASTFunction>())
    {
        if (isSupportedDictGetFunction(function->name))
        {
            if (!function->arguments || function->arguments->children.size() < 2)
                return true;

            for (size_t i = 0; i < 2; ++i)
            {
                const auto * literal = function->arguments->children[i]->as<ASTLiteral>();
                if (!literal || literal->value.getType() != Field::Types::String)
                    return true;
            }
        }
        else if (functionIsInOrGlobalInOperator(function->name) && function->arguments && function->arguments->children.size() == 2)
        {
            const auto & arguments = function->arguments->children;
            if (arguments[0]->as<ASTSubquery>() || dependsOnInspectionTimeValue(arguments[0]))
                return true;
            return dependsOnInspectionTimeValue(arguments[1]);
        }
    }

    const bool children_are_table_subqueries = ast->as<ASTTableExpression>() || ast->as<ASTWithElement>();
    for (const auto & child : ast->children)
    {
        if (!children_are_table_subqueries && child->as<ASTSubquery>())
            return true;
        if (dependsOnInspectionTimeValue(child))
            return true;
    }

    return false;
}

bool hasSettingsClause(const ASTPtr & ast)
{
    if (ast->as<ASTSetQuery>())
        return true;

    for (const auto & child : ast->children)
    {
        if (hasSettingsClause(child))
            return true;
    }

    return false;
}

/// The definition of a view includes the definitions of the views it reads: with `analyzer_inline_views` their bodies
/// are inlined into the tree resolved for inspection, and `dependsOnInspectionTimeValue` cannot see them there.
/// A sealed view is not inlined and is not inspected, so its definition is not looked at.
bool readsViewDependingOnInspectionTimeValue(const ASTPtr & ast, const ContextPtr & context)
{
    checkStackSize();

    if (const auto * table_expression = ast->as<ASTTableExpression>())
    {
        const auto * identifier = table_expression->database_and_table_name ? table_expression->database_and_table_name->as<ASTTableIdentifier>() : nullptr;
        if (identifier)
        {
            auto table_id = context->tryResolveStorageID(identifier->getTableId());
            auto storage = DatabaseCatalog::instance().tryGetTable(table_id, context);
            const auto * view = typeid_cast<const StorageView *>(storage.get());
            if (view && !view->isParameterizedView())
            {
                const auto metadata = view->getInMemoryMetadataPtr(context, false);
                if (!view->isSealed(*metadata, context))
                {
                    const auto & inner_query = metadata->getSelectQuery().inner_query;
                    if (dependsOnInspectionTimeValue(inner_query) || readsViewDependingOnInspectionTimeValue(inner_query, context))
                        return true;
                }
            }
        }
    }

    for (const auto & child : ast->children)
    {
        if (readsViewDependingOnInspectionTimeValue(child, context))
            return true;
    }

    return false;
}

/// Resolving a view's inner query (buildQueryTree + full QueryAnalyzer::resolve) is expensive, and
/// enterImpl below is invoked once per allowed comparison node, so the same view can be inspected
/// many times over for a single outer query (e.g. `WHERE a = 1 AND b = 2 AND c = 3`). Memoize by
/// TableNode identity, including negative results, so each view is resolved at most once per query.
using ViewInspectionCache = std::unordered_map<const IQueryTreeNode *, QueryTreeNodePtr>;

QueryTreeNodePtr
tryResolveViewInnerQueryForInspection(const TableNode & table_node, const ContextPtr & context, ViewInspectionCache & cache)
{
    if (auto it = cache.find(&table_node); it != cache.end())
        return it->second;

    QueryTreeNodePtr result;

    const auto & storage = table_node.getStorage();
    const auto * view = typeid_cast<const StorageView *>(storage.get());
    const auto & storage_snapshot = table_node.getStorageSnapshot();

    /// A sealed view hides its definition from the invoker (see `StorageView::isSealed`), so its body
    /// must not leak into the outer query tree, e.g. through `EXPLAIN QUERY TREE`.
    if (view && !view->isParameterizedView() && !table_node.hasTableExpressionModifiers() && !context->hasInsertionTable()
        && !view->isSealed(*storage_snapshot->metadata, context))
    {
        auto view_context = StorageView::getViewSubqueryContext(context, storage_snapshot);

        const auto & inner_query = storage_snapshot->metadata->getSelectQuery().inner_query;
        /// Views are inlined only with `analyzer_inline_views`, set by the session or by the `SETTINGS` of the view:
        /// without it, there is nothing to look through and the definitions of nested views are not walked.
        const bool may_inline_views = view_context->getSettingsRef()[Setting::analyzer_inline_views] || hasSettingsClause(inner_query);
        if (!dependsOnInspectionTimeValue(inner_query)
            && !(may_inline_views && readsViewDependingOnInspectionTimeValue(inner_query, view_context)))
        {
            QueryTreeNodePtr view_query_tree = buildQueryTree(inner_query->clone(), view_context);

            QueryAnalyzer view_analyzer(/*only_analyze_=*/true);
            view_analyzer.resolve(view_query_tree, {}, view_context);

            if (view_query_tree->as<QueryNode>())
                result = view_query_tree;
        }
    }

    cache.emplace(&table_node, result);
    return result;
}

/// A subquery nested inside an inspected view is resolved for inspection only as well, and the view's
/// definition is checked for scalar subqueries before it is resolved (see `dependsOnInspectionTimeValue`).
/// This is the same check on the resolved defining expression of a column. Constant folding keeps the
/// folded expression as the source expression of the resulting `ConstantNode`, so look through it as well.
bool dependsOnScalarSubquery(const QueryTreeNodePtr & node)
{
    if (!node)
        return false;

    const auto node_type = node->getNodeType();
    if (node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION)
        return true;

    if (const auto * constant_node = node->as<ConstantNode>())
        return dependsOnScalarSubquery(constant_node->getSourceExpression());

    if (const auto * function_node = node->as<FunctionNode>(); function_node && function_node->getFunctionName() == "__getScalar")
        return true;

    for (const auto & child : node->getChildren())
    {
        if (dependsOnScalarSubquery(child))
            return true;
    }

    return false;
}

/// The key of `dictGet` is matched with a column of the view in the tree resolved for inspection, where two constants
/// are equal if their values are (`ConstantNode::isEqual`). A constant folded from a non-deterministic function, such as
/// `randConstant` or `now`, can get another value when the view is read, and then the column is not the key of `dictGet`.
bool hasNonDeterministicConstant(const QueryTreeNodePtr & node)
{
    if (!node)
        return false;

    if (const auto * constant_node = node->as<ConstantNode>())
        return !constant_node->isDeterministic();

    for (const auto & child : node->getChildren())
    {
        if (hasNonDeterministicConstant(child))
            return true;
    }

    return false;
}

struct ColumnDefinition
{
    QueryTreeNodePtr defining_expression;
    QueryNodePtr source_query_node;
};

std::optional<ColumnDefinition>
tryResolveColumnDefinition(const ColumnNode & column_node, const ContextPtr & context, ViewInspectionCache & cache)
{
    auto column_source = column_node.getColumnSourceOrNull();
    if (!column_source)
        return std::nullopt;

    QueryNodePtr source_query_node;

    if (column_source->as<QueryNode>())
    {
        source_query_node = std::static_pointer_cast<QueryNode>(column_source);
    }
    else if (auto * table_node = column_source->as<TableNode>())
    {
        /// The rewrite removes the reference to the view column, so the planner would no longer check access to it.
        /// Check it before looking into the view: the inspection and the load of the dictionary can throw, and an invoker
        /// who may not read the column must get `ACCESS_DENIED` from the query without the rewrite.
        if (!typeid_cast<const StorageView *>(table_node->getStorage().get()))
            return std::nullopt;
        const auto & storage_id = table_node->getStorageID();
        if (!context->getAccess()->isGranted(
                AccessType::SELECT, storage_id.getDatabaseName(), storage_id.getTableName(), column_node.getColumnName()))
            return std::nullopt;

        auto resolved = tryResolveViewInnerQueryForInspection(*table_node, context, cache);
        if (!resolved)
            return std::nullopt;
        source_query_node = std::static_pointer_cast<QueryNode>(resolved);
    }
    else
    {
        return std::nullopt;
    }

    if (!isSafePassThroughQuery(*source_query_node))
        return std::nullopt;

    const auto & projection_columns = source_query_node->getProjectionColumns();
    const auto & projection_nodes = source_query_node->getProjection().getNodes();
    if (projection_columns.size() != projection_nodes.size())
        return std::nullopt;

    for (size_t i = 0; i < projection_columns.size(); ++i)
    {
        if (projection_columns[i].name == column_node.getColumnName() && projection_columns[i].type->equals(*column_node.getColumnType()))
        {
            /// Also for a subquery: inside an inspected view it is resolved for inspection only as well.
            if (dependsOnScalarSubquery(projection_nodes[i]))
                return std::nullopt;
            return ColumnDefinition{projection_nodes[i], source_query_node};
        }
    }

    return std::nullopt;
}

std::optional<DictGetFunctionInfo>
tryParseDictFunctionCall(const QueryTreeNodePtr & node, const ContextPtr & context, ViewInspectionCache & cache)
{
    const auto * function_node = node->as<FunctionNode>();

    if (!function_node)
    {
        const auto * column_node = node->as<ColumnNode>();
        if (!column_node)
            return std::nullopt;

        auto column_definition = tryResolveColumnDefinition(*column_node, context, cache);
        if (!column_definition)
            return std::nullopt;

        auto info = tryParseDictFunctionCall(column_definition->defining_expression, context, cache);
        if (!info || hasNonDeterministicConstant(info->key_expr_node))
            return std::nullopt;

        /// The `dictGet` comes from the view definition, which may run under the definer's rights
        /// (`SQL SECURITY DEFINER`). After the rewrite the dictionary is read with the invoker's rights,
        /// so skip the optimization if the invoker is not allowed to use the dictionary directly.
        /// The access is checked without loading the dictionary: loading may contact its source or fail,
        /// and neither must be visible to an invoker without access. The dictionary is loaded only to build
        /// the rewrite (see `tryGetDictionaryLookup`), as for a `dictGet` written in the query.
        const String dict_name = info->dict_name_node->getValue().safeGet<String>();
        const auto resolved_dict = context->getExternalDictionariesLoader().resolveDictionary(dict_name, context);
        if (!context->getAccess()->isGranted(
                AccessType::dictGet, IDictionary::getDatabaseOrNoDatabaseTag(resolved_dict.id), resolved_dict.id.getTableName()))
            return std::nullopt;

        const auto & projection_columns = column_definition->source_query_node->getProjectionColumns();
        const auto & projection_nodes = column_definition->source_query_node->getProjection().getNodes();

        for (size_t i = 0; i < projection_nodes.size(); ++i)
        {
            if (!info->key_expr_node->isEqual(*projection_nodes[i]) || hasNonDeterministicConstant(projection_nodes[i]))
                continue;

            NameAndTypePair outer_key_column{projection_columns[i].name, projection_columns[i].type};
            auto outer_source = column_node->getColumnSource();

            if (const auto * outer_table_node = outer_source->as<TableNode>())
            {
                /// The view may declare its own type for the key column position (independent of
                /// the defining column's own cast, already checked in tryResolveColumnDefinition).
                /// Reading through a mismatched declared type silently changes the comparison domain
                /// (e.g. a UInt64 key narrowed to UInt8), so bail unless the view's exposed key type
                /// exactly matches the inner key's natural type.
                const auto & declared_columns = outer_table_node->getStorageSnapshot()->metadata->getColumns().getOrdinary();
                const NameAndTypePair * declared_key_column = nullptr;
                for (const auto & declared_column : declared_columns)
                {
                    if (declared_column.name == outer_key_column.name)
                    {
                        declared_key_column = &declared_column;
                        break;
                    }
                }
                if (!declared_key_column || !declared_key_column->type->equals(*outer_key_column.type))
                    return std::nullopt;

                /// Crossed a view boundary: check access on the view's own exposed key column, not on
                /// whatever table its private inner resolution happens to use (which can run under
                /// the view definer's rights, not the invoker's). The original column is checked in
                /// tryResolveColumnDefinition, before the view is looked into.
                const auto & storage_id = outer_table_node->getStorageID();
                if (!context->getAccess()->isGranted(
                        AccessType::SELECT, storage_id.getDatabaseName(), storage_id.getTableName(), outer_key_column.name))
                    return std::nullopt;
            }
            else if (const auto * key_column_node = info->key_expr_node->as<ColumnNode>())
            {
                /// Plain subquery boundary: no separate grant object, so check access on whatever
                /// real table the key column is actually read from.
                if (auto key_source = key_column_node->getColumnSourceOrNull())
                {
                    if (const auto * key_table_node = key_source->as<TableNode>())
                    {
                        const auto & key_storage_id = key_table_node->getStorageID();
                        if (!context->getAccess()->isGranted(
                                AccessType::SELECT,
                                key_storage_id.getDatabaseName(),
                                key_storage_id.getTableName(),
                                key_column_node->getColumnName()))
                            return std::nullopt;
                    }
                }
            }

            info->key_expr_node = std::make_shared<ColumnNode>(outer_key_column, outer_source);
            return info;
        }

        return std::nullopt;
    }

    if (!isSupportedDictGetFunction(function_node->getFunctionName()))
        return std::nullopt;

    const auto & arguments = function_node->getArguments().getNodes();

    if (arguments.size() != 3)
        return std::nullopt;

    DictGetFunctionInfo func_info;
    func_info.dict_name_node = typeid_cast<ConstantNodePtr>(arguments[0]);
    func_info.attr_col_name_node = typeid_cast<ConstantNodePtr>(arguments[1]);

    if (!func_info.dict_name_node || !func_info.attr_col_name_node)
        return std::nullopt;

    /// Check if both constants hold String values
    if (!isConstantString(func_info.dict_name_node) || !isConstantString(func_info.attr_col_name_node))
        return std::nullopt;

    func_info.key_expr_node = arguments[2];
    func_info.function_name = function_node->getFunctionName();
    func_info.return_type = function_node->getResultType();

    return func_info;
}

bool isInMemoryLayout(const String & type_name)
{
    static const std::unordered_set<String> supported_layouts = {
        "Flat",
        "Hashed",
        "HashedArray",
        "SparseHashed",
        "ComplexKeyHashed",
        "ComplexHashedArray",
        "ComplexKeySparseHashed",
    };
    return supported_layouts.contains(type_name);
}

bool hasNullableComponentInComplexKey(const QueryTreeNodePtr & key_expr_node)
{
    auto type = removeNullable(key_expr_node->getResultType());
    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get());
    if (!tuple_type)
        return false;

    for (const auto & element : tuple_type->getElements())
    {
        if (isNullableOrLowCardinalityNullable(element))
            return true;
    }
    return false;
}

/// The conversion into `Bool` or `SimpleAggregateFunction(f, Bool)` turns every nonzero byte into `true`.
bool isBoolLike(const IDataType & type)
{
    return isBool(type.getPtr()) || isSimpleAggregateFunctionOfBool(type);
}

/// Comparing against the dictionary's keys is not equivalent to `dictGet` when either the probe
/// expression's type or the dictionary's declared key type has a dynamic structure or a `Variant` at any level.
/// For `Variant` and `Dynamic` the divergence is the key conversion: `dictGet` casts the key to the
/// dictionary's key type (`IDictionary::convertKeyColumns`), and such a key carries NULL in a
/// discriminator instead of a `Nullable` wrapper, so the cast turns a NULL row into that type's default
/// and looks that key up, while `IN` and `=` treat the row as NULL. A `Nullable` key is unaffected:
/// there the cast propagates the NULL. A `JSON` key diverges either way: `convertKeyColumns` skips an
/// equal-typed probe, yet the key constant the rewrite folds in does not compare equal to that value read
/// from a column; a convertible probe is cast for `dictGet` while the emitted comparison keeps it uncast.
/// `Dynamic` and `JSON` always report a dynamic structure, a `Variant` over fixed alternatives does not.
/// A floating point key diverges as well: a dictionary lookup tells `-0.0` from `0.0` by the representation,
/// while `IN` matches them as equal (see `replaceNegativeZeros`).
/// So does a `Bool`: the lookup matches the stored byte, while `IN` over a `Bool` key treats every nonzero byte as `true`.
bool keyTypeBreaksInverseLookupEquivalence(const IDataType & key_type)
{
    if (key_type.hasDynamicStructure())
        return true;

    return anyInTypeTree(key_type, [](const IDataType & nested) { return isVariant(nested) || isFloat(nested) || isBoolLike(nested); });
}

/// Check whether `dictGet` accepts this key expression shape for the dictionary's key columns.
/// It mirrors what `dictGet` does with its third argument: the outer `Nullable` is stripped
/// (`columnGetNested`), a `Tuple` supplies one lookup column per element, and a non-tuple
/// expression is the bare form that only a single key column accepts. `IDictionary::convertKeyColumns`
/// then rejects any other shape - but it does so when the query executes, not when it is
/// analyzed, so a mismatched probe reaches this pass. Rewriting it would replace the
/// `TYPE_MISMATCH` (or `ILLEGAL_TYPE_OF_ARGUMENT`) that `dictGet` throws with a result, so the
/// caller skips the rewrite entirely and leaves such a query unoptimized.
bool keyExpressionMatchesDictionaryStructure(
    const QueryTreeNodePtr & key_expr_node, const DictionaryStructure & dict_structure)
{
    const DataTypePtr key_expr_type = removeNullable(key_expr_node->getResultType());
    const auto * key_expr_tuple_type = typeid_cast<const DataTypeTuple *>(key_expr_type.get());

    /// A simple-key dictionary takes the key value itself; `convertKeyColumns` cannot cast a
    /// `Tuple` to the key type. Complex keys accept the tuple form with one element per key
    /// column, and the bare form only when there is a single key column.
    if (!dict_structure.key)
        return !key_expr_tuple_type;

    if (key_expr_tuple_type)
        return key_expr_tuple_type->getElements().size() == dict_structure.key->size();

    return dict_structure.key->size() == 1;
}

/// A complex-key dictionary with a single key column accepts both the bare key expression
/// (`dictGet(..., k)`) and its one-element tuple wrapper (`dictGet(..., tuple(k))`). The
/// rewrites compare the key expression with bare key values: scalar constants produced by
/// `dictGetKeys` or a single-column `SELECT` from `dictionary(...)`. Unwrap the tuple,
/// otherwise the rewrite pits `Tuple(T)` against `T` and fails with `ILLEGAL_TYPE_OF_ARGUMENT`.
/// The tuple can also be `Nullable` (e.g. produced by `if(cond, tuple(k), NULL)`):
/// `tupleElement` propagates the `NULL` to the extracted element, and a `NULL` key behaves
/// the same on both sides of the rewrite (`dictGet` returns `NULL`, so the comparison is
/// `NULL`; `NULL IN (...)` is `NULL` as well).
/// Simple-key dictionaries are intentionally not affected: for them `dictGet` rejects the
/// tuple form even without this optimization.
void unwrapSingleColumnTupleKey(QueryTreeNodePtr & key_expr_node, const ContextPtr & context)
{
    const DataTypePtr key_expr_type = removeNullable(key_expr_node->getResultType());
    const auto * key_expr_tuple_type = typeid_cast<const DataTypeTuple *>(key_expr_type.get());
    if (!key_expr_tuple_type)
        return;

    chassert(key_expr_tuple_type->getElements().size() == 1);

    /// Unwrap a syntactic `tuple(k)` expression to `k`. `tuple` produces one element per argument
    /// and never returns `Nullable`, so a one-element tuple result means exactly one argument.
    if (const auto * key_expr_function = key_expr_node->as<FunctionNode>();
        key_expr_function && key_expr_function->getFunctionName() == "tuple")
    {
        chassert(key_expr_function->getArguments().getNodes().size() == 1);
        key_expr_node = key_expr_function->getArguments().getNodes().front();
        return;
    }

    /// Extract the element from other expressions with a possibly `Nullable` one-element tuple
    /// type, such as a column of type `Tuple(UUID)`.
    key_expr_node = createTupleElementFunction(context, key_expr_node, 1);
}

/// Comparing a value of `type` with values of `target_type` by `=` or `IN` over constants is the same as converting it
/// to `target_type` first (as `dictGet` and `dictGetKeys` do) only for the same type and for native integers that `target_type`
/// holds. Otherwise `IN` converts the constant to the value's type, and `=` pads a `FixedString` compared with a `String`.
bool canCompareWithoutCast(const DataTypePtr & type, const DataTypePtr & target_type)
{
    const DataTypePtr stripped_type = removeLowCardinalityAndNullable(type);
    const DataTypePtr stripped_target_type = removeLowCardinalityAndNullable(target_type);
    if (stripped_type->equals(*stripped_target_type))
        return true;
    if (!isNativeInteger(stripped_type) || !isNativeInteger(stripped_target_type))
        return false;
    const DataTypePtr supertype = tryGetLeastSupertype(DataTypes{stripped_type, stripped_target_type});
    return supertype && supertype->equals(*stripped_target_type);
}

/// The type of the key component a single-column complex key is compared with: the element type of
/// the (possibly `Nullable`) one-element tuple wrapper, which `unwrapSingleColumnTupleKey` extracts
/// once the rewrite is known to proceed, and the expression type otherwise. Computing it here lets
/// the caller decide on the rewrite before building the `tupleElement` node.
DataTypePtr singleColumnKeyProbeType(const QueryTreeNodePtr & key_expr_node)
{
    const DataTypePtr key_expr_type = removeNullable(key_expr_node->getResultType());
    if (const auto * key_expr_tuple_type = typeid_cast<const DataTypeTuple *>(key_expr_type.get()))
    {
        chassert(key_expr_tuple_type->getElements().size() == 1);
        return key_expr_tuple_type->getElements().front();
    }
    return key_expr_node->getResultType();
}

/// Check every key component against its dictionary column type. The expression must have a valid
/// key shape; for a single key column `key_expr_type` is the type of the (unwrapped) component.
bool canCompareKeysWithoutCasts(const DataTypePtr & key_expr_type, const NamesAndTypes & key_cols)
{
    if (key_cols.size() == 1)
        return canCompareWithoutCast(key_expr_type, key_cols.front().type);

    /// `keyExpressionMatchesDictionaryStructure` guarantees a tuple with one element per key column.
    const auto * key_expr_tuple_type = typeid_cast<const DataTypeTuple *>(removeNullable(key_expr_type).get());
    chassert(key_expr_tuple_type && key_expr_tuple_type->getElements().size() == key_cols.size());

    const DataTypes & key_expr_elements = key_expr_tuple_type->getElements();
    for (size_t i = 0; i < key_cols.size(); ++i)
    {
        if (!canCompareWithoutCast(key_expr_elements[i], key_cols[i].type))
            return false;
    }
    return true;
}

/// A simple key is looked up as `UInt64` whatever integer type it is declared with, so `dictGet`
/// converts a signed probe with `castColumnAccurate`: a negative value throws `CANNOT_CONVERT_TYPE`.
/// Mirror that conversion with `accurateCast` to `UInt64`, which for integer types is the same
/// conversion: no setting takes part in it, it prepares successfully for every integer pair, so
/// empty inputs and unselected branches behave as with the lookup, it is evaluated lazily under
/// short-circuit evaluation like `dictGet`, and every server version that runs this pass knows the
/// function, so the rewritten query can be shipped to remote servers.
///
/// A `Nullable` or `LowCardinality(Nullable)` probe is converted to `Nullable(UInt64)`, requested
/// explicitly so that `cast_keep_nullable` cannot change the result type. That matches the lookup:
/// `dictGet` receives a low-cardinality probe as a full column, strips the `Nullable`, converts the
/// nested values and yields `NULL` for the `NULL` rows, as the comparison with the converted
/// `Nullable` probe does. What a `NULL` row hides in the nested column, and whether it is looked
/// at, is an implementation detail of how the probe was produced and executed, on both sides.
///
/// Only the native signed integers are converted; the 128- and 256-bit ones and the non-integer
/// probes are left to the caller, which keeps the lookup for them.
///
/// Returns false when the probe is not a native signed integer expression.
bool convertSimpleKeyProbe(QueryTreeNodePtr & key_expr_node, const ContextPtr & context)
{
    const DataTypePtr & probe_type = key_expr_node->getResultType();
    if (!WhichDataType(removeLowCardinalityAndNullable(probe_type)).isNativeInt())
        return false;

    DataTypePtr lookup_type = make_intrusive<DataTypeUInt64>();
    if (isNullableOrLowCardinalityNullable(probe_type))
        lookup_type = makeNullable(lookup_type);

    auto lookup_type_node = std::make_shared<ConstantNode>(lookup_type->getName(), make_intrusive<DataTypeString>());
    key_expr_node = createResolvedFunction(context, "accurateCast", {key_expr_node, std::move(lookup_type_node)});
    return true;
}

/// Check whether equality with this key column value differs from a dictionary lookup, which matches
/// keys by their stored representation, as membership in a set does.
/// Equality with a null key column can produce `NULL` for a non-null probe, whereas a dictionary
/// lookup misses that key. The same holds for a null inside a `Tuple` value, but nulls inside `Array`
/// or `Map` values do not propagate through the container comparison, so `nulls_propagate` is reset
/// below them.
/// Equality compares floating-point values numerically: `NaN` equals nothing, although the lookup
/// finds a `NaN` key, and `0` equals `-0`, although the lookup tells them apart. `Array`, `Map` and
/// `Tuple` comparisons recurse into the same numeric comparison of their elements, so floating-point
/// values are checked at any nesting depth.
bool keyColumnDiffersUnderEquality(const Field & component, bool nulls_propagate)
{
    switch (component.getType())
    {
        case Field::Types::Null:
            return nulls_propagate;
        case Field::Types::Float64:
        {
            const Float64 value = component.safeGet<Float64>();
            return std::isnan(value) || value == 0;
        }
        case Field::Types::Tuple:
            return std::ranges::any_of(
                component.safeGet<Tuple>(),
                [nulls_propagate](const Field & element) { return keyColumnDiffersUnderEquality(element, nulls_propagate); });
        case Field::Types::Array:
            return std::ranges::any_of(
                component.safeGet<Array>(), [](const Field & element) { return keyColumnDiffersUnderEquality(element, false); });
        case Field::Types::Map:
            /// Each element of a `Map` field is a `(key, value)` tuple.
            return std::ranges::any_of(
                component.safeGet<Map>(), [](const Field & element) { return keyColumnDiffersUnderEquality(element, false); });
        default:
            return false;
    }
}

/// Each key returned by `dictGetKeys` is a key-column value or a tuple of key-column values.
bool keyDiffersUnderEquality(const Field & key)
{
    return keyColumnDiffersUnderEquality(key, true);
}

bool isRewriteSemanticallySafe(
    const DataTypePtr & dict_attr_type,
    const DataTypePtr & dictget_result_type,
    const Field & attr_null_value,
    const ConstantNode & const_arg_node,
    bool default_is_lhs,
    const String & attr_comparison_function_name,
    const ContextPtr & context)
{
    /// Same underlying type after stripping `Nullable` / `LowCardinality` needed. If attribute `n`
    /// is `UInt32`, `dictGetUInt16(..., 'n', id) = 42` throws because the underlying types differ (`UInt32` vs `UInt16`)
    const bool stripped_types_match
        = removeLowCardinalityAndNullable(dict_attr_type)->equals(*removeLowCardinalityAndNullable(dictget_result_type));
    if (!stripped_types_match)
        return false;

    /// `dictGet` and `IN` don't have the same stored-NULL attribute semantics.
    /// Example: if dictionary has `id = 1, name = NULL`, `dictGet(..., 1) = 'x'` gives
    /// `NULL`. The `IN` rewrite uses `WHERE name = 'x'`, so the row is filtered out and
    /// `1 IN (...)` gives `0`. This is visible in projection or `isNull(predicate)`.
    /// Skip optimization when the attribute can contain `NULL`, including
    /// `LowCardinality(Nullable(...))`.
    if (isNullableOrLowCardinalityNullable(dict_attr_type))
        return false;

    const DataTypePtr const_arg_type = const_arg_node.getResultType();
    const Field & const_arg_value = const_arg_node.getValue();

    auto default_column = ColumnWithTypeAndName(dict_attr_type->createColumnConst(1, attr_null_value), dict_attr_type, "default_value");
    auto const_arg_column = ColumnWithTypeAndName(const_arg_type->createColumnConst(1, const_arg_value), const_arg_type, "const_value");

    ColumnsWithTypeAndName comparison_arguments;
    if (default_is_lhs)
        comparison_arguments = {std::move(default_column), std::move(const_arg_column)};
    else
        comparison_arguments = {std::move(const_arg_column), std::move(default_column)};

    /// `dictGet` and `IN` don't have the same missing-key default semantics.
    /// e.g: `dictGet(..., id) = ''` vs `id IN (SELECT id FROM dictionary(...) WHERE name = '')`
    /// Example: if dictionary has one row `id = 1, name = 'x'`, data has `id = 2`, and
    /// attribute `DEFAULT` is `''`, `dictGet(..., 2)` returns `''`, so
    /// `dictGet(..., id) = ''` is true for `id = 2`. The `IN` rewrite scans only
    /// dictionary keys, so the subquery has no `id = 2` and `2 IN (...)` is false.
    ///
    /// One of the alternatives is to add `OR id NOT IN (SELECT id FROM dictionary(...))` when the
    /// predicate is true for `DEFAULT`, but it requires another set with all dictionary keys.
    /// This can be expensive to materialize, so skip optimization for such case.
    ///
    /// As a result, given the current rewrite, if `const <op> DEFAULT` is false, only then the
    /// transformation is semantically correct.
    Field comparison_result;
    try
    {
        auto function_resolver = FunctionFactory::instance().get(attr_comparison_function_name, context);
        auto comparison_function_base = function_resolver->build(comparison_arguments);
        auto comparison_result_column
            = comparison_function_base->execute(comparison_arguments, comparison_function_base->getResultType(), 1, /* dry_run = */ false);
        comparison_result = (*comparison_result_column)[0];
    }
    catch (const Exception &)
    {
        /// The constant fold runs during optimization and can throw for values that runtime
        /// would not evaluate. Example: `match('', '(')` throws `CANNOT_COMPILE_REGEXP`, but
        /// `id < 0 AND match(dictGetString(...), '(')` can skip the `match` branch due to
        /// short-circuit evaluation. If we throw here, the optimization breaks a query that
        /// works without it. Skip optimization for such case.
        return false;
    }

    if (comparison_result.isNull())
        return false;

    /// Check `const <op> DEFAULT` is false
    UInt64 comparison_result_uint = 0;
    return comparison_result.tryGet<UInt64>(comparison_result_uint) && comparison_result_uint == 0;
}

/// Whether `dictGetX(dict, attr, key) = const` can be rewritten as `key IN dictGetKeys(dict, attr, const)`.
/// The rewrite is only semantically equivalent under the conditions checked below.
bool canReplaceWithDictGetKeys(
    const String & attr_comparison_function_name,
    const String & dictget_function_name,
    const DataTypePtr & dict_attr_col_type,
    const DataTypePtr & dictget_return_type,
    const DataTypePtr & const_arg_type)
{
    /// `dictGetKeys` finds rows where the attribute equals the constant. Other operators
    /// (`<`, `like`, ...) ask for non-equality matches that `dictGetKeys` does not implement,
    /// so the rewrite would change the predicate semantics. Skip optimization for such case.
    if (attr_comparison_function_name != "equals")
        return false;

    /// The `dictGet`-family function must not perform an internal cast of the attribute that the
    /// rewrite would lose. For the generic `dictGet`, the return type is the attribute type by
    /// construction; for `dictGetX`, the return type must equal the attribute type.
    /// Example: attribute `d` is `Date` and the query uses `dictGetDateTime(..., 'd', id)`.
    /// `dictGetDateTime` casts the `Date` attribute to `DateTime` at runtime, so the comparison
    /// happens in `DateTime` space. Rewriting to `dictGetKeys` would drop that cast and compare
    /// in `Date` space instead, changing the predicate semantics. Skip optimization for such case.
    if (dictget_function_name != "dictGet" && !dict_attr_col_type->equals(*dictget_return_type))
        return false;

    /// `dictGetKeys` converts the constant into the attribute type, which turns every nonzero integer into `true`
    /// where the attribute has a `Bool`, while `=` compares such values as integers.
    if (!const_arg_type->equals(*dict_attr_col_type) && anyInTypeTree(*dict_attr_col_type, isBoolLike))
        return false;

    /// `=` compares both sides in a common type, while `dictGetKeys` converts the constant to the attribute type:
    /// e.g. a `DateTime` constant at noon would be truncated to a matching `Date`.
    return canCompareWithoutCast(const_arg_type, dict_attr_col_type);
}

class InverseDictionaryLookupVisitor : public InDepthQueryTreeVisitorWithContext<InverseDictionaryLookupVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<InverseDictionaryLookupVisitor>;

    static constexpr bool collects_group_by_key_readers = true;

    InverseDictionaryLookupVisitor(ContextPtr context, bool only_analyze_)
        : Base(std::move(context))
        , only_analyze(only_analyze_)
    {
    }

    bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr & child)
    {
        if (!query_scopes.empty() && parent.get() == query_scopes.back().query_node)
        {
            query_scopes.back().current_section = &child;
            query_scopes.back().current_section_is_shared.reset();
        }
        return true;
    }

    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (!query_scopes.empty() && node.get() == query_scopes.back().query_node)
            query_scopes.pop_back();
    }

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (node->as<QueryNode>())
        {
            query_scopes.push_back(QueryScope{.query_node = node.get()});
            return;
        }

        if (!getSettings()[Setting::optimize_inverse_dictionary_lookup] || !node->as<FunctionNode>())
            return;

        /// A node referenced from several places (an alias shared by `GROUP BY` and `ORDER BY`) is visited once per
        /// reference: rewrite it on the first visit only, and give every later reference the same result.
        if (auto it = rewritten_nodes.find(node); it != rewritten_nodes.end())
        {
            node = it->second;
            return;
        }

        QueryTreeNodePtr original_node = node;
        rewrite(node);
        rewritten_nodes.emplace(std::move(original_node), node);
    }

    void rewrite(QueryTreeNodePtr & node)
    {
        auto * node_function = node->as<FunctionNode>();

        if (!node_function)
            return;

        if (readsGroupByKey(node))
            return;

        const String & function_name = node_function->getFunctionName();
        /// `transform_null_in` renames user-written `in` / `notIn` to `nullIn` / `notNullIn` during resolution.
        /// `rewriteIn` requires a non-`Nullable` left-hand side and a constant without `NULL`, where both spellings agree.
        if (function_name == "in" || function_name == "notIn" || function_name == "nullIn" || function_name == "notNullIn")
        {
            rewriteIn(node, *node_function);
            return;
        }

        static std::unordered_set<String> allowed_comparison_functions = {
            "equals", "notEquals", "less", "lessOrEquals", "greater", "greaterOrEquals", "like", "notLike", "ilike", "notILike", "match"};

        const String attr_comparison_function_name = function_name;
        if (!allowed_comparison_functions.contains(attr_comparison_function_name))
            return;

        auto & arguments = node_function->getArguments().getNodes();
        if (arguments.size() != 2)
            return;

        enum class Side
        {
            LHS,
            RHS,
            NONE
        };

        Side dict_side = Side::NONE;
        DictGetFunctionInfo dictget_function_info;

        if (arguments[1]->as<ConstantNode>() && canLookThroughColumn(arguments[0]))
        {
            if (auto info_lhs = tryParseDictFunctionCall(arguments[0], getContext(), view_inspection_cache))
            {
                dict_side = Side::LHS;
                dictget_function_info = std::move(*info_lhs);
            }
        }

        if (dict_side == Side::NONE && arguments[0]->as<ConstantNode>() && canLookThroughColumn(arguments[1]))
        {
            if (auto info_rhs = tryParseDictFunctionCall(arguments[1], getContext(), view_inspection_cache))
            {
                dict_side = Side::RHS;
                dictget_function_info = std::move(*info_rhs);
            }
        }

        if (dict_side == Side::NONE)
            return;

        auto lookup = tryGetDictionaryLookup(dictget_function_info);
        if (!lookup)
            return;

        const DictionaryAttribute & attr = lookup->dict->getStructure().getAttribute(lookup->attr_col_name);
        DataTypePtr dict_attr_col_type = attr.type;

        const auto * const_arg_node = (dict_side == Side::LHS) ? arguments[1]->as<ConstantNode>() : arguments[0]->as<ConstantNode>();

        /// Skip rewrites that would change query behavior. Details are in the function.
        if (!isRewriteSemanticallySafe(
                dict_attr_col_type,
                dictget_function_info.return_type,
                attr.null_value,
                *const_arg_node,
                dict_side == Side::LHS,
                attr_comparison_function_name,
                getContext()))
            return;

        const String dictget_function_name = dictget_function_info.function_name;

        const bool can_replace_with_dictgetkeys = canReplaceWithDictGetKeys(
            attr_comparison_function_name,
            dictget_function_name,
            dict_attr_col_type,
            dictget_function_info.return_type,
            const_arg_node->getResultType());

        /// Preserve the original result type of the comparison node.
        /// For example, original "equals(...)" might have result type Nullable(UInt8),
        /// while "IN" might return UInt8.
        DataTypePtr original_result_type = node_function->getResultType();

        if (can_replace_with_dictgetkeys)
        {
            /// Build dictGetKeys('dict_name', 'attr_name', value_expr)
            auto dict_get_keys_fn = std::make_shared<FunctionNode>("dictGetKeys");
            auto & dict_get_keys_args = dict_get_keys_fn->getArguments().getNodes();

            /// The constants may belong to a cached view inspection tree shared by every comparison of the query: do not alias them.
            dict_get_keys_args.push_back(dictget_function_info.dict_name_node->clone());
            dict_get_keys_args.push_back(dictget_function_info.attr_col_name_node->clone());
            dict_get_keys_args.push_back(dict_side == Side::LHS ? arguments[1] : arguments[0]);

            QueryAnalyzer analyzer(false);
            QueryTreeNodePtr node_function_ptr = dict_get_keys_fn;
            analyzer.resolveConstantExpression(node_function_ptr, nullptr, getContext());

            /// `resolveConstantExpression` intentionally skips folding large constants
            /// (see `column->byteSize() < 1_MiB` in `src/Analyzer/Resolve/resolveFunction.cpp`).
            /// In that case `dictGetKeys` remains a `FunctionNode`; fall back to the IN-subquery
            /// path below instead of throwing.
            if (const auto * keys_constant = node_function_ptr->as<ConstantNode>())
            {
                const Field & keys_field = keys_constant->getValue();

                if (keys_field.getType() != Field::Types::Array)
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR, "dictGetKeys expected to return Array field. Actual type: {}", keys_field.getType());

                const auto & keys_array = keys_field.safeGet<Array>();
                const size_t keys_size = keys_array.size();

                /// No keys -> the predicate is always false. We can replace the entire comparison
                /// with the constant `0`, but only when the predicate's result type is not Nullable
                /// (`Nullable(UInt8)` or `LowCardinality(Nullable(UInt8))`). For Nullable predicates
                /// `dictGet` can produce `NULL` per row (e.g. when the key column is `Nullable` and
                /// the row's key is `NULL`, or when the attribute itself is `Nullable`), and
                /// `NULL = const` is `NULL`. Replacing such a row with `0` flips a NULL into a
                /// non-null `0` - observable via `isNull(predicate)`.
                /// `SELECT count() WHERE isNull(predicate)` returns `1` without the rewrite and
                /// `0` with it.
                ///
                /// Like any constant fold, this replaces the predicate without evaluating the
                /// key expression. Exceptions from that expression, such as an explicit user-supplied
                /// cast or the `UInt64` conversion this pass inserts for a signed simple-key probe,
                /// are therefore skipped together with the lookup.
                /// A key with an aggregate function or `arrayJoin` changes the row count, so it is kept by the membership below.
                if (keys_size == 0 && original_result_type && !isNullableOrLowCardinalityNullable(original_result_type)
                    && !hasAggregateFunctionNodes(node) && !hasFunctionNode(node, "arrayJoin"))
                {
                    auto zero_type = make_intrusive<DataTypeUInt8>();
                    auto zero_node = std::make_shared<ConstantNode>(Field(UInt8(0)), zero_type);
                    node = preserveResultType(zero_node, original_result_type);
                    return;
                }

                /// A single key can use equality unless equality matches different rows than the lookup.
                /// Keep membership for keys containing `NULL`, where equality would turn a false lookup
                /// predicate into `NULL` for non-null probes, and for floating-point `NaN` and zero keys.
                if (keys_size == 1 && !keyDiffersUnderEquality(keys_array.front()))
                {
                    const Field & single_key_field = keys_array.front();

                    const DataTypePtr & single_key_value_type
                        = assert_cast<const DataTypeArray &>(*keys_constant->getResultType()).getNestedType();

                    auto single_key_const = std::make_shared<ConstantNode>(single_key_field, single_key_value_type);

                    auto equals_node = std::make_shared<FunctionNode>("equals");
                    equals_node->markAsOperator();
                    equals_node->getArguments().getNodes() = {dictget_function_info.key_expr_node, single_key_const};
                    resolveOrdinaryFunctionNodeByName(*equals_node, "equals", getContext());

                    /// Final, also when the key is a `dictGet`: the node is visited again inside the cast or via a shared parent.
                    rewritten_nodes.emplace(equals_node, equals_node);
                    node = preserveResultType(equals_node, original_result_type);
                    return;
                }

                /// Multiple keys and the keys above use membership in the constant array of keys.
                /// `transform_null_in` renames the `in` family during resolution, which every pass runs after.
                const auto in_function_name = getInFunctionNameForPassCreatedNode(
                    "in", dictget_function_info.key_expr_node->getResultType(), getContext());
                if (!in_function_name)
                    return;

                /// keys_constant->getResultType() is Array(T) or Array(Tuple(...))
                auto keys_const_node = std::make_shared<ConstantNode>(keys_field, keys_constant->getResultType());

                auto in_function_node = std::make_shared<FunctionNode>(*in_function_name);
                in_function_node->markAsOperator();
                in_function_node->getArguments().getNodes() = {dictget_function_info.key_expr_node, keys_const_node};
                resolveOrdinaryFunctionNodeByName(*in_function_node, *in_function_name, getContext());

                /// Final for the same reason as `equals` above: `rewriteIn` would rewrite it again.
                rewritten_nodes.emplace(in_function_node, in_function_node);
                node = preserveResultType(in_function_node, original_result_type);
                return;
            }
        }

        if (!canBuildDictionarySubquery(*lookup->dict))
            return;

        auto attr_comparison_function_node = std::static_pointer_cast<FunctionNode>(node_function->clone());
        attr_comparison_function_node->markAsOperator();
        /// The clone copies `parenthesized` from `node_function`, but this is now a fresh comparison
        /// node placed inside a synthetic subquery's WHERE — it should not inherit the original
        /// parens.
        attr_comparison_function_node->setParenthesized(false);

        auto in_function_node = buildKeyInDictionarySubquery(
            *lookup,
            /* negate */ false,
            [&](const QueryTreeNodePtr & attr_col_node)
            {
                if (dict_side == Side::LHS)
                    attr_comparison_function_node->getArguments().getNodes() = {attr_col_node, arguments[1]};
                else
                    attr_comparison_function_node->getArguments().getNodes() = {arguments[0], attr_col_node};
                resolveOrdinaryFunctionNodeByName(*attr_comparison_function_node, attr_comparison_function_name, getContext());
                return attr_comparison_function_node;
            });

        if (!in_function_node)
            return;

        node = preserveResultType(std::move(in_function_node), original_result_type);
    }

private:
    /// The dictionary behind a `dictGet`-family call, with everything the `IN (SELECT ... FROM dictionary(...))` rewrite needs.
    struct DictionaryLookup
    {
        DictGetFunctionInfo dictget_function_info;
        String dict_name;
        std::shared_ptr<const IDictionary> dict;
        NamesAndTypes key_cols;
        String attr_col_name;
    };

    /// Returns the dictionary lookup if the dictionary of the `dictGet`-family call is suitable for the rewrite.
    std::optional<DictionaryLookup> tryGetDictionaryLookup(DictGetFunctionInfo & dictget_function_info)
    {
        if (keyTypeBreaksInverseLookupEquivalence(*dictget_function_info.key_expr_node->getResultType()))
            return std::nullopt;

        /// Type of the attribute and key columns are not present in the query. So, we have to fetch dictionary and get the column types.
        auto helper = FunctionDictHelper(getContext());
        String dict_name = dictget_function_info.dict_name_node->getValue().safeGet<String>();
        auto dict = helper.getDictionary(dict_name);
        if (!dict)
            return std::nullopt;

        const String dict_type_name = dict->getTypeName();

        if (!isInMemoryLayout(dict_type_name))
            return std::nullopt;


        NamesAndTypes key_cols;

        const auto & dict_structure = dict->getStructure();

        if (dict_structure.id)
        {
            /// `dict_structure.id->type` is the declared key type, but for simple-key dictionaries the effective lookup key type
            /// (and `dictionary()` table function schema) is always UInt64. Use `getKeyTypes().front()` to match that.
            ///
            /// This is important for distributed queries: we derive distributed set names from QueryTree hashes (see `PlannerContext::createSetKey()`),
            /// and QueryTree hashing includes resolved types (e.g. `ColumnNode::updateTreeHashImpl()` hashes the column type).
            /// For simple-key dictionaries, `dict_structure.id->type` is the declared type (can be Int64), but shards can re-resolve the key
            /// as UInt64. If we use the declared type here, initiator/shards can hash
            /// different trees -> different `__set_<hash>` names -> remote header mismatch ("Cannot find column ... __set_...").
            chassert(dict_structure.getKeyTypes().size() == 1);
            key_cols.emplace_back(dict_structure.id->name, dict_structure.getKeyTypes().front());
        }
        else if (dict_structure.key) /// composite key
        {
            key_cols.reserve(dict_structure.key->size());
            for (const auto & id : *dict_structure.key)
            {
                key_cols.emplace_back(id.name, id.type);
            }
        }
        else
        {
            return std::nullopt;
        }

        for (const auto & key_col : key_cols)
        {
            if (keyTypeBreaksInverseLookupEquivalence(*key_col.type))
                return std::nullopt;
        }

        /// For complex-key dictionaries, `dictGet` and `IN` don't have the same `NULL` key semantics.
        /// e.g: `dictGet(..., (k1, k2))` vs `(k1, k2) IN (SELECT k1, k2 FROM dictionary(...))`
        /// Example: if `k1` is `Nullable(UInt64)` and the dictionary has `(NULL, 'a')`,
        /// `dictGet(..., (k1, k2))` can match it, but `(NULL, 'a') IN (...)` is not a match
        /// with `transform_null_in = 0`.
        /// Single-key dictionaries are not affected. Example: if `id` is `Nullable(UInt64)`,
        /// `dictGet(..., id) = 'x'` gives `NULL` for `id = NULL`, and `id IN (...)` also gives
        /// `NULL` for `id = NULL`.
        if (dict_structure.key && hasNullableComponentInComplexKey(dictget_function_info.key_expr_node))
            return std::nullopt;

        String attr_col_name = dictget_function_info.attr_col_name_node->getValue().safeGet<String>();

        if (!dict_structure.hasAttribute(attr_col_name))
            return std::nullopt;

        /// A key expression whose shape `dictGet` would reject must not be rewritten: the
        /// rewrites can turn the error it throws into a result.
        if (!keyExpressionMatchesDictionaryStructure(dictget_function_info.key_expr_node, dict_structure))
            return std::nullopt;

        /// A complex-key dictionary with a single key column also accepts the `tuple`-wrapped call
        /// form. The rewrites compare against the bare key component, so the decision below is made
        /// on the component type, and the wrapper is removed only once the rewrite is known to proceed.
        const bool single_column_complex_key = dict_structure.key && key_cols.size() == 1;
        const DataTypePtr probe_type = single_column_complex_key
            ? singleColumnKeyProbeType(dictget_function_info.key_expr_node)
            : dictget_function_info.key_expr_node->getResultType();

        /// `dictGet` converts each key column with `castColumnAccurate`. Keep the lookup when a comparison
        /// would need an explicit cast, such as `String` to `UUID` or `Int16` to `UInt8`.
        /// Public `accurateCast` has different conversion settings and prepares conversions before execution,
        /// so it cannot preserve the lookup's behavior for empty inputs and skipped branches. Replacement
        /// expressions must also use functions understood by remote servers, which reanalyze generated SQL.
        /// Comparisons that only widen key values need no cast and keep the expression usable for indices.
        ///
        /// The one conversion that is mirrored is a signed probe of a simple key, whose lookup type is
        /// `UInt64` by construction (`key_cols` above): a dictionary declared with a signed key and probed
        /// with that very type is the common case, and skipping it would switch the optimization off for
        /// all such dictionaries (`03906_dict_case_distributed_predicate_pushdown` depends on it firing).
        /// `convertSimpleKeyProbe` explains why `accurateCast` is exact there. Like any other expression
        /// in the probe, the conversion is evaluated wherever the rewritten predicate is, and it is not
        /// evaluated where the predicate is replaced without looking at the probe: the zero-match
        /// constant fold in `enterImpl`, and `IN` over a set that turns out empty.
        ///
        /// This updates `dictget_function_info.key_expr_node`, so the caller must use it as the probe of the rewrite.
        if (!canCompareKeysWithoutCasts(probe_type, key_cols))
        {
            if (!dict_structure.id || !convertSimpleKeyProbe(dictget_function_info.key_expr_node, getContext()))
                return std::nullopt;
        }
        else if (single_column_complex_key)
        {
            unwrapSingleColumnTupleKey(dictget_function_info.key_expr_node, getContext());
        }

        return DictionaryLookup{
            .dictget_function_info = dictget_function_info,
            .dict_name = std::move(dict_name),
            .dict = std::move(dict),
            .key_cols = std::move(key_cols),
            .attr_col_name = std::move(attr_col_name),
        };
    }

    /// Rewrites `dictGetX(dict, attr, key) [NOT] IN (constants)`.
    ///
    /// For a key present in the dictionary, `dictGetX` returns the attribute value, so the predicate
    /// is `attr [NOT] IN (constants)`. For a missing key, `dictGetX` returns the attribute's `DEFAULT`,
    /// so the predicate is the same for all missing keys and known in advance. The rewrite scans only
    /// the dictionary keys, so it picks the form that gives the right answer for the missing keys too:
    ///
    ///     key IN (SELECT key FROM dictionary(dict) WHERE attr IN (constants))          -- IN,     DEFAULT not in the list
    ///     key NOT IN (SELECT key FROM dictionary(dict) WHERE attr NOT IN (constants))  -- IN,     DEFAULT in the list
    ///     key IN (SELECT key FROM dictionary(dict) WHERE attr NOT IN (constants))      -- NOT IN, DEFAULT in the list
    ///     key NOT IN (SELECT key FROM dictionary(dict) WHERE attr IN (constants))      -- NOT IN, DEFAULT not in the list
    void rewriteIn(QueryTreeNodePtr & node, FunctionNode & node_function)
    {
        const bool is_not_in = node_function.getFunctionName() == "notIn" || node_function.getFunctionName() == "notNullIn";

        auto & arguments = node_function.getArguments().getNodes();
        if (arguments.size() != 2)
            return;

        const auto * constants_node = arguments[1]->as<ConstantNode>();
        if (!constants_node || !canLookThroughColumn(arguments[0]))
            return;

        auto dictget_function_info = tryParseDictFunctionCall(arguments[0], getContext(), view_inspection_cache);
        if (!dictget_function_info)
            return;

        /// A `Nullable` result means a `Nullable` key, and `dictGetX` returns `NULL` for a `NULL` key.
        /// Whether `NULL [NOT] IN (...)` then gives `NULL` or `0` depends on the `in` function rather than
        /// on the dictionary. Skip optimization for such case.
        if (isNullableOrLowCardinalityNullable(dictget_function_info->return_type))
            return;

        auto lookup = tryGetDictionaryLookup(*dictget_function_info);
        if (!lookup)
            return;

        const DictionaryAttribute & attr = lookup->dict->getStructure().getAttribute(lookup->attr_col_name);

        /// Same conditions as for comparisons, see `isRewriteSemanticallySafe`.
        if (!removeLowCardinalityAndNullable(attr.type)->equals(*removeLowCardinalityAndNullable(dictget_function_info->return_type)))
            return;
        if (isNullableOrLowCardinalityNullable(attr.type))
            return;

        const auto default_in_list = isDefaultValueInConstantSet(attr.null_value, dictget_function_info->return_type, *constants_node);
        if (!default_in_list)
            return;

        if (!canBuildDictionarySubquery(*lookup->dict))
            return;

        const String attr_in_function_name = *default_in_list ? "notIn" : "in";
        auto in_function_node = buildKeyInDictionarySubquery(
            *lookup,
            /* negate */ *default_in_list != is_not_in,
            [&](const QueryTreeNodePtr & attr_col_node) -> QueryTreeNodePtr
            {
                const auto name = getInFunctionNameForPassCreatedNode(attr_in_function_name, attr_col_node->getResultType(), getContext());
                if (!name)
                    return nullptr;
                auto attr_in_function_node = std::make_shared<FunctionNode>(*name);
                attr_in_function_node->markAsOperator();
                attr_in_function_node->getArguments().getNodes() = {attr_col_node, arguments[1]};
                resolveOrdinaryFunctionNodeByName(*attr_in_function_node, *name, getContext());
                return attr_in_function_node;
            });

        if (!in_function_node)
            return;

        node = preserveResultType(std::move(in_function_node), node_function.getResultType());
    }

    /// Whether the `IN (SELECT ... FROM dictionary(...))` rewrite is allowed.
    bool canBuildDictionarySubquery(const IDictionary & dict)
    {
        /// The `IN (SELECT ... FROM dictionary(...))` rewrite conflicts with the Cascades distributed
        /// planner's own IN handling, so skip it in that case. The constant-fold rewrites stay enabled.
        if (getSettings()[Setting::make_distributed_plan] && getSettings()[Setting::enable_cascades_optimizer])
            return false;

        /// We build an `IN` set from the dictionary subquery, which respects `max_rows_in_set`,
        /// `max_bytes_in_set` and `set_overflow_mode`. With `set_overflow_mode = 'break'`, the set
        /// can be truncated and not contain all required elements, so the optimization can produce
        /// wrong results. Skip optimization for such case.
        if ((getSettings()[Setting::max_rows_in_set] != 0 || getSettings()[Setting::max_bytes_in_set] != 0)
            && getSettings()[Setting::set_overflow_mode] == OverflowMode::BREAK)
            return false;

        /// Only the `IN (SELECT ... FROM dictionary(...))` rewrite uses the `dictionary()`
        /// table function, which requires the `CREATE TEMPORARY TABLE` grant; if it is missing, skip
        /// the optimization to avoid `ACCESS_DENIED`. The constant-fold path (`key = const`,
        /// `key IN [..]`, or `0`) does not build a `dictionary()` subquery and only needs the normal
        /// dictionary access of `dictGetKeys`, so it is intentionally not gated by this grant.
        /// Checked only right before building the subquery: `getAccess` touches the access
        /// storage, and query analysis must not depend on it for queries that do not reach this path
        /// (in particular internal queries, which otherwise block whenever the replicated access
        /// storage is being refreshed).
        if (!isCreateTemporaryTableGranted())
            return false;

        /// Unlike `dictGet`, the `dictionary()` read is refused if a row policy restricts the user, maybe a remote connection user.
        return !dictionaryHasRowPolicy(dict);
    }

    /// Builds `key [NOT] IN (SELECT key_cols FROM dictionary(dict_name) WHERE <build_where(attr_col)>)`.
    /// Returns `nullptr` if the rewrite is not possible.
    QueryTreeNodePtr buildKeyInDictionarySubquery(
        const DictionaryLookup & lookup, bool negate, const std::function<QueryTreeNodePtr(const QueryTreeNodePtr &)> & build_where)
    {
        const auto & key_expr_node = lookup.dictget_function_info.key_expr_node;

        /// `transform_null_in` renames the `in` family during resolution, which every pass runs after.
        const auto in_function_name = getInFunctionNameForPassCreatedNode(negate ? "notIn" : "in", key_expr_node->getResultType(), getContext());
        if (!in_function_name)
            return nullptr;

        const auto & dict_structure = lookup.dict->getStructure();

        auto dict_table_function = std::make_shared<TableFunctionNode>("dictionary");
        /// The constant may belong to a cached view inspection tree shared by every comparison of the query: do not alias it.
        dict_table_function->getArguments().getNodes().push_back(lookup.dictget_function_info.dict_name_node->clone());

        auto dict_table_storage = std::make_shared<StorageDictionary>(
            StorageID(ITableFunction::getDatabaseName(), "dictionary"),
            lookup.dict_name,
            ColumnsDescription{StorageDictionary::getNamesAndTypes(dict_structure, /*validate_id_type*/ false)},
            String{},
            StorageDictionary::Location::Custom,
            getContext());

        dict_table_function->resolve({}, std::move(dict_table_storage), getContext(), {});

        NameAndTypePair attr_col{lookup.attr_col_name, dict_structure.getAttribute(lookup.attr_col_name).type};
        auto attr_col_node = std::make_shared<ColumnNode>(attr_col, dict_table_function);

        auto where_node = build_where(attr_col_node);
        if (!where_node)
            return nullptr;

        /// SELECT key_col FROM dictionary(dict_name) WHERE attr_name = const_value
        auto subquery_node = std::make_shared<QueryNode>(Context::createCopy(getContext()));
        subquery_node->setIsSubquery(true);
        subquery_node->getJoinTreeNode() = dict_table_function;
        subquery_node->getWhere() = std::move(where_node);

        for (const auto & key_col_node : lookup.key_cols)
        {
            subquery_node->getProjection().getNodes().push_back(std::make_shared<ColumnNode>(key_col_node, dict_table_function));
        }
        subquery_node->resolveProjectionColumns(lookup.key_cols);

        auto in_function_node = std::make_shared<FunctionNode>(*in_function_name);
        in_function_node->markAsOperator();
        QueryTreeNodePtr querytree_subquery_node = subquery_node;
        in_function_node->getArguments().getNodes() = {key_expr_node, querytree_subquery_node};
        resolveOrdinaryFunctionNodeByName(*in_function_node, *in_function_name, getContext());

        return in_function_node;
    }

    /// Whether the attribute `DEFAULT` is an element of the constant right-hand side of `IN`, converted to
    /// `lhs_type` in the same way as the set of `IN` itself. Returns `std::nullopt` if the constant contains `NULL`.
    std::optional<bool> isDefaultValueInConstantSet(const Field & default_value, const DataTypePtr & lhs_type, const ConstantNode & constants_node)
    {
        const Field constants = constants_node.getValue();
        auto is_null = [](const Field & element) { return element.isNull(); };
        if (constants.isNull()
            || (constants.getType() == Field::Types::Tuple && std::ranges::any_of(constants.safeGet<Tuple>(), is_null))
            || (constants.getType() == Field::Types::Array && std::ranges::any_of(constants.safeGet<Array>(), is_null)))
            return std::nullopt;

        const auto set_elements = getSetElementsForConstantValue(
            lhs_type,
            constants_node.getColumn(),
            constants_node.getResultType(),
            GetSetElementParams{
                .transform_null_in = false,
                .forbid_unknown_enum_values = getSettings()[Setting::validate_enum_literals_in_operators],
            });

        if (set_elements.size() != 1)
            return std::nullopt;

        /// Probe a `Set` built the same way as for `IN` itself rather than comparing values: the set
        /// compares keys by their binary representation, so e.g. `-0.0` and `+0.0` are different elements.
        const auto & elements = set_elements.front();
        auto set = std::make_shared<Set>(SizeLimits{}, /* max_elements_to_fill */ 0, /* transform_null_in */ false);
        set->setHeader({ColumnWithTypeAndName(elements.column->cloneEmpty(), elements.type, elements.name)});
        set->insertFromColumns({elements.column});
        set->finishInsert();

        auto default_column = elements.type->createColumnConst(1, convertFieldToType(default_value, *elements.type))->convertToFullColumnIfConst();
        auto result = set->execute({ColumnWithTypeAndName(default_column, elements.type, elements.name)}, /* negative */ false);
        return result->getBool(0);
    }

    QueryTreeNodePtr preserveResultType(QueryTreeNodePtr replacement_node, const DataTypePtr & original_result_type)
    {
        if (original_result_type && !replacement_node->getResultType()->equals(*original_result_type))
            return createCastFunction(std::move(replacement_node), original_result_type, getContext());
        return replacement_node;
    }

    struct QueryScope
    {
        const IQueryTreeNode * query_node = nullptr;
        /// The child of `query_node` that is being visited, e.g. its `WHERE` or projection: its place among the children,
        /// because the same node can be the whole of two sections (`WHERE c ... HAVING c`).
        const QueryTreeNodePtr * current_section = nullptr;
        /// Whether `current_section` shares a node with another section, see `isSharedWithOtherSections`. Computed when needed.
        std::optional<bool> current_section_is_shared = std::nullopt;
    };

    /// A comparison with a column of a view or a subquery is rewritten into a comparison with the key
    /// column of the same source. This is equivalent only where the key column is available and every
    /// row of the source column holds the result of its `dictGet`. So the rewrite is limited to `WHERE`
    /// and `PREWHERE` of the query that reads the source: after aggregation the key column is not
    /// available, and on the side of an outer join extended with defaults the source column holds the
    /// default value. A direct `dictGet` call is not restricted: its key expression is evaluated in place.
    [[nodiscard]] bool canLookThroughColumn(const QueryTreeNodePtr & node)
    {
        const auto * column_node = node->as<ColumnNode>();
        if (!column_node)
            return true;

        /// A query that is only analyzed does not read the source, see the constructor of `InverseDictionaryLookupPass`.
        if (only_analyze || query_scopes.empty())
            return false;

        auto & scope = query_scopes.back();
        const auto & query_node = scope.query_node->as<const QueryNode &>();
        if (!scope.current_section || (scope.current_section != &query_node.getWhere() && scope.current_section != &query_node.getPrewhere()))
            return false;

        auto column_source = column_node->getColumnSourceOrNull();
        if (!column_source)
            return false;

        /// Only a column of a subquery or a view is looked through, see `tryResolveColumnDefinition`.
        const auto * table_node = column_source->as<TableNode>();
        if (!column_source->as<QueryNode>() && !(table_node && typeid_cast<const StorageView *>(table_node->getStorage().get())))
            return false;

        std::unordered_set<const IQueryTreeNode *> row_preserving_table_expressions;
        collectRowPreservingTableExpressions(query_node.getJoinTreeNode(), row_preserving_table_expressions);
        if (!row_preserving_table_expressions.contains(column_source.get()))
            return false;

        /// The rewrite replaces a node of the section in place. If the node is shared with another section,
        /// the rewrite applies there too, where it is not valid: after aggregation the key column is not available.
        if (!scope.current_section_is_shared)
            scope.current_section_is_shared = isSharedWithOtherSections(query_node, scope.current_section);
        return !*scope.current_section_is_shared;
    }

    const bool only_analyze;
    std::vector<QueryScope> query_scopes;

    bool isCreateTemporaryTableGranted()
    {
        if (!create_temporary_table_granted.has_value())
            create_temporary_table_granted = getContext()->getAccess()->isGranted(AccessType::CREATE_TEMPORARY_TABLE);
        return *create_temporary_table_granted;
    }

    bool dictionaryHasRowPolicy(const IDictionary & dict)
    {
        try
        {
            return getContext()->getRowPolicyFilter(
                dict.getDatabaseOrNoDatabaseTag(), dict.getDictionaryID().getTableName(), RowPolicyFilterType::SELECT_FILTER) != nullptr;
        }
        catch (const Exception & e)
        {
            /// For example `throw_on_unmatched_row_policies` refuses a user none of the dictionary's row policies is for.
            if (e.code() == ErrorCodes::ACCESS_DENIED)
                return true;
            throw;
        }
    }

    std::optional<bool> create_temporary_table_granted;

    /// Scoped to this visitor instance, i.e. one outer query: see tryResolveViewInnerQueryForInspection.
    ViewInspectionCache view_inspection_cache;
    std::unordered_map<QueryTreeNodePtr, QueryTreeNodePtr> rewritten_nodes;
};

}

void InverseDictionaryLookupPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    InverseDictionaryLookupVisitor visitor(std::move(context), only_analyze);
    visitor.visit(query_tree_node);
}

}
