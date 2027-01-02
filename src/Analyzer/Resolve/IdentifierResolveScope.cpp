#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/Resolve/IdentifierResolveScope.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/Resolve/CaseInsensitiveResolution.h>
#include <Common/SipHash.h>
#include <Core/Settings.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Interpreters/Context.h>

#include <functional>

namespace DB
{
namespace Setting
{
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsBool group_by_use_nulls;
    extern const SettingsBool group_by_use_nulls_with_totals;
    extern const SettingsBool join_use_nulls;
    extern const SettingsBool use_query_condition_cache;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// A CTE keeps the context of the scope that defines it, shared by all its references,
/// so a reference below a value-changing `SETTINGS` clause gets a copy with that clause's mark.
void inheritSettingsDifferFromEnclosingScope(ContextMutablePtr & context, const IdentifierResolveScope * parent_scope)
{
    if (!parent_scope || !parent_scope->context || !parent_scope->context->settingsDifferFromEnclosingScope()
        || context->settingsDifferFromEnclosingScope())
        return;

    context = Context::createCopy(context);
    context->setSettingsDifferFromEnclosingScope(true);
}

/// A CTE keeps the context of the query that defines it, also where a scope with other settings references it.
void disableQueryConditionCacheIfParentScopeDiffers(Context & node_context, const IdentifierResolveScope * parent_scope)
{
    if (!parent_scope || !parent_scope->context)
        return;

    const auto & parent_settings = parent_scope->context->getSettingsRef();
    disableQueryConditionCacheIfSaltChanged(
        node_context, queryConditionCacheSettingsSalt(parent_settings), parent_settings[Setting::use_query_condition_cache]);
}

}

IdentifierResolveScope::IdentifierResolveScope(QueryTreeNodePtr scope_node_, IdentifierResolveScope * parent_scope_)
    : scope_node(std::move(scope_node_))
    , parent_scope(parent_scope_)
{
    if (parent_scope)
    {
        subquery_depth = parent_scope->subquery_depth;
        context = parent_scope->context;
        projection_mask_map = parent_scope->projection_mask_map;
        global_with_aliases = parent_scope->global_with_aliases;
        resolving_join_on_expression = parent_scope->resolving_join_on_expression;
        allow_compound_table_identifier_qualification = parent_scope->allow_compound_table_identifier_qualification;

        if (parent_scope->identifier_resolve_cache_force_disabled)
            disableIdentifierCachePermanently();
        else if (!parent_scope->identifier_resolve_cache_enabled)
            disableIdentifierCache();
    }
    else
        projection_mask_map = std::make_shared<std::map<IQueryTreeNode::Hash, size_t>>();

    if (auto * union_node = scope_node->as<UnionNode>())
    {
        if (parent_scope && parent_scope->context)
            union_node->getMutableContext()->setDistributed(parent_scope->context->isDistributed());
        if (!allow_compound_table_identifier_qualification)
            union_node->getMutableContext()->setAllowCompoundTableIdentifierQualification(false);
        inheritSettingsDifferFromEnclosingScope(union_node->getMutableContext(), parent_scope);
        disableQueryConditionCacheIfParentScopeDiffers(*union_node->getMutableContext(), parent_scope);

        context = union_node->getContext();
    }
    else if (auto * query_node = scope_node->as<QueryNode>())
    {
        if (parent_scope && parent_scope->context)
            query_node->getMutableContext()->setDistributed(parent_scope->context->isDistributed());
        if (!allow_compound_table_identifier_qualification)
            query_node->getMutableContext()->setAllowCompoundTableIdentifierQualification(false);
        inheritSettingsDifferFromEnclosingScope(query_node->getMutableContext(), parent_scope);
        disableQueryConditionCacheIfParentScopeDiffers(*query_node->getMutableContext(), parent_scope);

        context = query_node->getContext();
        /// WITH TOTALS keys are reported as NULL in the totals row, so they must be
        /// resolved as Nullable here too (kept in sync with the planner-side gate).
        group_by_use_nulls = context->getSettingsRef()[Setting::group_by_use_nulls]
            && (query_node->isGroupByWithGroupingSets() || query_node->isGroupByWithRollup() || query_node->isGroupByWithCube()
                || (query_node->isGroupByWithTotals() && context->getSettingsRef()[Setting::group_by_use_nulls_with_totals]));
    }

    if (context)
        join_use_nulls = context->getSettingsRef()[Setting::join_use_nulls];
    else if (parent_scope)
        join_use_nulls = parent_scope->join_use_nulls;
}

bool IdentifierResolveScope::isCaseInsensitiveSyntaxEnabled() const
{
    /// One predicate over the context, the same the builder used to lower-case the tree.
    return context->getSettingsRef()[Setting::enable_case_insensitive_syntax];
}

[[maybe_unused]] const IdentifierResolveScope * IdentifierResolveScope::getNearestQueryScope() const
{
    const IdentifierResolveScope * scope_to_check = this;
    while (scope_to_check != nullptr)
    {
        if (scope_to_check->scope_node->getNodeType() == QueryTreeNodeType::QUERY)
            break;

        scope_to_check = scope_to_check->parent_scope;
    }

    return scope_to_check;
}

IdentifierResolveScope * IdentifierResolveScope::getNearestQueryScope()
{
    IdentifierResolveScope * scope_to_check = this;
    while (scope_to_check != nullptr)
    {
        if (scope_to_check->scope_node->getNodeType() == QueryTreeNodeType::QUERY)
            break;

        scope_to_check = scope_to_check->parent_scope;
    }

    return scope_to_check;
}

bool IdentifierResolveScope::isResolvingAsofJoinExpression() const
{
    const auto * nearest_join_query_scope = joins_count > 0 ? getNearestQueryScope() : nullptr;
    const auto * query_node = nearest_join_query_scope ? nearest_join_query_scope->scope_node->as<QueryNode>() : nullptr;
    const auto * join_node = query_node ? query_node->getJoinTreeNode()->as<JoinNode>() : nullptr;
    return join_node && join_node->getStrictness() == JoinStrictness::Asof
        && expressions_in_resolve_process_stack.has(join_node->getJoinExpression().get());
}

AnalysisTableExpressionData & IdentifierResolveScope::getTableExpressionDataOrThrow(const TableExpressionNodePtr & table_expression_node)
{
    auto it = table_expression_node_to_data.find(table_expression_node);
    if (it == table_expression_node_to_data.end())
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Table expression {} data must be initialized. In scope {}",
            table_expression_node->formatASTForErrorMessage(),
            scope_node->formatASTForErrorMessage());
    }

    return it->second;
}

const AnalysisTableExpressionData & IdentifierResolveScope::getTableExpressionDataOrThrow(const TableExpressionNodePtr & table_expression_node) const
{
    auto it = table_expression_node_to_data.find(table_expression_node);
    if (it == table_expression_node_to_data.end())
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Table expression {} data must be initialized. In scope {}",
            table_expression_node->formatASTForErrorMessage(),
            scope_node->formatASTForErrorMessage());
    }

    return it->second;
}

void IdentifierResolveScope::pushExpressionNode(const QueryTreeNodePtr & node)
{
    expressions_in_resolve_process_stack.push(node);
}

void IdentifierResolveScope::popExpressionNode()
{
    expressions_in_resolve_process_stack.pop();
}

bool IdentifierResolveScope::hasFunctionAlias(const std::string & name) const
{
    for (const auto * current_scope = this; current_scope; current_scope = current_scope->parent_scope)
    {
        if (current_scope->aliases.alias_name_to_lambda_node.contains(name)
            || current_scope->global_with_aliases.alias_name_to_lambda_node.contains(name))
            return true;
    }

    return false;
}

namespace
{

/// Whether the subtree contains a QUERY or UNION node. Constant source expressions
/// are not checked: they are not part of getChildren, so no query tree pass can
/// reach or mutate them, and sharing them between clones is safe.
bool subtreeContainsQueryOrUnion(const QueryTreeNodePtr & root)
{
    std::vector<const IQueryTreeNode *> nodes_to_process;
    nodes_to_process.push_back(root.get());

    while (!nodes_to_process.empty())
    {
        const auto * node = nodes_to_process.back();
        nodes_to_process.pop_back();

        auto node_type = node->getNodeType();
        if (node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION)
            return true;

        for (const auto & child : node->getChildren())
            if (child)
                nodes_to_process.push_back(child.get());
    }

    return false;
}

/// Whether the subtree contains any node for which `is_key` is true.
bool subtreeContainsAnyNode(const QueryTreeNodePtr & root, const std::function<bool(const QueryTreeNodePtr &)> & is_key)
{
    std::vector<QueryTreeNodePtr> nodes_to_process;
    nodes_to_process.push_back(root);

    while (!nodes_to_process.empty())
    {
        auto node = nodes_to_process.back();
        nodes_to_process.pop_back();

        if (is_key(node))
            return true;

        for (const auto & child : node->getChildren())
            if (child)
                nodes_to_process.push_back(child);
    }

    return false;
}

}

bool IdentifierResolveScope::canCacheIdentifier(
    const IdentifierLookup & lookup,
    const IdentifierResolveContext & resolve_context) const
{
    if (!identifier_resolve_cache_enabled)
        return false;

    /// Do not cache table expression lookups. A resolved table expression (table, CTE)
    /// must stay a per-use-site instance — later stages assign unique aliases and
    /// rewrite each instance independently — and re-resolution is the established
    /// path for repeated references.
    if (lookup.isTableExpressionLookup())
        return false;

    /// A dynamic path is read as the query spells it, and the key of the cache is lower-cased.
    if (lookup.identifier.isCompound() && isCaseInsensitiveSyntaxEnabled() && CaseInsensitiveResolution::isSpelledDifferently(lookup))
        return false;

    /// Cannot use cache when the resolve context differs from the default — a cached
    /// result from a permissive lookup must not be reused in a stricter context that
    /// disables CTE, database catalog, niladic function, or other resolution paths.
    if (!resolve_context.isDefaultContext())
        return false;

    /// Cannot use cache when there is an expression being resolved that has the
    /// same alias as the identifier we're looking up. Caching in this situation
    /// would cause transitive aliases to resolve incorrectly.
    /// Example: SELECT (id + 2) AS id, id AS b FROM test_table;
    /// Here, `id` inside `(id + 2)` resolves to test_table.id, but `id` in `id AS b`
    /// should resolve to the alias `(id + 2)`. Caching the first result would break the second.
    /// Match on the first identifier component, mirroring alias binding in
    /// tryResolveIdentifierFromAliases: a compound lookup like `value.a` binds to an
    /// in-flight alias named `value`, so it must be excluded from the cache as well.
    if (expressions_in_resolve_process_stack.hasExpressionWithAlias(lookup.identifier.front()))
        return false;

    return true;
}

IdentifierResolveScope::HiddenExpressionArgumentsInScopes IdentifierResolveScope::getHiddenExpressionArgumentsInScopes() const
{
    HiddenExpressionArgumentsInScopes result;
    for (const auto * scope = this; scope; scope = scope->parent_scope)
        if (!scope->hidden_expression_arguments.empty())
            result.emplace_back(scope, scope->hidden_expression_arguments);
    return result;
}

std::optional<IdentifierResolveResult> IdentifierResolveScope::findCachedIdentifier(
    const IdentifierLookup & lookup,
    const IdentifierResolveContext & resolve_context)
{
    if (!canCacheIdentifier(lookup, resolve_context))
        return {};

    auto it = identifier_resolve_cache.find(lookup);
    if (it == identifier_resolve_cache.end())
        return {};

    const auto & entry = it->second;
    if (entry.hidden_expression_arguments != getHiddenExpressionArgumentsInScopes())
        return {};

    /// There are 2 kinds of expressions:
    /// 1. Does not contain any subquery -- it is safe to return by reference
    /// 2. Contains subqueries -- it is required to make a deep copy because
    ///    distributed queries may fail.
    /// It could be simplified once StorageDistributed and Parallel Replicas
    /// stop using AST to send task to the shards.
    if (!entry.needs_clone_on_retrieval)
        return entry.result;

    IdentifierResolveResult result = entry.result;
    result.resolved_identifier = entry.result.resolved_identifier->clone();

    /// Mirror the registration done for the original resolution in
    /// tryResolveIdentifierFromAliases: inner aliases of every embedded copy must
    /// be removed at the end of resolveQuery. Otherwise the same alias would be
    /// defined in several subtrees of the formatted AST, and re-analysis of the
    /// dispatched query on a remote replica would fail with
    /// MULTIPLE_EXPRESSIONS_FOR_ALIAS (see issue #74324 for the PREWHERE variant).
    /// Table expression lookups never reach this point — they are rejected
    /// by canCacheIdentifier.
    aliases.node_to_remove_aliases.push_back(result.resolved_identifier);

    return result;
}

namespace
{

/** A hash of the parts of the node that `IQueryTreeNode::isEqual` compares, so that equal nodes have equal hashes.
  * Unlike the tree hash, it does not include the types of the columns and the functions, and it does not go into the columns
  * and the subqueries, so it is computed in the time proportional to the size of the expression, regardless of the sources
  * of its columns.
  */
UInt64 getNullableGroupByKeyShallowHash(const IQueryTreeNode & root)
{
    SipHash hash_state;
    std::vector<const IQueryTreeNode *> nodes_to_process{&root};
    while (!nodes_to_process.empty())
    {
        const auto * node = nodes_to_process.back();
        nodes_to_process.pop_back();

        if (!node)
        {
            hash_state.update(static_cast<UInt8>(0));
            continue;
        }

        auto node_type = node->getNodeType();
        hash_state.update(static_cast<UInt8>(node_type) + 1);

        if (const auto * column_node = node->as<ColumnNode>())
        {
            const auto & column_name = column_node->getColumnName();
            hash_state.update(column_name.size());
            hash_state.update(column_name);
            continue;
        }

        if (const auto * function_node = node->as<FunctionNode>())
        {
            const auto & function_name = function_node->getFunctionName();
            hash_state.update(function_name.size());
            hash_state.update(function_name);
        }
        else if (const auto * constant_node = node->as<ConstantNode>())
        {
            /// The same as `ConstantNode::updateTreeHashImpl`, so `max(t.k + 2)` is distinguished from `GROUP BY t.k + 1`.
            constant_node->getColumn()->updateHashFast(hash_state);
            constant_node->getResultType()->updateHash(hash_state);
            continue;
        }
        else if (node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION
            || node_type == QueryTreeNodeType::TABLE || node_type == QueryTreeNodeType::TABLE_FUNCTION)
        {
            continue;
        }

        const auto & children = node->getChildren();
        hash_state.update(children.size());
        for (const auto & child : children)
            nodes_to_process.push_back(child.get());
    }

    return hash_state.get64();
}

}

void IdentifierResolveScope::addNullableGroupByKey(QueryTreeNodePtr key_shape, const QueryTreeNodePtr & key)
{
    auto shallow_hash = getNullableGroupByKeyShallowHash(*key_shape);
    if (nullable_group_by_keys.emplace(key_shape, key).second)
        nullable_group_by_keys_by_shallow_hash[shallow_hash].emplace_back(std::move(key_shape), key);
}

const QueryTreeNodePtr * IdentifierResolveScope::findNullableGroupByKey(const QueryTreeNodePtr & node) const
{
    if (nullable_group_by_keys.empty())
        return nullptr;

    auto it = nullable_group_by_keys_by_shallow_hash.find(getNullableGroupByKeyShallowHash(*node));
    if (it == nullable_group_by_keys_by_shallow_hash.end())
        return nullptr;

    for (const auto & [key_shape, key] : it->second)
        if (node->isEqualLocal(*key_shape, {.compare_aliases = false}))
            return &key;

    return nullptr;
}

void IdentifierResolveScope::tryCacheIdentifier(
    const IdentifierLookup & lookup,
    const IdentifierResolveResult & result,
    const IdentifierResolveContext & resolve_context)
{
    if (!canCacheIdentifier(lookup, resolve_context))
        return;

    /// The name of a niladic function is taken as the query spells it, and the key of the cache is lower-cased.
    if (result.resolve_place == IdentifierResolvePlace::NILADIC_FUNCTION
        && isCaseInsensitiveSyntaxEnabled() && CaseInsensitiveResolution::isSpelledDifferently(lookup))
        return;

    /// Don't cache a result whose subtree contains a `nullable_group_by_keys` node.
    /// With `group_by_use_nulls` the type of a key depends on the resolution context:
    /// base type inside aggregate function arguments, nullable outside. The use-site
    /// conversion at the end of `resolveExpressionNode` only adjusts the top-level
    /// node, so a key embedded deeper in a cached tree (e.g. `k` inside `k + 1 AS a`)
    /// would keep whichever nullability the first resolution baked in and corrupt
    /// later use sites in the opposite context.
    if (!nullable_group_by_keys.empty() && subtreeContainsAnyNode(result.resolved_identifier,
            [this](const QueryTreeNodePtr & node) { return findNullableGroupByKey(node) != nullptr; }))
        return;

    const bool needs_clone_on_retrieval = subtreeContainsQueryOrUnion(result.resolved_identifier);

    /// A list is expanded with the projection names registered for that very node, which a copy does not have.
    if (needs_clone_on_retrieval && result.resolved_identifier->getNodeType() == QueryTreeNodeType::LIST)
        return;

    identifier_resolve_cache[lookup] = IdentifierResolveCacheEntry{
        .result = result,
        .hidden_expression_arguments = getHiddenExpressionArgumentsInScopes(),
        .needs_clone_on_retrieval = needs_clone_on_retrieval};
}

namespace
{

void dump_mapping(WriteBuffer & buffer, const String & mapping_name, const std::unordered_map<std::string, QueryTreeNodePtr> & mapping)
{
    if (mapping.empty())
        return;

    buffer << mapping_name << " table size: " << mapping.size() << '\n';
    for (const auto & [alias_name, node] : mapping)
        buffer << " { '" << alias_name << "' : " << node->formatASTForErrorMessage() << " }\n";
}

void dump_list(WriteBuffer & buffer, const String & list_name, const std::ranges::viewable_range auto & list)
{
    if (list.empty())
        return;

    buffer << list_name << " table size: " << list.size() << '\n';
    for (const auto & node : list)
        buffer << " { '" << node->getAlias() << "' : " << node->formatASTForErrorMessage() << " }\n";
}

}

/// Dump identifier resolve scope
[[maybe_unused]] void IdentifierResolveScope::dump(WriteBuffer & buffer) const
{
    buffer << "Scope node " << scope_node->formatConvertedASTForErrorMessage() << '\n';

    buffer << "Identifier lookup to resolve state " << identifier_in_lookup_process.size() << '\n';
    for (const auto & [identifier, state] : identifier_in_lookup_process)
    {
        buffer << " { '" << identifier.dump() << "' : ";
        buffer << state.count;
        buffer << " }\n";
    }

    dump_mapping(buffer, "Expression argument name to node", expression_argument_name_to_node);
    dump_mapping(buffer, "Alias name to expression node", aliases.alias_name_to_expression_node);
    dump_mapping(buffer, "Alias name to function node", aliases.alias_name_to_lambda_node);
    dump_mapping(buffer, "Alias name to table expression node", aliases.alias_name_to_table_expression_node);
    if (!cte_name_to_query_node.empty())
    {
        buffer << "CTE name to query node table size: " << cte_name_to_query_node.size() << '\n';
        for (const auto & [cte_name, cte_nodes] : cte_name_to_query_node)
            for (const auto & cte_node : cte_nodes)
                buffer << " { '" << cte_name << "' : " << cte_node->formatASTForErrorMessage() << " }\n";
    }
    dump_mapping(buffer, "WINDOW name to window node", window_name_to_window_node);

    dump_list(buffer, "Nodes with duplicated aliases size ", aliases.nodes_with_duplicated_aliases);
    dump_list(buffer, "Nodes to remove aliases ", aliases.node_to_remove_aliases);

    expressions_in_resolve_process_stack.dump(buffer);

    if (!table_expressions_in_resolve_process.empty())
    {
        buffer << "Table expressions in resolve process size " << table_expressions_in_resolve_process.size() << '\n';
        for (const auto & node : table_expressions_in_resolve_process)
            buffer << " { " << node->formatASTForErrorMessage() << " }\n";
    }

    buffer << "Table expression node to data: " << table_expression_node_to_data.size() << '\n';
    for (const auto & [table_expression_node, table_expression_data] : table_expression_node_to_data)
        buffer << " { " << table_expression_node->formatASTForErrorMessage() << " data:\n  " << table_expression_data.dump() << " }\n";

    dump_list(buffer, "Registered table expression nodes", registered_table_expression_nodes);

    buffer << "Subquery depth " << subquery_depth << '\n';
}

[[maybe_unused]] String IdentifierResolveScope::dump() const
{
    WriteBufferFromOwnString buffer;
    dump(buffer);

    return buffer.str();
}
}
