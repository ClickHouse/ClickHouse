#include <Analyzer/inlineMaterializedCTEIfNeeded.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/Combinators/AggregateFunctionCombinatorFactory.h>
#include <AggregateFunctions/Combinators/IAggregateFunctionCombinator.h>

#include <algorithm>
#include <boost/algorithm/string/trim.hpp>
#include <unordered_map>
#include <unordered_set>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/InterpolateNode.h>
#include <Analyzer/traverseQueryTree.h>
#include <Analyzer/Utils.h>

#include <Common/SipHash.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/MaterializedCTE.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Storages/IStorage.h>
#include <Storages/StorageDistributed.h>
#include <Storages/StorageMerge.h>
#include <Storages/StorageView.h>
#include <TableFunctions/ITableFunction.h>
#include <TableFunctions/TableFunctionFactory.h>

namespace DB
{

namespace
{

using ReusedMaterializedCTEs = std::unordered_set<MaterializedCTEPtr>;

struct MergeKey
{
    std::string cte_name;
    IQueryTreeNode::Hash subquery_hash;

    bool operator==(const MergeKey &) const = default;
};

struct MergeKeyHash
{
    size_t operator()(const MergeKey & key) const
    {
        SipHash hash;
        hash.update(key.cte_name);
        hash.update(key.subquery_hash.low64);
        hash.update(key.subquery_hash.high64);
        return hash.get64();
    }
};

using MaterializedCTEUseCount = std::unordered_map<MaterializedCTEPtr, size_t>;

bool isMatchingStorageReadThroughImpl(
    const IStorage & storage,
    const ContextPtr & context,
    const std::function<bool(const IStorage &)> & storage_predicate,
    const std::function<bool(const IAST &)> & ast_predicate,
    size_t depth)
{
    if (storage_predicate(storage))
        return true;

    /// A view cannot read itself, so the depth is bounded by the nesting of views and `Merge` tables
    /// (unless `Merge` tables read each other); the limit only protects the stack.
    constexpr size_t max_depth = 64;
    if (depth >= max_depth)
        return true;

    if (const auto * merge = typeid_cast<const StorageMerge *>(&storage))
    {
        return merge->hasChildTable([&](const StoragePtr & table)
        {
            return isMatchingStorageReadThroughImpl(*table, context, storage_predicate, ast_predicate, depth + 1);
        });
    }

    if (const auto * distributed = typeid_cast<const StorageDistributed *>(&storage))
    {
        /// What the shards read cannot be inspected here. Assume that they have the same tables as this server, as usual
        /// in a cluster: follow the local table with the name of the remote table. A table function read on the shards
        /// or a remote table that does not exist locally counts as a match.
        if (distributed->getRemoteTableFunction())
            return true;

        auto storage_id = context->tryResolveStorageID(StorageID(distributed->getRemoteDatabaseName(), distributed->getRemoteTableName()));
        if (!storage_id)
            return true;

        auto local_table = DatabaseCatalog::instance().tryGetTable(storage_id, context);
        if (!local_table)
            return true;

        return isMatchingStorageReadThroughImpl(*local_table, context, storage_predicate, ast_predicate, depth + 1);
    }

    const auto * view = typeid_cast<const StorageView *>(&storage);
    if (!view)
    {
        /// Other storages reading other tables, e.g. `Alias`: follow the tables they read. If they are not known
        /// (e.g. `Buffer`), what is read cannot be inspected, so it counts as a match.
        if (!storage.readsFromOtherTables())
            return false;

        auto underlying_storages = storage.getUnderlyingStorages();
        if (underlying_storages.empty())
            return true;

        return std::ranges::any_of(underlying_storages, [&](const StoragePtr & table)
        {
            return isMatchingStorageReadThroughImpl(*table, context, storage_predicate, ast_predicate, depth + 1);
        });
    }

    const auto metadata_snapshot = view->getInMemoryMetadataPtr(context, false);
    const auto inner_query = metadata_snapshot->getSelectQuery().inner_query;
    if (!inner_query)
        return false;

    const auto & table_function_factory = TableFunctionFactory::instance();
    std::vector<const IAST *> asts_to_visit{inner_query.get()};
    UnorderedSetWithMemoryTracking<String> visited_udfs;
    /// Keeps the bodies alive while they are visited, if the functions are dropped concurrently.
    VectorWithMemoryTracking<ASTPtr> udf_bodies;
    while (!asts_to_visit.empty())
    {
        const auto * ast = asts_to_visit.back();
        asts_to_visit.pop_back();

        if (ast_predicate(*ast))
            return true;

        /// The body of a SQL user-defined function is substituted into the query of the view when it is analyzed.
        /// Each body is visited at most once, so that a cycle among them cannot make this loop forever.
        if (const auto * function = ast->as<ASTFunction>())
            if (auto udf_body = UserDefinedSQLFunctionFactory::instance().tryGet(function->name);
                udf_body && visited_udfs.insert(function->name).second)
            {
                asts_to_visit.push_back(udf_body.get());
                udf_bodies.push_back(std::move(udf_body));
            }

        if (const auto * table_identifier = ast->as<ASTTableIdentifier>())
        {
            auto storage_id = context->tryResolveStorageID(table_identifier->getTableId());
            if (storage_id)
                if (auto nested_storage = DatabaseCatalog::instance().tryGetTable(storage_id, context))
                    if (isMatchingStorageReadThroughImpl(*nested_storage, context, storage_predicate, ast_predicate, depth + 1))
                        return true;
        }
        else if (const auto * table_expression = ast->as<ASTTableExpression>(); table_expression && table_expression->table_function)
        {
            /// The query of the table function `view` is visited as a child of its AST.
            const auto & name = table_expression->table_function->as<ASTFunction &>().name;
            if (name != "view" && name != "viewIfPermitted")
            {
                auto table_function = table_function_factory.tryGet(name, context);
                if (!table_function || table_function->isClusterFunction()
                    || name == "merge" || name == "remote" || name == "remoteSecure" || name == "cluster"
                    || name == "clusterAllReplicas" || name == "loop")
                    return true;
            }
        }

        for (const auto & child : ast->children)
            asts_to_visit.push_back(child.get());
    }

    return false;
}

/// Whether the result of the subquery can be different each time it is calculated in one query, e.g. it uses `rand`,
/// also in the query of a view that it reads.
bool hasNonDeterministicFunctions(const QueryTreeNodePtr & subquery, const ContextPtr & context)
{
    const auto & function_factory = FunctionFactory::instance();
    const auto & table_function_factory = TableFunctionFactory::instance();
    const auto & aggregate_function_factory = AggregateFunctionFactory::instance();
    const auto & combinator_factory = AggregateFunctionCombinatorFactory::instance();
    /// Whether an aggregate function is deterministic depends on its parameters (`groupArraySample` is
    /// deterministic only with an explicit seed), which cannot be resolved from the AST, so it is assumed not to be.
    auto is_non_deterministic_aggregate_function_name = [&](String name)
    {
        while (auto combinator = combinator_factory.tryFindSuffix(name))
            name.resize(name.size() - combinator->getName().size());
        return name == "groupArraySample";
    };

    auto is_non_deterministic_ast = [&](const IAST & ast)
    {
        const auto * function = ast.as<ASTFunction>();
        if (!function)
            return false;

        /// `arrayReduce('groupArraySample(10)', ...)` names an aggregate function in its first argument: only the built
        /// function knows it, its overload resolver reports it to be deterministic. If the name is not a literal string,
        /// the function is assumed to be non-deterministic.
        const String canonical_name = function_factory.getCanonicalNameIfAny(function->name);
        if (canonical_name == "arrayReduce" || canonical_name == "arrayReduceInRanges" || canonical_name == "initializeAggregation")
        {
            const auto * arguments = function->arguments ? function->arguments->as<ASTExpressionList>() : nullptr;
            const auto * name_literal = arguments && !arguments->children.empty() ? arguments->children.front()->as<ASTLiteral>() : nullptr;
            if (!name_literal || name_literal->value.getType() != Field::Types::String)
                return true;

            String aggregate_function_name = name_literal->value.safeGet<String>();
            if (auto parameters_pos = aggregate_function_name.find('('); parameters_pos != String::npos)
                aggregate_function_name.resize(parameters_pos);
            boost::algorithm::trim(aggregate_function_name);
            return is_non_deterministic_aggregate_function_name(aggregate_function_name);
        }

        if (auto resolver = function_factory.tryGet(function->name, context))
            return !resolver->isDeterministicInScopeOfQuery();

        if (auto table_function = table_function_factory.tryGet(function->name, context))
            return !table_function->isDeterministicInScopeOfQuery();

        if (aggregate_function_factory.isAggregateFunctionName(function->name))
            return is_non_deterministic_aggregate_function_name(function->name);

        return false;
    };

    bool result = false;
    traverseQueryTree(subquery, Everything{}, [&](const QueryTreeNodePtr & node)
    {
        if (result)
            return;

        StoragePtr storage;
        if (const auto * function_node = node->as<FunctionNode>())
        {
            if (auto function = function_node->getFunction())
                result = !function->isDeterministicInScopeOfQuery();
            /// E.g. `groupArraySample` without a seed. It is also used for aggregate functions over a window.
            else if (auto aggregate_function = function_node->getAggregateFunction())
                result = !aggregate_function->isDeterministic();
        }
        else if (const auto * table_function_node = node->as<TableFunctionNode>())
        {
            /// E.g. `generateRandom`.
            const auto & table_function = table_function_node->getTableFunction();
            result = table_function && !table_function->isDeterministicInScopeOfQuery();
            storage = table_function_node->getStorage();
        }
        else if (const auto * table_node = node->as<TableNode>())
        {
            storage = table_node->getStorage();
        }

        /// What a remote table computes on the shards cannot be inspected here: a local table with the same name
        /// does not establish it, so the result of a remote table is assumed to be non-deterministic.
        if (!result && storage)
            result = isMatchingStorageReadThrough(
                *storage, context, [](const IStorage & nested_storage) { return nested_storage.isRemote(); }, is_non_deterministic_ast);
    });
    return result;
}

/// A `MATERIALIZED` CTE referenced from multiple `UNION` branches is duplicated: `ApplyWithGlobalVisitor`
/// clones `WITH` definitions into each branch's AST, so the analyzer creates one `TableNode` +
/// one `MaterializedCTE` (fresh random `temporary_table_name`) per branch. This pass merges such
/// duplicates back into a single canonical `MaterializedCTE` (keyed by CTE name + subquery hash),
/// so that the second stage below can correctly detect reuse and materialize the CTE only once.
///
/// Single post-order pass over the whole tree. Returns the per-`MaterializedCTEPtr` use-count map;
/// an empty map means no materialized CTEs are present (driver fast-exits).
MaterializedCTEUseCount mergeDuplicateMaterializedCTEs(const QueryTreeNodePtr & node, const ContextPtr & context)
{
    /// Quirk: `UnionNode::updateTreeHashImpl`/`isEqualImpl` ignore `CompareOptions` entirely and
    /// always hash/compare `is_cte`, `cte_name`, `is_materialized`; `QueryNode::updateTreeHashImpl`
    /// hashes `is_materialized` unconditionally too (see `src/Analyzer/UnionNode.cpp`). Harmless
    /// here: the hash and `isEqual` below stay consistent with each other, and merge candidates are
    /// clones of the same `WITH` definition, so they already share those flags.
    constexpr auto compare_options = IQueryTreeNode::CompareOptions{.compare_aliases = true, .ignore_cte = true};

    std::unordered_map<MergeKey, std::vector<TableNode *>, MergeKeyHash> canonical_ctes;  /// vector defends hash collisions
    MaterializedCTEUseCount use_count;

    traverseQueryTree(node, Everything{}, NoOp{},
    /// Act on LEAVE: nested materialized CTE TableNodes inside the subquery are already
    /// merged, so temporary table names inside the subquery are canonical and its hash
    /// is stable across UNION-branch clones.
    [&](const QueryTreeNodePtr & current_node)
    {
        auto * table_node = current_node->as<TableNode>();
        if (!table_node || !table_node->getMaterializedCTE())
            return;

        /// Non-definition-bearing occurrences (no subquery child) merely inherited their
        /// `MaterializedCTE` from an already-materialized `StorageMemory` looked up by ordinary
        /// table resolution (see `TableNode`'s `extractCTE`) -- e.g. a nested re-resolve of a
        /// shard-local plan for a `Distributed` table, where the CTE's temporary table name was
        /// already substituted in place of the original CTE reference. Such occurrences are not
        /// CTE reference sites: they must not count towards reuse detection or be considered as
        /// merge candidates/canonicals, or an already-registered external table would be
        /// re-registered and throw `TABLE_ALREADY_EXISTS`.
        if (!table_node->isMaterializedCTE())
            return;

        const auto & subquery = table_node->getMaterializedCTESubquery();

        /// Equal automatically materialized CTEs can come from different definitions, e.g. a CTE shadowed by a CTE
        /// with the same name and body in a subquery. Each of them is calculated separately when inlined, so a CTE
        /// with a non-deterministic result is merged only with the references to the same definition.
        const auto & declaration = table_node->getMaterializedCTE()->declaration;
        const bool is_non_deterministic = hasNonDeterministicFunctions(subquery, context);

        MergeKey key{table_node->getMaterializedCTE()->cte_name, subquery->getTreeHash(compare_options)};

        auto & candidates = canonical_ctes[key];
        TableNode * canonical = nullptr;
        for (auto * candidate : candidates)
        {
            /// A candidate qualifies only if the subqueries are structurally equal AND the
            /// canonical's storage schema matches this node's projection. A schema mismatch
            /// (should be impossible past the isEqual gate) must not throw here - the node
            /// simply stays a separate materialization.
            /// The tree of a subquery does not include the settings inherited from the context, while its result
            /// can depend on them (e.g. `additional_table_filters` is applied while planning), so only the CTEs
            /// created in contexts with the same settings are merged.
            if (is_non_deterministic
                && (table_node->getMaterializedCTE()->is_automatic || candidate->getMaterializedCTE()->is_automatic)
                && candidate->getMaterializedCTE()->declaration != declaration)
                continue;

            if (subquery->isEqual(*candidate->getMaterializedCTESubquery(), compare_options)
                && table_node->getMaterializedCTE()->settings_changes == candidate->getMaterializedCTE()->settings_changes
                && verifyMaterializedCTESubqueryMatchesStorage(
                    subquery,
                    candidate->getMaterializedCTE()->storage,
                    context,
                    candidate->getMaterializedCTE()->cte_name,
                    node /*scope_node, used only in the throwing path*/,
                    false /*throw_on_mismatch*/))
            {
                canonical = candidate;
                break;
            }
        }

        if (!canonical)
            candidates.push_back(table_node);                      /// first encountered = canonical (deterministic)
        else if (canonical->getMaterializedCTE() != table_node->getMaterializedCTE())
        {
            /// An automatically materialized CTE that cannot be materialized at one reference is inlined at all of them.
            if (table_node->getMaterializedCTE()->must_inline)
                canonical->getMaterializedCTE()->must_inline = true;
            table_node->adoptMaterializedCTE(canonical->getMaterializedCTE(), context);
        }
        /// same pointer already (in-branch repeat) -> merge is a no-op

        /// Count AFTER adoption so in-branch shared-pointer repeats and cross-branch
        /// merged repeats both accumulate on the canonical pointer.
        ++use_count[table_node->getMaterializedCTE()];
    });

    return use_count;
}

/// Do not descend into nested queries.
struct ExceptSubqueries
{
    bool operator()(const QueryTreeNodePtr &, const QueryTreeNodePtr & child) const
    {
        auto child_type = child->getNodeType();
        return child_type != QueryTreeNodeType::QUERY && child_type != QueryTreeNodeType::UNION;
    }
};

NamesAndTypes getSubqueryProjectionColumns(const QueryTreeNodePtr & subquery)
{
    if (const auto * query_node = subquery->as<QueryNode>())
        return query_node->getProjectionColumns();
    return subquery->as<UnionNode &>().computeProjectionColumns();
}

/// Whether a filter by the projection column `column_index` of the resolved subquery of a CTE can be pushed down
/// below its aggregation or `DISTINCT`: the column is a key of `GROUP BY` or a column of `SELECT DISTINCT`,
/// and nothing between the aggregation and the result of the subquery depends on the other rows.
bool canPushFilterIntoSubquery(const QueryTreeNodePtr & subquery, size_t column_index)
{
    if (const auto * union_node = subquery->as<UnionNode>())
    {
        for (const auto & query : union_node->getQueries().getNodes())
            if (canPushFilterIntoSubquery(query, column_index))
                return true;
        return false;
    }

    const auto * query_node = subquery->as<QueryNode>();
    if (!query_node)
        return false;

    if (query_node->hasLimit() || query_node->hasOffset() || query_node->hasLimitBy()
        || query_node->hasLimitAfter() || query_node->hasLimitUntil()
        || query_node->isGroupByWithRollup() || query_node->isGroupByWithCube() || query_node->isGroupByWithGroupingSets()
        || query_node->hasWindow())
        return false;

    const auto & projection_nodes = query_node->getProjection().getNodes();
    if (column_index >= projection_nodes.size())
        return false;

    bool has_aggregate_function = false;
    bool has_window_function = false;
    auto find_functions = [&](const QueryTreeNodePtr & node)
    {
        if (const auto * function_node = node->as<FunctionNode>())
        {
            has_aggregate_function |= function_node->isAggregationCall();
            has_window_function |= function_node->isWindowCall();
        }
    };

    traverseQueryTree(query_node->getProjectionNode(), ExceptSubqueries{}, find_functions);
    if (query_node->hasHaving())
        traverseQueryTree(query_node->getHaving(), ExceptSubqueries{}, find_functions);

    if (has_window_function)
        return false;

    if (query_node->hasOrderBy())
    {
        for (const auto & sort_node : query_node->getOrderBy().getNodes())
            if (sort_node->as<SortNode &>().withFill())
                return false;
    }

    if (query_node->hasGroupBy())
    {
        for (const auto & key : query_node->getGroupBy().getNodes())
            if (key->isEqualLocal(*projection_nodes[column_index], {.compare_aliases = false}))
                return true;
        return false;
    }

    return query_node->isDistinct() && !has_aggregate_function;
}

/// Calls `func` for `node` and its descendants, except subqueries and the arguments of short-circuit functions
/// (e.g. the branches of `if`, the arguments of `and`) that may be evaluated lazily, i.e. only for some rows.
/// All arguments of a function with commutative arguments (`and`, `or`) are skipped, as it may evaluate any of them lazily.
template <typename Func>
void forEachEagerlyEvaluatedNode(const QueryTreeNodePtr & node, Func && func)
{
    VectorWithMemoryTracking<QueryTreeNodePtr> nodes_to_process = {node};
    while (!nodes_to_process.empty())
    {
        auto current_node = std::move(nodes_to_process.back());
        nodes_to_process.pop_back();
        func(current_node);

        if (const auto * function_node = current_node->as<FunctionNode>(); function_node && function_node->isOrdinaryCall())
        {
            const auto & arguments = function_node->getArguments().getNodes();
            IFunctionBase::ShortCircuitSettings short_circuit_settings;
            if (auto function = function_node->getFunction(); function && function->isShortCircuit(short_circuit_settings, arguments.size()))
            {
                if (!short_circuit_settings.arguments_are_commutative)
                {
                    for (size_t argument_index = 0; argument_index < arguments.size(); ++argument_index)
                        if (short_circuit_settings.arguments_with_disabled_lazy_execution.contains(argument_index))
                            nodes_to_process.push_back(arguments[argument_index]);
                }
                continue;
            }
        }

        for (const auto & child : current_node->getChildren())
        {
            if (!child)
                continue;
            auto child_type = child->getNodeType();
            if (child_type != QueryTreeNodeType::QUERY && child_type != QueryTreeNodeType::UNION)
                nodes_to_process.push_back(child);
        }
    }
}

/// Whether the projection column `column_index` of the resolved subquery of a CTE is not calculated when the subquery
/// is inlined and no reference uses the column. A key of the aggregation or a column of `SELECT DISTINCT` determines
/// the rows of the subquery, so it is calculated anyway, e.g. for `SELECT count() FROM cte`.
bool canPruneColumnOfSubquery(const QueryTreeNodePtr & subquery, size_t column_index, const VectorWithMemoryTracking<bool> & is_column_used)
{
    if (const auto * union_node = subquery->as<UnionNode>())
    {
        if (union_node->getUnionMode() != SelectUnionMode::UNION_ALL)
            return false;

        for (const auto & query : union_node->getQueries().getNodes())
            if (canPruneColumnOfSubquery(query, column_index, is_column_used))
                return true;
        return false;
    }

    const auto * query_node = subquery->as<QueryNode>();
    if (!query_node)
        return false;

    /// `DISTINCT` uses all columns. `RemoveUnusedProjectionColumnsPass` does not prune them either.
    if (query_node->isDistinct())
        return false;

    const auto & projection_nodes = query_node->getProjection().getNodes();
    if (column_index >= projection_nodes.size())
        return false;

    const auto & column = projection_nodes[column_index];

    /// `RemoveUnusedProjectionColumnsPass` prunes an unused column also with `ROLLUP`, `CUBE`, `GROUPING SETS`,
    /// `WITH FILL` and `INTERPOLATE`, so they do not prevent pruning here. A key of the aggregation is calculated anyway,
    /// including a key of any of the grouping sets.
    if (query_node->hasGroupBy())
    {
        bool is_key = false;
        auto find_key = [&](const QueryTreeNodePtr & key)
        {
            if (!is_key && key->isEqualLocal(*column, {.compare_aliases = false}))
                is_key = true;
        };

        for (const auto & key_or_grouping_set : query_node->getGroupBy().getNodes())
        {
            if (query_node->isGroupByWithGroupingSets())
            {
                for (const auto & key : key_or_grouping_set->as<ListNode &>().getNodes())
                    find_key(key);
            }
            else
                find_key(key_or_grouping_set);
        }

        if (is_key)
            return false;
    }

    /// The column is calculated anyway if other clauses of the subquery or other used columns use its expression
    /// (a reference to an alias is resolved to that expression), e.g. `ORDER BY` of this column.
    /// The other clauses, e.g. `ORDER BY` of another column, do not need it. Other columns that no reference uses
    /// are pruned as well, so they do not count, e.g. two unused columns with the same expression.
    /// An occurrence in a branch of a short-circuit function does not count either, e.g. `if(number = 0, 7, unused)`:
    /// the branch is evaluated only for some rows, while a materialized CTE would calculate the column for all rows.
    bool is_used_elsewhere = false;
    auto find_column = [&](const QueryTreeNodePtr & clause)
    {
        forEachEagerlyEvaluatedNode(clause, [&](const QueryTreeNodePtr & node)
        {
            if (!is_used_elsewhere && node.get() != column.get() && node->isEqualLocal(*column, {.compare_aliases = false}))
                is_used_elsewhere = true;
        });
    };

    for (size_t other_index = 0; other_index < projection_nodes.size(); ++other_index)
        if (other_index != column_index && other_index < is_column_used.size() && is_column_used[other_index])
            find_column(projection_nodes[other_index]);
    if (query_node->hasOrderBy())
        find_column(query_node->getOrderByNode());
    if (query_node->hasLimitBy())
        find_column(query_node->getLimitByNode());
    if (query_node->hasHaving())
        find_column(query_node->getHaving());
    if (query_node->hasQualify())
        find_column(query_node->getQualify());
    /// `INTERPOLATE` does not count: its expressions are evaluated only for the rows generated by `WITH FILL`,
    /// not for the rows of the subquery, e.g. `INTERPOLATE (v AS unused)` of a used column `v`.
    return !is_used_elsewhere;
}

/// Whether the function of `function_node`, evaluated after the aggregation of a subquery, cannot throw an exception
/// and is cheap, so it does not matter for how many rows of the aggregation result it is evaluated.
/// The random number generators ignore their arguments, which are checked separately. Arithmetic is allowed only
/// of native numbers. A comparison is allowed only of two native numbers, two strings or two dates of the same type:
/// others may convert or rescale their arguments (e.g. a `String` with a number, or `Decimal` values), which can throw.
bool isNonThrowingFunctionAfterAggregation(const FunctionNode & function_node)
{
    static const std::unordered_set<std::string_view> logical_functions
        = {"and", "or", "not", "xor", "if", "multiIf", "isNull", "isNotNull", "tuple", "grouping", "rand", "rand32", "rand64", "generateUUIDv4"};
    static const std::unordered_set<std::string_view> arithmetic_functions
        = {"plus", "minus", "multiply", "divide", "negate", "abs"};
    static const std::unordered_set<std::string_view> comparison_functions
        = {"equals", "notEquals", "less", "greater", "lessOrEquals", "greaterOrEquals"};

    if (!function_node.isOrdinaryCall())
        return false;

    const auto & function_name = function_node.getFunctionName();
    if (logical_functions.contains(function_name))
        return true;

    auto get_type = [](const QueryTreeNodePtr & argument) { return removeNullable(removeLowCardinality(argument->getResultType())); };
    const auto & arguments = function_node.getArguments().getNodes();

    /// Of native numbers, they wrap around on overflow, and `divide` returns a floating-point number.
    if (arithmetic_functions.contains(function_name))
        return !arguments.empty()
            && std::ranges::all_of(arguments, [&](const QueryTreeNodePtr & argument) { return isNativeNumber(get_type(argument)); })
            && isNativeNumber(removeNullable(function_node.getResultType()));

    if (!comparison_functions.contains(function_name) || arguments.size() != 2)
        return false;

    auto lhs = get_type(arguments[0]);
    auto rhs = get_type(arguments[1]);
    if (isNativeNumber(lhs) && isNativeNumber(rhs))
        return true;
    if (isStringOrFixedString(lhs) && isStringOrFixedString(rhs))
        return true;
    return (isDate(lhs) || isDate32(lhs) || isDateTime(lhs)) && lhs->equals(*rhs);
}

/// Whether the resolved subquery of a CTE evaluates an expression after its aggregation that can throw an exception
/// or is not cheap: anything but the keys of the aggregation, aggregate functions, columns, constants and the functions
/// allowed by `isNonThrowingFunctionAfterAggregation` of them, in the projection, `HAVING`, `ORDER BY`, `LIMIT BY`
/// and `QUALIFY`. An inlined reference evaluates such an expression only for the rows of the aggregation result
/// it reads: a reference can read only a prefix of them (e.g. with `LIMIT`) or filter them (the filter is pushed down
/// into the subquery), while a materialized CTE evaluates it for all rows, and it can throw for the rows that the query
/// discards, e.g. `intDiv(1, 1 - number)` over `GROUP BY number` read with `LIMIT 1`. The arguments of the aggregate
/// functions and the keys are evaluated for all input rows before the aggregation anyway.
bool evaluatesExpressionsAfterAggregation(const QueryTreeNodePtr & subquery)
{
    if (const auto * union_node = subquery->as<UnionNode>())
    {
        for (const auto & query : union_node->getQueries().getNodes())
            if (evaluatesExpressionsAfterAggregation(query))
                return true;
        return false;
    }

    const auto * query_node = subquery->as<QueryNode>();
    if (!query_node)
        return true;

    VectorWithMemoryTracking<QueryTreeNodePtr> keys;
    if (query_node->hasGroupBy())
    {
        for (const auto & key_or_grouping_set : query_node->getGroupBy().getNodes())
        {
            if (query_node->isGroupByWithGroupingSets())
            {
                for (const auto & key : key_or_grouping_set->as<ListNode &>().getNodes())
                    keys.push_back(key);
            }
            else
                keys.push_back(key_or_grouping_set);
        }
    }

    VectorWithMemoryTracking<QueryTreeNodePtr> nodes_to_process = {query_node->getProjectionNode()};
    if (query_node->hasHaving())
        nodes_to_process.push_back(query_node->getHaving());
    if (query_node->hasOrderBy())
        nodes_to_process.push_back(query_node->getOrderByNode());
    if (query_node->hasLimitBy())
        nodes_to_process.push_back(query_node->getLimitByNode());
    if (query_node->hasQualify())
        nodes_to_process.push_back(query_node->getQualify());

    while (!nodes_to_process.empty())
    {
        auto node = std::move(nodes_to_process.back());
        nodes_to_process.pop_back();

        auto node_type = node->getNodeType();
        if (node_type == QueryTreeNodeType::CONSTANT || node_type == QueryTreeNodeType::COLUMN)
            continue;

        if (std::ranges::any_of(keys, [&](const QueryTreeNodePtr & key) { return key->isEqualLocal(*node, {.compare_aliases = false}); }))
            continue;

        if (node_type == QueryTreeNodeType::LIST || node_type == QueryTreeNodeType::SORT)
        {
            for (const auto & child : node->getChildren())
                if (child)
                    nodes_to_process.push_back(child);
            continue;
        }

        const auto * function_node = node->as<FunctionNode>();
        if (!function_node)
            return true;

        if (function_node->isAggregationCall())
            continue;

        if (!isNonThrowingFunctionAfterAggregation(*function_node))
            return true;

        for (const auto & argument : function_node->getArguments().getNodes())
            nodes_to_process.push_back(argument);
    }

    return false;
}

/// An automatically materialized CTE (see the setting `enable_automatic_cte_materialization`) must not make the query
/// do more work than inlining it at each reference. It is inlined at all references when:
/// - a reference is filtered by a column that is a key of the aggregation of the CTE: the filter is pushed down
///   into an inlined subquery, below the aggregation, and can use the indexes of the tables, while a materialized CTE
///   is calculated for all keys;
/// - a column of the CTE is not used by any reference and it is not needed to calculate the rows of the CTE
///   (see `canPruneColumnOfSubquery`): it is not calculated in an inlined subquery, while a materialized CTE
///   calculates all of its columns;
/// - the CTE evaluates an expression after its aggregation that can throw an exception or is not cheap
///   (see `evaluatesExpressionsAfterAggregation`): an inlined reference evaluates it only for the rows it reads,
///   while a materialized CTE evaluates it for all rows;
/// - a reference is inside a query that reads a remote table (e.g. `Distributed`), directly, from a subquery in `FROM`
///   or through a view or a `Merge` table, including its subqueries:
///   that query is sent to the shards, where an inlined subquery (e.g. of `IN` or of a local `JOIN`) is calculated
///   from the tables of each shard, while a materialized CTE is calculated once on the initiator and sent to the shards.
void inlineUnsuitableAutomaticMaterializedCTEs(const QueryTreeNodePtr & node, const MaterializedCTEUseCount & use_count, const ContextPtr & context)
{
    auto is_candidate = [](const MaterializedCTEPtr & materialized_cte)
    {
        return materialized_cte->is_automatic && !materialized_cte->must_inline && materialized_cte->isStorageInitialized();
    };

    if (std::ranges::none_of(use_count, [&](const auto & entry) { return is_candidate(entry.first); }))
        return;

    /// With parallel replicas, the query reading a local table may be sent to the replicas when the plan is built,
    /// after the CTE was replaced by a temporary table here. The replicas analyze it again, and the identifiers
    /// of the sets and columns do not match the header of the initiator: `NOT_FOUND_COLUMN_IN_BLOCK`,
    /// see https://github.com/ClickHouse/ClickHouse/issues/120179. So automatic materialization is not used then.
    /// A nested query can enable parallel replicas with its own `SETTINGS` clause; this is checked for every query below.
    auto may_use_parallel_replicas = [](const ContextPtr & query_context)
    {
        return query_context && (query_context->mayUseTaskBasedParallelReplicas() || query_context->canUseParallelReplicasCustomKey());
    };

    if (may_use_parallel_replicas(context))
    {
        for (const auto & [materialized_cte, _] : use_count)
            if (materialized_cte->is_automatic)
                materialized_cte->must_inline = true;
        return;
    }

    /// The reference to an automatically materialized CTE that is the source of the column, if any.
    auto get_referenced_cte = [](const ColumnNode & column_node) -> const TableNode *
    {
        auto column_source = column_node.getColumnSourceOrNull();
        const auto * table_node = column_source ? column_source->as<TableNode>() : nullptr;
        if (table_node && table_node->isMaterializedCTE() && table_node->getMaterializedCTE()->is_automatic)
            return table_node;
        return nullptr;
    };

    auto check_filter = [&](const QueryTreeNodePtr & filter)
    {
        traverseQueryTree(filter, ExceptSubqueries{}, [&](const QueryTreeNodePtr & filter_node)
        {
            const auto * column_node = filter_node->as<ColumnNode>();
            const auto * table_node = column_node ? get_referenced_cte(*column_node) : nullptr;
            if (!table_node || table_node->getMaterializedCTE()->must_inline)
                return;

            const auto & subquery = table_node->getMaterializedCTESubquery();
            const auto projection_columns = getSubqueryProjectionColumns(subquery);

            for (size_t column_index = 0; column_index < projection_columns.size(); ++column_index)
            {
                if (projection_columns[column_index].name == column_node->getColumnName())
                {
                    if (canPushFilterIntoSubquery(subquery, column_index))
                        table_node->getMaterializedCTE()->must_inline = true;
                    break;
                }
            }
        });
    };

    /// Also a remote table read through a view, e.g. `SELECT ... FROM view(SELECT * FROM remote(...)) WHERE x IN (...)`.
    auto is_remote_table_expression = [&](const QueryTreeNodePtr & table_expression)
    {
        StoragePtr storage;
        if (const auto * table_node = table_expression->as<TableNode>())
            storage = table_node->getStorage();
        else if (const auto * table_function_node = table_expression->as<TableFunctionNode>())
            storage = table_function_node->getStorage();
        return storage
            && isMatchingStorageReadThrough(
                *storage, context, [](const IStorage & nested_storage) { return nested_storage.isRemote(); }, [](const IAST &) { return false; });
    };

    auto inline_references_inside = [](const QueryTreeNodePtr & query)
    {
        traverseQueryTree(query, Everything{}, [](const QueryTreeNodePtr & nested_node)
        {
            const auto * table_node = nested_node->as<TableNode>();
            if (table_node && table_node->isMaterializedCTE() && table_node->getMaterializedCTE()->is_automatic)
                table_node->getMaterializedCTE()->must_inline = true;
        });
    };

    std::unordered_map<const MaterializedCTE *, std::unordered_set<String>> used_columns;
    std::unordered_map<const MaterializedCTE *, QueryTreeNodePtr> subqueries;

    traverseQueryTree(node, Everything{}, [&](const QueryTreeNodePtr & current_node)
    {
        if (const auto * column_node = current_node->as<ColumnNode>())
        {
            if (const auto * table_node = get_referenced_cte(*column_node))
                used_columns[table_node->getMaterializedCTE().get()].insert(column_node->getColumnName());
        }
        else if (const auto * table_node = current_node->as<TableNode>())
        {
            if (table_node->isMaterializedCTE() && table_node->getMaterializedCTE()->is_automatic)
                subqueries[table_node->getMaterializedCTE().get()] = table_node->getMaterializedCTESubquery();
        }
        else if (const auto * union_node = current_node->as<UnionNode>())
        {
            if (may_use_parallel_replicas(union_node->getContext()))
                inline_references_inside(current_node);
        }
        else if (const auto * query_node = current_node->as<QueryNode>())
        {
            /// The context of a query node includes the settings of its own `SETTINGS` clause and of the enclosing queries.
            if (may_use_parallel_replicas(query_node->getContext()))
                inline_references_inside(current_node);
            if (query_node->hasPrewhere())
                check_filter(query_node->getPrewhere());
            if (query_node->hasWhere())
                check_filter(query_node->getWhere());
            /// Also through the subqueries in `FROM`, e.g. `SELECT ... FROM (SELECT * FROM remote(...)) WHERE x IN (...)`:
            /// the filter of the outer query is pushed down into the query sent to the shards.
            if (std::ranges::any_of(
                    extractTableExpressions(query_node->getJoinTreeNodeTyped(), /*add_array_join=*/ false, /*recursive=*/ true),
                    is_remote_table_expression))
                inline_references_inside(current_node);
        }
    });

    for (const auto & [materialized_cte, _] : use_count)
    {
        if (!is_candidate(materialized_cte))
            continue;

        const auto & subquery = subqueries[materialized_cte.get()];
        if (!subquery)
            continue;

        if (evaluatesExpressionsAfterAggregation(subquery))
        {
            materialized_cte->must_inline = true;
            continue;
        }

        const auto & cte_used_columns = used_columns[materialized_cte.get()];
        const auto projection_columns = getSubqueryProjectionColumns(subquery);
        VectorWithMemoryTracking<bool> is_column_used(projection_columns.size());
        for (size_t column_index = 0; column_index < projection_columns.size(); ++column_index)
            is_column_used[column_index] = cte_used_columns.contains(projection_columns[column_index].name);

        for (size_t column_index = 0; column_index < projection_columns.size(); ++column_index)
        {
            if (!is_column_used[column_index] && canPruneColumnOfSubquery(subquery, column_index, is_column_used))
            {
                materialized_cte->must_inline = true;
                break;
            }
        }
    }
}

class InlineMaterializedCTEsVisitor : public InDepthQueryTreeVisitorWithContext<InlineMaterializedCTEsVisitor>
{
    using Base = InDepthQueryTreeVisitorWithContext<InlineMaterializedCTEsVisitor>;
public:

    explicit InlineMaterializedCTEsVisitor(const ReusedMaterializedCTEs & reused_materialized_cte_, ContextPtr context_)
        : Base(std::move(context_))
        , reused_materialized_cte(reused_materialized_cte_)
    {
    }

    /// Post-order: the references nested in the subquery of a reference are visited before it,
    /// so they can be replaced in that subquery (`cloneAndReplace` does not apply the map within a replacement).
    void leaveImpl(QueryTreeNodePtr & node)
    {
        if (auto * table_node = node->as<TableNode>())
        {
            if (table_node->isMaterializedCTE())
            {
                const auto & materialized_cte = table_node->getMaterializedCTE();
                if (!reused_materialized_cte.contains(materialized_cte))
                {
                    /// If the materialized CTE is not reused, we can inline it and remove the temporary table from the context.
                    /// If table is not removed from Context, it would cause an exception in distributed queries,
                    /// because the temporary table would already exist in the Context
                    /// and there would be an attempt to read it to send the temporary table to remote servers.
                    getContext()->getQueryContext()->removeExternalTable(table_node->getTemporaryTableName());
                    /// E.g. `WITH a AS (...), b AS (SELECT ... FROM a) SELECT ... FROM b`: `a` is referenced only once,
                    /// from the subquery of `b`, so it must be inlined into the subquery that replaces `b`.
                    auto subquery = table_node->getMaterializedCTESubquery();
                    if (!replacement_map.empty())
                        subquery = subquery->cloneAndReplace(replacement_map);
                    replacement_map.emplace(table_node, static_pointer_cast<ITableExpressionNode>(subquery));
                }
            }
        }
    }

    [[nodiscard]] const IQueryTreeNode::ReplacementMap & getReplacementMap() const
    {
        return replacement_map;
    }

private:
    const ReusedMaterializedCTEs & reused_materialized_cte;
    IQueryTreeNode::ReplacementMap replacement_map;
};

}

bool isMatchingStorageReadThrough(
    const IStorage & storage,
    const ContextPtr & context,
    const std::function<bool(const IStorage &)> & storage_predicate,
    const std::function<bool(const IAST &)> & ast_predicate)
{
    return isMatchingStorageReadThroughImpl(storage, context, storage_predicate, ast_predicate, 0);
}

void inlineMaterializedCTEIfNeeded(QueryTreeNodePtr & node, ContextPtr context)
{
    auto use_count = mergeDuplicateMaterializedCTEs(node, context);

    /// Fast exit: no materialized CTEs in the query -> nothing to register or inline,
    /// skip the second traversal and cloneAndReplace entirely.
    if (use_count.empty())
        return;

    inlineUnsuitableAutomaticMaterializedCTEs(node, use_count, context);

    /// A CTE with a single static reference site is inlined, unless that site is inside a recursive member
    /// of a recursive CTE: `RecursiveCTESource` re-executes the recursive members once per recursion step,
    /// so the snapshot must be kept to be evaluated once (see `QueryAnalyzer::resolveUnion`).
    /// An automatically materialized CTE that turned out to be unsuitable for materialization is inlined at every reference.
    ReusedMaterializedCTEs reused_materialized_cte;
    for (const auto & [materialized_cte, count] : use_count)
        if ((count >= 2 || materialized_cte->is_referenced_from_recursive_cte_member) && !materialized_cte->must_inline)
            reused_materialized_cte.insert(materialized_cte);

    if (context->hasQueryContext())
    {
        /// Register reused Materialized CTEs as external tables.
        /// Skip CTEs whose holder was already extracted: `inlineViewSubqueryIfNeeded` runs a
        /// nested QueryAnalyzer::resolve on the view subtree, which registers the view's
        /// reused CTEs before the outer resolve reaches this point again.
        auto query_context = context->getQueryContext();
        for (const auto & materialized_cte : reused_materialized_cte)
            if (materialized_cte->table_holder.has_value())
                query_context->addExternalTable(materialized_cte->temporary_table_name, materialized_cte->extractTableHolder());
    }
    else
    {
        reused_materialized_cte.clear();
    }

    InlineMaterializedCTEsVisitor visitor(reused_materialized_cte, std::move(context));
    visitor.visit(node);

    const auto & replacement_map = visitor.getReplacementMap();
    if (!replacement_map.empty())
        node = node->cloneAndReplace(replacement_map);
}

}
