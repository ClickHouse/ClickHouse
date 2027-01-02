#include <Analyzer/IQueryTreeNode.h>
#include <Storages/StorageDistributed.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>
#include <Access/EnabledRowPolicies.h>

#include <Databases/DatabaseBackup.h>
#include <Databases/IDatabase.h>
#include <Databases/LoadingStrictnessLevel.h>

#include <Disks/IDisk.h>

#include <QueryPipeline/RemoteQueryExecutor.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/Utils.h>
#include <DataTypes/hasNullable.h>

#include <Disks/IVolume.h>

#include <Storages/Distributed/DistributedSettings.h>
#include <Storages/Distributed/DistributedSink.h>
#include <Storages/StorageFactory.h>
#include <Storages/AlterCommands.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Storages/getStructureOfRemoteTable.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/StorageDummy.h>
#include <Storages/removeGroupingFunctionSpecializations.h>
#include <Storages/MergeTree/MergeTreeData.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>

#include <Common/CurrentMetrics.h>
#include <Common/Macros.h>
#include <Common/SipHash.h>
#include <Common/ProfileEvents.h>
#include <Common/escapeForFileName.h>
#include <Common/formatReadable.h>
#include <Common/quoteString.h>
#include <Common/randomSeed.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/typeid_cast.h>
#include <Common/setThreadName.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/IAST.h>
#include <Parsers/IdentifierQuotingStyle.h>
#include <Parsers/parseQuery.h>

#include <Analyzer/ArrayJoinNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/JoinNode.h>
#include <Analyzer/QueryTreeBuilder.h>
#include <Analyzer/Passes/QueryAnalysisPass.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/WindowFunctionsUtils.h>
#include <Analyzer/Utils.h>

#include <Planner/CollectSets.h>
#include <Planner/Planner.h>
#include <Planner/Utils.h>

#include <Interpreters/ApplyWithSubqueryVisitor.h>
#include <Interpreters/ApplyWithAliasVisitor.h>
#include <Interpreters/ClusterProxy/SelectStreamFactory.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/ExpressionContainsArrayJoin.h>
#include <Planner/AnalyzeExpression.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/JoinedTables.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/TreeRewriter.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/DatabaseAndTableWithAlias.h>
#include <Interpreters/createBlockSelector.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/getClusterName.h>
#include <Interpreters/getTableExpressions.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Interpreters/getHeaderForProcessingStage.h>
#include <Interpreters/PreparedSets.h>

#include <Common/KnownObjectNames.h>
#include <Core/QualifiedTableName.h>
#include <Interpreters/FunctionSecretArgumentsFinder.h>
#include <Storages/Distributed/parseRemoteFunctionArguments.h>

#include <Storages/buildQueryTreeForShard.h>
#include <Storages/extractTableFunctionFromSelectQuery.h>
#include <Storages/IStorageCluster.h>

#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/Sources/NullSource.h>
#include <Processors/Sources/RemoteSource.h>
#include <Processors/Sinks/EmptySink.h>

#include <Core/Settings.h>
#include <Core/SettingsEnums.h>
#include <Core/UUID.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <IO/ConnectionTimeouts.h>

#include <base/range.h>
#include <base/scope_guard.h>

#include <memory>
#include <filesystem>
#include <unordered_set>

namespace fs = std::filesystem;

namespace
{
const UInt64 FORCE_OPTIMIZE_SKIP_UNUSED_SHARDS_HAS_SHARDING_KEY = 1;
const UInt64 FORCE_OPTIMIZE_SKIP_UNUSED_SHARDS_ALWAYS           = 2;

const UInt64 DISTRIBUTED_GROUP_BY_NO_MERGE_AFTER_AGGREGATION = 2;
}

namespace ProfileEvents
{
    extern const Event DistributedRejectedInserts;
    extern const Event DistributedDelayedInserts;
    extern const Event DistributedDelayedInsertsMilliseconds;
}

namespace CurrentMetrics
{
    extern const Metric StorageDistributedThreads;
    extern const Metric StorageDistributedThreadsActive;
    extern const Metric StorageDistributedThreadsScheduled;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_archive_path_syntax;
    extern const SettingsBool enable_case_insensitive_syntax;
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsBool allow_nondeterministic_optimize_skip_unused_shards;
    extern const SettingsBool async_socket_for_remote;
    extern const SettingsBool async_query_sending_for_remote;
    extern const SettingsBool distributed_background_insert_batch;
    extern const SettingsUInt64 distributed_background_insert_timeout;
    extern const SettingsUInt64 distributed_background_insert_max_retries;
    extern const SettingsMilliseconds distributed_background_insert_sleep_time_ms;
    extern const SettingsMilliseconds distributed_background_insert_max_sleep_time_ms;
    extern const SettingsBool distributed_background_insert_split_batch_on_failure;
    extern const SettingsUInt64 distributed_group_by_no_merge;
    extern const SettingsBool distributed_foreground_insert;
    extern const SettingsUInt64 distributed_push_down_limit;
    extern const SettingsBool extremes;
    extern const SettingsUInt64 force_optimize_skip_unused_shards;
    extern const SettingsBool insert_allow_materialized_columns;
    extern const SettingsBool insert_distributed_one_random_shard;
    extern const SettingsUInt64 insert_shard_id;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 max_distributed_depth;
    extern const SettingsNonZeroUInt64 max_parallel_replicas;
    extern const SettingsBool optimize_distributed_group_by_sharding_key;
    extern const SettingsBool optimize_skip_unused_shards;
    extern const SettingsUInt64 optimize_skip_unused_shards_limit;
    extern const SettingsUInt64 parallel_distributed_insert_select;
    extern const SettingsBool prefer_localhost_replica;
    extern const SettingsBool prefer_global_in_and_join;
    extern const SettingsBool skip_unavailable_shards;
    extern const SettingsBool enable_global_with_statement;
    extern const SettingsMap additional_table_filters;
}

namespace DistributedSetting
{
    extern const DistributedSettingsUInt64 background_insert_batch;
    extern const DistributedSettingsMilliseconds background_insert_max_sleep_time_ms;
    extern const DistributedSettingsUInt64 background_insert_max_retries;
    extern const DistributedSettingsMilliseconds background_insert_sleep_time_ms;
    extern const DistributedSettingsUInt64 background_insert_split_batch_on_failure;
    extern const DistributedSettingsUInt64 bytes_to_delay_insert;
    extern const DistributedSettingsUInt64 bytes_to_throw_insert;
    extern const DistributedSettingsBool flush_on_detach;
    extern const DistributedSettingsBool fsync_directories;
    extern const DistributedSettingsUInt64 max_delay_to_insert;
    extern const DistributedSettingsBool skip_unavailable_shards;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int STORAGE_REQUIRES_PARAMETER;
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
    extern const int INCORRECT_NUMBER_OF_COLUMNS;
    extern const int INFINITE_LOOP;
    extern const int TYPE_MISMATCH;
    extern const int INCOMPATIBLE_COLUMNS;
    extern const int UNABLE_TO_SKIP_UNUSED_SHARDS;
    extern const int INVALID_SHARD_ID;
    extern const int ALTER_OF_COLUMN_IS_FORBIDDEN;
    extern const int DISTRIBUTED_TOO_MANY_PENDING_BYTES;
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int TOO_LARGE_DISTRIBUTED_DEPTH;
    extern const int ALL_CONNECTION_TRIES_FAILED;
    extern const int ACCESS_DENIED;
    extern const int ILLEGAL_COLUMN;
}

namespace ActionLocks
{
    extern const StorageActionBlockType DistributedSend;
}

namespace
{

/// Calculate maximum number in file names in directory and all subdirectories.
/// To ensure global order of data blocks yet to be sent across server restarts.
UInt64 getMaximumFileNumber(const std::string & dir_path)
{
    UInt64 res = 0;

    std::filesystem::recursive_directory_iterator begin(dir_path);
    std::filesystem::recursive_directory_iterator end;
    for (auto it = begin; it != end; ++it)
    {
        const auto & file_path = it->path();

        if (!std::filesystem::is_regular_file(*it) || !endsWith(file_path.filename().string(), ".bin"))
            continue;

        UInt64 num = 0;
        try
        {
            num = parse<UInt64>(file_path.filename().stem().string());
        }
        catch (Exception & e)
        {
            e.addMessage("Unexpected file name " + file_path.filename().string() + " found at " + file_path.parent_path().string() + ", should have numeric base name.");
            throw;
        }

        res = std::max(num, res);
    }

    return res;
}

/// The columns of the table the storage is asked about that the shards evaluate a key over, on the
/// analyzer path: the columns read by the sorting key expressions, and, when the shards finalize the
/// query's reductions, by the GROUP BY and LIMIT BY keys and by a DISTINCT projection. Only those
/// cross the cast below a shard's sort or reduction, so only their conversion can corrupt the result.
/// A column of another table (a joined one, a subquery) or of another scope (a lambda's argument) is
/// not cast by this storage, whatever its name is, so a mere name coincidence with a sloppily declared
/// column of this table refuses nothing.
struct KeyColumns
{
    /// The source columns of the keys could not be established, and every column of the table has
    /// to be treated as a key column. Set when the query comes without a query tree (the old analyzer
    /// cannot be enabled since 26.9, so this is a safeguard) and for a column whose origin cannot be
    /// traced (see `getKeyColumns`).
    bool unknown = false;
    NameSet names;

    /// The query relies neither on the shards' order nor on their reductions: it has none of the keys
    /// above, or they read no column of this table (a constant such as `ORDER BY tuple()`, or a joined
    /// table's column).
    [[nodiscard]] bool none() const { return !unknown && names.empty(); }
};

KeyColumns getKeyColumns(const SelectQueryInfo & query_info, bool shards_finalize_reductions)
{
    KeyColumns result;

    if (!query_info.query_tree)
    {
        /// Internal reads (e.g. of external tables) come with an empty `SelectQueryInfo`, and the old
        /// interpreter still fills only the AST. Without the keys nothing relies on the shards; with
        /// them, their source columns cannot be traced from the AST, so check all of them.
        const auto * select = query_info.query ? query_info.query->as<ASTSelectQuery>() : nullptr;
        result.unknown = select
            && (select->orderBy() || (shards_finalize_reductions && (select->groupBy() || select->limitBy() || select->distinct)));
        return result;
    }

    const auto * query_node = query_info.query_tree->as<QueryNode>();
    if (!query_node)
        return result;

    /// Positional arguments and `ORDER BY ALL` are already resolved to columns here.
    auto collect = [&result, &query_info](const QueryTreeNodePtr & node, auto & self) -> void
    {
        /// A subquery sorts and returns its own columns; the ones inside it are not what this
        /// stream is sorted by.
        const auto node_type = node->getNodeType();
        if (node_type == QueryTreeNodeType::QUERY || node_type == QueryTreeNodeType::UNION)
            return;

        if (const auto * column_node = node->as<ColumnNode>())
        {
            const auto source = column_node->getColumnSourceOrNull();
            if (!source)
            {
                result.unknown = true;
                return;
            }

            if (source.get() == query_info.table_expression.get())
            {
                result.names.insert(column_node->getColumnName());
            }
            else if (const auto * array_join_node = source->as<ArrayJoinNode>())
            {
                /// An ARRAY JOIN column is an element of an array expression, and the array is what
                /// crosses the cast: `ORDER BY a` over `ARRAY JOIN arr AS a` sorts by the elements of
                /// `arr`, so the columns of that expression are the ones to check. The resolved column
                /// carries only the name, its expression is kept in the ARRAY JOIN node.
                bool traced = false;
                for (const auto & array_join_expression : array_join_node->getJoinExpressions().getNodes())
                {
                    const auto * array_join_column = array_join_expression->as<ColumnNode>();
                    if (!array_join_column || array_join_column->getColumnName() != column_node->getColumnName())
                        continue;

                    traced = true;
                    if (array_join_column->hasExpression())
                        self(array_join_column->getExpression(), self);
                    else
                        result.unknown = true;
                }
                if (!traced)
                    result.unknown = true;
            }
            else if (source->getNodeType() == QueryTreeNodeType::JOIN)
            {
                /// A `JOIN USING` key keeps the columns of both sides as a list in its expression (see
                /// `CollectSourceColumnsVisitor`); they are collected below as the column's children.
                /// Any other column of a JOIN itself cannot be attributed to a table.
                if (!column_node->hasExpression() || !column_node->getExpression()->as<ListNode>())
                    result.unknown = true;
            }
            /// A column of another table expression, or a lambda's argument, does not cross this
            /// table's cast: nothing to check for it. An ALIAS column of this table keeps its
            /// expression as a child and the columns it reads are collected below.
        }

        for (const auto & child : node->getChildren())
            if (child)
                self(child, self);
    };
    if (query_node->hasOrderBy())
        collect(query_node->getOrderByNode(), collect);

    if (shards_finalize_reductions)
    {
        /// A shard groups and deduplicates by its own type, and the cast to the declared one comes after
        /// it: `String` values '1' and '01' are distinct groups on the shard and both become `1` as `Int8`.
        /// `DISTINCT ON` is already rewritten into LIMIT BY here.
        if (query_node->hasGroupBy())
            collect(query_node->getGroupByNode(), collect);
        if (query_node->hasLimitBy())
            collect(query_node->getLimitByNode(), collect);
        if (query_node->isDistinct())
            collect(query_node->getProjectionNode(), collect);
    }

    return result;
}

std::string makeFormattedListOfShards(const ClusterPtr & cluster)
{
    WriteBufferFromOwnString buf;

    bool head = true;
    buf << "[";
    for (const auto & shard_info : cluster->getShardsInfo())
    {
        (head ? buf : buf << ", ") << shard_info.shard_num;
        head = false;
    }
    buf << "]";

    return buf.str();
}

ExpressionActionsPtr buildShardingKeyExpression(const ASTPtr & sharding_key, ContextPtr context, const NamesAndTypesList & columns, bool project)
{
    /// Sharding key expressions go through the legacy `TreeRewriter` + `ExpressionAnalyzer`
    /// path because `buildShardingKeyExpression` is invoked from `StorageDistributed`'s
    /// constructor (table initialization).  The Analyzer helper `analyzeExpressionToActions`
    /// eagerly executes subquery sets via `buildSetInplace`, which would run subqueries
    /// during table init / DDL analysis instead of staying lazy — breaking startup if the
    /// subquery source is unavailable.
    ASTPtr query = sharding_key;
    auto syntax_result = TreeRewriter(context).analyze(query, columns);
    return ExpressionAnalyzer(query, syntax_result, context).getActions(project);
}

/// The context to analyze the sharding key of a definition that a user supplies.
///
/// The analysis runs the scalar subqueries of the key, replacing them with their results in the definition, and builds
/// its functions, some of which check the grants when they are built (`joinGet`, `dictGet`). So it is done with
/// the access rights of the user, and not with the global context the storage holds, which is allowed everything.
///
/// The expression that the table keeps is built with the global context, because it lives as long as the table.
/// The names in the key must mean the same objects in both: a table or a dictionary named without a database is
/// looked up in the default database of the server, and the temporary tables of the session are not seen. So this is
/// a copy of the global context with the identity of the user, and not the context of the query: with the latter,
/// the grant would be checked on one object while the table uses another one with the same name.
ContextPtr getContextToAnalyzeShardingKeyOfUser(const ContextPtr & global_context, const ContextPtr & query_context)
{
    auto user_id = query_context->getUserID();
    if (!user_id)
        return global_context;

    auto context = Context::createCopy(global_context);
    context->setUser(
        *user_id,
        query_context->getExternalRoles(),
        query_context->getAuthenticationGrants(),
        query_context->getAuthenticationValidUntil());
    /// The current roles include the external roles, which are not granted locally, so they are set without the grant check.
    context->setCurrentRoles(query_context->getCurrentRoles(), /* check_grants = */ false);
    /// The limits of the query apply to the subqueries of the key.
    context->setSettings(query_context->getSettingsRef());
    /// `setUser` switches the context to the default database of the user, if the user has one.
    /// Names are looked up as in the stored expression: in the current database of the global context.
    context->setCurrentDatabaseUnchecked(global_context->getCurrentDatabase(), /* allow_empty = */ true);
    return context;
}

void checkShardingKeyExistsAndIsNumeric(const ASTPtr & sharding_key_ast, ContextPtr context, const NamesAndTypesList & columns)
{
    if (!sharding_key_ast)
        return;

    auto sharding_expr = buildShardingKeyExpression(sharding_key_ast, context, columns, true);
    const Block & block = sharding_expr->getSampleBlock();

    if (block.columns() != 1)
        throw Exception(ErrorCodes::INCORRECT_NUMBER_OF_COLUMNS, "Sharding expression must return exactly one column");

    auto type = block.getByPosition(0).type;

    if (!type->isValueRepresentedByInteger())
        throw Exception(ErrorCodes::TYPE_MISMATCH, "Sharding expression has type {}, but should be one of integer type",
            type->getName());
}

bool isExpressionActionsDeterministic(const ExpressionActionsPtr & actions)
{
    for (const auto & action : actions->getActions())
    {
        if (action.node->type != ActionsDAG::ActionType::FUNCTION)
            continue;
        if (!action.node->function_base->isDeterministic())
            return false;
    }
    return true;
}

template <typename Predicate>
bool expressionActionsContainSet(const ExpressionActionsPtr & actions, Predicate && predicate)
{
    for (const auto & node : actions->getActionsDAG().getNodes())
    {
        if (!node.column || !WhichDataType(node.result_type).isSet())
            continue;
        const auto * column_set = typeid_cast<const ColumnSet *>(node.column->getDataColumnPtr().get());
        if (column_set && column_set->getData() && predicate(*column_set->getData()))
            return true;
    }
    return false;
}

/// Weaker than `isExpressionActionsDeterministic`: it also accepts a function whose result can change
/// between queries as long as it is fixed within one, `dictGet` being the motivating case. Such a sharding
/// key still describes where a row belongs — `allow_nondeterministic_optimize_skip_unused_shards` exists
/// precisely so that reads can prune by it — whereas `rand()`, which is not deterministic even within a
/// query, describes nothing.
bool isExpressionActionsDeterministicInScopeOfQuery(const ExpressionActionsPtr & actions)
{
    for (const auto & action : actions->getActions())
    {
        if (action.node->type != ActionsDAG::ActionType::FUNCTION)
            continue;
        if (!action.node->function_base->isDeterministicInScopeOfQuery())
            return false;
    }
    return true;
}

/// Find the sharding key output node in `sharding_key_dag`.
/// `sharding_key_column_name` is the name of the unanalyzed sharding key AST and can differ from the
/// analyzed DAG output name: the analyzer may const-fold or otherwise rewrite the expression, so a name
/// lookup misses. The DAG produced with `project=false` has the sharding key output plus its
/// source-column inputs. When the name lookup fails we resolve by structure: a single output is the key
/// (even if it is a source column, for keys that fold to a bare column); otherwise the key is the unique
/// output that is not a source column. Returns nullptr when the node can't be resolved unambiguously, so
/// callers skip the optimization (and query all shards) rather than assert.
const ActionsDAG::Node * tryFindShardingKeyOutput(const ActionsDAG & sharding_key_dag, const std::string & sharding_key_column_name)
{
    if (const ActionsDAG::Node * node = sharding_key_dag.tryFindInOutputs(sharding_key_column_name))
        return node;

    /// The name lookup missed because the analyzer rewrote the key: it const-folds e.g.
    /// `if(2, toInt32(id), t0)` to the computed output `toInt32(id)`, or folds `if(1, id, id + 1)`
    /// all the way down to the bare source column `id`. The DAG built with `project=false` has the
    /// sharding key output plus its source-column inputs.
    const ActionsDAG::NodeRawConstPtrs & outputs = sharding_key_dag.getOutputs();

    /// A single output is unambiguously the sharding key, even when that output is a source column
    /// (a key that folds to a bare column, e.g. `if(1, id, id + 1)` -> `id`).
    if (outputs.size() == 1)
        return outputs.front();

    /// With several outputs the key is the one that is not a source/input column: for `intHash64(id)`
    /// the outputs are [id, intHash64(id)] and `id` is only a source column.
    const Names & names = sharding_key_dag.getRequiredColumnsNames();
    const NameSet source_columns(names.begin(), names.end());

    const ActionsDAG::Node * result = nullptr;
    for (const ActionsDAG::Node * output : outputs)
    {
        if (source_columns.contains(output->result_name))
            continue;
        if (result != nullptr)
            return nullptr; /// More than one non-source output: ambiguous, bail out.
        result = output;
    }

    return result;
}

size_t getClusterQueriedNodes(const ContextPtr & context, const ClusterPtr & cluster)
{
    size_t num_local_shards = cluster->getLocalShardCount();
    size_t num_remote_shards = cluster->getRemoteShardCount();
    UInt64 max_parallel_replicas = context->isParallelReplicasEnabled()
        ? context->getSettingsRef()[Setting::max_parallel_replicas] : 1;

    return (num_remote_shards + num_local_shards) * max_parallel_replicas;
}

/// True if `target` sits, within the join tree `node`, on a side that an outer join fills with
/// defaults for unmatched rows. `padded_by_ancestor` carries that state down from enclosing joins.
bool isTableExpressionOnOuterJoinNullSide(const QueryTreeNodePtr & node, const QueryTreeNodePtr & target, bool padded_by_ancestor)
{
    if (node == target)
        return padded_by_ancestor;

    if (const auto * join_node = node->as<JoinNode>())
    {
        const auto kind = join_node->getKind();
        /// `SEMI JOIN` keeps only rows that have a match, so it never emits default-padded rows on the
        /// kept side and does not break the shard-local invariant. Every other strictness that keeps
        /// unmatched rows (including `ANTI`, which keeps the non-matching rows of the kept side and thus
        /// defaults the other side's columns) is treated as padding per the join kind.
        const bool pads = join_node->getStrictness() != JoinStrictness::Semi;
        /// A `RIGHT`/`FULL` join pads the left side; a `LEFT`/`FULL` join pads the right side.
        const bool left_padded = padded_by_ancestor || (pads && isRightOrFull(kind));
        const bool right_padded = padded_by_ancestor || (pads && isLeftOrFull(kind));
        return isTableExpressionOnOuterJoinNullSide(join_node->getLeftTableExpressionNode(), target, left_padded)
            || isTableExpressionOnOuterJoinNullSide(join_node->getRightTableExpressionNode(), target, right_padded);
    }

    if (const auto * array_join_node = node->as<ArrayJoinNode>())
        return isTableExpressionOnOuterJoinNullSide(array_join_node->getTableExpressionNode(), target, padded_by_ancestor);

    /// A cross/comma join never pads its own operands, but it does not shield them from padding by an
    /// enclosing outer join: `t CROSS JOIN u RIGHT JOIN v` builds `JoinNode(RIGHT){CrossJoinNode[t, u], v}`,
    /// so `t` and `u` are on the padded left side.
    if (const auto * cross_join_node = node->as<CrossJoinNode>())
    {
        for (const auto & table_expression : cross_join_node->getTableExpressions())
            if (isTableExpressionOnOuterJoinNullSide(table_expression, target, padded_by_ancestor))
                return true;
        return false;
    }

    return false;
}

}

/// For destruction of std::unique_ptr of type that is incomplete in class definition.
StorageDistributed::~StorageDistributed() = default;


VirtualColumnsDescription StorageDistributed::createVirtuals()
{
    /// NOTE: This is weird.
    /// Most of these virtual columns are part of MergeTree
    /// tables info. But Distributed is general-purpose engine.
    auto desc = MergeTreeData::createVirtuals(nullptr);

    desc.addEphemeral("_shard_num", make_intrusive<DataTypeUInt32>(), "Deprecated. Use function shardNum instead", VirtualsMaterializationPlace::Reader);

    return desc;
}

StorageDistributed::StorageDistributed(
    const StorageID & id_,
    const ColumnsDescription & columns_,
    const ConstraintsDescription & constraints_,
    const String & comment,
    const String & remote_database_,
    const String & remote_table_,
    const String & cluster_name_,
    ContextPtr context_,
    const ASTPtr & sharding_key_,
    const String & storage_policy_name_,
    const String & relative_data_path_,
    const DistributedSettings & distributed_settings_,
    LoadingStrictnessLevel mode,
    bool is_fresh_definition,
    ClusterPtr owned_cluster_,
    ASTPtr remote_table_function_ptr_,
    bool is_remote_function_,
    bool is_remote_database_proxy_)
    : IStorage(id_)
    , WithContext(context_->getGlobalContext())
    , remote_database(remote_database_)
    , remote_table(remote_table_)
    , remote_table_function_ptr(remote_table_function_ptr_)
    , remote_storage(remote_table_function_ptr ? StorageID::createEmpty() : StorageID{remote_database, remote_table})
    , log(getLogger("StorageDistributed (" + id_.table_name + ")"))
    , owned_cluster(std::move(owned_cluster_))
    , cluster_name(getContext()->getMacros()->expand(cluster_name_))
    , has_sharding_key(sharding_key_)
    , sharding_key(sharding_key_)
    , relative_data_path(relative_data_path_)
    , distributed_settings(std::make_unique<DistributedSettings>(distributed_settings_))
    , rng(randomSeed())
    , is_remote_function(is_remote_function_)
    , is_remote_database_proxy(is_remote_database_proxy_)
{
    if (!(*distributed_settings)[DistributedSetting::flush_on_detach] && (*distributed_settings)[DistributedSetting::background_insert_batch])
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Settings flush_on_detach=0 and background_insert_batch=1 are incompatible");

    StorageInMemoryMetadata storage_metadata;
    /// Columns are always resolved by the caller (the engine creators and `TableFunctionRemote`)
    /// under the user's context, so the remote structure is never inferred here under the global
    /// context this storage holds.
    storage_metadata.setColumns(columns_);

    storage_metadata.setConstraints(constraints_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);

    if (sharding_key_)
    {
        /// `arrayJoin` is the one function that changes the number of rows, while the shard selector
        /// built from the sharding key is applied positionally to the block being inserted: the insert
        /// either fails with "Size of selector ... doesn't match size of column" or, when the sizes
        /// happen to agree, routes rows by an unrelated row's array element.
        ///
        /// Only a definition the user supplies now is rejected. A definition that is replayed - a short
        /// `ATTACH TABLE t`, the tables of an `ATTACH DATABASE`, a `Replicated` database's
        /// `SECONDARY_CREATE`, server startup - is read back from metadata that already
        /// exists, and rejecting it there would make the table (or the whole database) unloadable
        /// instead of failing the one insert that is actually broken. An insert into such a table throws,
        /// because `arrayJoin` cannot be executed as a function, and `ALTER TABLE ... MODIFY QUERY`
        /// is not available for an engine argument, so the way out is `DETACH` plus a fresh `ATTACH`
        /// with a corrected key.
        ///
        /// The raw AST is what gets checked, so the two indirections the analyzer would have resolved
        /// later are looked through as well: the `unnest` alias (matched by canonical name, so the
        /// verdict does not depend on `normalize_function_names`, which is off for secondary queries)
        /// and a SQL UDF body that is inlined when the expression is built.
        if (is_fresh_definition && expressionContainsArrayJoin(sharding_key_))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Sharding expression cannot contain arrayJoin, because it changes the number of rows");

        /// Check that sharding_key exists in the table and has numeric type.
        /// A definition the user supplies now is analyzed with the access rights of that user.
        /// A definition read back from metadata has no user.
        checkShardingKeyExistsAndIsNumeric(
            sharding_key_,
            is_fresh_definition ? getContextToAnalyzeShardingKeyOfUser(getContext(), context_) : getContext(),
            storage_metadata.getColumns().getAllPhysical());
        /// The expression lives as long as the table, so it is built with the global context.
        sharding_key_expr = buildShardingKeyExpression(sharding_key_, getContext(), storage_metadata.getColumns().getAllPhysical(), false);
        sharding_key_has_unbuilt_set = expressionActionsContainSet(
            sharding_key_expr, [](const FutureSet & future_set) { return typeid_cast<const FutureSetFromSubquery *>(&future_set) != nullptr; });
        if (is_fresh_definition)
            checkShardingKeySetsAreBuilt();
        sharding_key_column_name = sharding_key_->getColumnName();
        /// Building the expression analyzes (and may rewrite) the sharding key: e.g. the analyzer const-folds
        /// `if(2, toInt32(id), t0)` down to `toInt32(id)`, so the raw AST name is absent from the expression
        /// outputs. Resolve it to the actual output name so every consumer that looks the column up in the
        /// expression's result (shard skipping, sharding key IN rewrite, DistributedSink selector) finds it.
        if (const ActionsDAG::Node * node = tryFindShardingKeyOutput(sharding_key_expr->getActionsDAG(), sharding_key_column_name))
            sharding_key_column_name = node->result_name;
        /// A `Set` table can change after rows are placed by it, as a `Join` table read by `joinGet` can.
        sharding_key_is_deterministic = isExpressionActionsDeterministic(sharding_key_expr)
            && !expressionActionsContainSet(sharding_key_expr, [](const FutureSet & future_set) { return future_set.isMutableDuringQuery(); });
        sharding_key_is_deterministic_in_scope_of_query = isExpressionActionsDeterministicInScopeOfQuery(sharding_key_expr);
    }

    if (!relative_data_path.empty())
    {
        storage_policy = getContext()->getStoragePolicy(storage_policy_name_);
        DatabaseBackup::checkStoragePolicyOwner(*storage_policy, id_);
        data_volume = storage_policy->getVolume(0);
        if (storage_policy->getVolumes().size() > 1)
            LOG_WARNING(log, "Storage policy for Distributed table has multiple volumes. "
                             "Only {} volume will be used to store data. Other will be ignored.", data_volume->getName());
    }

    /// Sanity check. Skip check for a stored definition to allow the server to start.
    if (isFreshDefinition(mode))
    {
        if (remote_database.empty() && !remote_table_function_ptr && !getCluster()->maybeCrossReplication())
            LOG_WARNING(log, "Name of remote database is empty. Default database will be used implicitly.");

        size_t num_local_shards = getCluster()->getLocalShardCount();
        if (num_local_shards && (remote_database.empty() || remote_database == id_.database_name) && remote_table == id_.table_name)
            throw Exception(ErrorCodes::INFINITE_LOOP, "Distributed table {} looks at itself", id_.table_name);
    }

    initializeFromDisk();
}


QueryProcessingStage::Enum StorageDistributed::getQueryProcessingStage(
    ContextPtr local_context,
    QueryProcessingStage::Enum to_stage,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info) const
{
    const auto & settings = local_context->getSettingsRef();
    ClusterPtr cluster = getCluster();

    size_t nodes = getClusterQueriedNodes(local_context, cluster);

    query_info.cluster = cluster;

    if (!local_context->canUseParallelReplicasCustomKeyForCluster(*cluster))
    {
        if (nodes > 1 && settings[Setting::optimize_skip_unused_shards])
        {
            /// Always calculate optimized cluster here, to avoid conditions during read()
            /// (Anyway it will be calculated in the read())
            ClusterPtr optimized_cluster = getOptimizedCluster(local_context, query_info);
            if (optimized_cluster)
            {
                LOG_DEBUG(log, "Skipping irrelevant shards - the query will be sent to the following shards of the cluster (shard numbers): {}",
                        makeFormattedListOfShards(optimized_cluster));

                cluster = optimized_cluster;
                query_info.optimized_cluster = cluster;

                nodes = getClusterQueriedNodes(local_context, cluster);
            }
            else
            {
                LOG_DEBUG(log, "Unable to figure out irrelevant shards from WHERE/PREWHERE clauses - the query will be sent to all shards of the cluster{}",
                        hasShardingKeyForReads() ? "" : " (no sharding key)");
            }
        }
    }

    const auto stage = chooseQueryProcessingStage(to_stage, settings, nodes, query_info);

    /// The query was analyzed against the columns declared here, but a shard resolves the remote
    /// table's own columns and sorts by those. `read` casts the shard's result to the declared types
    /// only afterwards (`createLocalPlan`, `RemoteQueryExecutor::adaptBlockStructure`), so a cast that
    /// does not preserve the order, say `String` to `Int8`, reorders the values after they were sorted,
    /// while the initiator takes the shards' order on trust: it merges the streams as sorted, cuts them
    /// with LIMIT and applies DISTINCT and LIMIT BY to them as sorted, and in a debug build
    /// `DistinctSortedStreamTransform` throws `Equal values are not contiguous`. A shard sorts and
    /// applies its preliminary LIMIT at every stage from `WithMergeableState` on, and `FetchColumns`
    /// is not a stage this storage can be read at (the shard query is built from the whole query
    /// tree), so there is no stage to fall back to: refuse the query instead of returning wrong rows.
    /// `StorageMerge` refuses the same conversion for its children by dropping to `FetchColumns`.
    /// Only the columns the query sorts by matter: without ORDER BY the shards' sort is not relied
    /// upon at all, and a column that no sorting key expression reads is just carried along, so a
    /// table with one sloppily declared column keeps working as long as nothing orders by it.
    /// The same holds for GROUP BY, LIMIT BY and DISTINCT, but only while the initiator redoes them
    /// over the converted values: at `Complete` and the stages above it (a single shard,
    /// `distributed_group_by_no_merge`, a GROUP BY by the sharding key) a shard finalizes them by its
    /// own type, and a conversion that merges distinct values leaves duplicate groups behind.
    if (nodes > 0)
    {
        const auto key_columns = getKeyColumns(query_info, stage >= QueryProcessingStage::Complete);
        if (!key_columns.none())
            checkRemoteTableConversionPreservesOrder(
                local_context, storage_snapshot, cluster, key_columns.unknown ? std::nullopt : std::make_optional(key_columns.names));
    }

    return stage;
}

QueryProcessingStage::Enum StorageDistributed::chooseQueryProcessingStage(
    QueryProcessingStage::Enum to_stage, const Settings & settings, size_t nodes, const SelectQueryInfo & query_info) const
{
    if (settings[Setting::distributed_group_by_no_merge])
    {
        if (settings[Setting::distributed_group_by_no_merge] == DISTRIBUTED_GROUP_BY_NO_MERGE_AFTER_AGGREGATION)
        {
            if (settings[Setting::distributed_push_down_limit])
                return QueryProcessingStage::WithMergeableStateAfterAggregationAndLimit;
            return QueryProcessingStage::WithMergeableStateAfterAggregation;
        }

        /// distributed_group_by_no_merge=1 does not respect distributed_push_down_limit:
        /// shards process the query independently and the initiator just concatenates.
        ///
        /// Each shard processes to Complete, so report at least Complete. Use max with
        /// to_stage so a caller asking for a higher stage (WithMergeableStateAfterAggregation
        /// or WithMergeableStateAfterAggregationAndLimit) is not silently downgraded.
        /// If a caller asks for a lower stage (e.g. StorageMerge passing WithMergeableState
        /// for a multi-table merge), `read()` still honors `processed_stage` and sends the
        /// right query to shards; StorageMerge caps its own advertised stage so this
        /// Complete does not leak into outer headers.
        return std::max(to_stage, QueryProcessingStage::Complete);
    }

    if (nodes == 0)
    {
        /// In case of 0 shards, the query should be processed fully on the initiator,
        /// since we need to apply aggregations.
        /// That's why we need to return FetchColumns.
        return QueryProcessingStage::FetchColumns;
    }

    /// Nested distributed query cannot return Complete stage,
    /// since the parent query need to aggregate the results after.
    if (to_stage == QueryProcessingStage::WithMergeableState)
        return QueryProcessingStage::WithMergeableState;

    /// If there is only one node, the query can be fully processed by the
    /// shard, initiator will work as a proxy only.
    if (nodes == 1)
    {
        /// In case the query was processed to
        /// WithMergeableStateAfterAggregation/WithMergeableStateAfterAggregationAndLimit
        /// (which are greater the Complete stage)
        /// we cannot return Complete (will break aliases and similar),
        /// relevant for Distributed over Distributed
        return std::max(to_stage, QueryProcessingStage::Complete);
    }

    std::optional<QueryProcessingStage::Enum> optimized_stage = getOptimizedQueryProcessingStageAnalyzer(query_info, settings);
    if (optimized_stage)
    {
        if (*optimized_stage == QueryProcessingStage::Complete)
            return std::min(to_stage, *optimized_stage);
        return *optimized_stage;
    }

    return QueryProcessingStage::WithMergeableState;
}

void StorageDistributed::checkRemoteTableConversionPreservesOrder(
    ContextPtr local_context,
    const StorageSnapshotPtr & storage_snapshot,
    const ClusterPtr & cluster,
    const std::optional<NameSet> & key_columns) const
{
    if (remote_table_function_ptr)
        return;

    /// A replica on this server reads `remote_table` here, whatever `prefer_localhost_replica` says; nothing is known about the
    /// tables of other replicas, even one that shares the name here. An empty remote database is the replica's `default_database`,
    /// or for a local replica the query's current database (`createLocalPlan` runs the shard query in a copy of this context).
    NameOrderedSet remote_database_names;
    if (cluster->getLocalShardCount() > 0)
        remote_database_names.insert(remote_database.empty() ? local_context->getCurrentDatabase() : remote_database);
    for (const auto & replicas : cluster->getShardsAddresses())
        for (const auto & replica : replicas)
            if (replica.is_this_server && !replica.default_database.empty())
                remote_database_names.insert(remote_database.empty() ? replica.default_database : remote_database);

    /// `ALIAS` columns cross the same cast, so they are compared too.
    const GetColumnsOptions order_relevant_columns(GetColumnsOptions::AllPhysicalAndAliases);
    const auto & declared_columns = storage_snapshot->metadata->getColumns();
    for (const auto & remote_database_name : remote_database_names)
    {
        StorageID remote_table_id{remote_database_name, remote_table};
        auto remote_table_storage = DatabaseCatalog::instance().tryGetTable(remote_table_id, local_context);
        if (!remote_table_storage)
            continue;

        const auto remote_metadata = remote_table_storage->getInMemoryMetadataPtr(local_context, false);
        for (const auto & remote_column : remote_metadata->getColumns().get(order_relevant_columns))
        {
            /// A column no key reads is converted above the shards' sort and reductions like any other
            /// expression: its values are wrong nowhere, they are simply carried along, so a mismatch
            /// there is none of this check's business. `std::nullopt` means the key columns are unknown
            /// and every column has to be checked.
            if (key_columns && !key_columns->contains(remote_column.name))
                continue;

            auto declared_column = declared_columns.tryGetColumn(order_relevant_columns, remote_column.name);
            if (declared_column && !conversionPreservesOrder(*remote_column.type, *declared_column->type))
                throw Exception(
                    ErrorCodes::INCOMPATIBLE_COLUMNS,
                    "Column {} has type {} in the shard table {} and type {} in the Distributed table {}, and converting "
                    "between them does not preserve the order or the distinctness of values: the shards would sort, group or "
                    "deduplicate by {} and the initiator would treat their result as if it were done by {}, so the query "
                    "cannot be processed. Declare the column with "
                    "the shard table's type, or with a type it converts to without reordering, such as a wider integer or "
                    "a Nullable of it",
                    backQuoteIfNeed(remote_column.name),
                    remote_column.type->getName(),
                    remote_table_id.getNameForLogs(),
                    declared_column->type->getName(),
                    getStorageID().getNameForLogs(),
                    remote_column.type->getName(),
                    declared_column->type->getName());
        }
    }
}

/// Reuses the logic of isPartitionKeySuitsGroupByKey in useDataParallelAggregation.cpp
/// Will skip merging step in the initial server when the following conditions are met:
/// 1. Sharding key columns should be a subset of expression columns.
/// 2. Sharding key expression is a deterministic function of col1, ..., coln and expression key is injective functions of these col1, ..., coln.
/// 3. If the expression contains non-injective function, return false.
bool StorageDistributed::isShardingKeySuitsQueryTreeNodeExpression(
    const QueryTreeNodePtr & expr, const SelectQueryInfo & query_info) const
{
    ColumnsWithTypeAndName empty_input_columns;
    ColumnNodePtrWithLocalHashSet empty_correlated_columns_set;

    /// The set registry of a planner context derived per child table is empty, and
    /// `PlannerActionsVisitor` resolves `IN` through it.
    collectSets(expr, *query_info.planner_context);

    /// A group lives on one shard only if the expression is over this table's own columns: another
    /// table's column may share the sharding key's name yet span shards.
    if (query_info.table_expression && hasUnknownColumn(expr, query_info.table_expression))
        return false;

    /// On an outer-join padded side even this table's own sharding-key column takes the same default
    /// on every shard for unmatched rows, so that group spans shards.
    if (query_info.query_tree && query_info.table_expression)
    {
        if (const auto * query_node = query_info.query_tree->as<QueryNode>())
        {
            if (isTableExpressionOnOuterJoinNullSide(query_node->getJoinTreeNode(), query_info.table_expression, /*padded_by_ancestor=*/ false))
                return false;
        }
    }

    // When comparing sharding key expressions, we need to ignore table qualifiers in column names
    // because the sharding key is defined without table qualifiers, but the query expression
    // may have internal table aliases (e.g. __table1.id). Setting use_column_identifier_as_action_node_name=false
    // makes the DAG builder use plain column names without table qualifiers.
    auto [expression_dag, correlated_subtrees] = buildActionsDAGFromExpressionNode(
        expr,
        empty_input_columns,
        query_info.planner_context,
        empty_correlated_columns_set,
        false /* use_column_identifier_as_action_node_name */);

    correlated_subtrees.assertEmpty("in sharding key expression");

    if (expression_dag.hasArrayJoin() || expression_dag.hasStatefulFunctions() || expression_dag.hasNonDeterministic())
        return false;

    const auto & expr_key_required_columns = expression_dag.getRequiredColumnsNames();

    const auto & sharding_key_dag = sharding_key_expr->getActionsDAG();

    /// a table loaded from old metadata can still have such a key
    if (sharding_key_dag.hasArrayJoin())
        return false;

    for (const auto & col : sharding_key_dag.getRequiredColumnsNames())
    {
        if (std::ranges::find(expr_key_required_columns, col) == expr_key_required_columns.end())
            return false;
    }

    /// `-0.` and `0.` are the same key of `GROUP BY`, `DISTINCT` and `LIMIT BY`, but a sharding key can send them
    /// to different shards (e.g. `cityHash64(f)` hashes the binary representation), so a group can span shards.
    for (const auto * input : sharding_key_dag.getInputs())
    {
        if (hasTypeThatCanContainFloat(input->result_type))
            return false;
    }

    auto irreducibe_nodes = removeInjectiveFunctionsFromResultsRecursively(expression_dag);
    for (const auto & node : irreducibe_nodes)
    {
        if (node->type == ActionsDAG::ActionType::FUNCTION && !isInjectiveFunction(node))
        {
            return false;
        }
    }
    const auto matches = matchTrees(expression_dag.getOutputs(), sharding_key_dag);

    /// `sharding_key_dag.getOutputs()` contains both the sharding key column and source columns.
    /// For example, if the sharding key is `intHash64(user_id)`, then `getOutputs() = [intHash64(user_id), user_id]`. The `user_id` column is a source
    /// column but not a key value, and should be excluded from checks. We need to find the actual sharding key output
    /// node to check that it depends only on the allowed set of nodes (`irreducible_nodes`).
    const ActionsDAG::Node * sharding_key_output = tryFindShardingKeyOutput(sharding_key_dag, sharding_key_column_name);
    if (sharding_key_output == nullptr)
        return false;
    return allOutputsDependsOnlyOnAllowedNodes({sharding_key_output}, irreducibe_nodes, matches);
}

std::optional<QueryProcessingStage::Enum> StorageDistributed::getOptimizedQueryProcessingStageAnalyzer(const SelectQueryInfo & query_info, const Settings & settings) const
{
    bool optimize_sharding_key_aggregation = settings[Setting::optimize_skip_unused_shards] && settings[Setting::optimize_distributed_group_by_sharding_key]
        && hasShardingKeyForReads() && (settings[Setting::allow_nondeterministic_optimize_skip_unused_shards] || sharding_key_is_deterministic);

    QueryProcessingStage::Enum default_stage = QueryProcessingStage::WithMergeableStateAfterAggregation;
    if (settings[Setting::distributed_push_down_limit])
        default_stage = QueryProcessingStage::WithMergeableStateAfterAggregationAndLimit;

    const auto & query_node = query_info.query_tree->as<const QueryNode &>();

    // GROUP BY qualifiers
    // - TODO: WITH TOTALS can be implemented
    // - TODO: WITH ROLLUP can be implemented (I guess)
    if (query_node.isGroupByWithTotals() || query_node.isGroupByWithRollup() || query_node.isGroupByWithCube())
        return {};

    // Window functions are not supported.
    if (hasWindowFunctionNodes(query_info.query_tree))
        return {};
    // TODO: extremes support can be implemented
    if (settings[Setting::extremes])
        return {};

    // DISTINCT
    if (query_node.isDistinct())
    {
        if (!optimize_sharding_key_aggregation || !isShardingKeySuitsQueryTreeNodeExpression(query_node.getProjectionNode(), query_info))
            return {};
    }

    // GROUP BY
    if (query_info.has_aggregates || query_node.hasGroupBy())
    {
        if (!optimize_sharding_key_aggregation || !query_node.hasGroupBy() || query_node.isGroupByWithGroupingSets() || !isShardingKeySuitsQueryTreeNodeExpression(query_node.getGroupByNode(), query_info))
            return {};
    }

    // LIMIT BY
    if (query_node.hasLimitBy())
    {
        if (!optimize_sharding_key_aggregation || !isShardingKeySuitsQueryTreeNodeExpression(query_node.getLimitByNode(), query_info))
            return {};
    }

    // ORDER BY, SHUFFLE
    if (query_node.hasOrderBy() || query_node.isShuffle())
        return default_stage;

    // LIMIT
    // OFFSET
    // LIMIT AFTER/UNTIL (the no-count forms leave hasLimit() false but must still be applied once on the initiator)
    if (query_node.hasLimit() || query_node.hasOffset() || query_node.hasLimitAfter() || query_node.hasLimitUntil())
        return default_stage;

    // Only simple SELECT FROM GROUP BY sharding_key can use Complete state.
    return QueryProcessingStage::Complete;
}

namespace
{

class RewriteInToGlobalInVisitor : public InDepthQueryTreeVisitorWithContext<RewriteInToGlobalInVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<RewriteInToGlobalInVisitor>;
    using Base::Base;

    void enterImpl(QueryTreeNodePtr & node)
    {
        if (auto * function_node = node->as<FunctionNode>(); function_node && isNameOfLocalInFunction(function_node->getFunctionName()))
        {
            auto * query = function_node->getArguments().getNodes()[1]->as<QueryNode>();
            if (!query)
                return;
            bool no_replace = true;
            for (const auto & table_node : extractTableExpressions(query->getJoinTreeNodeTyped(), false, true))
            {
                const StorageDistributed * storage_distributed = nullptr;
                if (const TableNode * table_node_typed = table_node->as<TableNode>())
                    storage_distributed = typeid_cast<const StorageDistributed *>(table_node_typed->getStorage().get());
                else if (const TableFunctionNode * table_function_node_typed = table_node->as<TableFunctionNode>())
                    storage_distributed = typeid_cast<const StorageDistributed *>(table_function_node_typed->getStorage().get());

                if (!storage_distributed)
                {
                    no_replace = false;
                    break;
                }
            }
            if (no_replace)
                return;

            /// A single `IN` node is reached once per referencing parent, so the rewrite must be in place.
            resolveOrdinaryFunctionNodeByName(
                *function_node, getGlobalInFunctionNameForLocalInFunctionName(function_node->getFunctionName()), getContext());
        }
    }

    static bool needChildVisit(QueryTreeNodePtr & parent, QueryTreeNodePtr &)
    {
        if (auto * function_node = parent->as<FunctionNode>(); function_node && function_node->getFunctionName().starts_with("global"))
            return false;

        return true;
    }
};

bool rewriteJoinToGlobalJoinIfNeeded(QueryTreeNodePtr join_tree)
{
    bool rewrite = false;

    auto * join = join_tree->as<JoinNode>();
    if (!join)
        return rewrite;

    auto table_expression = join->getRightTableExpressionNode();

    if (QueryNode * query = table_expression->as<QueryNode>())
        rewrite = rewriteJoinToGlobalJoinIfNeeded(query->getJoinTreeNode());
    else if (const TableNode * table_node_typed = table_expression->as<TableNode>())
    {
        if (!typeid_cast<const StorageDistributed *>(table_node_typed->getStorage().get()))
            rewrite = true;
    }
    else if (const TableFunctionNode * table_function_node_typed = table_expression->as<TableFunctionNode>())
    {
        if (!typeid_cast<const StorageDistributed *>(table_function_node_typed->getStorage().get()))
            rewrite = true;
    }

    if (rewrite)
        join->setLocality(JoinLocality::Global);

    rewriteJoinToGlobalJoinIfNeeded(join->getLeftTableExpressionNode());

    return rewrite;
}

QueryTreeNodePtr buildQueryTreeDistributed(SelectQueryInfo & query_info,
    const StorageSnapshotPtr & distributed_storage_snapshot,
    const StorageID & remote_storage_id,
    const ASTPtr & remote_table_function)
{
    auto & planner_context = query_info.planner_context;
    const auto & query_context = planner_context->getQueryContext();

    std::optional<TableExpressionModifiers> table_expression_modifiers;

    if (auto * query_info_table_node = query_info.table_expression->as<TableNode>())
        table_expression_modifiers = query_info_table_node->getTableExpressionModifiers();
    else if (auto * query_info_table_function_node = query_info.table_expression->as<TableFunctionNode>())
        table_expression_modifiers = query_info_table_function_node->getTableExpressionModifiers();

    TableExpressionNodePtr replacement_table_expression;

    if (remote_table_function)
    {
        /// The `remote(...)` AST is generated by the server and read as written.
        ContextPtr remote_build_context = query_context;
        if (query_context->getSettingsRef()[Setting::enable_case_insensitive_syntax])
        {
            auto context_copy = Context::createCopy(query_context);
            context_copy->setSetting("enable_case_insensitive_syntax", false);
            remote_build_context = std::move(context_copy);
        }
        auto remote_table_function_query_tree = buildQueryTree(remote_table_function, remote_build_context);
        auto & remote_table_function_node = remote_table_function_query_tree->as<FunctionNode &>();

        auto table_function_node = std::make_shared<TableFunctionNode>(remote_table_function_node.getFunctionName());
        table_function_node->getArgumentsNode() = remote_table_function_node.getArgumentsNode();

        if (table_expression_modifiers)
            table_function_node->setTableExpressionModifiers(*table_expression_modifiers);

        /// Subquery in table function `view` may reference tables that don't exist on the initiator.
        if (table_function_node->getTableFunctionName() == "view")
        {
            auto get_column_options = GetColumnsOptions(GetColumnsOptions::All).withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);
            auto column_names_and_types = distributed_storage_snapshot->getColumns(get_column_options);

            StorageID fake_storage_id = StorageID::createEmpty();
            if (auto * table_node = query_info.table_expression->as<TableNode>())
                fake_storage_id = table_node->getStorage()->getStorageID();
            else if (auto * original_table_function_node = query_info.table_expression->as<TableFunctionNode>())
                fake_storage_id = original_table_function_node->getStorage()->getStorageID();

            auto storage = std::make_shared<StorageDummy>(fake_storage_id, ColumnsDescription{column_names_and_types});

            table_function_node->resolve({}, std::move(storage), query_context, /*unresolved_arguments_indexes_=*/{ 0 });
        }
        else
        {
            QueryAnalysisPass query_analysis_pass;
            QueryTreeNodePtr node = table_function_node;
            query_analysis_pass.run(node, query_context);
        }

        replacement_table_expression = std::move(table_function_node);
    }
    else
    {
        auto get_column_options = GetColumnsOptions(GetColumnsOptions::All).withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);

        auto column_names_and_types = distributed_storage_snapshot->getColumns(get_column_options);

        auto storage = std::make_shared<StorageDummy>(remote_storage_id, ColumnsDescription{column_names_and_types});
        auto table_node = std::make_shared<TableNode>(std::move(storage), query_context);

        if (table_expression_modifiers)
            table_node->setTableExpressionModifiers(*table_expression_modifiers);

        replacement_table_expression = std::move(table_node);
    }

    replacement_table_expression->setAlias(query_info.table_expression->getAlias());

    auto query_tree_to_modify = query_info.query_tree->cloneAndReplace(query_info.table_expression, std::move(replacement_table_expression));
    inlineAliasColumns(query_tree_to_modify);

    const auto & settings = query_context->getSettingsRef();

    if (settings[Setting::prefer_global_in_and_join])
    {
        auto & query_node = query_tree_to_modify->as<QueryNode&>();
        if (query_node.hasWhere())
        {
            RewriteInToGlobalInVisitor visitor(query_context);
            visitor.visit(query_node.getWhere());
        }

        rewriteJoinToGlobalJoinIfNeeded(query_node.getJoinTreeNode());
    }

    return buildQueryTreeForShard(query_info.planner_context, query_tree_to_modify, /*allow_global_join_for_right_table*/ false);
}

}

void StorageDistributed::checkLocalShardAccess(const AccessFlags & access, const ContextPtr & local_context) const
{
    if (!is_remote_database_proxy)
        return;

    for (const auto & shard_info : getCluster()->getShardsInfo())
    {
        if (shard_info.isLocal())
        {
            local_context->checkAccess(access, remote_database, remote_table);
            return;
        }
    }
}

void StorageDistributed::read(
    QueryPlan & query_plan,
    const Names &,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum processed_stage,
    const size_t /*max_block_size*/,
    const size_t /*num_streams*/)
{
    checkLocalShardAccess(AccessType::SELECT, local_context);

    SharedHeader header;

    SelectQueryInfo modified_query_info = query_info;

    {
        StorageID remote_storage_id = StorageID{remote_database, remote_table};

        auto query_tree_distributed = buildQueryTreeDistributed(modified_query_info,
            query_info.initial_storage_snapshot ? query_info.initial_storage_snapshot : storage_snapshot,
            remote_storage_id,
            remote_table_function_ptr);
        Block block = *InterpreterSelectQueryAnalyzer::getSampleBlock(query_tree_distributed, local_context, SelectQueryOptions(processed_stage).analyze());
        /** For distributed tables we do not need constants in header, since we don't send them to remote servers.
          * Moreover, constants can break some functions like `hostName` that are constants only for local queries.
          */
        for (auto & column : block)
            column.column = column.column->convertToFullColumnIfConst();
        header = std::make_shared<const Block>(std::move(block));

        /// Convert grouping function specializations (e.g. __groupingForGroupingSets -> grouping)
        /// in a separate clone so the AST sent to shards contains the generic function name
        /// that can be re-resolved by the shard's analyzer.  The original query tree must keep
        /// the specialized functions because it is reused later for getSampleBlock / plan building
        /// (the unresolved FunctionGrouping throws on execution, even with 0 rows).
        auto query_tree_for_ast = query_tree_distributed->clone();
        removeGroupingFunctionSpecializations(query_tree_for_ast);
        modified_query_info.query = queryNodeToDistributedSelectQuery(query_tree_for_ast);

        modified_query_info.query_tree = std::move(query_tree_distributed);

        /// Return directly (with correct header) if no shard to query.
        if (modified_query_info.getCluster()->getShardsInfo().empty())
        {
            /// At `FetchColumns` the planner builds the empty source from the table columns itself.
            if (processed_stage != QueryProcessingStage::FetchColumns)
            {
                auto read_nothing = ReadNothingStep::create(header);
                read_nothing->setStepDescription("Read from NullSource (Distributed)");
                query_plan.addStep(std::move(read_nothing));
            }
            return;
        }
    }

    ClusterProxy::SelectStreamFactory select_stream_factory =
        ClusterProxy::SelectStreamFactory(
            header,
            storage_snapshot,
            processed_stage);

    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    auto shard_filter_generator = ClusterProxy::getShardFilterGeneratorForCustomKey(
        *modified_query_info.getCluster(), local_context, metadata_snapshot->columns);

    ClusterProxy::executeQuery(
        query_plan,
        header,
        processed_stage,
        remote_storage,
        remote_table_function_ptr,
        select_stream_factory,
        log,
        local_context,
        modified_query_info,
        sharding_key_expr,
        sharding_key_column_name,
        *distributed_settings,
        shard_filter_generator,
        is_remote_function);

    /// This is possible when skip_unavailable_shards is enabled and all shards were skipped
    /// (e.g., every shard had a missing table with no remote replicas).
    if (!query_plan.isInitialized())
        throw Exception(ErrorCodes::ALL_CONNECTION_TRIES_FAILED, "No available shards to query");
}


SinkToStoragePtr StorageDistributed::write(const ASTPtr &, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool async_insert)
{
    checkLocalShardAccess(AccessType::INSERT, local_context);

    /// When the target is a table function (e.g. `numbers(...)`, `view(...)`), there is no remote
    /// table to insert into: `remote_storage` is an empty `StorageID`, so `DistributedSink` would
    /// build an `INSERT` into an empty table id. Such targets are read-only by nature, so reject the
    /// write explicitly instead of producing a malformed query. This covers both the `remote()` table
    /// function and the `Remote`/`RemoteSecure` storage engines with a table-function target.
    if (remote_table_function_ptr)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Method write is not supported by storage {} with a table function target", getName());

    auto cluster = getCluster();
    const auto & settings = local_context->getSettingsRef();

    auto shard_num = cluster->getLocalShardCount() + cluster->getRemoteShardCount();

    /// If sharding key is not specified, then you can only write to a shard containing only one shard
    if (!settings[Setting::insert_shard_id] && !settings[Setting::insert_distributed_one_random_shard] && !has_sharding_key && shard_num >= 2)
    {
        throw Exception(ErrorCodes::STORAGE_REQUIRES_PARAMETER,
                        "Method write is not supported by storage {} with more than one shard and no sharding key provided", getName());
    }

    if (settings[Setting::insert_shard_id] && settings[Setting::insert_shard_id] > shard_num)
    {
        throw Exception(ErrorCodes::INVALID_SHARD_ID, "Shard id should be range from 1 to shard number");
    }

    /// Force synchronous insertion when there is no persistent data path to spool blocks to: a
    /// temporary table-function storage (`remote()`/`cluster()`) has an empty `relative_data_path`
    /// and an owned cluster, so it always inserts synchronously. A persistent `Remote`/`RemoteSecure`
    /// engine also builds an owned cluster, but it has a data path, so it can use the asynchronous
    /// `Distributed` queue exactly like a regular `Distributed` table; keying the fallback on
    /// `relative_data_path.empty()` rather than `owned_cluster` makes `distributed_foreground_insert`
    /// and the related queue settings effective for it.
    bool insert_sync = settings[Setting::distributed_foreground_insert] || settings[Setting::insert_shard_id] || relative_data_path.empty();
    auto timeout = settings[Setting::distributed_background_insert_timeout];

    Names columns_to_send;
    if (settings[Setting::insert_allow_materialized_columns])
        columns_to_send = metadata_snapshot->getSampleBlock().getNames();
    else
        columns_to_send = metadata_snapshot->getSampleBlockNonMaterialized().getNames();

    ContextPtr sink_context = local_context;
    /// Shards must not queue a synchronous send from a flush: flushes of different servers can wait for each other.
    if (insert_sync && async_insert)
    {
        auto context_copy = Context::createCopy(local_context);
        context_copy->setSetting("async_insert", false);
        sink_context = std::move(context_copy);
    }

    /// DistributedSink will not own cluster, but will own ConnectionPools of the cluster
    return std::make_shared<DistributedSink>(sink_context, *this, metadata_snapshot, cluster, insert_sync, timeout, columns_to_send);
}


/// Remove the initiator-only settings (see `ClusterProxy::stripInitiatorOnlySettings`) from a query's
/// own `SETTINGS` clause. The optimized `parallel_distributed_insert_select` paths forward a *formatted
/// query string* to each shard, so an initiator-only setting written by the user in the `SETTINGS`
/// clause would otherwise be baked into that SQL and re-applied on the shard (or rejected as
/// `UNKNOWN_SETTING` by an older shard for the settings new to the HTTP table-as-file feature). The
/// settings packet is stripped separately, on the per-shard context.
static void stripInitiatorOnlySettingsFromQueryText(ASTInsertQuery & query)
{
    /// Strip both `ASTSetQuery` lists: `changes` (`name = value`) and `default_settings` (`name = DEFAULT`).
    /// `ASTSetQuery::formatImpl` serializes both, so a `... = DEFAULT` reset would otherwise still ride along
    /// in the forwarded query text and trip `UNKNOWN_SETTING` on an older shard that lacks the name.
    auto strip_set_query = [](ASTSetQuery & set_query)
    {
        std::erase_if(set_query.changes, [](const SettingChange & change) { return ClusterProxy::isInitiatorOnlySettingName(change.name); });
        std::erase_if(set_query.default_settings, [](const String & name) { return ClusterProxy::isInitiatorOnlySettingName(name); });
    };

    /// An `INSERT ... SELECT ... SETTINGS ...` keeps the source SELECT's own SETTINGS node too:
    /// `ParserInsertQuery` copies those settings onto the INSERT (via `InsertQuerySettingsPushDownVisitor`)
    /// but does not remove them from the SELECT, and `ASTInsertQuery::formatImpl` serializes the SELECT after
    /// this — and a nested source subquery (`WHERE x IN (SELECT ... SETTINGS ...)`) carries its own SETTINGS
    /// too. All would otherwise leak. The optimized paths above rebuild `query.select` as an
    /// `ASTSelectWithUnionQuery` whose `list_of_selects` is set as a member but not registered in `children`,
    /// so a child-traversal strip on the union itself misses the arms; iterate the arms through the member and
    /// run the shared query strip on each — an arm is a parsed clone with populated children, so this reaches
    /// the arm's own SETTINGS and recurses through any nested-subquery SETTINGS (both `changes` and
    /// `default_settings`), pruning emptied clauses.
    if (query.select)
    {
        ClusterProxy::stripInitiatorOnlySettingsFromQuery(query.select);
        if (auto * union_query = query.select->as<ASTSelectWithUnionQuery>(); union_query && union_query->list_of_selects)
            for (const auto & arm : union_query->list_of_selects->children)
                ClusterProxy::stripInitiatorOnlySettingsFromQuery(arm);
    }

    if (!query.settings_ast)
        return;

    auto & set_query = query.settings_ast->as<ASTSetQuery &>();
    strip_set_query(set_query);

    /// `ASTInsertQuery::formatImpl` always prints a bare `SETTINGS` keyword when `settings_ast` is set,
    /// so drop an emptied clause entirely to keep the forwarded query valid.
    if (set_query.changes.empty() && set_query.default_settings.empty() && set_query.query_parameters.empty())
    {
        query.children.erase(
            std::remove(query.children.begin(), query.children.end(), query.settings_ast), query.children.end());
        query.settings_ast.reset();
    }
}


std::optional<QueryPipeline> StorageDistributed::distributedWriteBetweenDistributedTables(const StorageDistributed & src_distributed, const ASTInsertQuery & query, ContextPtr local_context) const
{
    const auto & settings = local_context->getSettingsRef();
    auto new_query = boost::dynamic_pointer_cast<ASTInsertQuery>(query.clone());
    /// Set when the source below is named by the configured database and table, not by the user.
    bool source_table_name_is_generated = false;

    const auto select_with_union_query = make_intrusive<ASTSelectWithUnionQuery>();
    select_with_union_query->list_of_selects = make_intrusive<ASTExpressionList>();

    auto * select = query.select->as<ASTSelectWithUnionQuery &>().list_of_selects->children.at(0)->as<ASTSelectQuery>();
    auto new_select_query = boost::dynamic_pointer_cast<ASTSelectQuery>(select->clone());
    select_with_union_query->list_of_selects->children.push_back(new_select_query);

    if (src_distributed.remote_table_function_ptr)
    {
        /// A table function has no name, so it takes the one the query refers to the source by.
        auto table_function = src_distributed.remote_table_function_ptr->clone();
        if (const auto * source = getTableExpression(*select, 0))
            table_function->setAlias(DatabaseAndTableWithAlias(*source).table);
        new_select_query->addTableFunction(table_function);
    }
    else
    {
        new_select_query->replaceDatabaseAndTable(src_distributed.getRemoteDatabaseName(), src_distributed.getRemoteTableName());
        source_table_name_is_generated = true;
    }

    new_query->setOrReplace(new_query->select, select_with_union_query);

    const auto src_cluster = src_distributed.getCluster();
    const auto dst_cluster = getCluster();
    const Cluster::AddressesWithFailover & src_addresses = src_cluster->getShardsAddresses();
    const Cluster::AddressesWithFailover & dst_addresses = dst_cluster->getShardsAddresses();
    /// Compare addresses instead of cluster name, to handle remote()/cluster().
    /// (since for remote()/cluster() the getClusterName() is empty string)
    if (src_addresses != dst_addresses)
    {
        /// The warning should be produced only for root queries,
        /// since in case of parallel_distributed_insert_select=1,
        /// it will produce warning for the rewritten insert,
        /// since destination table is still Distributed there.
        if (local_context->getClientInfo().distributed_depth == 0)
        {
            LOG_WARNING(log,
                "Parallel distributed INSERT SELECT is not possible "
                "(source cluster={} ({} addresses), destination cluster={} ({} addresses))",
                src_distributed.getClusterName(),
                src_addresses.size(),
                getClusterName(),
                dst_addresses.size());
        }
        return {};
    }

    if (settings[Setting::parallel_distributed_insert_select] == PARALLEL_DISTRIBUTED_INSERT_SELECT_ALL)
    {
        new_query->table_id = StorageID(getRemoteDatabaseName(), getRemoteTableName());
        /// Reset table function for INSERT INTO remote()/cluster()
        new_query->reset(new_query->table_function);
    }

    const auto & shards_info = dst_cluster->getShardsInfo();

    /// Drop the initiator-only settings from the query text forwarded to the shards (the settings
    /// packet is stripped separately, on `query_context` below).
    stripInitiatorOnlySettingsFromQueryText(*new_query);

    String new_query_str;
    {
        WriteBufferFromOwnString buf;
        IAST::FormatSettings ast_format_settings(
            /*one_line*/ true, /*identifier_quoting_rule_=*/IdentifierQuotingRule::Always);
        new_query->IAST::format(buf, ast_format_settings);
        new_query_str = buf.str();
    }

    QueryPipeline pipeline;
    ContextMutablePtr query_context = Context::createCopy(local_context);
    query_context->increaseDistributedDepth();
    /// Read the generated name as written, not also as a table path of the current database.
    /// The setting stays on here: these settings are sent to the shards, which apply it to the user's SELECT.
    if (source_table_name_is_generated)
        query_context->setAllowCompoundTableIdentifierQualification(false);
    query_context->setSetting("enable_parallel_replicas", Field{0}); // TODO: allow parallel inserts with PR for distributed tables

    /// Strip the initiator-only settings (query-shaping/result-serialisation and the HTTP/path-only
    /// settings) so the per-shard `INSERT SELECT` forwarded by `RemoteQueryExecutor` does not carry
    /// them; this is the same contract the regular fan-out and `DistributedSink` paths apply via
    /// `ClusterProxy::stripInitiatorOnlySettings`. The local-replica branch below shares this context
    /// and is just another shard, so it must not re-apply these settings either.
    {
        Settings stripped_settings = query_context->getSettingsRef();
        ClusterProxy::stripInitiatorOnlySettings(stripped_settings);
        query_context->setSettings(stripped_settings);
    }

    size_t available_shards = 0;
    for (size_t shard_index : collections::range(0, shards_info.size()))
    {
        const auto & shard_info = shards_info[shard_index];
        if (shard_info.isLocal() && settings[Setting::prefer_localhost_replica])
        {
            InterpreterInsertQuery interpreter(
                new_query,
                query_context,
                /* allow_materialized */ false,
                /* no_squash */ false,
                /* no_destination */ false,
                /* async_isnert */ false);
            pipeline.addCompletedPipeline(interpreter.execute().pipeline);
            ++available_shards;
        }
        else
        {
            auto timeouts = ConnectionTimeouts::getTCPTimeoutsWithFailover(settings);
            auto connections = shard_info.pool->getMany(timeouts, settings, PoolMode::GET_ONE);
            if (connections.empty() || connections.front().isNull())
            {
                if (settings[Setting::skip_unavailable_shards])
                    continue;
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected exactly one connection for shard {}",
                    shard_info.shard_num);
            }

            ///  INSERT SELECT query returns empty block
            auto remote_query_executor
                = std::make_shared<RemoteQueryExecutor>(
                    std::move(connections), new_query_str, std::make_shared<Block>(Block{}), query_context,
                    /*throttler=*/nullptr, Scalars{}, Tables{}, QueryProcessingStage::Complete,
                    /*query_plan=*/nullptr, /*extension=*/std::nullopt, shard_info.pool);
            QueryPipeline remote_pipeline(std::make_shared<RemoteSource>(
                remote_query_executor, false, settings[Setting::async_socket_for_remote], settings[Setting::async_query_sending_for_remote]));
            remote_pipeline.complete(std::make_shared<EmptySink>(remote_query_executor->getSharedHeader()));

            pipeline.addCompletedPipeline(std::move(remote_pipeline));
            ++available_shards;
        }
    }

    if (available_shards == 0)
        throw Exception(ErrorCodes::ALL_CONNECTION_TRIES_FAILED, "No available shards to write to");

    return pipeline;
}

static std::shared_ptr<const ActionsDAG> getFilterFromQuery(const ASTPtr & ast, ContextPtr context)
{
    QueryPlan plan;
    SelectQueryOptions options;
    options.only_analyze = true;
    InterpreterSelectQueryAnalyzer interpreter(ast, context, options);
    plan = std::move(interpreter).extractQueryPlan();

    plan.optimize(QueryPlanOptimizationSettings(context));

    std::stack<QueryPlan::Node *> nodes;
    nodes.push(plan.getRootNode());

    SourceStepWithFilter * source = nullptr;

    while (!nodes.empty())
    {
        const auto * node = nodes.top();
        nodes.pop();

        if (auto * with_filter = dynamic_cast<SourceStepWithFilter *>(node->step.get()))
        {
            if (source)
            {
                WriteBufferFromOwnString buf;
                plan.explainPlan(buf, {});
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Found multiple source steps for query\n{}\nPlan\n{}",
                    ast->formatForErrorMessage(), buf.str());
            }

            source = with_filter;
        }
    }

    if (!source)
        return nullptr;

    return source->detachFilterActionsDAG();
}


std::optional<QueryPipeline> StorageDistributed::distributedWriteFromClusterStorage(
    IStorageCluster & src_storage_cluster, const ASTInsertQuery & query, ContextPtr local_context) const
{
    const auto & settings = local_context->getSettingsRef();

    auto filter = getFilterFromQuery(query.select, local_context);
    const ActionsDAG::Node * predicate = nullptr;
    if (filter)
        predicate = filter->getOutputs().at(0);

    auto new_query = boost::dynamic_pointer_cast<ASTInsertQuery>(query.clone());
    if (settings[Setting::parallel_distributed_insert_select] == PARALLEL_DISTRIBUTED_INSERT_SELECT_ALL)
    {
        new_query->table_id = StorageID(getRemoteDatabaseName(), getRemoteTableName());
        /// Reset table function for INSERT INTO remote()/cluster()
        new_query->reset(new_query->table_function);
    }

    /// A `*Cluster` source hands files to shards by hashing their paths, so the rows a shard reads cannot
    /// satisfy the destination's sharding key - and with `parallel_distributed_insert_select = 2` the
    /// forwarded INSERT writes straight into the shard's local table, bypassing the key entirely.
    if (settings[Setting::parallel_distributed_insert_select] == PARALLEL_DISTRIBUTED_INSERT_SELECT_ALL
        && hasShardingKeyForReads() && sharding_key_is_deterministic_in_scope_of_query)
    {
        LOG_INFO(
            log,
            "Parallel distributed INSERT SELECT into {} is not possible: the rows read from {} cannot satisfy "
            "its deterministic sharding key ({}); falling back to the ordinary INSERT SELECT",
            getStorageID().getNameForLogs(),
            src_storage_cluster.getName(),
            sharding_key_column_name);
        return {};
    }

    /// `distributedWrite` only gets here for a single `SELECT` over a single table expression.
    auto & select_to_send = new_query->select->as<ASTSelectWithUnionQuery &>();
    chassert(select_to_send.list_of_selects->children.size() == 1);
    auto & source_to_send = select_to_send.list_of_selects->children.at(0);

    /// Replace `url()` / `s3()` / ... in the forwarded query text with its `*Cluster()` variant, named with
    /// this `Distributed` table's cluster: its shards are the ones that run the forwarded query, and they
    /// take their share of the files from the initiator's task iterator rather than reading all of them.
    /// A destination written as a table function gives no name to put there -
    /// `INSERT INTO FUNCTION remote('127.0.0.{1,2}', db, tbl)` builds its cluster from the address
    /// expression, which has no name anywhere - so skip the distributed execution instead of forwarding a
    /// query that every shard would answer with the whole source.
    /// A source the user already wrote as `*Cluster` keeps its own name in that case - see
    /// `IStorageCluster::updateQueryToSendIfNeeded`.
    const auto * source_table_function = extractTableFunctionFromSelectQuery(source_to_send);
    const bool needs_cluster_function = source_table_function && !endsWith(source_table_function->name, "Cluster");
    if (needs_cluster_function && cluster_name.empty())
        return {};

    src_storage_cluster.updateExternalDynamicMetadataIfExists(local_context);
    const auto storage_metadata = src_storage_cluster.getInMemoryMetadataPtr(local_context, false);
    const auto src_snapshot = src_storage_cluster.getStorageSnapshot(storage_metadata, local_context);
    /// The other arguments stay as written, so that the shards take the structure from the insertion table with its
    /// `DEFAULT` expressions unless the query gives one.
    src_storage_cluster.updateQueryToSendIfNeeded(source_to_send, src_snapshot, local_context, cluster_name, /*add_structure_and_format=*/false);

    /// Drop the initiator-only settings from the query text forwarded to the shards (the settings
    /// packet is stripped separately, on `query_context` below).
    stripInitiatorOnlySettingsFromQueryText(*new_query);

    String new_query_str;
    {
        WriteBufferFromOwnString buf;
        IAST::FormatSettings ast_format_settings(
            /*one_line=*/true, /*identifier_quoting_rule=*/IdentifierQuotingRule::Always);
        new_query->IAST::format(buf, ast_format_settings);
        new_query_str = buf.str();
    }

    QueryPipeline pipeline;
    ContextMutablePtr query_context = Context::createCopy(local_context);
    query_context->increaseDistributedDepth();
    /// The replicas parse the path argument again, so they must read the archive syntax as the initiator did.
    query_context->setSetting("allow_archive_path_syntax", settings[Setting::allow_archive_path_syntax].value);

    /// Strip the initiator-only settings (query-shaping/result-serialisation and the HTTP/path-only
    /// settings) so the per-shard query forwarded by `RemoteQueryExecutor` does not carry them; this
    /// is the same contract the regular fan-out and `DistributedSink` paths apply via
    /// `ClusterProxy::stripInitiatorOnlySettings`.
    {
        Settings stripped_settings = query_context->getSettingsRef();
        ClusterProxy::stripInitiatorOnlySettings(stripped_settings);
        query_context->setSettings(stripped_settings);
    }

    const auto & current_settings = query_context->getSettingsRef();
    auto timeouts = ConnectionTimeouts::getTCPTimeoutsWithFailover(current_settings);

    const auto cluster = getCluster();

    /// Select query is needed for pruining on virtual columns
    auto extension = src_storage_cluster.getTaskIteratorExtension(
        predicate, filter.get(), local_context, cluster, storage_metadata);

    /// Here we take addresses from destination cluster and assume source table exists on these nodes
    size_t replica_index = 0;
    UInt64 min_worker_protocol_version = std::numeric_limits<UInt64>::max();
    for (const auto & replicas : cluster->getShardsInfo())
    {
        /// Skip unavailable hosts if necessary
        auto try_results = replicas.pool->getMany(
            timeouts, current_settings, PoolMode::GET_MANY, /*async_callback*/ {}, /*skip_unavailable_endpoints*/ true);

        /// There will be only one replica, because we consider each replica as a shard
        for (const auto & try_result : try_results)
        {
            min_worker_protocol_version = std::min(min_worker_protocol_version, try_result->getWorkerClusterFunctionProtocolVersion());
            IConnections::ReplicaInfo replica_info{ .number_of_current_replica = replica_index };
            ++replica_index;

            auto remote_query_executor = std::make_shared<RemoteQueryExecutor>(
                std::vector<IConnectionPool::Entry>{try_result},
                new_query_str,
                std::make_shared<const Block>(Block{}),
                query_context,
                /*throttler=*/nullptr,
                Scalars{},
                Tables{},
                QueryProcessingStage::Complete,
                nullptr,
                RemoteQueryExecutor::Extension{.task_iterator = extension.task_iterator, .replica_info = std::move(replica_info)},
                replicas.pool);

            Pipe pipe{std::make_shared<RemoteSource>(
                remote_query_executor,
                false,
                settings[Setting::async_socket_for_remote],
                settings[Setting::async_query_sending_for_remote])};
            pipe.addSimpleTransform([&](const SharedHeader & header) { return std::make_shared<UnmarshallBlocksTransform>(header); });
            QueryPipeline remote_pipeline{std::move(pipe)};
            remote_pipeline.complete(std::make_shared<EmptySink>(remote_query_executor->getSharedHeader()));

            pipeline.addCompletedPipeline(std::move(remote_pipeline));
        }
    }

    if (extension.min_worker_cluster_function_protocol_version && replica_index > 0)
        extension.min_worker_cluster_function_protocol_version->store(min_worker_protocol_version);

    return pipeline;
}


std::optional<QueryPipeline> StorageDistributed::distributedWrite(const ASTInsertQuery & query, ContextPtr local_context)
{
    checkLocalShardAccess(AccessType::INSERT, local_context);

    const Settings & settings = local_context->getSettingsRef();
    if (settings[Setting::max_distributed_depth] && local_context->getClientInfo().distributed_depth >= settings[Setting::max_distributed_depth])
        throw Exception(ErrorCodes::TOO_LARGE_DISTRIBUTED_DEPTH, "Maximum distributed depth exceeded");

    auto & select = query.select->as<ASTSelectWithUnionQuery &>();

    StoragePtr src_storage;
    bool src_is_table_function = false;

    /// Distributed write only works in the most trivial case INSERT ... SELECT
    /// without any unions or joins on the right side
    if (select.list_of_selects->children.size() == 1)
    {
        if (auto * select_query = select.list_of_selects->children.at(0)->as<ASTSelectQuery>())
        {
            if (settings[Setting::enable_global_with_statement])
                ApplyWithAliasVisitor::visit(select.list_of_selects->children.at(0), settings[Setting::max_expanded_ast_elements]);
            ApplyWithSubqueryVisitor::visit(select.list_of_selects->children.at(0), settings[Setting::max_expanded_ast_elements]);

            JoinedTables joined_tables(Context::createCopy(local_context), *select_query);

            if (joined_tables.tablesCount() == 1)
            {
                src_storage = joined_tables.getLeftTableStorage();
                src_is_table_function = joined_tables.isLeftTableFunction();
            }
        }
    }

    if (!src_storage)
        return {};

    const auto * src_table_expression = getTableExpression(select.list_of_selects->children.at(0)->as<ASTSelectQuery &>(), 0);
    if (src_table_expression && src_table_expression->stream_settings)
        return {};

    /// The shards insert into the underlying table, which does not push to the views of this table.
    if (settings[Setting::parallel_distributed_insert_select] == PARALLEL_DISTRIBUTED_INSERT_SELECT_ALL
        && !DatabaseCatalog::instance().getDependentViews(getStorageID()).empty())
        return {};

    /// This is the only place source SELECT access is enforced in this case
    /// (table functions have been already checked in ITableFunction::execute)
    const auto src_id = src_storage->getStorageID();
    if (!src_is_table_function
        && !local_context->getAccess()->isGranted(AccessType::SELECT, src_id.database_name, src_id.table_name))
        return {};
    if (getEffectiveRowPolicyFilter(*src_storage, local_context))
        return {};
    /// It is not easy to match this table only, analyzer also do not do it
    if (!settings[Setting::additional_table_filters].value.empty())
        return {};

    if (auto src_distributed = std::dynamic_pointer_cast<StorageDistributed>(src_storage))
    {
        src_distributed->checkLocalShardAccess(AccessType::SELECT, local_context);
        return distributedWriteBetweenDistributedTables(*src_distributed, query, local_context);
    }
    if (auto src_storage_cluster = std::dynamic_pointer_cast<IStorageCluster>(src_storage))
    {
        return distributedWriteFromClusterStorage(*src_storage_cluster, query, local_context);
    }

    return {};
}


void StorageDistributed::checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const
{
    std::optional<NameDependencies> name_deps{};
    for (const auto & command : commands)
    {
        if (command.type != AlterCommand::Type::ADD_COLUMN && command.type != AlterCommand::Type::MODIFY_COLUMN
            && command.type != AlterCommand::Type::DROP_COLUMN && command.type != AlterCommand::Type::COMMENT_COLUMN
            && command.type != AlterCommand::Type::RENAME_COLUMN && command.type != AlterCommand::Type::COMMENT_TABLE)

            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Alter of type '{}' is not supported by storage {}",
                command.type, getName());

        if (command.type == AlterCommand::DROP_COLUMN && !command.clear)
        {
            if (!name_deps)
                name_deps = getDependentViewsByColumn(local_context);
            const auto & deps_mv = name_deps.value()[command.column_name];
            if (!deps_mv.empty())
            {
                throw Exception(ErrorCodes::ALTER_OF_COLUMN_IS_FORBIDDEN,
                    "Trying to ALTER DROP column {} which is referenced by materialized view {}",
                    backQuoteIfNeed(command.column_name), toString(deps_mv));
            }
        }
    }

    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    StorageInMemoryMetadata new_metadata = *metadata_snapshot;
    commands.apply(new_metadata, local_context);
    /// The sharding key itself is an engine argument and cannot be altered, so it is only revalidated
    /// against the new columns here; the `arrayJoin` rejection stays where the definition is introduced
    /// (the constructor), so an unrelated `ALTER` on a table created before that check does not throw.
    checkShardingKeyExistsAndIsNumeric(sharding_key, local_context, new_metadata.columns.getAllPhysical());
}

void StorageDistributed::alter(const AlterCommands & params, ContextPtr local_context, AlterLockHolder &, DDLGuardPtr &)
{
    auto table_id = getStorageID();

    checkAlterIsPossible(params, local_context);
    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    StorageInMemoryMetadata new_metadata = *metadata_snapshot;
    params.apply(new_metadata, local_context);
    DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(local_context, table_id, new_metadata, /*validate_new_create_query=*/true);
    setInMemoryMetadata(new_metadata);
}

void StorageDistributed::initializeFromDisk()
{
    if (!storage_policy)
        return;

    const auto & disks = data_volume->getDisks();

    const auto & paths = getDataPaths();
    std::vector<UInt64> last_increment(paths.size());

    /// Make initialization for large number of disks parallel.
    ThreadPool pool(CurrentMetrics::StorageDistributedThreads, CurrentMetrics::StorageDistributedThreadsActive, CurrentMetrics::StorageDistributedThreadsScheduled, disks.size());
    ThreadPoolCallbackRunnerLocal<void> runner(pool, ThreadName::DISTRIBUTED_INIT);

    for (const DiskPtr & disk : disks)
    {
        runner.enqueueAndKeepTrack([this, disk_to_init = disk]
        {
            initializeDirectoryQueuesForDisk(disk_to_init);
        });
    }
    runner.waitForAllToFinishAndRethrowFirstError();

    for (size_t i = 0; i < paths.size(); ++i)
    {
        /// Passing paths and last_increment are reference is fine since they are created before runner and will outlive it
        runner.enqueueAndKeepTrack([&paths, &last_increment, i]
        {
            last_increment[i] = getMaximumFileNumber(paths[i]);
        });
    }
    runner.waitForAllToFinishAndRethrowFirstError();

    for (const auto inc : last_increment)
    {
        if (inc > file_names_increment.value)
            file_names_increment.value.store(inc);
    }
    LOG_DEBUG(log, "Auto-increment is {}", file_names_increment.value.load());
}


void StorageDistributed::shutdown(bool)
{
    auto holder = async_insert_blocker.cancel();

    std::lock_guard lock(cluster_nodes_mutex);

    LOG_DEBUG(log, "Joining background threads for async INSERT");
    cluster_nodes_data.clear();
    LOG_DEBUG(log, "Background threads for async INSERT joined");

    async_insert_blocker.cancelForever();
}

void StorageDistributed::drop()
{
    // Some INSERT in-between shutdown() and drop() can call
    // getDirectoryQueue() again, so call shutdown() to clear them, but
    // when the drop() (this function) executed none of INSERT is allowed in
    // parallel.
    //
    // And second time shutdown() should be fast, since none of
    // DirectoryMonitor should not do anything, because ActionBlocker is
    // canceled (in shutdown()).
    shutdown(true);

    // Distributed table without sharding_key does not allows INSERTs
    if (relative_data_path.empty())
        return;

    LOG_DEBUG(log, "Removing pending blocks for async INSERT from filesystem on DROP TABLE");

    auto disks = data_volume->getDisks();
    for (const auto & disk : disks)
    {
        if (!disk->existsDirectory(relative_data_path))
        {
            LOG_INFO(log, "Path {} is already removed from disk {}", relative_data_path, disk->getName());
            continue;
        }

        disk->removeRecursive(relative_data_path);
    }
}

Strings StorageDistributed::getDataPaths() const
{
    Strings paths;

    if (relative_data_path.empty())
        return paths;

    for (const DiskPtr & disk : data_volume->getDisks())
        paths.push_back(disk->getPath() + relative_data_path);

    return paths;
}

/// Prefix of a subdirectory renamed by renameUnrecognizedDirectoryQueue()
static constexpr std::string_view unrecognized_directory_queue_prefix = "unrecognized_";
/// File in such a subdirectory that holds its name before the rename
static constexpr std::string_view unrecognized_directory_queue_original_name_file = "original_name";

void StorageDistributed::truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr, TableExclusiveLockHolder &)
{
    /// For a `Distributed` storage, `TRUNCATE` only clears the on-disk async-insert spool. A table of
    /// a read-through database proxy has none, so the statement would be a silent no-op reported as success,
    /// while the user expects the remote table to be truncated; reject it like the rest of the DDL
    /// against such a database.
    if (is_remote_database_proxy)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Table {} is a read-through database proxy and does not support TRUNCATE TABLE",
            getStorageID().getNameForLogs());

    std::lock_guard lock(cluster_nodes_mutex);

    LOG_DEBUG(log, "Removing pending blocks for async INSERT from filesystem on TRUNCATE TABLE");

    for (auto it = cluster_nodes_data.begin(); it != cluster_nodes_data.end();)
    {
        it->second.directory_queue->shutdownAndDropAllData();
        it = cluster_nodes_data.erase(it);
    }

    /// A directory quarantined by initializeDirectoryQueuesForDisk() has no directory queue, so it
    /// is not in `cluster_nodes_data`, but its files are still part of the on-disk spool this
    /// statement drops. Removing them here is the only way to get rid of them from SQL.
    if (!relative_data_path.empty())
        for (const DiskPtr & disk : data_volume->getDisks())
            removeUnrecognizedDirectoryQueues(disk);
}

void StorageDistributed::removeUnrecognizedDirectoryQueues(const DiskPtr & disk) const
{
    const std::filesystem::path path(disk->getPath() + relative_data_path);
    if (!std::filesystem::exists(path))
        return;

    /// Taken before the loop below removes an entry of `path`, which would let the iterator skip
    /// or repeat the entries around it.
    std::vector<std::filesystem::path> dir_paths;
    for (std::filesystem::directory_iterator it(path), end; it != end; ++it)
        if (it->is_directory() && it->path().filename().string().starts_with(unrecognized_directory_queue_prefix))
            dir_paths.push_back(it->path());

    if (dir_paths.empty())
        return;

    /// Like the removal of a directory queue, so that with `fsync_directories` the directories
    /// do not come back after a crash that follows `TRUNCATE TABLE`.
    auto dir_sync_guard = getDirectorySyncGuard(disk, relative_data_path);
    for (const auto & dir_path : dir_paths)
    {
        LOG_DEBUG(log, "Removing {}, which holds files of an async INSERT that cannot be sent", dir_path.string());
        std::filesystem::remove_all(dir_path);
    }
}

SyncGuardPtr StorageDistributed::getDirectorySyncGuard(const DiskPtr & disk, const std::string & relative_path) const
{
    if ((*distributed_settings)[DistributedSetting::fsync_directories])
        return disk->getDirectorySyncGuard(relative_path);
    return nullptr;
}

StoragePolicyPtr StorageDistributed::getStoragePolicy() const
{
    return storage_policy;
}

/// A queue directory is named after its single destination: `shardN_replicaM` or `shardN_all_replicas`,
/// exactly what `DistributedSink` writes. Anything looser (for example, several names joined with a
/// comma, which no writer produces) is treated as unrecognized, so a stray directory cannot make the
/// queue send its files to a destination the sink never chose.
static bool isDirectoryQueueName(const std::string & name)
{
    return Cluster::Address::tryParseFullString(name).has_value();
}

void StorageDistributed::renameUnrecognizedDirectoryQueue(const DiskPtr & disk, const std::filesystem::path & dir_path) const
{
    /// The name is not one `DistributedSink` writes, so it names no destination and the files in
    /// it can never be sent. Renaming keeps it from being taken for a directory queue on every
    /// start; the files are left for the administrator to inspect or remove.
    const auto parent_path = dir_path.parent_path();
    const auto old_name = dir_path.filename().string();

    /// The new name is a random UUID, because the old one may hold a password (a server older than
    /// 26.9 named the directory after `user:password@host:port`) and the new one is logged and shown.
    /// Not a hash of the old name: an unkeyed hash would let anyone who sees the new name check
    /// guesses of the password against it offline.
    /// The old name is the only record of where the files were meant to be sent, so it is kept in
    /// a file next to them: a downgrade or a manual recovery needs it to replay them. Written
    /// before the rename, so an interrupted start leaves the directory with its old name, and the
    /// next start writes the file again.
    {
        auto dir_sync_guard = getDirectorySyncGuard(disk, relative_data_path + old_name);
        WriteBufferFromFile out((dir_path / unrecognized_directory_queue_original_name_file).string());
        writeString(old_name, out);
        out.finalize();
        out.sync();
    }

    const auto new_name = fmt::format("{}{}", unrecognized_directory_queue_prefix, toString(UUIDHelpers::generateV4()));
    {
        auto dir_sync_guard = getDirectorySyncGuard(disk, relative_data_path);
        std::filesystem::rename(dir_path, parent_path / new_name);
    }
    /// Logged as a warning and not as an error: a server upgraded from a version that still wrote
    /// the old directory names meets this on the first start of every table with a non-empty
    /// queue, and it is the expected handling of it, not a failure of the server.
    LOG_WARNING(log, "Renamed an unrecognized subdirectory of {} to {}, the files in it will not be sent. "
                     "A subdirectory used for async INSERT is named 'shardN_replicaM' or 'shardN_all_replicas'. "
                     "Its old name is kept in the file '{}' in it",
                     parent_path.string(), new_name, unrecognized_directory_queue_original_name_file);
}

void StorageDistributed::initializeDirectoryQueuesForDisk(const DiskPtr & disk)
{
    const std::string path(disk->getPath() + relative_data_path);
    fs::create_directories(path);

    /// Taken before anything below removes or renames an entry of `path`, which would let the
    /// iterator skip or repeat the entries around it.
    std::vector<std::filesystem::path> dir_paths;
    for (std::filesystem::directory_iterator it(path), end; it != end; ++it)
        if (std::filesystem::is_directory(it->path()))
            dir_paths.push_back(it->path());

    for (const auto & dir_path : dir_paths)
    {
        /// Created by DistributedSink
        const auto tmp_path = dir_path / "tmp";
        if (std::filesystem::is_directory(tmp_path) && std::filesystem::is_empty(tmp_path))
            std::filesystem::remove(tmp_path);

        const auto broken_path = dir_path / "broken";
        if (std::filesystem::is_directory(broken_path) && std::filesystem::is_empty(broken_path))
            std::filesystem::remove(broken_path);

        const auto dir_name = dir_path.filename().string();

        if (std::filesystem::is_empty(dir_path))
        {
            /// An unrecognized name may hold a password, see `renameUnrecognizedDirectoryQueue`.
            LOG_DEBUG(log, "Removing {} (used for async INSERT into Distributed)",
                isDirectoryQueueName(dir_name) ? dir_path.string() : "an empty unrecognized subdirectory of " + dir_path.parent_path().string());
            /// Will be created by DistributedSink on demand.
            std::filesystem::remove(dir_path);
        }
        else if (dir_name.starts_with(unrecognized_directory_queue_prefix))
        {
            /// Renamed by an earlier start, left for the administrator.
            LOG_WARNING(log, "{} holds files of an async INSERT that cannot be sent", dir_path.string());
        }
        else if (!isDirectoryQueueName(dir_name))
        {
            renameUnrecognizedDirectoryQueue(disk, dir_path);
        }
        else
        {
            getDirectoryQueue(disk, dir_name);
        }
    }
}


std::shared_ptr<DistributedAsyncInsertDirectoryQueue> StorageDistributed::getDirectoryQueue(const DiskPtr & disk, const std::string & name)
{
    const std::string & disk_path = disk->getPath();
    const std::string key(disk_path + name);

    std::lock_guard lock(cluster_nodes_mutex);
    auto & node_data = cluster_nodes_data[key];
    /// If the node changes, you need to recreate the DistributedAsyncInsertDirectoryQueue
    if (!node_data.directory_queue
        || (node_data.clusters_version < getContext()->getClustersVersion() && node_data.addresses != parseAddresses(name)))
    {
        node_data.addresses = parseAddresses(name);
        node_data.clusters_version = getContext()->getClustersVersion();
        node_data.connection_pool = DistributedAsyncInsertDirectoryQueue::createPool(node_data.addresses, *this);
        node_data.directory_queue = std::make_shared<DistributedAsyncInsertDirectoryQueue>(
            *this, disk, relative_data_path + name,
            node_data.connection_pool,
            async_insert_blocker,
            getContext()->getDistributedSchedulePool());
    }
    return node_data.directory_queue;
}

std::vector<DistributedAsyncInsertDirectoryQueue::Status> StorageDistributed::getDirectoryQueueStatuses() const
{
    std::vector<DistributedAsyncInsertDirectoryQueue::Status> statuses;
    std::lock_guard lock(cluster_nodes_mutex);
    statuses.reserve(cluster_nodes_data.size());
    for (const auto & node : cluster_nodes_data)
        statuses.push_back(node.second.directory_queue->getStatus());
    return statuses;
}

Cluster::Addresses StorageDistributed::parseAddresses(const std::string & name) const
{
    Cluster::Addresses addresses;

    const auto & cluster = getCluster();
    const auto & shards_info = cluster->getShardsInfo();
    const auto & shards_addresses = cluster->getShardsAddresses();

    auto address = Cluster::Address::tryParseFullString(name);

    /// Unreachable: initializeDirectoryQueuesForDisk() renames a name it does not recognize
    /// instead of starting a queue for it, and DistributedSink generates the name it passes.
    /// Returned empty rather than thrown on so a stray name cannot keep the table from attaching.
    if (!address)
    {
        LOG_ERROR(log, "Unrecognized name of a directory queue of {}", getStorageID().getNameForLogs());
        return addresses;
    }

    if (address->shard_index > shards_info.size())
    {
        LOG_ERROR(log, "No shard with shard_index={} ({})", address->shard_index, name);
        return addresses;
    }

    const auto & replicas_addresses = shards_addresses[address->shard_index - 1];
    size_t replicas = replicas_addresses.size();

    /// shardN_all_replicas
    if (address->replica_index == 0)
    {
        for (const auto & replica_address : replicas_addresses)
            addresses.push_back(replica_address);
        return addresses;
    }

    if (address->replica_index > replicas)
    {
        LOG_ERROR(log, "Invalid replica_index={} for directory '{}' (cluster has {} replicas for shard {}). "
                       "Expected directory format: 'shardN_replicaM' or 'shardN_all_replicas'",
                        address->replica_index, name, replicas, address->shard_index);
        return addresses;
    }

    addresses.push_back(replicas_addresses[address->replica_index - 1]);
    return addresses;
}

std::optional<UInt64> StorageDistributed::totalBytes(ContextPtr) const
{
    UInt64 total_bytes = 0;
    for (const auto & status : getDirectoryQueueStatuses())
        total_bytes += status.bytes_count;
    return total_bytes;
}

size_t StorageDistributed::getShardCount() const
{
    return getCluster()->getShardCount();
}

ClusterPtr StorageDistributed::getCluster() const
{
    return owned_cluster ? owned_cluster : getContext()->getCluster(cluster_name);
}

static std::optional<UInt128> getModificationHashOfRemoteTableInShard(
    const Cluster & cluster,
    const Cluster::ShardInfo & shard_info,
    const Cluster::Addresses * shard_addresses,
    const StorageID & table_id,
    const IStorage * owner,
    ContextPtr context)
{
    /// Follow the choice a read makes (`SelectStreamFactory::createForShard`): with
    /// `prefer_localhost_replica = 0` a local shard is read over TCP as the configured user of the
    /// cluster, under that user's profile, so it is probed the same way as a remote one below.
    if (shard_info.isLocal() && context->getSettingsRef()[Setting::prefer_localhost_replica])
    {
        auto storage = DatabaseCatalog::instance().tryGetTable(table_id, context);
        if (!storage)
            return {};
        /// The local shard can resolve back to the owning `Distributed` table itself (a self-referential
        /// `Distributed` table). The constructor rejects this only for a fresh definition, not when loading
        /// a stored definition (e.g. on server start), so such a table can exist. Recursing would call
        /// back into `StorageDistributed::getModificationHash`, which has no depth guard, so fail closed
        /// on self-reference.
        if (storage.get() == owner)
            return {};
        /// The read of a local shard checks the access of the current user to the underlying table, so
        /// do not probe one the user cannot read (and, for `system.tables.modification_hash`, a table
        /// the user cannot read in full, see `canComputeModificationHash`).
        const auto storage_id = storage->getStorageID();
        const auto storage_metadata = storage->getInMemoryMetadataPtr(context, false);
        if (!canComputeModificationHash(context, storage_id.database_name, storage_id.table_name, storage_metadata->getColumns()))
            return {};
        /// A non-trivial `SELECT` row policy on the resolved local child filters what the in-process read
        /// returns, and a policy change is invisible to the child's hash. Fail closed, matching
        /// `computeTableModificationHashForConsistency`. The caller checks the configured remote name as
        /// well; this checks the table the local shard actually resolves to.
        if (auto row_policy_filter = context->getRowPolicyFilter(storage_id.database_name, storage_id.table_name, RowPolicyFilterType::SELECT_FILTER);
            row_policy_filter && !row_policy_filter->isAlwaysTrue())
            return {};
        /// Refresh lazily applied external metadata before hashing, so that the first read through this
        /// `Distributed` table does not report a change that is only the local child's own first-use
        /// metadata update (see `getModificationHashWithRefreshedMetadata`).
        auto table_hash = getModificationHashWithRefreshedMetadata(storage, context);
        if (!table_hash)
            return {};
        /// Fold the child table's UUID so that a dropped/recreated same-name child is distinguished even
        /// for engines whose own hash does not fold it: URL and object-storage hashes are derived only
        /// from the resource (its `ETag`), so without the UUID a `Distributed` over such a child could not
        /// tell a re-incarnation that happens to report the same resource hash from the original table.
        SipHash with_identity;
        with_identity.update(storage->getStorageID().uuid);
        with_identity.update(*table_hash);
        return with_identity.get128();
    }

    /// For `system.tables.modification_hash` the hash is exposed as a value, so it must describe only what
    /// the caller may read (see `ModificationHashIntrospectionScope`). The remote probe below runs with the
    /// cluster connection's credentials, so the shard checks the visibility of the configured user, not of
    /// the caller: a caller with `SELECT` on this wrapper only would observe the churn of columns of the
    /// remote table it cannot read. Keep the probe only when the shard runs it as the caller - the cluster
    /// passes the initial user with an inter-server secret, or the configured user is the caller itself -
    /// and with the roles the caller has enabled (after `SET ROLE` a new session of the same user would get
    /// its default roles back, and with them the columns the caller cannot read now, see
    /// `clusterReaderHasCallerRoles`). Fail closed otherwise.
    if (isModificationHashIntrospection())
    {
        const bool cluster_has_secret = !cluster.getSecret().empty();
        if (!cluster_has_secret)
        {
            const String caller = context->getUserName();
            if (!shard_addresses || shard_addresses->empty()
                || std::ranges::any_of(*shard_addresses, [&](const Cluster::Address & address) { return address.user != caller; }))
                return {};
        }
        if (!clusterReaderHasCallerRoles(context))
            return {};
    }

    /// Ask the shard for the modification hash and the UUID of the underlying table through system.tables.
    /// The UUID is folded for the same reason as on the local path above. The engine is fetched to restrict
    /// this remote probe to engines whose hash is probe-consistent (see below).
    /// The shard reads as its own user, under the settings it receives merged with that user's profile, and
    /// neither is visible here: the cluster configuration can switch the endpoint to another user, and a
    /// profile edit on the shard can change a setting such as `final` or `additional_table_filters`. The
    /// raw hash of the table covers neither, so the probe also returns the user and the changed settings of
    /// its own context, which is the context of an ordinary read by the same initiator.
    const String query = "SELECT modification_hash, toString(uuid) AS uuid, engine, currentUser() AS reader, "
        "(SELECT groupArray((name, value)) FROM system.settings WHERE changed) AS reader_settings "
        "FROM system.tables WHERE database = "
        + quoteString(table_id.database_name) + " AND name = " + quoteString(table_id.table_name);

    auto new_context = ClusterProxy::updateSettingsForCluster(cluster, context, context->getSettingsRef(), table_id);

    /// Advance the distributed depth carried to the next server. The remote probe re-enters
    /// `system.tables` -> `StorageDistributed::getModificationHash` on a fresh thread on the shard, where
    /// the thread-local cycle guard above cannot see this thread's set, so a cross-server wrapper cycle
    /// (`A.d1` -> `B.d2` -> `A.d1`) would otherwise recurse unbounded. `updateSettingsForCluster` does not
    /// bump the depth (unlike `ClusterProxy::executeQuery`), so bump it here; `getModificationHash` fails
    /// closed once the depth reaches its limit.
    new_context->increaseDistributedDepth();

    auto hash_type = make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt128>());
    auto string_type = make_intrusive<DataTypeString>();
    auto settings_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(DataTypes{string_type, string_type}));
    auto sample_block = std::make_shared<const Block>(Block{
        {hash_type->createColumn(), hash_type, "modification_hash"},
        {string_type->createColumn(), string_type, "uuid"},
        {string_type->createColumn(), string_type, "engine"},
        {string_type->createColumn(), string_type, "reader"},
        {settings_type->createColumn(), settings_type, "reader_settings"}});

    /// Whether the remote engine's modification hash can be validated by this probe at all. The probe is a
    /// separate query on the shard, so it can only observe hashes derived from server-side state that any
    /// query sees consistently: the `MergeTree` family (monotonic data/metadata versions), `Memory`,
    /// `Log`, `TinyLog` and `StripeLog` (monotonic in-memory versions).
    /// It must NOT accept a hash whose consistency relies on a query-local capture that only the reading
    /// query's own context holds: for listing-based object storage (`S3`, `AzureBlobStorage`, `HDFS`, ...)
    /// `getModificationHash` validates the read against the object set the query actually consumed
    /// (`QueryConsumedObjectSets`), and a fresh probe would silently fall back to re-listing, reopening the
    /// listing `A -> B -> A` membership race the capture closes (an object appears, is read, and disappears
    /// between the two probes). Wrapper engines (`Merge`, `Distributed`) can reach such tables transitively
    /// on the shard, where the same fallback would happen out of our sight. `URL` is excluded for the same
    /// reason even though a plain HTTP(S) `URL` hash (a single resource with a strong `ETag`) would be
    /// probe-consistent: the unified `URL` engine dispatches recognized non-HTTP schemes
    /// (`URL('s3://...')`, `URL('az://...')`, `URL('hdfs://...')`) to listing-based object storage while
    /// still reporting `URL` as its engine name, so the name alone cannot tell the probe-consistent HTTP
    /// variant from a delegated object-storage one on the shard. `View` and `MaterializedView` report a
    /// hash of the tables they read (see `StorageView::getModificationHash`), which makes them work through
    /// the local-shard path and through `Merge` in-process, but they are excluded here for the same reason
    /// as `Merge` and `Distributed`: what they read is decided on the shard and may be a listing-based
    /// object storage table. So accept only engines known to be probe-consistent and fail closed for
    /// everything else (including engines this server does not know - the shard may run a different
    /// version).
    auto engine_hash_is_probe_consistent = [](const String & engine)
    {
        return engine.ends_with("MergeTree")
            || engine == "Memory"
            || engine == "Log"
            || engine == "TinyLog"
            || engine == "StripeLog";
    };

    RemoteQueryExecutor executor(shard_info.pool, query, sample_block, new_context);
    executor.setPoolMode(PoolMode::GET_ONE);

    std::optional<UInt128> result;
    for (Block current = executor.readBlock(); !current.empty(); current = executor.readBlock())
    {
        const auto & hash_column = current.getByName("modification_hash").column;
        const auto & uuid_column = current.getByName("uuid").column;
        const auto & engine_column = current.getByName("engine").column;
        const auto & reader_column = current.getByName("reader").column;
        const auto & reader_settings_column = current.getByName("reader_settings").column;
        for (size_t i = 0; i < hash_column->size(); ++i)
        {
            Field value = (*hash_column)[i];
            if (value.isNull())
            {
                executor.finish();
                return {}; /// The shard cannot tell whether its table changed.
            }
            if (!engine_hash_is_probe_consistent((*engine_column)[i].safeGet<String>()))
            {
                executor.finish();
                return {}; /// The shard's hash cannot be validated from a separate probe query.
            }
            SipHash with_identity;
            with_identity.update((*uuid_column)[i].safeGet<String>());
            with_identity.update(value.safeGet<UInt128>());

            /// The reader context of the shard. Only the settings that can change rows take part, in a
            /// deterministic order, the same as `updateHashWithRowAffectingSettings` does locally; the
            /// values are hashed as the shard renders them, so a setting unknown to this server is kept.
            const String reader = (*reader_column)[i].safeGet<String>();
            with_identity.update(reader.size());
            with_identity.update(reader);
            std::vector<std::pair<String, String>> reader_settings;
            for (const auto & setting : (*reader_settings_column)[i].safeGet<Array>())
            {
                const auto & name_and_value = setting.safeGet<Tuple>();
                const auto & name = name_and_value.at(0).safeGet<String>();
                const auto & setting_value = name_and_value.at(1).safeGet<String>();
                /// A filter injected on the shard can read other tables of the shard (`x IN (SELECT x FROM
                /// db.helper)`), and a change of those tables is invisible both in the hash of the table and in
                /// the text of the filter. They cannot be validated from here, so fail closed.
                if ((name == "additional_table_filters" && setting_value != "{}")
                    || (name == "additional_result_filter" && !setting_value.empty()))
                {
                    executor.finish();
                    return {};
                }
                if (settingCanAffectQueryRows(name))
                    reader_settings.emplace_back(name, setting_value);
            }
            std::sort(reader_settings.begin(), reader_settings.end());
            with_identity.update(reader_settings.size());
            for (const auto & [name, setting_value] : reader_settings)
            {
                with_identity.update(name.size());
                with_identity.update(name);
                with_identity.update(setting_value.size());
                with_identity.update(setting_value);
            }
            result = with_identity.get128();
        }
    }
    executor.finish();

    return result; /// nullopt if the table was not found on the shard.
}

std::optional<UInt128> StorageDistributed::getModificationHash(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const
{
    /// Heavy path: ask every shard for the modification hash of the underlying table and combine the
    /// answers. Only used when explicitly requested.

    /// The local-shard path recurses into the underlying table's `getModificationHash` in-process, so
    /// wrapper tables can form a cycle and overflow the stack - e.g. two `Distributed` tables (or a
    /// `Distributed` and a `Merge`) pointing at each other. The direct self-reference is also handled in
    /// `getModificationHashOfRemoteTableInShard`, but this guards indirect cycles too: track the tables
    /// currently being hashed on this thread and fail closed (return nullopt) on re-entry.
    static thread_local std::unordered_set<const IStorage *> tables_being_hashed;
    if (!tables_being_hashed.insert(this).second)
        return {};
    SCOPE_EXIT({ tables_being_hashed.erase(this); });

    /// The thread-local set above only catches same-server, same-thread cycles. A cross-server cycle
    /// recurses through the remote `system.tables` probe, which lands on a fresh thread on the next server
    /// with an empty set, so we bound it by the distributed depth instead: each remote probe advances
    /// `ClientInfo::distributed_depth` (see `getModificationHashOfRemoteTableInShard`), and here we fail
    /// closed (return nullopt) once it reaches the limit. The limit is `max_distributed_depth` when set,
    /// like ordinary distributed reads, and also a hard cap (generous relative to the default depth of 5,
    /// but bounded) so the probe still terminates when the user disabled the depth limit
    /// (`max_distributed_depth = 0`) or set it very high. No real wrapper chain nests this deep.
    const auto & settings = query_context->getSettingsRef();
    static constexpr UInt64 max_modification_hash_probe_depth = 16;
    const UInt64 distributed_depth = query_context->getClientInfo().distributed_depth;
    if (distributed_depth >= max_modification_hash_probe_depth
        || (settings[Setting::max_distributed_depth] && distributed_depth >= settings[Setting::max_distributed_depth]))
        return {};

    /// Table functions have no stable identity on the shards, so we cannot ask system.tables about them.
    if (remote_table_function_ptr)
        return {};

    /// The sharding expression is fixed, but a non-deterministic one (e.g. `dictGet`) can route the same
    /// key to another shard after a dictionary reload, and none of the hashes below sees that. It decides
    /// what a read returns only when `optimize_skip_unused_shards` is allowed to use it, so fail closed then.
    if (hasShardingKeyForReads() && !sharding_key_is_deterministic
        && settings[Setting::optimize_skip_unused_shards] && settings[Setting::allow_nondeterministic_optimize_skip_unused_shards])
        return {};

    /// With `skip_unavailable_shards` a read can silently drop a shard that became unavailable only during
    /// the read, while the probes before and after it reach every shard and combine to the same hash: no
    /// table changed, but the result is partial. Nothing propagates the skipped shard into the consistency
    /// check, so fail closed whenever skipping is enabled, either by the query setting or by the table
    /// setting (`executeQuery` applies the latter when the former is not changed).
    if (settings[Setting::skip_unavailable_shards] || (*distributed_settings)[DistributedSetting::skip_unavailable_shards])
        return {};

    /// A row policy on the underlying table in this server's context filters what the current user reads
    /// from a local shard (executed in-process), and a policy change is invisible to the underlying
    /// table's hash - fail closed, matching `computeTableModificationHashForConsistency`. A filter that
    /// is literally always true does not affect the result and is not counted. Policies that exist only
    /// on remote shard servers cannot be seen from here and are part of the documented best-effort window.
    if (auto row_policy_filter = query_context->getRowPolicyFilter(remote_database, remote_table, RowPolicyFilterType::SELECT_FILTER);
        row_policy_filter && !row_policy_filter->isAlwaysTrue())
        return {};

    /// Without a table UUID (e.g. a table in an `Ordinary` database) we cannot distinguish incarnations of
    /// this `Distributed` table: a DROP + CREATE with the same name can change the sharding key (which is
    /// query-visible under `optimize_skip_unused_shards`) or the cluster/remote target while combining to
    /// the same hash, since the sharding key is fixed at creation and cannot be folded as an in-lifetime
    /// change. Fail closed, matching the underlying engines.
    if (!getStorageID().hasUUID())
        return {};

    try
    {
        auto cluster = getCluster();
        if (!cluster)
            return {};

        const StorageID remote_table_id{remote_database, remote_table};

        const auto & shards_info = cluster->getShardsInfo();
        const auto & shards_addresses = cluster->getShardsAddresses();

        SipHash hash;
        /// Fold this table's own UUID: the `hasUUID()` guard above requires it precisely so that
        /// incarnations of the same `Distributed` name can be told apart, but the create-time
        /// read-affecting arguments (the sharding key, the cluster/remote target) are fixed at creation
        /// and cannot be folded as in-lifetime changes. A same-name `DROP` + `CREATE` in an `Atomic`
        /// database gets a fresh UUID, so mixing the UUID in distinguishes `Distributed(..., x)` from a
        /// re-created `Distributed(..., x + 1)` over the same remote tables (the routing differs under
        /// `optimize_skip_unused_shards`) even though every other folded value stays the same. Matches the
        /// underlying engines (`Memory`/`Log`/`MergeTree`/`URL`/object storage), which all fold their UUID.
        hash.update(getStorageID().uuid);
        hash.update(storage_snapshot->metadata->getColumns().toString(/*include_comments=*/ false));
        /// Loop-free metadata version for this Distributed table's own column metadata (a reverted
        /// metadata-only `ALTER` would otherwise repeat the column string above). See
        /// `IStorage::getMetadataVersionForModificationHash`.
        hash.update(getMetadataVersionForModificationHash());
        hash.update(remote_database);
        hash.update(remote_table);
        hash.update(shards_info.size());

        /// Combine the per-shard hashes in stable cluster order (the order of `getShardsInfo`, which is the
        /// configured shard order), and fold each shard's identity together with its hash. We must NOT sort
        /// or otherwise discard the placement: sorting makes shard placement invisible, so exchanging the
        /// data between two shards would leave the combined hash unchanged even though a query whose result
        /// depends on placement (`optimize_skip_unused_shards`, reading `_shard_num`, ...) now reads a
        /// different shard. Folding `shard_num` (and the probed replica's address) per shard keeps the
        /// combined value sensitive to which shard produced which hash.
        for (size_t i = 0; i < shards_info.size(); ++i)
        {
            const auto & shard_info = shards_info[i];

            /// We probe a single replica per shard (`GET_ONE`). With more than one replica, a different
            /// query may read from another replica, which - during replication lag - can hold different
            /// data than the one we probed. We cannot guarantee consistency in that case, so fail closed.
            if (shard_info.getAllNodeCount() > 1)
                return {};

            auto shard_hash = getModificationHashOfRemoteTableInShard(
                *cluster, shard_info, i < shards_addresses.size() ? &shards_addresses[i] : nullptr, remote_table_id, this, query_context);
            if (!shard_hash)
                return {}; /// A shard cannot tell whether it changed - assume the worst for the whole table.

            /// Shard identity: its configured number and the address(es) of the probed replica.
            hash.update(shard_info.shard_num);
            /// The weight decides which shard `optimize_skip_unused_shards` routes a sharding key value to
            /// (`createSelector` indexes the slot-to-shard map, in which each shard repeats `weight` times),
            /// so a weight-only configuration change moves rows between the shards a query reads.
            hash.update(shard_info.weight);
            if (i < shards_addresses.size())
                for (const auto & address : shards_addresses[i])
                    hash.update(address.readableString());
            hash.update(*shard_hash);
        }
        return hash.get128();
    }
    catch (...)
    {
        /// Ok to ignore: we could not reach a shard, so we conservatively assume the data may have changed.
        return {};
    }
}

ClusterPtr StorageDistributed::tryGetCluster() const
{
    return owned_cluster ? owned_cluster : getContext()->tryGetCluster(cluster_name);
}

ClusterPtr StorageDistributed::getOptimizedCluster(ContextPtr local_context, const SelectQueryInfo & query_info) const
{
    ClusterPtr cluster = getCluster();
    const Settings & settings = local_context->getSettingsRef();

    bool sharding_key_is_usable = !sharding_key_has_unbuilt_set
        && (settings[Setting::allow_nondeterministic_optimize_skip_unused_shards] || sharding_key_is_deterministic);

    if (hasShardingKeyForReads() && sharding_key_is_usable)
    {
        ClusterPtr optimized = skipUnusedShardsWithAnalyzer(cluster, query_info, local_context);
        if (optimized)
            return optimized;
    }

    UInt64 force = settings[Setting::force_optimize_skip_unused_shards];
    if (force == FORCE_OPTIMIZE_SKIP_UNUSED_SHARDS_ALWAYS || (force == FORCE_OPTIMIZE_SKIP_UNUSED_SHARDS_HAS_SHARDING_KEY && hasShardingKeyForReads()))
    {
        if (!hasShardingKeyForReads())
            throw Exception(ErrorCodes::UNABLE_TO_SKIP_UNUSED_SHARDS, "No sharding key");
        checkShardingKeySetsAreBuilt();
        if (!sharding_key_is_usable)
            throw Exception(ErrorCodes::UNABLE_TO_SKIP_UNUSED_SHARDS, "Sharding key is not deterministic");
        throw Exception(ErrorCodes::UNABLE_TO_SKIP_UNUSED_SHARDS, "Sharding key {} is not used", sharding_key_column_name);
    }

    return {};
}

void StorageDistributed::checkShardingKeySetsAreBuilt() const
{
    if (sharding_key_has_unbuilt_set)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Sharding expression cannot contain IN with a subquery or a non-Set table, because its set is never built");
}

IColumn::Selector StorageDistributed::createSelector(const ClusterPtr & cluster, const ColumnWithTypeAndName & result)
{
    const auto & slot_to_shard = cluster->getSlotToShard();
    const IColumn * column = result.column.get();

/// NOLINTBEGIN(readability-else-after-return)
// If result.type is DataTypeLowCardinality, do shard according to its dictionaryType
#define CREATE_FOR_TYPE(TYPE)                                                                                       \
    if (typeid_cast<const DataType##TYPE *>(result.type.get()))                                                     \
        return createBlockSelector<TYPE>(*column, slot_to_shard);                                            \
    else if (auto * type_low_cardinality = typeid_cast<const DataTypeLowCardinality *>(result.type.get()))          \
        if (typeid_cast<const DataType ## TYPE *>(type_low_cardinality->getDictionaryType().get()))                 \
            return createBlockSelector<TYPE>(*column->convertToFullColumnIfLowCardinality(), slot_to_shard);

    CREATE_FOR_TYPE(UInt8)
    CREATE_FOR_TYPE(UInt16)
    CREATE_FOR_TYPE(UInt32)
    CREATE_FOR_TYPE(UInt64)
    CREATE_FOR_TYPE(Int8)
    CREATE_FOR_TYPE(Int16)
    CREATE_FOR_TYPE(Int32)
    CREATE_FOR_TYPE(Int64)

#undef CREATE_FOR_TYPE

    throw Exception(ErrorCodes::TYPE_MISMATCH, "Sharding key expression does not evaluate to an integer type");
}
/// NOLINTEND(readability-else-after-return)

ClusterPtr StorageDistributed::skipUnusedShardsWithAnalyzer(
    ClusterPtr cluster,
    const SelectQueryInfo & query_info,
    ContextPtr local_context) const
{
    if (!query_info.filter_actions_dag)
        return nullptr;

    size_t limit = local_context->getSettingsRef()[Setting::optimize_skip_unused_shards_limit];
    if (!limit || limit > SSIZE_MAX)
    {
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "optimize_skip_unused_shards_limit out of range (0, {}]", SSIZE_MAX);
    }

    const ActionsDAG & sharding_key_dag = sharding_key_expr->getActionsDAG();
    const ActionsDAG::Node * expr_node = tryFindShardingKeyOutput(sharding_key_dag, sharding_key_column_name);
    if (expr_node == nullptr)
        /// Sharding key column can't be resolved in the analyzed expression (e.g. a const-folded key like
        /// `if(2, toInt32(id), t0)`). Skip the optimization and query all shards instead of asserting.
        return nullptr;

    const auto * predicate = query_info.filter_actions_dag->getOutputs().at(0);
    const auto variants = evaluateExpressionOverConstantCondition(predicate, {expr_node}, local_context, limit);

    // Can't get a definite answer if we can skip any shards
    if (!variants)
        return nullptr;

    std::set<int> shards;

    for (const auto & variant : *variants)
    {
        const auto selector = createSelector(cluster, variant.at(0));
        shards.insert(selector.begin(), selector.end());
    }

    return cluster->getClusterWithMultipleShards({shards.begin(), shards.end()});
}

/// Returns a new cluster with fewer shards if constant folding for `sharding_key_expr` is possible
/// using constraints from "PREWHERE" and "WHERE" conditions, otherwise returns `nullptr`

ActionLock StorageDistributed::getActionLock(StorageActionBlockType type)
{
    if (type == ActionLocks::DistributedSend)
        return async_insert_blocker.cancel();
    return {};
}

void StorageDistributed::flushAndPrepareForShutdown()
{
    try
    {
        flushClusterNodesAllDataImpl(getContext(), /* settings_changes= */ {}, (*distributed_settings)[DistributedSetting::flush_on_detach]);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot flush");
    }
}

void StorageDistributed::flushClusterNodesAllData(ContextPtr local_context, const SettingsChanges & settings_changes)
{
    flushClusterNodesAllDataImpl(local_context, settings_changes, /* flush= */ true);
}

void StorageDistributed::flushClusterNodesAllDataImpl(ContextPtr local_context, const SettingsChanges & settings_changes, bool flush)
{
    /// Sync SYSTEM FLUSH DISTRIBUTED with TRUNCATE
    auto table_lock = lockForShare(local_context->getCurrentQueryId(), local_context->getSettingsRef()[Setting::lock_acquire_timeout]);

    std::vector<std::shared_ptr<DistributedAsyncInsertDirectoryQueue>> directory_queues;

    {
        std::lock_guard lock(cluster_nodes_mutex);

        directory_queues.reserve(cluster_nodes_data.size());
        for (auto & node : cluster_nodes_data)
            directory_queues.push_back(node.second.directory_queue);
    }

    if (flush)
    {
        LOG_INFO(log, "Flushing pending INSERT blocks");

        Stopwatch watch;
        ThreadPool pool(CurrentMetrics::StorageDistributedThreads, CurrentMetrics::StorageDistributedThreadsActive, CurrentMetrics::StorageDistributedThreadsScheduled, directory_queues.size());
        ThreadPoolCallbackRunnerLocal<void> runner(pool, ThreadName::DISTRIBUTED_FLUSH);

        for (const auto & node : directory_queues)
        {
            /// Passing settings_changes as reference is fine since it will outlive the runner
            runner.enqueueAndKeepTrack([node_to_flush = node, &settings_changes]
            {
                node_to_flush->flushAllData(settings_changes);
            });
        }

        runner.waitForAllToFinishAndRethrowFirstError();

        LOG_INFO(log, "Pending INSERT blocks flushed, took {} ms.", watch.elapsedMilliseconds());
    }
    else
    {
        LOG_INFO(log, "Skip flushing data (due to flush_on_detach=0)");

        for (auto & node : directory_queues)
            node->shutdownWithoutFlush();
    }
}

void StorageDistributed::checkTableCanBeRenamed(const StorageID & new_name) const
{
    /// Nothing on disk to move (a `remote()`/`cluster()` table function).
    if (relative_data_path.empty())
        return;

    /// `ATTACH ... FROM` calls rename() with an unchanged StorageID only to move the data into
    /// place, holding the exclusive table lock. That is not a rename of a live table.
    if (getStorageID() == new_name)
        return;

    /// An Atomic database keys the data directory by UUID and never moves it, so only a UUID-less
    /// (Ordinary) endpoint reaches renameOnDisk below.
    if (getStorageID().hasUUID() && new_name.hasUUID())
        return;

    /// The Ordinary-to-Atomic conversion assigns a UUID to each table and runs during startup.
    /// Requiring the acquired UUID keeps a startup script renaming within Ordinary out of the
    /// exemption, since startup scripts also run before the server is completely started.
    const bool converting_ordinary_to_atomic = !getStorageID().hasUUID() && new_name.hasUUID();
    if (converting_ordinary_to_atomic
        && getContext()->getApplicationType() == Context::ApplicationType::SERVER
        && !getContext()->isServerCompletelyStarted())
        return;

    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "Cannot rename Distributed table {} because its asynchronous insert queue directory would have to be moved, "
        "which cannot be done while inserts and sends are running. Use an Atomic database, where the data directory "
        "is keyed by UUID and is not moved. An existing Ordinary database can be converted by creating the "
        "'convert_ordinary_to_atomic' file in the flags directory and restarting the server",
        getStorageID().getNameForLogs());
}

void StorageDistributed::rename(const String & new_path_to_table_data, const StorageID & new_table_id)
{
    chassert(relative_data_path != new_path_to_table_data);
    checkTableCanBeRenamed(new_table_id);
    if (!relative_data_path.empty())
        renameOnDisk(new_path_to_table_data);
    renameInMemory(new_table_id);
}


size_t StorageDistributed::getRandomShardIndex(const Cluster::ShardsInfo & shards)
{

    UInt32 total_weight = 0;
    for (const auto & shard : shards)
        total_weight += shard.weight;

    chassert(total_weight > 0);

    size_t res = 0;
    {
        std::lock_guard lock(rng_mutex);
        res = std::uniform_int_distribution<size_t>(0, total_weight - 1)(rng);
    }

    for (size_t i = 0, s = shards.size(); i < s; ++i)
    {
        if (shards[i].weight > res)
            return i;
        res -= shards[i].weight;
    }

    UNREACHABLE();
}


void StorageDistributed::renameOnDisk(const String & new_path_to_table_data)
{
    /// Only reached when nothing else uses the table: `ATTACH ... FROM` under the exclusive table
    /// lock, or the Ordinary-to-Atomic conversion (see checkTableCanBeRenamed). The queues
    /// were created from the old directory, and their pending files are absolute paths into it,
    /// so stop them before the move (the files stay on disk) and recreate them from the new
    /// directory afterwards, instead of repointing them.
    const auto disks = data_volume->getDisks();
    {
        std::lock_guard lock(cluster_nodes_mutex);
        cluster_nodes_data.clear();
    }

    size_t num_moved_disks = 0;
    try
    {
        for (const DiskPtr & disk : disks)
        {
            disk->createDirectories(new_path_to_table_data);
            disk->moveDirectory(relative_data_path, new_path_to_table_data);
            ++num_moved_disks;
            LOG_DEBUG(log, "Moved data directory to {}", disk->getPath() + new_path_to_table_data);
        }
    }
    catch (...)
    {
        /// The table stays attached to the old directory on every disk, so the files must be there to be sent.
        for (size_t i = 0; i < num_moved_disks; ++i)
        {
            try
            {
                disks[i]->moveDirectory(new_path_to_table_data, relative_data_path);
            }
            catch (...)
            {
                tryLogCurrentException(log, "Cannot move the data directory back from " + disks[i]->getPath() + new_path_to_table_data);
            }
        }
        initializeFromDisk();
        throw;
    }

    relative_data_path = new_path_to_table_data;

    initializeFromDisk();
}

void StorageDistributed::delayInsertOrThrowIfNeeded(const std::function<bool()> & is_cancelled) const
{
    if (!(*distributed_settings)[DistributedSetting::bytes_to_throw_insert] &&
        !(*distributed_settings)[DistributedSetting::bytes_to_delay_insert])
        return;

    UInt64 total_bytes = *totalBytes(getContext());

    /// A rejection at shutdown would drop rows that a Buffer or an asynchronous insert flush has already acknowledged.
    if ((*distributed_settings)[DistributedSetting::bytes_to_throw_insert] && total_bytes > (*distributed_settings)[DistributedSetting::bytes_to_throw_insert]
        && !getContext()->isShutdownCalled())
    {
        ProfileEvents::increment(ProfileEvents::DistributedRejectedInserts);
        throw Exception(ErrorCodes::DISTRIBUTED_TOO_MANY_PENDING_BYTES,
            "Too many bytes pending for async INSERT: {} (bytes_to_throw_insert={})",
            formatReadableSizeWithBinarySuffix(total_bytes),
            formatReadableSizeWithBinarySuffix((*distributed_settings)[DistributedSetting::bytes_to_throw_insert].value));
    }

    if ((*distributed_settings)[DistributedSetting::bytes_to_delay_insert] && total_bytes > (*distributed_settings)[DistributedSetting::bytes_to_delay_insert])
    {
        /// Step is 5% of the delay and minimal one second.
        /// NOTE: max_delay_to_insert is in seconds, and step is in ms.
        const size_t step_ms = static_cast<size_t>(std::min<double>(1., static_cast<double>((*distributed_settings)[DistributedSetting::max_delay_to_insert]) * 1'000 * 0.05));
        UInt64 delayed_ms = 0;

        /// Nothing is left to throttle once the INSERT is cancelled or the server shuts down, and throwing then would
        /// drop rows that a Buffer or an asynchronous insert flush has already acknowledged.
        do {
            delayed_ms += step_ms;
            std::this_thread::sleep_for(std::chrono::milliseconds(step_ms));
        } while (!is_cancelled() && !getContext()->isShutdownCalled() && *totalBytes(getContext()) > (*distributed_settings)[DistributedSetting::bytes_to_delay_insert] && delayed_ms < (*distributed_settings)[DistributedSetting::max_delay_to_insert]*1000);

        ProfileEvents::increment(ProfileEvents::DistributedDelayedInserts);
        ProfileEvents::increment(ProfileEvents::DistributedDelayedInsertsMilliseconds, delayed_ms);

        UInt64 new_total_bytes = *totalBytes(getContext());
        LOG_INFO(log, "Too many bytes pending for async INSERT: was {}, now {}, INSERT was delayed to {} ms",
            formatReadableSizeWithBinarySuffix(total_bytes),
            formatReadableSizeWithBinarySuffix(new_total_bytes),
            delayed_ms);

        if (new_total_bytes > (*distributed_settings)[DistributedSetting::bytes_to_delay_insert] && !is_cancelled() && !getContext()->isShutdownCalled())
        {
            ProfileEvents::increment(ProfileEvents::DistributedRejectedInserts);
            throw Exception(ErrorCodes::DISTRIBUTED_TOO_MANY_PENDING_BYTES,
                "Too many bytes pending for async INSERT: {} (bytes_to_delay_insert={})",
                formatReadableSizeWithBinarySuffix(new_total_bytes),
                formatReadableSizeWithBinarySuffix((*distributed_settings)[DistributedSetting::bytes_to_delay_insert].value));
        }
    }
}

/// Validate the distributed table settings and propagate the global `distributed_background_insert_*`
/// defaults to the settings that were not specified in the query. The background `INSERT` queue reads
/// these table settings directly, so both the `Distributed` and the `Remote`/`RemoteSecure` engines
/// must run this after `loadFromQuery`; otherwise `ENGINE = Remote(...)` would ignore the global
/// defaults and accept invalid combinations that `ENGINE = Distributed(...)` rejects.
static void finalizeDistributedSettings(DistributedSettings & distributed_settings, const ContextPtr & context)
{
    if (distributed_settings[DistributedSetting::max_delay_to_insert] < 1)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "max_delay_to_insert cannot be less then 1");

    if (distributed_settings[DistributedSetting::bytes_to_throw_insert] && distributed_settings[DistributedSetting::bytes_to_delay_insert] &&
        distributed_settings[DistributedSetting::bytes_to_throw_insert] <= distributed_settings[DistributedSetting::bytes_to_delay_insert])
    {
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "bytes_to_throw_insert cannot be less or equal to bytes_to_delay_insert (since it is handled first)");
    }

    /// Set default values from the distributed_background_insert_* global context settings.
    if (!distributed_settings[DistributedSetting::background_insert_batch].changed)
        distributed_settings[DistributedSetting::background_insert_batch] = context->getSettingsRef()[Setting::distributed_background_insert_batch];
    if (!distributed_settings[DistributedSetting::background_insert_split_batch_on_failure].changed)
        distributed_settings[DistributedSetting::background_insert_split_batch_on_failure]
            = context->getSettingsRef()[Setting::distributed_background_insert_split_batch_on_failure];
    if (!distributed_settings[DistributedSetting::background_insert_sleep_time_ms].changed)
        distributed_settings[DistributedSetting::background_insert_sleep_time_ms] = context->getSettingsRef()[Setting::distributed_background_insert_sleep_time_ms];
    if (!distributed_settings[DistributedSetting::background_insert_max_sleep_time_ms].changed)
        distributed_settings[DistributedSetting::background_insert_max_sleep_time_ms]
            = context->getSettingsRef()[Setting::distributed_background_insert_max_sleep_time_ms];
    if (!distributed_settings[DistributedSetting::background_insert_max_retries].changed)
        distributed_settings[DistributedSetting::background_insert_max_retries]
            = context->getSettingsRef()[Setting::distributed_background_insert_max_retries];
}

namespace
{

bool tryGetDatabaseNameOrQualifiedTableName(
    const FunctionSecretArgumentsFinder & finder,
    size_t arg_idx,
    std::optional<String> & res_database,
    std::optional<QualifiedTableName> & res_qualified_table_name)
{
    res_database.reset();
    res_qualified_table_name.reset();

    String str;
    const bool is_string_literal = finder.tryGetStringFromArgument(arg_idx, &str, /* allow_identifier= */ false);
    if (!is_string_literal && !finder.tryGetStringFromArgument(arg_idx, &str, /* allow_identifier= */ true))
        return false;

    /// An empty string stands for the current database, whose name can have a dot: it fails here, so the layout is unknown.
    auto qualified_table_name = tryParseRemoteDatabaseArgument(str, is_string_literal);
    if (!qualified_table_name)
        return false;

    if (qualified_table_name->database.empty())
        res_database = std::move(qualified_table_name->table);
    else
        res_qualified_table_name = std::move(qualified_table_name);
    return true;
}

void findRemoteFunctionSecretArguments(FunctionSecretArgumentsFinder & finder)
{
    /// We're going to replace 'password' with '[HIDDEN'] for the following signatures:
    /// remote('addresses_expr', db.table, 'user' [, 'password'] [, sharding_key])
    /// remote('addresses_expr', 'db', 'table', 'user' [, 'password'] [, sharding_key])
    /// remote('addresses_expr', table_function(), 'user' [, 'password'] [, sharding_key])

    /// remote('addresses_expr', table_function(...)), remote(named_collection, database = table_function(...))
    finder.maskUnknownTableFunction(1);
    for (std::string_view key : {"database", "db"})
        for (ssize_t i = finder.findNamedArgument(nullptr, key, 1); i >= 0; i = finder.findNamedArgument(nullptr, key, static_cast<size_t>(i) + 1))
            finder.maskUnknownTableFunction(static_cast<size_t>(i), /*argument_is_named=*/ true);

    /// But we should check the number of arguments first because we don't need to do any replacements in case of
    /// remote('addresses_expr', db.table)
    if (finder.function->arguments->size() < 3)
        return;

    size_t arg_num = 1;

    /// Skip 1 or 2 arguments with table_function() or db.table or 'db', 'table'.
    auto table_function = finder.function->arguments->at(arg_num)->getFunction();
    if (table_function && KnownTableFunctionNames::instance().exists(table_function->name()))
    {
        ++arg_num;
    }
    else
    {
        /// An unknown layout is read as `db.table`, the shorter one: every string from its password slot on is hidden
        /// below, which covers the `'db', 'table'` layout too.
        std::optional<String> database;
        std::optional<QualifiedTableName> qualified_table_name;
        bool is_known_layout = tryGetDatabaseNameOrQualifiedTableName(finder, arg_num, database, qualified_table_name);

        /// Skip the current argument (which is either a database name or a qualified table name).
        ++arg_num;
        if (is_known_layout && database)
        {
            /// Skip the 'table' argument if the previous argument was a database name.
            ++arg_num;
        }
    }

    /// Skip username.
    ++arg_num;

    /// Do our replacement:
    /// remote('addresses_expr', db.table, 'user', 'password', ...) -> remote('addresses_expr', db.table, 'user', '[HIDDEN]', ...)
    /// A string after the user is the password or invalid (a sharding key is never a string). The intended password can
    /// be further on, e.g. remote('addresses_expr', `my.db`, 'table', 'user', 'password') reads `my.db` as `db.table`.
    for (size_t i = arg_num; i < finder.function->arguments->size(); ++i)
    {
        if (finder.tryGetStringFromArgument(i, nullptr, /* allow_identifier= */ false))
            finder.markSecretArgument(i);
    }
}

}

SecretArgumentsSpec remoteSecretArguments()
{
    /// remote(named_collection, ..., password = 'password', ...), and a `password` written before the
    /// positionals. An identifier is also a cluster name when no such collection exists, and that form
    /// keeps the password in a positional slot, so the walk in `custom` has to run for it too.
    return {.secret_keys = {"password"}, .custom = findRemoteFunctionSecretArguments, .destination_keys = {"host", "port"}};
}

void registerStorageDistributed(StorageFactory & factory);
void registerStorageDistributed(StorageFactory & factory)
{
    factory.registerStorage("Distributed", [](const StorageFactory::Arguments & args)
    {
        /** Arguments of engine is following:
          * - name of cluster in configuration;
          * - name of remote database;
          * - name of remote table;
          * - policy to store data in;
          *
          * Remote database may be specified in following form:
          * - identifier;
          * - constant expression with string result, like currentDatabase();
          * -- string literal as specific case;
          * - empty string means 'use default database from cluster'.
          *
          * Distributed engine also supports SETTINGS clause.
          */

        ASTs & engine_args = args.engine_args;

        if (engine_args.size() < 3 || engine_args.size() > 5)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Storage Distributed requires from 3 "
                            "to 5 parameters - name of configuration section with list "
                            "of remote servers, name of remote database, name "
                            "of remote table, sharding key expression (optional), policy to store data in (optional).");

        String cluster_name = getClusterNameAndMakeLiteral(engine_args[0]);

        const ContextPtr & context = args.getContext();
        const ContextPtr & local_context = args.getLocalContext();

        engine_args[1] = evaluateConstantExpressionOrIdentifierAsLiteral(engine_args[1], local_context);
        engine_args[2] = evaluateConstantExpressionOrIdentifierAsLiteral(engine_args[2], local_context);

        String remote_database = checkAndGetLiteralArgument<String>(engine_args[1], "remote_database");
        String remote_table = checkAndGetLiteralArgument<String>(engine_args[2], "remote_table");

        const auto & sharding_key_ast = engine_args.size() >= 4 ? engine_args[3] : nullptr;
        String storage_policy = "default";
        if (engine_args.size() >= 5)
        {
            engine_args[4] = evaluateConstantExpressionOrIdentifierAsLiteral(engine_args[4], local_context);
            storage_policy = args.getStoragePolicy(checkAndGetLiteralArgument<String>(engine_args[4], "storage_policy"))->getName();
        }

        /// TODO: move some arguments from the arguments to the SETTINGS.
        DistributedSettings distributed_settings = context->getDistributedSettings();
        if (args.storage_def->settings)
        {
            distributed_settings.loadFromQuery(*args.storage_def);
        }

        finalizeDistributedSettings(distributed_settings, context);

        /// Infer an omitted structure here, so a fresh definition resolves under the user's context
        /// and the local-shard `SHOW_COLUMNS` check applies to them. A definition restored from
        /// metadata (including a short `ATTACH`) has no user, so it keeps the global context.
        ColumnsDescription columns = args.columns;
        if (columns.empty())
        {
            const bool from_existing_metadata = isLoadingFromExistingMetadata(args.mode) || args.query.attach_short_syntax;
            const ContextPtr & structure_context = from_existing_metadata ? context : local_context;
            /// Expanded first, so this resolves the same cluster the constructor will: a Replicated
            /// database's implicit cluster is found by the expanded name only.
            const String expanded_cluster_name = structure_context->getMacros()->expand(cluster_name);
            columns = getStructureOfRemoteTable(
                *structure_context->getCluster(expanded_cluster_name),
                StorageID{remote_database, remote_table},
                structure_context,
                /* table_func_ptr = */ nullptr).cloneNamesTypesAndDefaults();
        }

        return std::make_shared<StorageDistributed>(
            args.table_id,
            columns,
            args.constraints,
            args.comment,
            remote_database,
            remote_table,
            cluster_name,
            /// The sharding key of a fresh definition is analyzed with the access rights of the user of this context.
            local_context,
            sharding_key_ast,
            storage_policy,
            args.relative_data_path,
            distributed_settings,
            args.mode,
            isFreshDefinition(args.mode));
    },
    SecretArgumentsSpec{},
    {
        .supports_settings = true,
        .supports_parallel_insert = true,
        .supports_schema_inference = true,
        .source_access_type = AccessTypeObjects::Source::REMOTE,
        .has_builtin_setting_fn = DistributedSettings::hasBuiltin,
        .stores_no_table_data = true,
        .supports_quantized_codec = true,
        /// The sharding key.
        .is_expression_argument_fn = [](const ASTs &, size_t position) { return position == 3; },
    },
    Documentation{
        .description = R"DOCS_MD(
<Warning title="Distributed engine in Cloud">
Tables with the `Distributed` engine cannot be created in ClickHouse Cloud. To query remote ClickHouse servers persistently without defining a cluster in the server configuration — including from ClickHouse Cloud — use the [`RemoteSecure`](/reference/engines/table-engines/special/remote) table engine instead.
</Warning>

Tables with Distributed engine do not store any data of their own, but allow distributed query processing on multiple servers.
Reading is automatically parallelized. During a read, the table indexes on remote servers are used if they exist.

## Creating a table {#distributed-creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name [ON CLUSTER cluster]
(
    name1 [type1] [DEFAULT|MATERIALIZED|ALIAS expr1],
    name2 [type2] [DEFAULT|MATERIALIZED|ALIAS expr2],
    ...
) ENGINE = Distributed(cluster, database, table[, sharding_key[, policy_name]])
[SETTINGS name=value, ...]
```

### From a table {#distributed-from-a-table}

When the `Distributed` table is pointing to a table on the current server you can adopt that table's schema:

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name [ON CLUSTER cluster] AS [db2.]name2 ENGINE = Distributed(cluster, database, table[, sharding_key[, policy_name]]) [SETTINGS name=value, ...]
```

### Remote and RemoteSecure engines {#distributed-remote-engines}

The `Remote` and `RemoteSecure` table engines are the persistent, configuration-free counterparts of `Distributed`: they build the cluster from an address expression instead of the `<remote_servers>` server configuration, which is useful when editing that configuration is impractical or impossible (for example in ClickHouse Cloud, where `Distributed` is unavailable). See [Remote and RemoteSecure table engines](/reference/engines/table-engines/special/remote).

### Distributed parameters {#distributed-parameters}

| Parameter                 | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
|---------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `cluster`                 | The cluster name in the server's config file                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `database`                | The name of a remote database                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| `table`                   | The name of a remote table                                                                                                                                                                                                                                                                                                                                                                                                                                                            |
| `sharding_key` (Optional) | The sharding key. <br/> Specifying the `sharding_key` is necessary for the following: <ul><li>For `INSERTs` into a distributed table (as the table engine needs the `sharding_key` to determine how to split the data). However, if `insert_distributed_one_random_shard` setting is enabled, then `INSERTs` do not need the sharding key.</li><li>For use with `optimize_skip_unused_shards` as the `sharding_key` is necessary to determine what shards should be queried</li></ul> |
| `policy_name` (Optional)  | The policy name, it will be used to store temporary files for background send                                                                                                                                                                                                                                                                                                                                                                                                         |

**See Also**

- [distributed_foreground_insert](/reference/settings/session-settings/distributed#distributed_foreground_insert) setting
- [MergeTree](/reference/engines/table-engines/mergetree-family/mergetree#table_engine-mergetree-multiple-volumes) for the examples
### Distributed settings {#distributed-settings}

| Setting                                    | Description                                                                                                                                                                                                                           | Default value |
|--------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------|
| `fsync_after_insert`                       | Do the `fsync` for the file data after background insert to Distributed. Guarantees that the OS flushed the whole inserted data to a file **on the initiator node** disk.                                                             | `false`       |
| `fsync_directories`                        | Do the `fsync` for directories. Guarantees that the OS refreshed directory metadata after operations related to background inserts on Distributed table (after insert, after sending the data to shard, etc.).                        | `false`       |
| `skip_unavailable_shards`                  | If true, ClickHouse silently skips unavailable shards, unless a read skipped every shard before any of them returned data, in which case the query throws `ALL_CONNECTION_TRIES_FAILED`. Which errors count as unavailable is controlled by the `skip_unavailable_shards_mode` parameter.                                                                                   | `false`       |
| `skip_unavailable_shards_mode`             | Controls which exceptions from a remote shard are ignored when `skip_unavailable_shards` is enabled: `unavailable` ignores only connection errors; `unavailable_or_table_missing` also ignores a missing table or database; `unavailable_or_exception_before_processing` also ignores any exception received before the shard returned data. | `unavailable_or_table_missing` |
| `bytes_to_throw_insert`                    | If more than this number of compressed bytes will be pending for background `INSERT`, an exception will be thrown. `0` - do not throw.                                                                                                | `0`           |
| `bytes_to_delay_insert`                    | If more than this number of compressed bytes will be pending for background INSERT, the query will be delayed. 0 - do not delay.                                                                                                      | `0`           |
| `max_delay_to_insert`                      | Max delay of inserting data into Distributed table in seconds, if there are a lot of pending bytes for background send.                                                                                                               | `60`          |
| `background_insert_batch`                  | The same as [`distributed_background_insert_batch`](/reference/settings/session-settings/distributed-background#distributed_background_insert_batch)                                                                                                     | `0`           |
| `background_insert_split_batch_on_failure` | The same as [`distributed_background_insert_split_batch_on_failure`](/reference/settings/session-settings/distributed-background#distributed_background_insert_split_batch_on_failure)                                                                   | `0`           |
| `background_insert_sleep_time_ms`          | The same as [`distributed_background_insert_sleep_time_ms`](/reference/settings/session-settings/distributed-background#distributed_background_insert_sleep_time_ms)                                                                                     | `0`           |
| `background_insert_max_sleep_time_ms`      | The same as [`distributed_background_insert_max_sleep_time_ms`](/reference/settings/session-settings/distributed-background#distributed_background_insert_max_sleep_time_ms)                                                                             | `0`           |
| `background_insert_max_retries`            | The same as [`distributed_background_insert_max_retries`](/reference/settings/session-settings/distributed-background#distributed_background_insert_max_retries): after this many failed attempts to send a file, it is moved to the `broken` subdirectory. `0` means unlimited.            | `0`           |
| `flush_on_detach`                          | Flush data to remote nodes on `DETACH`/`DROP`/server shutdown.                                                                                                                                                                        | `true`        |

<Note>
**Durability settings** (`fsync_...`):

- Affect only background `INSERT`s (i.e. `distributed_foreground_insert=false`) when data is first stored on the initiator node disk and later, in the background, when sent to shards.
- May significantly decrease `INSERT` performance
- Affect writing the data stored inside the distributed table folder into the **node which accepted your insert**. If you need to have guarantees of writing data to the underlying MergeTree tables, see durability settings (`...fsync...`) in `system.merge_tree_settings`

For **Insert limit settings** (`..._insert`) see also:

- [`distributed_foreground_insert`](/reference/settings/session-settings/distributed#distributed_foreground_insert) setting
- [`prefer_localhost_replica`](/reference/settings/session-settings/prefer#prefer_localhost_replica) setting
- `bytes_to_throw_insert` handled before `bytes_to_delay_insert`, so you should not set it to the value less then `bytes_to_delay_insert`
</Note>

**Example**

```sql
CREATE TABLE hits_all AS hits
ENGINE = Distributed(logs, default, hits[, sharding_key[, policy_name]])
SETTINGS
    fsync_after_insert=0,
    fsync_directories=0;
```

Data will be read from all servers in the `logs` cluster, from the `default.hits` table located on every server in the cluster. Data is not only read but is partially processed on the remote servers (to the extent that this is possible). For example, for a query with `GROUP BY`, data will be aggregated on remote servers, and the intermediate states of aggregate functions will be sent to the requestor server. Then data will be further aggregated.

Instead of the database name, you can use a constant expression that returns a string. For example: `currentDatabase()`.

## Clusters {#distributed-clusters}

Clusters are configured in the [server configuration file](/concepts/features/configuration/server-config/configuration-files):

```xml
<remote_servers>
    <logs>
        <!-- Inter-server per-cluster secret for Distributed queries
             default: no secret (no authentication will be performed). Shards will
             execute Distributed queries received over a remote connection as the
             user configured for the replica. The initiator checks only the
             privileges on the Distributed table, and the shard checks the
             privileges of the configured user. A local replica
             (prefer_localhost_replica) executes the query as the querying user.

             If set, then Distributed queries will be validated on shards, so at least:
             - such cluster should exist on the shard,
             - such cluster should have the same secret.

             And also (and which is more important), the initial_user will
             be used as current user for the query.

             The secret authenticates the queries, but it does not encrypt them
             and does not protect them from changes on the network. If the
             network between the servers is not trusted, also set
             <secure>1</secure> for the replicas.
        -->
        <!-- <secret></secret> -->

        <!-- Optional. Whether distributed DDL queries (ON CLUSTER clause) are allowed for this cluster. Default: true (allowed). -->
        <!-- <allow_distributed_ddl_queries>true</allow_distributed_ddl_queries> -->

        <shard>
            <!-- Optional. Shard weight when writing data. Default: 1. -->
            <weight>1</weight>
            <!-- Optional. The shard name.  Must be non-empty and unique among shards in the cluster. If not specified, will be empty. -->
            <name>shard_01</name>
            <!-- Optional. Whether to write data to just one of the replicas. Default: false (write data to all replicas). -->
            <internal_replication>false</internal_replication>
            <replica>
                <!-- Optional. Priority of the replica for load balancing (see also load_balancing setting). Default: 1 (less value has more priority). -->
                <priority>1</priority>
                <host>example01-01-1</host>
                <port>9000</port>
            </replica>
            <replica>
                <host>example01-01-2</host>
                <port>9000</port>
            </replica>
        </shard>
        <shard>
            <weight>2</weight>
            <name>shard_02</name>
            <internal_replication>false</internal_replication>
            <replica>
                <host>example01-02-1</host>
                <port>9000</port>
            </replica>
            <replica>
                <host>example01-02-2</host>
                <secure>1</secure>
                <port>9440</port>
            </replica>
        </shard>
    </logs>
</remote_servers>
```

Here a cluster is defined with the name `logs` that consists of two shards, each of which contains two replicas. Shards refer to the servers that contain different parts of the data (in order to read all the data, you must access all the shards). Replicas are duplicating servers (in order to read all the data, you can access the data on any one of the replicas).

Cluster names must not contain dots.

The parameters `host`, `port`, and optionally `user`, `password`, `secure`, `compression`, `bind_host` are specified for each server:

| Parameter     | Description                                                                                                                                                                                                                                                                                                                              | Default Value |
|---------------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------------|
| `host`        | The address of the remote server. You can use either the domain or the IPv4 or IPv6 address. If you specify the domain, the server makes a DNS request when it starts, and the result is stored as long as the server is running. If the DNS request fails, the server does not start. If you change the DNS record, restart the server. | -            |
| `port`        | The TCP port for messenger activity (`tcp_port` in the config, usually set to 9000). Not to be confused with `http_port`.                                                                                                                                                                                                                | -            |
| `user`        | Name of the user for connecting to a remote server. This user must have access to connect to the specified server. Access is configured in the `users.xml` file. For more information, see the section [Access rights](/concepts/features/security/access-rights).                                                                    | `default`    |
| `password`    | The password for connecting to a remote server (not masked).                                                                                                                                                                                                                                                                             | ''           |
| `secure`      | Whether to use a secure SSL/TLS connection. Usually also requires specifying the port (the default secure port is `9440`). The server should listen on `<tcp_port_secure>9440</tcp_port_secure>` and be configured with correct certificates. A cluster `<secret>` does not encrypt the queries and does not protect them from changes on the network, so enable `secure` if the network between the servers is not trusted. | `false`      |
| `compression` | Use data compression.                                                                                                                                                                                                                                                                                                                    | `true`       |
| `bind_host`   | The source address to use when connecting to the remote server from this node. IPv4 address only supported. Intended for advanced deployment use cases where setting the source IP address used by ClickHouse distributed queries is needed.                                                                                             | -            |

When specifying replicas, one of the available replicas will be selected for each of the shards when reading. You can configure the algorithm for load balancing (the preference for which replica to access) – see the [load_balancing](/reference/settings/session-settings/load-balancing#load_balancing) setting. If the connection with the server is not established, there will be an attempt to connect with a short timeout. If the connection failed, the next replica will be selected, and so on for all the replicas. If the connection attempt failed for all the replicas, the attempt will be repeated the same way, several times. This works in favour of resiliency, but does not provide complete fault tolerance: a remote server might accept the connection, but might not work, or work poorly.

You can specify just one of the shards (in this case, query processing should be called remote, rather than distributed) or up to any number of shards. In each shard, you can specify from one to any number of replicas. You can specify a different number of replicas for each shard.

You can specify as many clusters as you wish in the configuration.

To view your clusters, use the `system.clusters` table.

The `Distributed` engine allows working with a cluster like a local server. However, the cluster's configuration cannot be specified dynamically, it has to be configured in the server config file. Usually, all servers in a cluster will have the same cluster config (though this is not required). Clusters from the config file are updated on the fly, without restarting the server.

If you need to send a query to an unknown set of shards and replicas each time, you do not need to create a `Distributed` table – use the `remote` table function instead. See the section [Table functions](/reference/functions/table-functions/index).

## Writing data {#distributed-writing-data}

There are two methods for writing data to a cluster:

First, you can define which servers to write which data to and perform the write directly on each shard. In other words, perform direct `INSERT` statements on the remote tables in the cluster that the `Distributed` table is pointing to. This is the most flexible solution as you can use any sharding scheme, even one that is non-trivial due to the requirements of the subject area. This is also the most optimal solution since data can be written to different shards completely independently.

Second, you can perform `INSERT` statements on a `Distributed` table. In this case, the table will distribute the inserted data across the servers itself. In order to write to a `Distributed` table, it must have the `sharding_key` parameter configured (except if there is only one shard).

<Tip>
For compatible `INSERT ... SELECT` queries between `Distributed` tables that use the same cluster, [`parallel_distributed_insert_select`](/reference/settings/session-settings/parallel#parallel_distributed_insert_select) can execute the query in parallel on each shard.
</Tip>

Each shard can have a `<weight>` defined in the config file. By default, the weight is `1`. Data is distributed across shards in the amount proportional to the shard weight. All shard weights are summed up, then each shard's weight is divided by the total to determine each shard's proportion. For example, if there are two shards and the first has a weight of 1 while the second has a weight of 2, the first will be sent one third (1 / 3) of inserted rows and the second will be sent two thirds (2 / 3).

Each shard can have the `internal_replication` parameter defined in the config file. If this parameter is set to `true`, the write operation selects the first healthy replica and writes data to it. Use this if the tables underlying the `Distributed` table are replicated tables (e.g. any of the `Replicated*MergeTree` table engines). One of the table replicas will receive the write, and it will be replicated to the other replicas automatically.

If `internal_replication` is set to `false` (the default), data is written to all replicas. In this case, the `Distributed` table replicates data itself. This is worse than using replicated tables because the consistency of replicas is not checked and, over time, they will contain slightly different data.

To select the shard that a row of data is sent to, the sharding expression is analyzed, and its remainder is taken from dividing it by the total weight of the shards. The row is sent to the shard that corresponds to the half-interval of the remainders from `prev_weights` to `prev_weights + weight`, where `prev_weights` is the total weight of the shards with the smallest number, and `weight` is the weight of this shard. For example, if there are two shards, and the first has a weight of 9 while the second has a weight of 10, the row will be sent to the first shard for the remainders from the range \[0, 9), and to the second for the remainders from the range \[9, 19).

The sharding expression can be any expression from constants and table columns that returns an integer. For example, you can use the expression `rand()` for random distribution of data, or `UserID` for distribution by the remainder from dividing the user's ID (then the data of a single user will reside on a single shard, which simplifies running `IN` and `JOIN` by users). If one of the columns is not distributed evenly enough, you can wrap it in a hash function e.g. `intHash64(UserID)`.

A simple remainder from the division is a limited solution for sharding and isn't always appropriate. It works for medium and large volumes of data (dozens of servers), but not for very large volumes of data (hundreds of servers or more). In the latter case, use the sharding scheme required by the subject area rather than using entries in `Distributed` tables.

You should be concerned about the sharding scheme in the following cases:

- Queries are used that require joining data (`IN` or `JOIN`) by a specific key. If data is sharded by this key, you can use local `IN` or `JOIN` instead of `GLOBAL IN` or `GLOBAL JOIN`, which is much more efficient.
- A large number of servers is used (hundreds or more) with a large number of small queries, for example, queries for data of individual clients (e.g. websites, advertisers, or partners). In order for the small queries to not affect the entire cluster, it makes sense to locate data for a single client on a single shard. Alternatively, you can set up bi-level sharding: divide the entire cluster into "layers", where a layer may consist of multiple shards. Data for a single client is located on a single layer, but shards can be added to a layer as necessary, and data is randomly distributed within them. `Distributed` tables are created for each layer, and a single shared distributed table is created for global queries.

Data is written in background. When inserted in the table, the data block is just written to the local file system. The data is sent to the remote servers in the background as soon as possible. The periodicity for sending data is managed by the [distributed_background_insert_sleep_time_ms](/reference/settings/session-settings/distributed-background#distributed_background_insert_sleep_time_ms) and [distributed_background_insert_max_sleep_time_ms](/reference/settings/session-settings/distributed-background#distributed_background_insert_max_sleep_time_ms) settings. The `Distributed` engine sends each file with inserted data separately, but you can enable batch sending of files with the [distributed_background_insert_batch](/reference/settings/session-settings/distributed-background#distributed_background_insert_batch) setting. This setting improves cluster performance by better utilizing local server and network resources. You should check whether data is sent successfully by checking the list of files (data waiting to be sent) in the table directory: `/var/lib/clickhouse/data/database/table/`. The number of threads performing background tasks can be set by [background_distributed_schedule_pool_size](/reference/settings/server-settings/settings/background#background_distributed_schedule_pool_size) setting.

If the server ceased to exist or had a rough restart (for example, due to a hardware failure) after an `INSERT` to a `Distributed` table, the inserted data might be lost. If a damaged data part is detected in the table directory, it is transferred to the `broken` subdirectory and no longer used.

## Reading data {#distributed-reading-data}

When querying a `Distributed` table, `SELECT` queries are sent to all shards and work regardless of how data is distributed across the shards (they can be distributed completely randomly). When you add a new shard, you do not have to transfer old data into it. Instead, you can write new data to it by using a heavier weight – the data will be distributed slightly unevenly, but queries will work correctly and efficiently.

When the `max_parallel_replicas` option is enabled, query processing is parallelized across all replicas within a single shard. For more information, see the section [max_parallel_replicas](/reference/settings/session-settings/max#max_parallel_replicas).

To learn more about how distributed `in` and `global in` queries are processed, refer to [this](/reference/statements/in#distributed-subqueries) documentation.

## Virtual columns {#virtual-columns}

#### _Shard_num {#_shard_num}

`_shard_num` — Contains the `shard_num` value from the table `system.clusters`. Type: [UInt32](/reference/data-types/int-uint).

<Note>
Since [`remote`](/reference/functions/table-functions/remote) and [`cluster`](/reference/functions/table-functions/cluster) table functions internally create temporary Distributed table, `_shard_num` is available there too.
</Note>

**See Also**

- [Virtual columns](/reference/engines/table-engines/index#table_engines-virtual_columns) description
- [`background_distributed_schedule_pool_size`](/reference/settings/server-settings/settings/background#background_distributed_schedule_pool_size) setting
- [`shardNum()`](/reference/functions/regular-functions/other-functions#shardNum) and [`shardCount()`](/reference/functions/regular-functions/other-functions#shardCount) functions
)DOCS_MD",
        .syntax = "ENGINE = Distributed(cluster, database, table[, sharding_key[, policy_name]])",
        .related = {"Merge"}});
}

void registerStorageRemote(StorageFactory & factory);
void registerStorageRemote(StorageFactory & factory)
{
    /// The `Remote` and `RemoteSecure` storage engines accept the same arguments as the
    /// `remote` and `remoteSecure` table functions and create a `StorageDistributed` over a
    /// cluster built on the fly from the supplied addresses. This is the persistent counterpart
    /// of `CREATE TABLE ... AS remote(...)`.
    auto create = [](const StorageFactory::Arguments & args, bool secure) -> StoragePtr
    {
        auto help_message = PreformattedMessage::create(
            "Storage engine '{}' requires from 1 to 6 parameters: "
            "<addresses pattern> [, <name of remote database>, <name of remote table>] [, username[, password], sharding_key]",
            secure ? "RemoteSecure" : "Remote");

        if (args.engine_args.empty())
            throw Exception(help_message, ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH);

        auto parsed = parseRemoteFunctionArguments(
            args.engine_args,
            args.getLocalContext(),
            /* name = */ "remote",
            /* is_cluster_function = */ false,
            secure,
            help_message,
            /* dependent_table_id = */ &args.table_id,
            RemoteDescriptionCaller{
                fmt::format("Table engine '{}'", secure ? "RemoteSecure" : "Remote"),
                TABLE_FUNCTION_REMOTE_MAX_ADDRESSES_SETTING,
                /*listing_alternative=*/ {}},
            /* limit_total_addresses = */ !isReplayedTableDefinition(args.mode, args.query, args.getLocalContext()));

        DistributedSettings distributed_settings = args.getContext()->getDistributedSettings();
        if (args.storage_def->settings)
            distributed_settings.loadFromQuery(*args.storage_def);

        finalizeDistributedSettings(distributed_settings, args.getContext());

        bool has_local_shard = false;
        for (const auto & shard_info : parsed.cluster->getShardsInfo())
        {
            if (shard_info.isLocal())
            {
                has_local_shard = true;
                break;
            }
        }

        /// When the structure is not specified, infer it from the remote table under the user's
        /// context. `StorageDistributed` stores only the global context and would otherwise infer
        /// the structure under it, bypassing the `SHOW_COLUMNS` access check in
        /// `getStructureOfRemoteTableInShard` for a local shard — that would let a user who can
        /// create a `Remote` table read the schema of a local table they are not allowed to describe.
        ///
        /// When the target is a table function (e.g. `view(...)`, `numbers(...)`) and the cluster
        /// contains a local shard, the function must be analyzed under the user's context even when
        /// the columns are given explicitly: otherwise a persisted
        /// `Remote('127.0.0.1', view(SELECT ... FROM secret), ...)` could later route the query back
        /// to this server under the engine credentials, while `CREATE` never validated the creator's
        /// access to the function's underlying tables. For a local shard,
        /// `getStructureOfRemoteTableInShard` runs the table function through
        /// `getActualTableStructureWithAccess`, which performs exactly that check.
        ///
        /// These access checks validate the user-supplied definition and must run when it is first
        /// introduced: a `CREATE`, a user `ATTACH` query that carries a full definition, or a backup
        /// `RESTORE` (which brings in a new definition under the restoring user). When the table is
        /// loaded from already-validated metadata that lives on this server (server startup, or a
        /// `Replicated` database replaying a definition it stored in Keeper, which shares `args.mode`
        /// with an ordinary secondary-replica `CREATE` and so is carried on the context instead),
        /// re-running them is unnecessary. The inference still runs unconditionally when the structure
        /// was omitted, because then it is the only source of the table's columns.
        ///
        /// `isLoadingFromExistingMetadata` covers server startup (`FORCE_ATTACH`) and the legacy
        /// `force_restore_data` flag (`FORCE_RESTORE`): the definition already lives on disk and was
        /// validated when it was first created on this server, so no check is re-run. A short
        /// `ATTACH TABLE t` query, and the tables loaded by an `ATTACH DATABASE` query, reach here
        /// with `args.mode == ATTACH`, but their definitions are likewise read back from the metadata
        /// stored on this server (`attach_short_syntax`), not supplied by the user, so they are the
        /// same existing-metadata case: only an `ATTACH` query that carries a full definition
        /// introduces one that still needs validation.
        ///
        /// A backup `RESTORE` is different: it reaches here with `args.mode == RESTORE` and
        /// `args.is_restore_from_backup`, introducing the definition under a possibly different user, so it
        /// must be validated like a `CREATE`. Both the plain local-shard `SELECT`/`INSERT` check below and
        /// the table-function analysis run for it, otherwise a user who can restore could smuggle in
        /// `Remote('127.0.0.1', protected_db, protected_table, 'default')` or
        /// `Remote('127.0.0.1', merge(db, '^protected$'), 'default')` and reach a local target they cannot
        /// access directly, even though a direct `CREATE` would be rejected.
        ///
        /// The one concession for a table-function target on restore is that the analysis is allowed to
        /// fail for reasons other than access control: the target's underlying tables may legitimately be
        /// absent in the restore environment (e.g. the table matched by `merge(...)` was dropped since the
        /// backup was taken), and a valid persisted table must still be restorable in that case. An
        /// access-control failure (`ACCESS_DENIED`) is always fatal — it is the exact case a direct
        /// `CREATE` would reject and the only one that could let the restoring user reach a local target
        /// they cannot access. Any other failure means the target could not be analyzed (and therefore
        /// cannot be read either, so there is nothing to leak), so the restore proceeds with the columns
        /// carried in the backup metadata.
        const bool loading_from_existing_metadata = isLoadingFromExistingMetadata(args.mode)
            || args.query.attach_short_syntax
            || args.getLocalContext()->isRecoveryFromStoredMetadata();

        ColumnsDescription columns = args.columns;

        /// The table-function target must be analyzed under the user's context whenever the definition is
        /// freshly introduced (`CREATE`, a full-definition `ATTACH`, or backup `RESTORE`) and can route
        /// back to a local shard; only loads of already-validated stored metadata (server startup, short
        /// `ATTACH`, `Replicated` database recovery) skip it.
        const bool analyze_table_function_target
            = has_local_shard && parsed.remote_table_function_ptr && !loading_from_existing_metadata;

        if (columns.empty() || analyze_table_function_target)
        {
            /// When the structure was carried in the definition, the analysis runs purely for its access
            /// side effect, so on restore a non-access failure (absent target) may be tolerated. When the
            /// structure was omitted, the analysis is the only source of columns and must always succeed.
            const bool tolerate_absent_target = !columns.empty() && args.is_restore_from_backup;

            try
            {
                ColumnsDescription inferred = getStructureOfRemoteTable(
                    *parsed.cluster,
                    parsed.remote_table_id,
                    args.getLocalContext(),
                    parsed.remote_table_function_ptr);
                if (columns.empty())
                    columns = inferred.cloneNamesTypesAndDefaults();
            }
            catch (const Exception & e)
            {
                if (!tolerate_absent_target || e.code() == ErrorCodes::ACCESS_DENIED)
                    throw;

                /// The target could not be analyzed for a reason other than access control (e.g. the
                /// table matched by `merge(...)` was dropped since the backup was taken). The restore
                /// proceeds with the columns carried in the backup metadata, but the swallowed error is
                /// logged rather than silently discarded, so a genuine problem is not hidden.
                LOG_WARNING(
                    getLogger(secure ? "RemoteSecure" : "Remote"),
                    "Could not analyze the table function target of {} during RESTORE; proceeding with "
                    "the columns from the backup metadata. Error: {}",
                    args.table_id.getNameForLogs(),
                    getExceptionMessage(e, /* with_stacktrace = */ true));
            }
        }

        /// If the cluster contains a local shard, a query against this table can be routed back to
        /// this server under the credentials supplied to the engine (e.g. with `prefer_localhost_replica = 0`),
        /// bypassing the caller's access rights on the local target. `TableFunctionRemote::executeImpl`
        /// guards against this with a local-shard `SELECT`/`INSERT` check; mirror it here under the user's
        /// context. A persistent table can be used for both reading and writing, so require both privileges.
        /// For a table-function target, `parsed.remote_table_id` is the meaningless parser default
        /// (`system.one`), so checking it would be both wrong and a spurious rejection of harmless
        /// targets like `numbers(...)`; the equivalent validation is performed above by analyzing the
        /// function itself. Unlike the re-analysis above, this check also runs on a backup `RESTORE`.
        if (has_local_shard && !parsed.remote_table_function_ptr && !loading_from_existing_metadata)
        {
            args.getLocalContext()->checkAccess(AccessType::SELECT, parsed.remote_table_id);
            args.getLocalContext()->checkAccess(AccessType::INSERT, parsed.remote_table_id);
        }

        return std::make_shared<StorageDistributed>(
            args.table_id,
            columns,
            args.constraints,
            args.comment,
            parsed.remote_table_id.database_name,
            parsed.remote_table_id.table_name,
            /* cluster_name_ = */ String{},
            /// The sharding key of a fresh definition is analyzed with the access rights of the user of this context.
            args.getLocalContext(),
            parsed.sharding_key,
            /* storage_policy_name_ = */ "default",
            args.relative_data_path,
            distributed_settings,
            args.mode,
            isFreshDefinition(args.mode),
            std::move(parsed.cluster),
            std::move(parsed.remote_table_function_ptr),
            /* is_remote_function_ = */ true);
    };

    StorageFactory::StorageFeatures features
    {
        .supports_settings = true,
        .supports_parallel_insert = true,
        .supports_schema_inference = true,
        .source_access_type = AccessTypeObjects::Source::REMOTE,
        .named_collection_argument = true,
        .has_builtin_setting_fn = DistributedSettings::hasBuiltin,
        .stores_no_table_data = true,
        .supports_quantized_codec = true,
        .is_expression_argument_fn = isRemoteExpressionArgument,
    };

    const String common_description = R"DOCS_MD(
The `Remote` and `RemoteSecure` table engines create a persistent table over one or more remote ClickHouse servers. They are the persistent counterparts of the [`remote` and `remoteSecure`](/reference/functions/table-functions/remote) table functions and are implemented on top of the [`Distributed`](/reference/engines/table-engines/special/distributed) table engine: the table stores no data of its own and forwards queries to the remote servers, with reads parallelized across shards. Available from ClickHouse 26.7.

Reach for them for the same jobs as `Distributed`, but when defining a cluster in the server configuration is impractical or impossible — for example in ClickHouse Cloud, where `Distributed` is unavailable. The difference is only how the servers are configured: a `Distributed` table reads its shards and replicas from the `<remote_servers>` section of the server configuration file, while a `Remote` or `RemoteSecure` table takes them from the address expression, with the credentials supplied positionally or, as recommended, in a [named collection](/concepts/features/configuration/server-config/named-collections).

`Remote` connects over the plain TCP port (`tcp_port`, `9000` by default) and `RemoteSecure` over a secure TLS connection on the secure TCP port (`tcp_port_secure`, `9440` by default), when the port is omitted.

The engine is exposed as `Distributed` in `system.tables.engine`; use `SHOW CREATE TABLE` to see the `Remote` or `RemoteSecure` declaration you wrote. The password is masked (`[HIDDEN]`) in `SHOW CREATE TABLE` whether it is given positionally or through a named collection. A named collection additionally keeps the password out of the table's on-disk `.sql` metadata file and lets it be rotated in one place, which is why it is the recommended way to configure these engines. `ALTER NAMED COLLECTION` does not reach a table that already exists; such a table picks up the rotated value after a `DETACH TABLE` / `ATTACH TABLE` or a server restart.

## Creating a table {#creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name
(
    name1 [type1],
    name2 [type2],
    ...
) ENGINE = Remote(addresses_expr[, db, table, user[, password], sharding_key])
[SETTINGS name = value, ...]
```

`RemoteSecure` takes the same arguments and connects over TLS. The table structure may be omitted, in which case it is inferred from the remote table. This is the persistent equivalent of `CREATE TABLE ... AS remote(...)`.

The recommended way to supply the connection parameters is a [named collection](/concepts/features/configuration/server-config/named-collections) — see [Example of using named collections with the Remote/RemoteSecure table engines](/concepts/features/configuration/server-config/named-collections#example-of-using-named-collections-with-the-remoteremotesecure-table-engines), which also shows how a collection describes shards and replicas and the `sharding_key`.

### Arguments {#arguments}

The arguments are interpreted exactly as for the [`remote` and `remoteSecure`](/reference/functions/table-functions/remote#parameters) table functions:

| Argument | Description |
|---|---|
| `addresses_expr` | One or more remote server addresses, in the form `host` or `host:port`. The `host` may be a server name or an IPv4/IPv6 address (an IPv6 address must be given in `[]`). Several addresses are combined with commas and [brace patterns](/reference/functions/table-functions/remote#globs-in-addresses): `,`, `{a,b,c}` and `{N..M}` add shards (servers holding different data, read in parallel), while `{a\|b}` lists the replicas of a shard (interchangeable copies; with the default `load_balancing`, one is chosen per query and the rest serve as failover). When the port is omitted, `Remote` uses the plain TCP port (`tcp_port`, `9000` by default) and `RemoteSecure` uses the secure TCP port (`tcp_port_secure`, `9440` by default). A `port` argument (or `port` collection key) is appended only to the last address of a comma-separated list, so write each `host:port` directly in the address expression for such a list; a port suffix is copied into every expansion of a brace pattern. |
| `db` | Remote database name. If `db` and `table` are omitted, `system.one` is used. |
| `table` | Remote table name. |
| `user` | Remote user name. Optional, default: `default`. |
| `password` | Remote user password. Optional, default: empty. |
| `sharding_key` | Sharding key expression that distributes inserted rows across shards. Optional, but give it in the engine definition rather than in a named collection: a `sharding_key` stored in the collection is accepted at `CREATE` and then ignored, and an `INSERT` into a multi-shard table then fails because no sharding key is effectively set. |

### Settings {#settings}

The [settings of the created storage](/reference/engines/table-engines/special/distributed#distributed-settings), such as `skip_unavailable_shards`, are specified after the engine definition:

```sql
CREATE TABLE remote_one ENGINE = Remote('127.0.0.1', system, one) SETTINGS skip_unavailable_shards = 1;
```

Note that the `remote` and `remoteSecure` table functions accept the `SETTINGS` clause among their arguments instead, `remote('127.0.0.1', system.one, SETTINGS skip_unavailable_shards = 1)`, because a table function has nowhere else to put it; the engines do not accept that form.

### Read-only table-function targets {#read-only-table-function-targets}

The target may also be a table function, for example `Remote('127.0.0.1', numbers(10))` or `Remote('127.0.0.1', merge(db, '^table_'))`. Such a table is read-only: there is no remote table to insert into, so `INSERT` is rejected with a `NOT_IMPLEMENTED` exception. This read-only limitation applies equally to the `remote` and `remoteSecure` table functions: `SELECT` and `INSERT` are both supported for an ordinary `db`/`table` target, but a table-function target (`remote('127.0.0.1', numbers(10))`) is read-only for the same reason.

**See Also**

- [`remote` and `remoteSecure`](/reference/functions/table-functions/remote) table functions
- [`Distributed`](/reference/engines/table-engines/special/distributed) table engine
- [`Remote` and `RemoteSecure`](/reference/engines/database-engines/remote) database engines
- [Named collections](/concepts/features/configuration/server-config/named-collections)
)DOCS_MD";

    factory.registerStorage("Remote", [create](const StorageFactory::Arguments & args)
    {
        return create(args, /* secure = */ false);
    }, remoteSecretArguments(), features,
    Documentation{
        .description = common_description,
        .syntax = "ENGINE = Remote(addresses_expr[, db, table, user[, password], sharding_key]) [SETTINGS name = value, ...]",
        .related = {"Distributed"}});

    factory.registerStorage("RemoteSecure", [create](const StorageFactory::Arguments & args)
    {
        return create(args, /* secure = */ true);
    }, remoteSecretArguments(), features,
    Documentation{
        .description = common_description,
        .syntax = "ENGINE = RemoteSecure(addresses_expr[, db, table, user[, password], sharding_key]) [SETTINGS name = value, ...]",
        .related = {"Distributed"}});
}

bool StorageDistributed::initializeDiskOnConfigChange(const std::set<String> & new_added_disks)
{
    if (!storage_policy || !data_volume)
        return true;

    auto new_storage_policy = getContext()->getStoragePolicy(storage_policy->getName());
    auto new_data_volume = new_storage_policy->getVolume(0);
    if (new_storage_policy->getVolumes().size() > 1)
        LOG_WARNING(log, "Storage policy for Distributed table has multiple volumes. "
                            "Only {} volume will be used to store data. Other will be ignored.", data_volume->getName());

    std::atomic_store(&storage_policy, new_storage_policy);
    std::atomic_store(&data_volume, new_data_volume);

    for (auto & disk : data_volume->getDisks())
    {
        if (new_added_disks.contains(disk->getName()))
        {
            initializeDirectoryQueuesForDisk(disk);
        }
    }

    return true;
}
}
