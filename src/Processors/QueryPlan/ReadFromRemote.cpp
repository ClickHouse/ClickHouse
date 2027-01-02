#include <Processors/QueryPlan/ReadFromRemote.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypeString.h>

#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/Utils.h>
#include <Planner/PlannerActionsVisitor.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/DistributedCreateLocalPlan.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <QueryPipeline/RemoteQueryExecutor.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTExplainQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/InDepthNodeVisitor.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/parseQuery.h>
#include <Processors/Sources/RemoteSource.h>
#include <Processors/Sources/DelayedSource.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/MaterializingTransform.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/PredicateRewriteVisitor.h>
#include <Interpreters/JoinedTables.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/StorageProxy.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/Context.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnString.h>
#include <Common/logger_useful.h>
#include <Common/FailPoint.h>
#include <Common/thread_local_rng.h>
#include <Core/Joins.h>
#include <Core/QueryProcessingStage.h>
#include <Core/Settings.h>
#include <Client/ConnectionPool.h>
#include <Client/ConnectionPoolWithFailover.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/MergeTree/ParallelReplicasReadingCoordinator.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>

#include <fmt/format.h>
#include <Common/StackWithMemoryTracking.h>

#include <algorithm>

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 query_plan_max_step_description_length;
    extern const SettingsUInt64 allow_experimental_parallel_reading_from_replicas;
    extern const SettingsBool async_query_sending_for_remote;
    extern const SettingsBool async_socket_for_remote;
    extern const SettingsString cluster_for_parallel_replicas;
    extern const SettingsBool extremes;
    extern const SettingsSeconds max_execution_time;
    extern const SettingsNonZeroUInt64 max_parallel_replicas;
    extern const SettingsUInt64 parallel_replicas_mark_segment_size;
    extern const SettingsBool allow_push_predicate_when_subquery_contains_with;
    extern const SettingsBool enable_optimize_predicate_expression_to_final_subquery;
    extern const SettingsBool allow_push_predicate_ast_for_distributed_subqueries;
    extern const SettingsUInt64 max_ast_elements;
    extern const SettingsUInt64 max_ast_depth;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_replica_delay_for_distributed_queries;
    extern const SettingsMaxThreads max_threads;
    extern const SettingsBool parallel_replicas_filter_pushdown;
    extern const SettingsBool parallel_replicas_allow_in_with_subquery;
    extern const SettingsMap additional_table_filters;
}

namespace ErrorCodes
{
    extern const int ALL_CONNECTION_TRIES_FAILED;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_TABLE;
    extern const int ALL_REPLICAS_ARE_STALE;
    extern const int NOT_IMPLEMENTED;
}

namespace FailPoints
{
    extern const char use_delayed_remote_source[];
    extern const char parallel_replicas_wait_for_unused_replicas[];
}

static void addConvertingActions(Pipe & pipe, const Block & header, const ContextPtr & context, bool use_positions_to_match = false)
{
    if (blocksHaveEqualStructure(pipe.getHeader(), header))
        return;

    auto match_mode = use_positions_to_match ? ActionsDAG::MatchColumnsMode::Position : ActionsDAG::MatchColumnsMode::Name;

    auto get_converting_dag = [mode = match_mode, context](const Block & block_, const Block & header_)
    {
        /// Convert header structure to expected.
        /// Also we ignore constants from result and replace it with constants from header.
        /// It is needed for functions like `now64()` or `randConstant()` because their values may be different.
        return ActionsDAG::makeConvertingActions(
            block_.getColumnsWithTypeAndName(),
            header_.getColumnsWithTypeAndName(),
            mode,
            context,
            true);
    };

    if (use_positions_to_match)
        pipe.addSimpleTransform([](const SharedHeader & stream_header) { return std::make_shared<MaterializingTransform>(stream_header); });

    auto convert_actions = std::make_shared<ExpressionActions>(get_converting_dag(pipe.getHeader(), header));
    pipe.addSimpleTransform([&](const SharedHeader & cur_header, Pipe::StreamType) -> ProcessorPtr
    {
        return std::make_shared<ExpressionTransform>(cur_header, convert_actions);
    });
}

static void enableMemoryBoundMerging(QueryProcessingStage::Enum stage, const ClusterProxy::SelectStreamFactory::Shards * shards, Context & context)
{
    if (stage != QueryProcessingStage::WithMergeableState)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot enforce sorting for ReadFromRemote step up to stage {}",
            QueryProcessingStage::toString(stage));

    context.setSetting("enable_memory_bound_merging_of_aggregation_results", true);

    if (!shards)
        return;

    for (const auto & shard : *shards)
    {
        if (!shard.query_plan)
            continue;

        auto * aggregating_step = typeid_cast<AggregatingStep *>(shard.query_plan->getRootNode()->step.get());
        if (!aggregating_step)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Cannot enable memory bound merging because the last step of remote plan is not Aggregating ({})",
                shard.query_plan->getRootNode()->step->getName());

        aggregating_step->enableMemoryBoundMerging();
    }
}

/// The remote servers read the setting in `QueryPlanOptimizationSettings`, also for a serialized plan.
static void enableGroupByTopK(QueryProcessingStage::Enum stage, size_t top_k_limit, Context & context)
{
    if (stage != QueryProcessingStage::WithMergeableState)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot enable GROUP BY top-K for remote reading up to stage {}",
            QueryProcessingStage::toString(stage));

    context.setSetting("distributed_group_by_top_k", top_k_limit);
}

static void enforceAggregationInOrder(
    QueryProcessingStage::Enum stage,
    const ClusterProxy::SelectStreamFactory::Shards * shards,
    const SortDescription & sort_description,
    bool use_explicit_sorting,
    Context & context)
{
    if (stage != QueryProcessingStage::WithMergeableState)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot enforce aggregation in order for ReadFromRemote step up to stage {}",
            QueryProcessingStage::toString(stage));

    /// An explicitly sorted local plan is ordered by the keys ascending; only a shard that sorts explicitly too matches it.
    context.setSetting("optimize_aggregation_in_order", !use_explicit_sorting);
    context.setSetting("force_aggregation_in_order", true);

    if (!shards)
        return;

    for (const auto & shard : *shards)
    {
        if (!shard.query_plan)
            continue;

        auto sorting = std::make_unique<SortingStep>(shard.query_plan->getCurrentHeader(), sort_description, 0, SortingStep::Settings(context.getSettingsRef()));
        sorting->setStepDescription("Enforce aggregation in order");
        shard.query_plan->addStep(std::move(sorting));
    }
}

/// The query sent to the remote servers must keep the secrets, while the text shown to the user
/// (a step description, which goes to `EXPLAIN` and `system.query_log`) must hide them.
/// Secrets may appear in the query even if the original query has none, e.g. after a view or an SQL UDF is inlined.
static String formattedAST(const ASTPtr & ast, bool show_secrets = true)
{
    if (!ast)
        return {};

    WriteBufferFromOwnString buf;
    IAST::FormatSettings ast_format_settings(
        /*one_line=*/true,
        /*identifier_quoting_rule=*/IdentifierQuotingRule::Always,
        /*identifier_quoting_style=*/IdentifierQuotingStyle::Backticks,
        show_secrets);
    ast->format(buf, ast_format_settings);
    return buf.str();
}

ReadFromRemote::ReadFromRemote(
    ClusterProxy::SelectStreamFactory::Shards shards_,
    SharedHeader header_,
    QueryProcessingStage::Enum stage_,
    StorageID main_table_,
    ASTPtr table_func_ptr_,
    ContextMutablePtr context_,
    ThrottlerPtr throttler_,
    Scalars scalars_,
    Tables external_tables_,
    LoggerPtr log_,
    UInt32 shard_count_,
    std::shared_ptr<const StorageLimitsList> storage_limits_,
    const String & cluster_name_,
    const String & shard_scope_identity_,
    UnavailableShardTrackerPtr unavailable_shard_tracker_)
    : SourceStepWithFilterBase(std::move(header_))
    , shards(std::move(shards_))
    , stage(stage_)
    , main_table(std::move(main_table_))
    , table_func_ptr(std::move(table_func_ptr_))
    , context(std::move(context_))
    , throttler(std::move(throttler_))
    , scalars(std::move(scalars_))
    , external_tables(std::move(external_tables_))
    , storage_limits(std::move(storage_limits_))
    , log(log_)
    , shard_count(shard_count_)
    , cluster_name(cluster_name_)
    , shard_scope_identity(shard_scope_identity_)
    , unavailable_shard_tracker(std::move(unavailable_shard_tracker_))
{
}

void ReadFromRemote::enableMemoryBoundMerging()
{
    DB::enableMemoryBoundMerging(stage, aggregation_in_order_enforced ? nullptr : &shards, *context);
}

void ReadFromRemote::enforceAggregationInOrder(const SortDescription & sort_description, bool use_explicit_sorting)
{
    DB::enforceAggregationInOrder(stage, aggregation_in_order_enforced ? nullptr : &shards, sort_description, use_explicit_sorting, *context);
    aggregation_in_order_enforced = true;
}

static ASTSelectQuery & getSelectQuery(ASTPtr ast)
{
    if (const auto * explain = ast->as<ASTExplainQuery>())
        ast = explain->getExplainedQuery();

    return ast->as<ASTSelectQuery &>();
}

/// This is an attempt to convert filters (pushed down from the plan optimizations) from ActionsDAG back to AST.
/// It should not be needed after we send a full plan for distributed queries.
ASTPtr tryBuildAdditionalFilterAST(
    const ActionsDAG & dag,
    const NameSet & projection_names,
    const UnorderedMapWithMemoryTracking<std::string, QueryTreeNodePtr> & execution_name_to_projection_query_tree,
    Tables * external_tables,
    ContextMutablePtr & context,
    VectorWithMemoryTracking<const ActionsDAG::Node *> * dropped_conjuncts,
    bool convert_sets_from_subqueries,
    size_t max_ast_elements_budget,
    size_t max_ast_depth_budget)
{
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, ASTPtr> node_to_ast;

    /// The `ActionsDAG` shares nodes, but the AST does not: when the filter uses a column of the subquery that is an
    /// expression, e.g. `x` in `SELECT (a + 1) * (a + 2) AS x ... WHERE x > 1 AND x % 2 = 0`, the whole expression
    /// of `x` is copied into the predicate at every place `x` is used. So the predicate sent to the shards can be
    /// much bigger than the filter, and fail there with `TOO_BIG_AST` or `TOO_DEEP_AST`.
    /// To avoid that, `node_to_cost` holds the number of elements and the depth of the AST built for each node,
    /// with every copy counted. When adding a conjunct to an `AND` with positive polarity (see `conjuncts_safe_to_drop`
    /// below) would exceed `max_ast_elements_budget` or `max_ast_depth_budget`, the conjunct is not sent to the shards,
    /// and the initiator applies it instead. Any other function that exceeds a budget is not converted at all.
    struct AstCost
    {
        size_t elements = 0;
        size_t depth = 0;
    };
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, AstCost> node_to_cost;
    auto fits = [&](const AstCost & cost)
    {
        return (!max_ast_elements_budget || cost.elements <= max_ast_elements_budget)
            && (!max_ast_depth_budget || cost.depth <= max_ast_depth_budget);
    };
    auto leaf_cost = [](const ASTPtr & ast) { return AstCost{ast->size(), ast->checkDepth(std::numeric_limits<size_t>::max())}; };

    /** Dropping a conjunct that cannot be converted weakens an `AND`, which is only sound where the
      * predicate is used with positive polarity. Under a `NOT` the weakened `AND` makes the whole
      * predicate stronger - `NOT (a AND b)` becomes `NOT (a)` - and the shard then drops rows that
      * the initiator-side filter can never bring back.
      *
      * So collect the chain of `AND`s hanging directly off the filter's output, which is the only
      * place where the polarity is known to be positive. A node with more than one parent may also be
      * reachable through some other function, so require a single parent while descending.
      */
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> conjuncts_safe_to_drop;
    {
        UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> num_parents;
        for (const auto & dag_node : dag.getNodes())
            for (const auto * child : dag_node.children)
                ++num_parents[child];

        auto is_and = [](const ActionsDAG::Node * candidate)
        {
            return candidate->type == ActionsDAG::ActionType::FUNCTION && candidate->function_base
                && candidate->function_base->getName() == "and";
        };

        StackWithMemoryTracking<const ActionsDAG::Node *> to_visit;
        if (is_and(dag.getOutputs().front()))
            to_visit.push(dag.getOutputs().front());

        while (!to_visit.empty())
        {
            const auto * and_node = to_visit.top();
            to_visit.pop();

            if (!conjuncts_safe_to_drop.insert(and_node).second)
                continue;

            for (const auto * child : and_node->children)
                if (is_and(child) && num_parents[child] == 1)
                    to_visit.push(child);
        }
    }

    struct Frame
    {
        const ActionsDAG::Node * node;
        size_t next_child = 0;
    };
    StackWithMemoryTracking<Frame> stack;
    stack.push({dag.getOutputs().front()});
    while (!stack.empty())
    {
        auto & frame = stack.top();
        const auto * node = frame.node;

        if (node_to_ast.contains(node))
        {
            stack.pop();
            continue;
        }

        /// Lambdas are not supported (converting back to AST is complicated).
        /// We have two cases here cause function with no capture can be constant-folded.
        if (WhichDataType(node->result_type).isFunction()
            || (node->type == ActionsDAG::ActionType::FUNCTION
                && typeid_cast<const FunctionCapture *>(node->function_base.get())))
        {
            node_to_ast[node] = nullptr;
            stack.pop();
            continue;
        }

        /// An `IgnoreSet` call has no set operand, so it cannot be written back as IN syntax.
        if (node->type == ActionsDAG::ActionType::FUNCTION
            && isNameOfInFunction(node->function_base->getName())
            && node->function_base->getName().ends_with("IgnoreSet"))
        {
            node_to_ast[node] = nullptr;
            stack.pop();
            continue;
        }

        /// Support for IN. The stored AST from the Set is taken.
        if (WhichDataType(node->result_type).isSet())
        {
            const auto & data_column = node->column->getDataColumnPtr();
            if (const auto * col_set = typeid_cast<const ColumnSet *>(data_column.get()))
            {
                if (convert_sets_from_subqueries || !typeid_cast<const FutureSetFromSubquery *>(col_set->getData().get()))
                {
                    node_to_ast[node] = col_set->getData()->getSourceAST();
                    if (node_to_ast[node])
                        node_to_cost[node] = leaf_cost(node_to_ast[node]);
                }
                else
                    node_to_ast[node] = nullptr;
            }

            stack.pop();
            continue;
        }

        if (node->column)
        {
            ASTPtr literal;
            if (constantNeedsExactLiteralSerialization(*node->column, *node->result_type))
                /// Serialize decimal-backed constants (`Decimal`/`DateTime64`/`Time64`, incl. nested) and the
                /// active member of a `Variant` exactly, so the shard cannot re-parse either into another type.
                literal = columnConstantToExactLiteralAST(node->column, 0, node->result_type, /*date_time_as_numbers=*/true);
            else
                /// Other types keep their raw Field literal. In particular a DateTime serialized as local
                /// date-time text would be ambiguous across DST overlaps in non-UTC time zones (two instants
                /// share one text, and parsing picks one side), whereas the raw Unix-timestamp literal is exact.
                literal = make_intrusive<ASTLiteral>(node->column->getField());
            /// Need to enforce type of the literal, because some type is not comparable to its native type
            /// E.g. `Date` has native type `UInt32`, but comparing `Date` with `UInt32` is not allowed.
            /// makeCastToTypeNameAST skips the wrap when the exact serialization already cast the value to
            /// the result type (scalar Decimal/DateTime64/Time64), avoiding a redundant identity cast.
            auto casted_literal = makeCastToTypeNameAST(std::move(literal), node->result_type->getName());
            node_to_cost[node] = leaf_cost(casted_literal);
            node_to_ast[node] = std::move(casted_literal);
            stack.pop();
            continue;
        }

        if (frame.next_child < node->children.size())
        {
            stack.push({node->children[frame.next_child]});
            ++frame.next_child;
            continue;
        }

        stack.pop();
        auto & res = node_to_ast[node];

        if (node->type == ActionsDAG::ActionType::INPUT)
        {
            /// The column name can be taken from the projection name, or from the projection expression.
            /// It depends on the predicate and query stage.

            if (projection_names.contains(node->result_name))
            {
                /// The input name matches the projection name. Example:
                /// SELECT x FROM (SELECT number + 1 AS x FROM remote('127.0.0.2', numbers(3))) WHERE x = 1
                /// In this case, ReadFromRemote has header `x UInt64` and filter DAG has input column with name `x`.
                /// Here, filter is applied to the whole query, and checking for projection name is reasonable.
                res = make_intrusive<ASTIdentifier>(node->result_name);
            }
            else
            {
                /// The input name matches the execution name of the projection. Example:
                /// SELECT x, y FROM (
                ///     SELECT number + 1 AS x, sum(number) AS y FROM remote('127.0.0.{1,2}', numbers(3)) GROUP BY x
                /// ) WHERE x = 1
                /// In this case, ReadFromRemote has `plus(__table1.number, 1_UInt8) UInt64` in header,
                /// and filter DAG has input column with name `plus(__table1.number, 1_UInt8)`.
                /// Here, filter is pushed down before the aggregation, and projection name can't be used.
                /// However, we can match the input with the execution name of projection query tree.
                /// Note: this may not cover all the cases.
                auto it = execution_name_to_projection_query_tree.find(node->result_name);
                if (it != execution_name_to_projection_query_tree.end())
                    /// Append full expression as an AST.
                    /// We rely on plan optimization that the result is (expected to be) valid.
                    res = it->second->toAST();
            }
            if (res)
                node_to_cost[node] = leaf_cost(res);
        }

        if (node->type == ActionsDAG::ActionType::ALIAS)
        {
            res = node_to_ast[node->children.at(0)];
            node_to_cost[node] = node_to_cost[node->children.at(0)];
        }

        if (node->type != ActionsDAG::ActionType::FUNCTION)
            continue;

        if (!node->function_base->isDeterministic() || node->function_base->isStateful())
            continue;

        auto func_name = node->function_base->getName();
        bool is_function_and = func_name == "and" && conjuncts_safe_to_drop.contains(node);

        bool has_all_args = true;
        ASTs arguments;
        /// The function node, its list of arguments, and the arguments.
        AstCost cost{2, 2};
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> too_big_children;
        for (const auto * child : node->children)
        {
            auto ast = node_to_ast[child];
            if (ast)
            {
                const auto & child_cost = node_to_cost[child];
                AstCost with_child{cost.elements + child_cost.elements, std::max(cost.depth, child_cost.depth + 2)};
                /// Only a conjunct of a positive `AND` can be left out.
                if (is_function_and && !fits(with_child))
                {
                    too_big_children.insert(child);
                    ast = nullptr;
                }
                else
                    cost = with_child;
            }
            if (!ast)
                has_all_args = false;
            else
                arguments.push_back(std::move(ast));
        }

        /// A conjunct that is left out for its size is dropped for the caller as well.
        if (!too_big_children.empty() && dropped_conjuncts)
            for (const auto * child : too_big_children)
                dropped_conjuncts->push_back(child);

        /// Allow to skip children only for an AND whose polarity is known to be positive.
        if (!is_function_and && !fits(cost))
            continue;
        if (!has_all_args && !is_function_and)
            continue;

        if (!has_all_args && dropped_conjuncts)
            for (const auto * child : node->children)
                if (!node_to_ast[child])
                    dropped_conjuncts->push_back(child);

        if (is_function_and && arguments.empty())
            continue;

        /// and() with 1 arg is not allowed. Make it AND(condition, 1)
        if (is_function_and && arguments.size() == 1)
            arguments.push_back(make_intrusive<ASTLiteral>(Field(1)));

        /// Support for GLOBAL IN.
        if (external_tables && isNameOfGlobalInFunction(func_name))
        {
            const auto * second_arg = node->children.at(1);
            const auto & data_column = second_arg->column->getDataColumnPtr();
            if (const auto * col_set = typeid_cast<const ColumnSet *>(data_column.get()))
            {
                auto future_set = col_set->getData();
                if (auto * set_from_subquery = typeid_cast<FutureSetFromSubquery *>(future_set.get());
                    set_from_subquery && set_from_subquery->getSourceAST())
                {
                    /// If the set has already been built without explicit elements
                    /// (e.g. use_index_for_in_with_subqueries_max_values was exceeded),
                    /// we cannot populate an external table from it. Skip this GLOBAL IN
                    /// predicate — the distributed filter will simply omit it.
                    if (auto existing_set = set_from_subquery->get();
                        existing_set && !existing_set->hasExplicitSetElements())
                    {
                        continue;
                    }

                    auto temporary_table_name = fmt::format("_data_{}", toString(set_from_subquery->getHash()));

                    /// Support running optimization multiple times
                    auto source_ast = set_from_subquery->getSourceAST();
                    if (auto * table_identifier = source_ast->as<ASTTableIdentifier>())
                        temporary_table_name = table_identifier->name();

                    auto & external_table = (*external_tables)[temporary_table_name];
                    if (!external_table)
                    {
                        /// Here we create a new temporary table and attach it to the FutureSetFromSubquery.
                        /// At the moment FutureSet is created, temporary table will be filled.
                        /// This should happen because filter expression on initiator needs the set as well,
                        /// and it should be built before sending the external tables.

                        /// The subquery is printed from the resolved query tree: read its table names as written.
                        auto header = InterpreterSelectQueryAnalyzer::getSampleBlock(
                            source_ast,
                            context,
                            SelectQueryOptions().positionalArgumentsAlreadyResolved().allowCompoundTableIdentifierQualification(false));
                        /// The subquery may produce columns with duplicate names
                        /// (e.g. `(x, y) GLOBAL IN (SELECT number, number FROM ...)`).
                        /// `ColumnsDescription` prohibits duplicate column names, so deduplicate
                        /// the names here. This mirrors `buildQueryTreeForShard.cpp` which performs
                        /// the same step. Column matching when the temporary table is populated and
                        /// when it is later used by the remote shard's `IN` operator is by position,
                        /// so renaming the columns is safe.
                        Block header_with_unique_names = *header;
                        makeUniqueColumnNamesInBlock(header_with_unique_names);
                        NamesAndTypesList columns = header_with_unique_names.getNamesAndTypesList();

                        auto external_storage_holder = TemporaryTableHolder(
                            context,
                            ColumnsDescription{columns},
                            ConstraintsDescription{},
                            nullptr /*query*/,
                            true /*create_for_global_subquery*/);

                        external_table = external_storage_holder.getTable();
                        set_from_subquery->setExternalTable(external_table);

                        context->addExternalTable(temporary_table_name, std::move(external_storage_holder));
                    }

                    node_to_ast[second_arg] = make_intrusive<ASTIdentifier>(temporary_table_name);
                    arguments[1] = node_to_ast[second_arg];
                }
            }
        }

        auto function = makeASTFunction(node->function_base->getName(), std::move(arguments));
        res = std::move(function);
        node_to_cost[node] = cost;
    }

    /// Only the arguments of functions are checked above. The output itself can be a column of the subquery that is an
    /// expression, e.g. `x` in `SELECT ... > 0 AS x ... WHERE x`, so its size is checked here as well.
    const auto * output = dag.getOutputs().front();
    if (!fits(node_to_cost[output]))
        return nullptr;

    return node_to_ast[output];
}

/// Splices `pushed_down_filters` into `query_ast` and says whether it did. `context` is the one the rewrite
/// mutates (external tables for GLOBAL IN); `rewrite_context` is the one whose settings decide whether the
/// rewrite happens at all.
static bool addFilters(
    Tables * external_tables,
    ContextMutablePtr & context,
    const ContextPtr & rewrite_context,
    const ASTPtr & query_ast,
    const QueryTreeNodePtr & query_tree,
    const PlannerContextPtr & planner_context,
    const ActionsDAG & pushed_down_filters,
    bool to_parallel_replicas,
    VectorWithMemoryTracking<const ActionsDAG::Node *> * dropped_conjuncts = nullptr)
{
    if (!query_tree || !planner_context)
        return false;

    const auto & settings = rewrite_context->getSettingsRef();
    /// A filter pushed from an enclosing scope may have been built with other settings than the remote query runs with.
    if (!settings[Setting::allow_push_predicate_ast_for_distributed_subqueries] || rewrite_context->settingsDifferFromEnclosingScope())
        return false;

    /// A replica plans an IN with a subquery without parallel replicas if the setting forbids it, reading the whole table.
    const bool convert_sets_from_subqueries = !to_parallel_replicas || settings[Setting::parallel_replicas_allow_in_with_subquery];

    const auto * query_node = query_tree->as<QueryNode>();
    if (!query_node)
        return false;

    /// We are building a set with projection names and a map with execution names here.
    /// They are needed to substitute inputs in ActionsDAG. See comment in tryBuildAdditionalFilterAST.

    NameSet projection_names;
    for (const auto & col : query_node->getProjectionColumns())
        projection_names.insert(col.name);

    UnorderedMapWithMemoryTracking<std::string, QueryTreeNodePtr> execution_name_to_projection_query_tree;
    for (const auto & node : query_node->getProjection())
        execution_name_to_projection_query_tree[calculateActionNodeName(node, *planner_context)] = node;

    /// The predicate is added to the remote query, and the shard checks the whole query against `max_ast_elements` and
    /// `max_ast_depth`. Only the elements left by the remote query are given to the predicate, so that the conjuncts that
    /// do not fit are left out and the rest is still pushed down.
    /// `query_ast` is an `ASTSelectQuery` (possibly under an `EXPLAIN`), but the shard parses the query text, which puts
    /// the `SELECT` under an `ASTSelectWithUnionQuery` and its `ASTExpressionList`: two more elements and two more levels.
    constexpr size_t parsed_query_wrapper_size = 2;
    const size_t max_ast_elements = settings[Setting::max_ast_elements];
    const size_t max_ast_depth = settings[Setting::max_ast_depth];
    size_t predicate_elements_budget = 0;
    if (max_ast_elements)
    {
        const size_t query_elements = query_ast->size() + parsed_query_wrapper_size;
        if (query_elements >= max_ast_elements)
            return false;
        predicate_elements_budget = max_ast_elements - query_elements;
    }

    ASTPtr predicate = tryBuildAdditionalFilterAST(
        pushed_down_filters,
        projection_names,
        execution_name_to_projection_query_tree,
        external_tables,
        context,
        dropped_conjuncts,
        convert_sets_from_subqueries,
        predicate_elements_budget,
        /// The predicate is written deep into the remote query, under its `SELECT`, and only half of the limit is given
        /// to it. The rewritten query is checked against the limits anyway, see below.
        max_ast_depth / 2);
    if (!predicate)
        return false;

    auto table_expressions = extractTableExpressions(query_node->getJoinTreeNodeTyped());
    /// Case with JOIN is not supported so far.
    if (table_expressions.size() != 1)
        return false;

    /// Extract the storage snapshot, identifier (when available) and alias from the table expression.
    /// Supported cases:
    ///   - TableNode (a real table)
    ///   - TableFunctionNode (e.g. `numbers(3)`, `remote(...)`)
    ///   - QueryNode wrapping any of the above (one level of subquery)
    StorageSnapshotPtr table_snapshot;
    ASTPtr table_identifier_ast;
    String table_alias;

    auto extract_from_expression = [&](const QueryTreeNodePtr & expr) -> bool
    {
        if (const auto * tn = expr->as<TableNode>())
        {
            table_snapshot = tn->getStorageSnapshot();
            table_identifier_ast = tn->toASTIdentifier();
            table_alias = tn->getAlias();
            return true;
        }
        if (const auto * tfn = expr->as<TableFunctionNode>())
        {
            table_snapshot = tfn->getStorageSnapshot();
            /// Table functions don't have a stable database/table identifier - we only
            /// need the alias on the receiving side so `setColumnShortName` can strip it.
            table_identifier_ast = nullptr;
            table_alias = tfn->getAlias();
            return true;
        }
        return false;
    };

    if (!extract_from_expression(table_expressions.front()))
    {
        const auto * inner_query_node = table_expressions.front()->as<QueryNode>();
        if (!inner_query_node)
            return false;

        table_expressions = extractTableExpressions(inner_query_node->getJoinTreeNodeTyped());
        /// Case with JOIN is not supported so far.
        if (table_expressions.size() != 1)
            return false;

        if (!extract_from_expression(table_expressions.front()))
            return false;
    }

    TableWithColumnNamesAndTypes table_with_columns(
        table_identifier_ast ? DatabaseAndTableWithAlias(table_identifier_ast) : DatabaseAndTableWithAlias{},
        table_snapshot->getColumns(GetColumnsOptions::Kind::Ordinary));
    table_with_columns.table.alias = table_alias;

    bool optimize_final = settings[Setting::enable_optimize_predicate_expression_to_final_subquery];
    bool optimize_with = settings[Setting::allow_push_predicate_when_subquery_contains_with];

    ASTs predicates{predicate};
    PredicateRewriteVisitor::Data data(rewrite_context, predicates, table_with_columns, optimize_final, optimize_with);

    /// The rewrite adds elements of its own, and the depth of the predicate in the query is not known in advance. So the
    /// rewrite is tried on a copy first, and if the rewritten query does not fit the limits of the shard, the whole filter
    /// is left to the initiator.
    if (max_ast_elements || max_ast_depth)
    {
        ASTPtr rewritten_query = query_ast->clone();
        PredicateRewriteVisitor::Data trial_data(rewrite_context, predicates, table_with_columns, optimize_final, optimize_with);
        if (!trial_data.rewriteSubquery(getSelectQuery(rewritten_query), table_with_columns.columns.getNames()))
            return false;
        /// `IAST::checkSize` rejects more than `max_ast_elements` elements, and `IAST::checkDepth` rejects a depth equal to
        /// `max_ast_depth` or more.
        auto exceeds_limits = [&](const IAST & ast, size_t wrapper_size)
        {
            return (max_ast_elements && ast.size() + wrapper_size > max_ast_elements)
                || (max_ast_depth && ast.checkDepth(std::numeric_limits<size_t>::max()) + wrapper_size >= max_ast_depth);
        };
        if (exceeds_limits(*rewritten_query, parsed_query_wrapper_size))
            return false;

        /// The in-memory AST can be smaller than the one the shard parses from the query text: a folded constant is a single
        /// `ASTLiteral`, but e.g. an array of tuples `[(0, 0), (1, 1), ...]` is parsed back into an `array` function with a
        /// literal for every tuple. So the query is formatted as it is sent to the shard and parsed back, and it is the
        /// parsed AST, which already includes the `ASTSelectWithUnionQuery` wrapper, that is checked against the limits.
        /// If the query cannot be parsed back within the parser limits, the filter is left to the initiator as well.
        const String query_text = formattedAST(rewritten_query);
        ParserQuery parser(query_text.data() + query_text.size());
        const char * query_begin = query_text.data();
        String parse_error;
        ASTPtr parsed_query = tryParseQuery(
            parser,
            query_begin,
            query_text.data() + query_text.size(),
            parse_error,
            /* hilite = */ false,
            "remote query with pushed down filter",
            /* allow_multi_statements = */ false,
            /* max_query_size = */ 0,
            settings[Setting::max_parser_depth],
            settings[Setting::max_parser_backtracks],
            /* skip_insignificant = */ true);
        if (!parsed_query || exceeds_limits(*parsed_query, 0))
            return false;
    }

    return data.rewriteSubquery(getSelectQuery(query_ast), table_with_columns.columns.getNames());
}

ActionsDAG::NodeRawConstPtrs conjunctsLeftOutOfRemoteQuery(
    const ActionsDAG::Node & condition,
    const ASTPtr & query_ast,
    const QueryTreeNodePtr & query_tree,
    const PlannerContextPtr & planner_context,
    const ContextPtr & rewrite_context)
{
    /// The splice itself, run on copies: of the query, and of the condition as a DAG of its own, built the
    /// way the remote step builds one from what is pushed into it - the conversion's answer depends on the
    /// DAG around the condition. The copy is made node for node, so its atoms come in the same order as
    /// these. No external tables: only a `GLOBAL IN` needs them, and it cannot fix a column.
    auto atoms = ActionsDAG::extractConjunctionAtoms(&condition);
    auto dag = ActionsDAG::buildFilterActionsDAG({&condition});
    ContextMutablePtr no_context;
    VectorWithMemoryTracking<const ActionsDAG::Node *> dropped;
    if (!query_ast || !dag
        || !addFilters(nullptr, no_context, rewrite_context, query_ast->clone(), query_tree, planner_context, *dag, true, &dropped))
        return atoms;

    auto copied_atoms = ActionsDAG::extractConjunctionAtoms(dag->getOutputs().front());
    if (copied_atoms.size() != atoms.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A copy of a filter condition has {} conjuncts, the condition {}",
            copied_atoms.size(), atoms.size());

    /// A dropped node is a child of an `and` in the chain from the root, so its atoms are atoms of the root.
    ActionsDAG::NodeRawConstPtrs left_out;
    for (const auto * node : dropped)
        for (const auto * copied_atom : ActionsDAG::extractConjunctionAtoms(node))
        {
            auto it = std::ranges::find(copied_atoms, copied_atom);
            if (it == copied_atoms.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "A conjunct the conversion dropped is not one of the condition's");
            left_out.push_back(atoms[it - copied_atoms.begin()]);
        }
    return left_out;
}

static bool shardQueryHasTotals(const ClusterProxy::SelectStreamFactory::Shard & shard)
{
    const auto * select = shard.query->as<ASTSelectQuery>();
    return select && select->group_by_with_totals;
}

void ReadFromRemote::addLazyPipe(
    Pipes & pipes,
    const ClusterProxy::SelectStreamFactory::Shard & shard,
    const SharedHeader & out_header,
    size_t parallel_marshalling_threads,
    const UnavailableShardTrackerPtr & tracker)
{
    bool add_agg_info = stage == QueryProcessingStage::WithMergeableState;
    bool add_totals = false;
    bool add_extremes = false;
    bool async_read = context->getSettingsRef()[Setting::async_socket_for_remote];
    const bool async_query_sending = context->getSettingsRef()[Setting::async_query_sending_for_remote];

    if (stage == QueryProcessingStage::Complete)
    {
        add_totals = shardQueryHasTotals(shard);
        add_extremes = context->getSettingsRef()[Setting::extremes];
    }

    /// Override cluster_for_parallel_replicas to match the distributed table's cluster,
    /// same as addPipe() does. Without this, the _shard_num scalar from the distributed
    /// execution can mismatch the parallel replicas cluster shard count, causing a crash
    /// in prepareClusterForParallelReplicas (STID 5066).
    if (context->canUseTaskBasedParallelReplicas())
    {
        if (context->getSettingsRef()[Setting::cluster_for_parallel_replicas].changed)
        {
            const String cluster_for_parallel_replicas = context->getSettingsRef()[Setting::cluster_for_parallel_replicas];
            if (cluster_for_parallel_replicas != cluster_name)
                LOG_INFO(
                    log,
                    "cluster_for_parallel_replicas has been set for the query but has no effect: {}. Distributed table cluster is "
                    "used: {}",
                    cluster_for_parallel_replicas,
                    cluster_name);
        }

        LOG_TRACE(log, "Setting `cluster_for_parallel_replicas` to {}", cluster_name);
        context->setSetting("cluster_for_parallel_replicas", cluster_name);
    }

    /// The storage is only consumed by the stale-replica branch below, which applies solely to
    /// replicated tables. Table functions have an empty main table and reach this path only when the
    /// use_delayed_remote_source failpoint forces a lazy read, and that branch is skipped for them, so
    /// resolving the empty StorageID would needlessly throw. This mirrors the guard in addPipe.
    StoragePtr storage;
    if (!table_func_ptr)
    {
        const StorageID resolved_id = context->resolveStorageID(shard.main_table ? shard.main_table : main_table);
        storage = DatabaseCatalog::instance().tryGetTable(resolved_id, context);
        if (!storage)
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "Storage with id {} not found", resolved_id);
    }

    /// The temporary table of a GLOBAL IN must be attached to its set before the set is built, which happens
    /// before the lambda runs. So splice the filter now, as addPipe does; the local fallback keeps shard.query.
    ASTPtr remote_query = shard.query;
    if (filter_actions_dag)
    {
        remote_query = shard.query->clone();
        addFilters(&external_tables, context, context, remote_query, shard.query_tree, shard.planner_context, *filter_actions_dag, false);
    }

    auto lazily_create_stream = [
            my_shard = shard, my_shard_count = shard_count, my_distributed_fanout = shards.size(),
            my_unavailable_shard_tracker = tracker, my_cluster_name = cluster_name,
            query = shard.query, remote_query, header = shard.header,
            my_context = context, my_throttler = throttler, my_log = log,
            my_main_table = main_table, my_table_func_ptr = table_func_ptr,
            my_scalars = scalars, my_external_tables = external_tables,
            my_stage = stage, my_storage = storage, my_shard_scope_identity = shard_scope_identity,
            add_agg_info, add_totals, add_extremes, async_read, async_query_sending,
            parallel_marshalling_threads]() mutable
        -> QueryPipelineBuilder
    {
        auto current_settings = my_context->getSettingsRef();
        auto timeouts = ConnectionTimeouts::getTCPTimeoutsWithFailover(current_settings)
                            .getSaturated(current_settings[Setting::max_execution_time]);

        // In case reading from parallel replicas is allowed, lazy case is not triggered,
        // so in this case it's required to get only one connection from the pool
        std::vector<ConnectionPoolWithFailover::TryResult> try_results; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- assigned from `ConnectionPoolWithFailover::getManyChecked`, which returns std::vector
        std::exception_ptr exception_ptr;
        try
        {
            if (my_table_func_ptr)
                try_results = my_shard.shard_info.pool->getManyForTableFunction(timeouts, current_settings, PoolMode::GET_ONE);
            else
                try_results = my_shard.shard_info.pool->getManyChecked(
                    timeouts, current_settings, PoolMode::GET_ONE,
                    my_shard.main_table ? my_shard.main_table.getQualifiedName() : my_main_table.getQualifiedName());
        }
        catch (const Exception & ex)
        {
            exception_ptr = std::current_exception();
            if (ex.code() == ErrorCodes::ALL_CONNECTION_TRIES_FAILED)
                LOG_WARNING(getLogger("ClusterProxy::SelectStreamFactory"),
                    "Connections to remote replicas of local shard {} failed, will use stale local replica", my_shard.shard_info.shard_num);
            else
                throw;
        }

        UInt32 max_remote_delay = 0;
        for (const auto & try_result : try_results)
        {
            if (!try_result.is_up_to_date)
                max_remote_delay = std::max(try_result.delay, max_remote_delay);
        }

        bool use_delayed_remote_source = false;
        fiu_do_on(FailPoints::use_delayed_remote_source,
        {
            use_delayed_remote_source = true;
        });

        // The stale-local-replica logic below applies only to real replicated tables. A table function
        // has no local storage and reaches a lazy shard only via the failpoint, so it always reads remotely.
        if (!use_delayed_remote_source && !my_table_func_ptr)
        {
            const auto replicated_storage = castStorage<StorageReplicatedMergeTree>(my_storage, DeferredTable::Load);
            if (!replicated_storage)
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected lazy remote read from a non-replicated table: {}", my_storage->getName());
            }
            const UInt64 local_delay = replicated_storage->getAbsoluteDelay();
            const UInt64 max_allowed_delay = current_settings[Setting::max_replica_delay_for_distributed_queries];

            if (try_results.empty() && local_delay >= max_allowed_delay)
            {
                throw Exception(
                    ErrorCodes::ALL_REPLICAS_ARE_STALE,
                    "Failed to connect to other replicas and the local replica's delay is {} which is higher than max_replica_delay_for_distributed_queries",
                    local_delay
                );
            }

            if (try_results.empty() || (local_delay < max_remote_delay && local_delay < max_allowed_delay))
            {
                /// We are falling back from a remote replica to the local one. A shard limit drops
                /// rows before they reach DelayedSource, but `rows_before_limit_at_least` must include
                /// those rows. DelayedSource cannot place the counter before a plan that does not exist
                /// yet, so build this fallback without a shard limit.
                auto local_stage = my_stage;
                if (local_stage == QueryProcessingStage::WithMergeableStateAfterAggregationAndLimit)
                    local_stage = QueryProcessingStage::WithMergeableStateAfterAggregation;

                auto plan = createLocalPlan(
                    query, *header, my_context, local_stage, my_shard.shard_info.shard_num, my_shard_count);

                return std::move(*plan->buildQueryPipeline(QueryPlanOptimizationSettings(my_context), BuildQueryPipelineSettings(my_context)));
            }
        }

        /// We assumed when we caught an exception during obtaining connections, that it was possible to fallback to local replica,
        /// but it turns out to be false (likely due to manual triggering of use_delayed_remote_source failpoint),
        /// so we need to rethrow exception here, to avoid creating connections with zero replicas
        if (exception_ptr)
            std::rethrow_exception(exception_ptr);

        ConnectionPoolEntries connections;
        connections.reserve(try_results.size());
        for (auto & try_result : try_results)
            connections.emplace_back(std::move(try_result.entry));

        String query_string = formattedAST(remote_query);
        auto stage_to_use = my_shard.query_plan ? QueryProcessingStage::QueryPlan : my_stage;

        my_scalars["_shard_num"] = ClusterProxy::makeShardNumScalar(my_shard.shard_info.shard_num, my_shard_scope_identity);
        auto remote_query_executor = std::make_shared<RemoteQueryExecutor>(
            std::move(connections), query_string, header, my_context, my_throttler, my_scalars, my_external_tables, stage_to_use,
            my_shard.query_plan, /*extension=*/std::nullopt, my_shard.shard_info.pool);
        remote_query_executor->setLogger(my_log);
        remote_query_executor->setShardScope({.cluster = my_cluster_name, .shard_num = my_shard.shard_info.shard_num});
        remote_query_executor->setQueryPlanFallbackStage(my_stage);
        remote_query_executor->setDistributedFanout(my_distributed_fanout);
        /// Attach the shared tracker so exception-based shard skips on the lazy path are also bounded by
        /// `max_skip_unavailable_shards_num` / `max_skip_unavailable_shards_ratio`, like the non-lazy path.
        remote_query_executor->setUnavailableShardTracker(my_unavailable_shard_tracker);

        auto pipe = createRemoteSourcePipe(
            remote_query_executor, add_agg_info, add_totals, add_extremes, async_read, async_query_sending, parallel_marshalling_threads);
        QueryPipelineBuilder builder;
        builder.init(std::move(pipe));
        return builder;
    };

    pipes.emplace_back(createDelayedPipe(shard.header, lazily_create_stream, add_totals, add_extremes));
    addConvertingActions(pipes.back(), *out_header, context);
}

namespace
{

/// Counts the tables that a shard query reads, except for the external ones, which every replica gets in full.
struct ShardQueryTablesMatcher
{
    struct Data
    {
        const Tables & external_tables;
        size_t tables = 0;
        bool only_rows_of_left_table = true;
    };

    static bool needChildVisit(const ASTPtr &, const ASTPtr &) { return true; }

    static void visit(const ASTPtr & ast, Data & data)
    {
        if (const auto * table = ast->as<ASTTableIdentifier>())
        {
            if (table->compound() || !data.external_tables.contains(table->name()))
                ++data.tables;
        }
        else if (const auto * table_expression = ast->as<ASTTableExpression>())
        {
            if (table_expression->table_function)
                ++data.tables;
        }
        else if (const auto * join = ast->as<ASTTableJoin>())
        {
            if (join->kind != JoinKind::Left && !(join->kind == JoinKind::Inner && join->strictness == JoinStrictness::All))
                data.only_rows_of_left_table = false;
        }
    }
};

/// The offset of a replica applies to every table of the query. So the results of several replicas cannot add up to
/// the result of the shard if the query reads more than one table, or if a join returns rows that are not from it.
bool shardQueryReadsOneTable(const ASTPtr & query, const Tables & external_tables, const ContextPtr & context)
{
    /// These filters are sent as a setting, not in the text of the query, and they can read other tables.
    if (!context->getSettingsRef()[Setting::additional_table_filters].value.empty())
        return false;

    /// The filter by a custom key applies to external tables too.
    if (context->canUseParallelReplicasCustomKey() && !external_tables.empty())
        return false;

    ShardQueryTablesMatcher::Data data{.external_tables = external_tables};
    ConstInDepthNodeVisitor<ShardQueryTablesMatcher, true>(data).visit(query);
    return data.tables == 1 && data.only_rows_of_left_table;
}

}

void ReadFromRemote::addPipe(
    Pipes & pipes,
    const ClusterProxy::SelectStreamFactory::Shard & shard,
    const SharedHeader & out_header,
    size_t parallel_marshalling_threads,
    const UnavailableShardTrackerPtr & tracker)
{
    bool add_agg_info = stage == QueryProcessingStage::WithMergeableState;
    bool add_totals = false;
    bool add_extremes = false;
    bool async_read = context->getSettingsRef()[Setting::async_socket_for_remote];
    bool async_query_sending = context->getSettingsRef()[Setting::async_query_sending_for_remote];
    if (stage == QueryProcessingStage::Complete)
    {
        add_totals = shardQueryHasTotals(shard);
        add_extremes = context->getSettingsRef()[Setting::extremes];
    }

    scalars["_shard_num"] = ClusterProxy::makeShardNumScalar(shard.shard_info.shard_num, shard_scope_identity);

    if (context->canUseTaskBasedParallelReplicas())
    {
        if (context->getSettingsRef()[Setting::cluster_for_parallel_replicas].changed)
        {
            const String cluster_for_parallel_replicas = context->getSettingsRef()[Setting::cluster_for_parallel_replicas];
            if (cluster_for_parallel_replicas != cluster_name)
                LOG_INFO(
                    log,
                    "cluster_for_parallel_replicas has been set for the query but has no effect: {}. Distributed table cluster is "
                    "used: {}",
                    cluster_for_parallel_replicas,
                    cluster_name);
        }

        LOG_TRACE(log, "Setting `cluster_for_parallel_replicas` to {}", cluster_name);
        context->setSetting("cluster_for_parallel_replicas", cluster_name);
    }

    /// parallel replicas custom key case
    if (shard.shard_filter_generator)
    {
        for (size_t i = 0; i < shard.shard_info.per_replica_pools.size(); ++i)
        {
            auto query = shard.query->clone();
            auto & select_query = getSelectQuery(query);
            auto shard_filter = shard.shard_filter_generator(i + 1);
            if (shard_filter)
            {
                auto where_expression = select_query.where();
                if (where_expression)
                    shard_filter = makeASTFunction("and", where_expression, shard_filter);

                select_query.setExpression(ASTSelectQuery::Expression::WHERE, std::move(shard_filter));
            }

            const String query_string = formattedAST(query);

            if (!priority_func_factory.has_value())
                priority_func_factory = GetPriorityForLoadBalancing(LoadBalancing::ROUND_ROBIN, randomSeed());

            GetPriorityForLoadBalancing::Func priority_func
                = priority_func_factory->getPriorityFunc(LoadBalancing::ROUND_ROBIN, 0, shard.shard_info.pool->getPoolSize());

            auto stage_to_use = shard.query_plan ? QueryProcessingStage::QueryPlan : stage;

            auto remote_query_executor = std::make_shared<RemoteQueryExecutor>(
                shard.shard_info.pool,
                query_string,
                shard.header,
                context,
                throttler,
                scalars,
                external_tables,
                stage_to_use,
                shard.query_plan,
                std::nullopt,
                priority_func);
            remote_query_executor->setLogger(log);
            remote_query_executor->setShardScope({.cluster = cluster_name, .shard_num = shard.shard_info.shard_num});
            remote_query_executor->setQueryPlanFallbackStage(stage);
            remote_query_executor->setPoolMode(PoolMode::GET_ONE);
            remote_query_executor->setDistributedFanout(shards.size() * shard.shard_info.per_replica_pools.size());
            remote_query_executor->setUnavailableShardTracker(tracker);

            if (!table_func_ptr)
                remote_query_executor->setMainTable(shard.main_table ? shard.main_table : main_table);

            pipes.emplace_back(
                createRemoteSourcePipe(remote_query_executor, add_agg_info, add_totals, add_extremes, async_read, async_query_sending, parallel_marshalling_threads));
            addConvertingActions(pipes.back(), *output_header, context);
        }
    }
    else
    {
        if (filter_actions_dag)
            addFilters(&external_tables, context, context, shard.query, shard.query_tree, shard.planner_context, *filter_actions_dag, false);

        const String query_string = formattedAST(shard.query);
        auto stage_to_use = shard.query_plan ? QueryProcessingStage::QueryPlan : stage;

        auto remote_query_executor = std::make_shared<RemoteQueryExecutor>(
            shard.shard_info.pool,
            query_string,
            shard.header,
            context,
            throttler,
            scalars,
            external_tables,
            stage_to_use,
            shard.query_plan);
        remote_query_executor->setLogger(log);
        remote_query_executor->setShardScope({.cluster = cluster_name, .shard_num = shard.shard_info.shard_num});
        remote_query_executor->setQueryPlanFallbackStage(stage);
        remote_query_executor->setDistributedFanout(shards.size());
        remote_query_executor->setUnavailableShardTracker(tracker);

        // Several connections to a shard are correct only when every replica reads its own part of the data,
        // which is the case only for the offset based modes (`SAMPLING_KEY`, `CUSTOM_KEY_SAMPLING`,
        // `CUSTOM_KEY_RANGE`), where the query sent to a replica carries the corresponding filter.
        // The replicas then share one port, so a read whose consumer needs stream order uses one replica.
        //
        // In every other case a replica executes the whole query, so there should be a single connection
        // to a shard, otherwise the result of the shard is multiplied by the number of the connections:
        //   * with parallel reading from replicas (`ParallelReplicasMode::READ_TASKS`) the replica we
        //     connect to instantiates the coordinator which manages the reading on the whole shard and
        //     returns the result of the shard, so several connections mean several coordinators;
        //   * with parallel replicas disabled, or not applicable for any other reason (e.g. by
        //     `automatic_parallel_replicas_mode`), a replica just executes the query over all of its
        //     data.
        const bool may_read_from_several_replicas = context->canUseOffsetParallelReplicas() && allow_reading_shard_from_several_replicas;
        if (may_read_from_several_replicas && shardQueryReadsOneTable(shard.query, external_tables, context))
        {
            remote_query_executor->setPoolMode(PoolMode::GET_MANY);
        }
        else
        {
            if (may_read_from_several_replicas)
                LOG_DEBUG(log, "Reading shard {} from one replica, the parts of the result of its query cannot be combined", shard.shard_info.shard_num);
            remote_query_executor->setPoolMode(PoolMode::GET_ONE);
        }

        if (!table_func_ptr)
            remote_query_executor->setMainTable(shard.main_table ? shard.main_table : main_table);

        pipes.emplace_back(
            createRemoteSourcePipe(remote_query_executor, add_agg_info, add_totals, add_extremes, async_read, async_query_sending, parallel_marshalling_threads));
        addConvertingActions(pipes.back(), *out_header, context);
    }
}

Pipes ReadFromRemote::addPipes(
    const ClusterProxy::SelectStreamFactory::Shards & used_shards,
    const SharedHeader & out_header,
    const UnavailableShardTrackerPtr & tracker)
{
    Pipes pipes;

    for (const auto & shard : used_shards)
    {
        const size_t parallel_marshalling_threads
            = context->getSettingsRef()[Setting::max_threads] / used_shards.size()
            + (context->getSettingsRef()[Setting::max_threads] % used_shards.size() != 0);
        if (shard.lazy)
            addLazyPipe(pipes, shard, out_header, parallel_marshalling_threads, tracker);
        else
            addPipe(pipes, shard, out_header, parallel_marshalling_threads, tracker);
    }

    return pipes;
}

void ReadFromRemote::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    if (context->canUseOffsetParallelReplicas() && !allow_reading_shard_from_several_replicas)
        LOG_DEBUG(log, "Reading every shard from one replica, the consumers of the read may depend on the order of its streams");

    /// A shard gets its remote query only when its source first runs, and a query that fails is cancelled
    /// before the shards that have not got it yet. With the sources in the order of the cluster definition,
    /// the first shards also run the remote queries of every distributed query that fails later, and they
    /// get overloaded while the last shards are idle. Creating the sources in random order spreads that work.
    ///
    /// Whole shards are shuffled, not the resulting pipes: with a custom key for parallel replicas, `addPipe`
    /// adds several pipes for one shard. So the order of the streams of one shard, which the memory efficient
    /// merge of two-level aggregation and the aggregation in order rely on, does not change.
    ///
    /// With totals, the order of the shards is kept: `uniteTotals` in `Pipe.cpp` returns the totals of the
    /// first shard that has any instead of combining them.
    if (shards.size() > 1 && !hasTotals())
    {
        std::shuffle(shards.begin(), shards.end(), thread_local_rng);
        LOG_TRACE(log, "Reading from {} shards in random order", shards.size());
    }

    Pipes pipes = addPipes(shards, output_header, unavailable_shard_tracker);

    /// One pipe per executor, so the built pipes are this query's complete unit count.
    if (unavailable_shard_tracker)
    {
        if (pipes.size() > shards.size())
            unavailable_shard_tracker->registerExtraUnits(pipes.size() - shards.size());
        unavailable_shard_tracker->seal();
    }

    auto pipe = Pipe::unitePipes(std::move(pipes));

    for (const auto & processor : pipe.getProcessors())
        processor->setStorageLimits(storage_limits);

    pipeline.init(std::move(pipe));
}

static ASTPtr makeExplain(const ExplainPlanOptions & options, ASTPtr query)
{
    auto explain_settings = make_intrusive<ASTSetQuery>();
    explain_settings->is_standalone = false;
    explain_settings->changes = options.toSettingsChanges();

    auto explain_query = make_intrusive<ASTExplainQuery>(ASTExplainQuery::ExplainKind::QueryPlan);
    explain_query->setExplainedQuery(query);
    explain_query->setSettings(explain_settings);

    return explain_query;
}

static ASTPtr makeExplainPipeline(bool header, bool distributed, bool compact_repeated_processor_chains, ASTPtr query)
{
    auto explain_settings = make_intrusive<ASTSetQuery>();
    explain_settings->is_standalone = false;
    explain_settings->changes.emplace_back("header", int(header));
    explain_settings->changes.emplace_back("distributed", int(distributed));
    if (compact_repeated_processor_chains)
        explain_settings->changes.emplace_back("compact_repeated_processor_chains", 1);

    auto explain_query = make_intrusive<ASTExplainQuery>(ASTExplainQuery::ExplainKind::QueryPipeline);
    explain_query->setExplainedQuery(query);
    explain_query->setSettings(explain_settings);

    return explain_query;
}

static void formatExplain(IQueryPlanStep::FormatSettings & settings, Pipes pipes)
{
    String prefix(settings.offset + settings.base_indent, settings.indent_char);
    for (auto & pipe : pipes)
    {
        QueryPipeline pipeline(std::move(pipe));
        PullingPipelineExecutor executor(pipeline);

        Chunk chunk;
        while (executor.pull(chunk))
        {
            if (!chunk.hasColumns() || !chunk.hasRows())
                continue;

            const auto & col = chunk.getColumns().front();
            size_t num_rows = col->size();

            for (size_t row = 0; row < num_rows; ++row)
            {
                const auto line = col->getDataAt(row);
                if (!line.empty())
                    settings.out << prefix;
                settings.out << line << '\n';
            }
        }
    }
}

void ReadFromRemote::describeDistributedPlan(FormatSettings & settings, const ExplainPlanOptions & options)
{
    auto header = std::make_shared<const Block>(Block{ColumnWithTypeAndName{ColumnString::create(), make_intrusive<DataTypeString>(), "explain"}});
    ClusterProxy::SelectStreamFactory::Shards used_shards;

    for (const auto & shard : shards)
    {
        if (shard.query_plan)
        {
            shard.query_plan->explainPlan(settings.out, options, settings.offset / std::max<size_t>(settings.base_indent, 1) + 1);
        }
        else
        {
            auto & shard_copy = used_shards.emplace_back(shard);
            shard_copy.header = header;
            shard_copy.query = makeExplain(options, shard.query);
        }
    }

    formatExplain(settings, addPipes(used_shards, header, /*tracker=*/nullptr));
}

void ReadFromRemote::describeDistributedPipeline(FormatSettings & settings, bool distributed)
{
    auto header = std::make_shared<const Block>(
        Block{ColumnWithTypeAndName{ColumnString::create(), make_intrusive<DataTypeString>(), "explain"}});
    ClusterProxy::SelectStreamFactory::Shards used_shards;

    for (const auto & shard : shards)
    {
        if (shard.query_plan)
            /// A serialized query plan is not suitable for building a pipeline locally
            /// (e.g. ReadFromTableFunctionStep does not implement initializePipeline).
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "EXPLAIN PIPELINE distributed=1 is not supported with serialize_query_plan=1");

        auto & shard_copy = used_shards.emplace_back(shard);
        shard_copy.header = header;
        shard_copy.query = makeExplainPipeline(
            settings.write_header,
            distributed,
            settings.compact_repeated_processor_chains,
            shard.query);
    }

    formatExplain(settings, addPipes(used_shards, header, /*tracker=*/nullptr));
}

bool ReadFromRemote::hasSerializedPlan() const
{
    for (const auto & shard : shards)
        if (shard.query_plan)
            return true;

    return false;
}

bool ReadFromRemote::hasTotals() const
{
    return stage == QueryProcessingStage::Complete && std::ranges::any_of(shards, shardQueryHasTotals);
}


ReadFromParallelRemoteReplicasStep::ReadFromParallelRemoteReplicasStep(
    ASTPtr query_ast_,
    const QueryTreeNodePtr & query_tree_,
    const PlannerContextPtr & planner_context_,
    ClusterPtr cluster_,
    const StorageID & storage_id_,
    ParallelReplicasReadingCoordinatorPtr coordinator_,
    SharedHeader header_,
    QueryProcessingStage::Enum stage_,
    ContextMutablePtr context_,
    ContextPtr filter_rewrite_context_,
    ThrottlerPtr throttler_,
    Scalars scalars_,
    Tables external_tables_,
    LoggerPtr log_,
    std::shared_ptr<const StorageLimitsList> storage_limits_,
    VectorWithMemoryTracking<ConnectionPoolPtr> pools_to_use_,
    std::optional<size_t> exclude_pool_index_,
    ConnectionPoolWithFailoverPtr connection_pool_with_failover_,
    std::shared_ptr<const QueryPlan> query_plan_)
    : SourceStepWithFilterBase(std::move(header_))
    , cluster(cluster_)
    , query_ast(query_ast_)
    , query_tree(query_tree_)
    , planner_context(planner_context_)
    , storage_id(storage_id_)
    , coordinator(std::move(coordinator_))
    , stage(std::move(stage_))
    , context(context_)
    , filter_rewrite_context(std::move(filter_rewrite_context_))
    , throttler(throttler_)
    , scalars(std::move(scalars_))
    , external_tables{std::move(external_tables_)}
    , storage_limits(std::move(storage_limits_))
    , log(log_)
    , pools_to_use(std::move(pools_to_use_))
    , exclude_pool_index(exclude_pool_index_)
    , connection_pool_with_failover(connection_pool_with_failover_)
    , query_plan(std::move(query_plan_))
{
    chassert(cluster->getShardCount() == 1);

    VectorWithMemoryTracking<String> replicas;
    replicas.reserve(pools_to_use.size());

    for (size_t i = 0, l = pools_to_use.size(); i < l; ++i)
    {
        if (exclude_pool_index.has_value() && i == exclude_pool_index)
            continue;

        replicas.push_back(pools_to_use[i]->getAddress());
    }

    auto description = fmt::format("Query: {} Replicas: {}", formattedAST(query_ast, /*show_secrets=*/false), fmt::join(replicas, ", "));
    setStepDescription(std::move(description), context->getSettingsRef()[Setting::query_plan_max_step_description_length]);
}

void ReadFromParallelRemoteReplicasStep::enableMemoryBoundMerging()
{
    DB::enableMemoryBoundMerging(stage, nullptr, *context);
}

void ReadFromParallelRemoteReplicasStep::enforceAggregationInOrder(const SortDescription & sort_description, bool use_explicit_sorting)
{
    DB::enforceAggregationInOrder(stage, nullptr, sort_description, use_explicit_sorting, *context);
}

void ReadFromParallelRemoteReplicasStep::enableGroupByTopK(size_t top_k_limit)
{
    DB::enableGroupByTopK(stage, top_k_limit, *context);
}

void ReadFromParallelRemoteReplicasStep::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    /// The initiator's copy of the fragment took what this splice carries (see `tryPushDownFilter`), on the
    /// same context. Not when the replicas are sent a plan: this text is then only the fallback for a
    /// replica too old to receive it, and a condition read out of it could order that replica's read.
    if (filter_actions_dag && !query_plan && filter_rewrite_context->getSettingsRef()[Setting::parallel_replicas_filter_pushdown])
        addFilters(&external_tables, context, filter_rewrite_context, query_ast, query_tree, planner_context, *filter_actions_dag, true);

    Pipes pipes = addPipes(query_ast, output_header);

    auto pipe = Pipe::unitePipes(std::move(pipes));

    for (const auto & processor : pipe.getProcessors())
        processor->setStorageLimits(storage_limits);

    pipeline.init(std::move(pipe));
}

Pipes ReadFromParallelRemoteReplicasStep::addPipes(ASTPtr ast, const SharedHeader & out_header)
{
    Pipes pipes;

    VectorWithMemoryTracking<std::string_view> addresses;
    addresses.reserve(pools_to_use.size());
    for (size_t i = 0, l = pools_to_use.size(); i < l; ++i)
    {
        if (exclude_pool_index.has_value() && i == exclude_pool_index)
            continue;

        addresses.emplace_back(pools_to_use[i]->getAddress());
    }
    LOG_DEBUG(getLogger("ReadFromParallelRemoteReplicasStep"), "Addresses to use: {}", fmt::join(addresses, ", "));

    using ProcessorWeakPtr = std::weak_ptr<IProcessor>;
    UnorderedMapWithMemoryTracking<size_t, ProcessorWeakPtr> remote_sources;
    for (size_t i = 0, l = pools_to_use.size(); i < l; ++i)
    {
        if (exclude_pool_index.has_value() && i == exclude_pool_index)
            continue;

        IConnections::ReplicaInfo replica_info{
            /// we should use this number specifically because efficiency of data distribution by consistent hash depends on it.
            .number_of_current_replica = i,
        };

        LOG_DEBUG(
            getLogger("ReadFromParallelRemoteReplicasStep"),
            "Replica number {} assigned to address {}",
            replica_info.number_of_current_replica,
            pools_to_use[i]->getAddress());

        const size_t parallel_marshalling_threads
            = context->getSettingsRef()[Setting::max_threads] / pools_to_use.size()
            + (context->getSettingsRef()[Setting::max_threads] % pools_to_use.size() != 0);
        Pipe pipe = createPipeForSingeReplica(pools_to_use[i], ast, replica_info, out_header, parallel_marshalling_threads);
        remote_sources.emplace(replica_info.number_of_current_replica, pipe.getProcessors().front());
        pipes.emplace_back(std::move(pipe));
    }

    bool wait_for_unused_replicas = false;
    fiu_do_on(FailPoints::parallel_replicas_wait_for_unused_replicas,
    {
        wait_for_unused_replicas = true;
    });
    if (!wait_for_unused_replicas)
    {
        coordinator->setReadCompletedCallback(
            [sources = std::move(remote_sources)](const SetWithMemoryTracking<size_t> & used_replicas)
            {
                for (const auto & [replica_num, processor] : sources)
                {
                    if (used_replicas.contains(replica_num))
                        continue;

                    auto proc = processor.lock();
                    if (proc)
                        proc->cancel();
                }
            });
    }

    return pipes;
}

Pipe ReadFromParallelRemoteReplicasStep::createPipeForSingeReplica(
    const ConnectionPoolPtr & pool, ASTPtr ast, IConnections::ReplicaInfo replica_info, const SharedHeader & out_header,
    size_t parallel_marshalling_threads)
{
    bool add_agg_info = stage == QueryProcessingStage::WithMergeableState;
    bool add_totals = false;
    bool add_extremes = false;
    bool async_read = context->getSettingsRef()[Setting::async_socket_for_remote];
    bool async_query_sending = context->getSettingsRef()[Setting::async_query_sending_for_remote];
    String query_string = formattedAST(ast);

    chassert(output_header);

    const size_t replica_number = replica_info.number_of_current_replica;

    auto remote_query_executor = std::make_shared<RemoteQueryExecutor>(
        pool,
        query_string,
        out_header,
        context,
        throttler,
        scalars,
        external_tables,
        query_plan ? QueryProcessingStage::QueryPlan : stage,
        RemoteQueryExecutor::Extension{.parallel_reading_coordinator = coordinator, .replica_info = std::move(replica_info)},
        connection_pool_with_failover,
        query_plan);

    remote_query_executor->setShardScope({.cluster = cluster->getName(), .replica_num = replica_number});
    remote_query_executor->setLogger(log);
    remote_query_executor->setMainTable(storage_id);
    remote_query_executor->setDistributedFanout(pools_to_use.size() - (exclude_pool_index.has_value() ? 1 : 0));

    Pipe pipe
        = createRemoteSourcePipe(std::move(remote_query_executor), add_agg_info, add_totals, add_extremes, async_read, async_query_sending, parallel_marshalling_threads);
    addConvertingActions(pipe, *out_header, context);
    return pipe;
}

void ReadFromParallelRemoteReplicasStep::describeDistributedPlan(FormatSettings & settings, const ExplainPlanOptions & options)
{
    auto header = std::make_shared<const Block>(
        Block{ColumnWithTypeAndName{ColumnString::create(), make_intrusive<DataTypeString>(), "explain"}});

    if (query_plan)
    {
        query_plan->explainPlan(settings.out, options, settings.offset / std::max<size_t>(settings.base_indent, 1) + 1);
    }
    else
    {
        auto explain_query = makeExplain(options, query_ast);
        formatExplain(settings, addPipes(explain_query, header));
    }
}

void ReadFromParallelRemoteReplicasStep::describeDistributedPipeline(FormatSettings & settings, bool distributed)
{
    if (query_plan)
        /// A serialized query plan is not suitable for building a pipeline locally
        /// (e.g. ReadFromTableFunctionStep does not implement initializePipeline).
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "EXPLAIN PIPELINE distributed=1 is not supported with serialize_query_plan=1");

    auto header = std::make_shared<const Block>(
        Block{ColumnWithTypeAndName{ColumnString::create(), make_intrusive<DataTypeString>(), "explain"}});

    auto explain_query = makeExplainPipeline(settings.write_header, distributed, settings.compact_repeated_processor_chains, query_ast);
    formatExplain(settings, addPipes(explain_query, header));
}
}
