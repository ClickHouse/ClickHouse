#include <Processors/QueryPlan/DistributedCreateLocalPlan.h>

#include <Common/checkStackSize.h>
#include <Core/ProtocolDefines.h>
#include <Core/Settings.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTFunction.h>
#include <Processors/QueryPlan/ConvertingActions.h>

namespace DB
{
namespace Setting
{
}

static bool containsIndexHint(const IAST & ast)
{
    if (const auto * function = ast.as<ASTFunction>(); function && function->name == "indexHint")
        return true;
    return std::ranges::any_of(ast.children, [](const ASTPtr & child) { return containsIndexHint(*child); });
}

std::unique_ptr<QueryPlan> createLocalPlan(
    const ASTPtr & query_ast,
    const Block & header,
    ContextPtr context,
    QueryProcessingStage::Enum processed_stage,
    size_t shard_num,
    size_t shard_count,
    bool build_logical_plan,
    const std::string & default_database)
{
    checkStackSize();

    auto query_plan = std::make_unique<QueryPlan>();
    auto new_context = Context::createCopy(context);
    /// Table names in the query are printed from the initiator's resolved query tree: read them as written.
    new_context->setAllowCompoundTableIdentifierQualification(false);

    /// The local shard reads the table itself, like the remote shards do: the inserted block
    /// of a materialized view (whose query contains this `remote` or `Distributed` read) must not
    /// replace the source table here.
    new_context->clearViewSource();

    if (build_logical_plan && !default_database.empty())
        new_context->setCurrentDatabase(default_database);

    /// Do not apply AST optimizations, because query
    /// is already optimized and some optimizations
    /// can be applied only for non-distributed tables
    /// and we can produce query, inconsistent with remote plans.
    auto select_query_options = SelectQueryOptions(processed_stage)
        .setShardInfo(static_cast<UInt32>(shard_num), static_cast<UInt32>(shard_count))
        .ignoreASTOptimizations();

    select_query_options.build_logical_plan = build_logical_plan;
    select_query_options.is_local_shard_plan = !build_logical_plan
        && (processed_stage == QueryProcessingStage::WithMergeableState
            || processed_stage == QueryProcessingStage::WithMergeableStateAfterAggregationAndLimit);
    /// A logical plan is serialized and shipped to a shard, which sends the blocks back over the
    /// network, so it must keep marshalling. Only the plan executed in this process must skip it.
    select_query_options.is_local_plan_for_distributed_query = !build_logical_plan;

    /// The query is printed from the initiator's resolved query tree.
    select_query_options.positional_arguments_already_resolved = true;
    auto interpreter = InterpreterSelectQueryAnalyzer(query_ast, new_context, select_query_options);
    query_plan = std::make_unique<QueryPlan>(std::move(interpreter).extractQueryPlan());

    if (build_logical_plan && containsIndexHint(*query_ast))
        query_plan->setMinSerializationVersion(DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_INDEX_HINT_ACTIONS);

    addConvertingActions(*query_plan, header, new_context);
    return query_plan;
}

}
