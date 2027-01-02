#include <Processors/QueryPlan/JoinStep.h>
#include <Planner/Utils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#if CLICKHOUSE_CLOUD
#include <Processors/QueryPlan/ReadFromMergeTreeAtWorker.h>
#endif
#include <algorithm>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnConst.h>
#include <Core/Block.h>
#include <Core/DistributedExecutionFormats.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/getLeastSupertype.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/BlocksMarshallingStep.h>
#include <Processors/QueryPlan/BroadcastExchangeStep.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/CommonSubplanReferenceStep.h>
#include <Processors/QueryPlan/CommonSubplanStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistributedPlanSets.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/ExtremesStep.h>
#include <Processors/QueryPlan/FillingStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/GatherExchangeStep.h>
#include <Processors/QueryPlan/IntersectOrExceptStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitRangeStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/LogicalExchangeStep.h>
#include <Processors/QueryPlan/MaterializingCTEStep.h>
#include <Processors/QueryPlan/MergeRuntimeFiltersStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/ObjectFilterStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/RelationStatisticsEstimator.h>
#include <Processors/QueryPlan/Optimizations/RuntimeFilterExchangeWiring.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/keyTypeBreaksHashSharding.h>
#include <Processors/QueryPlan/ReadFromDictionaryStep.h>
#include <Processors/QueryPlan/ReadFromObjectStorageStep.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/ReadFromRemote.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/QueryPlan/ScatterExchangeStep.h>
#include <Processors/QueryPlan/ShuffleExchangeStep.h>
#include <Processors/QueryPlan/ShuffleReceiveStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/StreamInQueryResultCacheStep.h>
#include <Processors/QueryPlan/TotalsHavingStep.h>
#include <Processors/QueryPlan/UnionStep.h>
#include <Processors/QueryPlan/WindowStep.h>
#include <Processors/QueryPlan/SaveSubqueryResultToBufferStep.h>
#include <Processors/QueryPlan/CommonBufferExchangeStep.h>
#include <Processors/QueryPlan/ReadFromCommonBufferStep.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/DistributedPlanLocalObject.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/inplaceBlockConversions.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageProxy.h>
#include <fmt/ranges.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Common/CurrentThread.h>
#include <Common/logger_useful.h>


namespace DB
{

namespace Setting
{
    extern const SettingsString distributed_plan_worker_cluster;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int INVALID_SETTING_VALUE;
}

namespace QueryPlanOptimizations
{

std::optional<PreformattedMessage> getReasonStepUnsupportedForRemoteExecution(const IQueryPlanStep & step);
std::optional<PreformattedMessage> getReasonPlanUnsupportedForRemoteExecution(const QueryPlan::Node & root);
std::optional<PreformattedMessage> getReasonColumnDefaultsCannotBeShipped(const ReadFromMergeTree & read, const QueryPlanOptimizationSettings & optimization_settings);

/// Here we are using the same code which will run on worker to resolve DEFAULT / MATERIALIZED columns and if
/// resolution needs some of the objects which are not shipped (like dictionaries) the query falls back
/// to local execution.
std::optional<PreformattedMessage> getReasonColumnDefaultsCannotBeShipped(
    const ReadFromMergeTree & read, const QueryPlanOptimizationSettings & optimization_settings)
{
    if (optimization_settings.distributed_plan_local_object  == nullptr)
    {
        LOG_TRACE(getLogger("makeDistributed"), "Could not evaluate default columns on initiator due to missing tracker for local objects");
        return std::nullopt;
    }
    const auto & columns = read.getStorageMetadata()->getColumns();

    /// For columns which are not default we assume they will be present on workers
    Block columns_present_in_parts;
    for (const auto & column : columns.getAllPhysical())
        if (!columns.getDefault(column.name))
            columns_present_in_parts.insert(ColumnWithTypeAndName(column.type, column.name));

    /// What this read produces; virtual columns have no metadata entry and are skipped.
    NamesAndTypesList required_columns;
    for (const auto & name : read.getAllColumnNames())
        if (auto column = columns.tryGetColumn(GetColumnsOptions::AllPhysical, name))
            required_columns.push_back(*column);
    try
    {
        /// Resolution records additional object usages
        if (!resolveMissingDefaults(columns_present_in_parts, required_columns, columns, read.getContext()))
            return std::nullopt;
    }
    catch (const Exception & e)
    {
        return PreformattedMessage::create(
            "make_distributed_plan cannot distribute this query: a column default of table {} does not resolve ({})",
            read.getStorageID().getFullTableName(), e.message());
    }

    const auto & used = optimization_settings.distributed_plan_local_object;
    if (!used)
        return std::nullopt;
    if (const auto entry = used->get())
        return PreformattedMessage::create(
            "make_distributed_plan does not support {} {}: it is an object of the initiator, used by a column default of table {}",
            DistributedPlanLocalObject::kindName(entry->kind), entry->name, read.getStorageID().getFullTableName());
    return std::nullopt;
}

/// The reason the step cannot be shipped to a worker as part of a serialized fragment, or nullopt.
/// `BlocksMarshallingStep` pre-serializes result blocks for the client connection of this server
/// (a shard gets it on the plan of a secondary query) and must run in the process that owns that
/// connection: its callback holds the connection's protocol version and codec. A `ReadFromMergeTree`
/// is serialized specially as a bucketed worker read, and a logical exchange becomes a stage
/// boundary and is never serialized itself, so the generic `isSerializable` answer does not apply
/// to those two, nor to the steps of a common subplan result, which a distributed plan replaces with an exchange.
std::optional<PreformattedMessage> getReasonStepUnsupportedForRemoteExecution(const IQueryPlanStep & step)
{

    if (typeid_cast<const ReadFromMergeTree *>(&step) || dynamic_cast<const LogicalExchangeStep *>(&step))
        return std::nullopt;

    /// The writer and the readers of a common subplan result become the two sides of an exchange.
    if (typeid_cast<const SaveSubqueryResultToBufferStep *>(&step) || typeid_cast<const ReadFromCommonBufferStep *>(&step))
        return std::nullopt;

    /// `StreamInQueryResultCacheStep` is a pass-through that writes the rows flowing through it into
    /// the query result cache, which is node-local and has no serialized representation. It is not a
    /// reason to keep the plan local: `QueryPlan::convertToDistributed` removes these steps before it
    /// splits the plan, so only their children decide whether the plan can run on a worker.
    if (typeid_cast<const StreamInQueryResultCacheStep *>(&step))
        return std::nullopt;

    if (typeid_cast<const BlocksMarshallingStep *>(&step) || !step.isSerializable())
        return PreformattedMessage::create(
            "make_distributed_plan cannot distribute this query: it contains the step {} which could not execute remotely",
            step.getName());

    return std::nullopt;
}

/// The reason the first step of an optimized plan cannot execute remotely, or nullopt.
std::optional<PreformattedMessage> getReasonPlanUnsupportedForRemoteExecution(const QueryPlan::Node & root)
{
    VectorWithMemoryTracking<const QueryPlan::Node *> stack{&root};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        if (auto reason = getReasonStepUnsupportedForRemoteExecution(*node->step); reason.has_value())
            return reason;
        for (const auto * child : node->children)
            stack.push_back(child);
    }
    return std::nullopt;
}

bool planContainsLogicalExchange(const QueryPlan::Node & root);

/// True if any step in the plan is a logical exchange (Gather/Scatter/Shuffle/Broadcast). These have a
/// no-op `transformPipeline`; `makeDistributedPlan` is the only thing that turns them into real
/// send/receive stages. If such a step ever reaches ordinary local execution it silently drops the
/// merge/redistribution it stands for.
bool planContainsLogicalExchange(const QueryPlan::Node & root)
{
    VectorWithMemoryTracking<const QueryPlan::Node *> stack = {&root};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        if (dynamic_cast<const LogicalExchangeStep *>(node->step.get()))
            return true;
        for (const auto * child : node->children)
            stack.push_back(child);
    }
    return false;
}

bool planContainsDistributedPlanTaskStep(const QueryPlan::Node & root);

/// True if any step in the plan is one that only a task of a distributed plan can execute: it needs the
/// exchanges or the task parameters of that task.
bool planContainsDistributedPlanTaskStep(const QueryPlan::Node & root)
{
    VectorWithMemoryTracking<const QueryPlan::Node *> stack = {&root};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        const auto * step = node->step.get();
        if (isExchangeEndpointStep(*step) || typeid_cast<const MergeRuntimeFiltersStep *>(step))
            return true;
        if (const auto * build = typeid_cast<const BuildRuntimeFilterStep *>(step); build && build->hasFilterExchanges())
            return true;
        if (const auto * read = typeid_cast<const ReadFromMergeTree *>(step); read && read->getDistributedReadBucketCount() > 0)
            return true;
        for (const auto * child : node->children)
            stack.push_back(child);
    }
    return false;
}

/// A bucket count sizes the exchange fan-out: each bucket becomes a separate task and a scatter
/// output port. The cap limits memory consumption.
constexpr UInt64 MAX_DISTRIBUTED_PLAN_BUCKET_COUNT = ReadFromMergeTree::max_distributed_read_buckets;

static void validateBucketCount(UInt64 bucket_count, const char * setting_name)
{
    if (bucket_count > MAX_DISTRIBUTED_PLAN_BUCKET_COUNT)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE,
            "The value of the setting `{}` is too large: {}, maximum allowed value is {}",
            setting_name, bucket_count, MAX_DISTRIBUTED_PLAN_BUCKET_COUNT);
}

void validateDistributedPlanBucketCounts(const QueryPlanOptimizationSettings & optimization_settings);
void validateDistributedPlanBucketCounts(const QueryPlanOptimizationSettings & optimization_settings)
{
    validateBucketCount(optimization_settings.distributed_plan_default_shuffle_join_bucket_count,
        "distributed_plan_default_shuffle_join_bucket_count");
    validateBucketCount(optimization_settings.distributed_plan_default_reader_bucket_count,
        "distributed_plan_default_reader_bucket_count");
}

void tryMakeDistributedJoin(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings);
void tryMakeDistributedAggregation(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings);
void tryMakeDistributedSorting(const Stack & stack, QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings);
void tryMakeDistributedRead(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings);
void tryMakeDistributedProjectionUnion(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings);
bool isPartialAggregationInProjectionUnion(const Stack & stack);
void tryReplaceScatterGatherWithShuffle(QueryPlan::Node * node);
void optimizeExchanges(QueryPlan::Node & root, const QueryPlanOptimizationSettings & optimization_settings);
void materializeConstantsForSetOperationBranches(QueryPlan::Node & root, QueryPlan::Nodes & nodes);
bool planContainsLogicalExchange(const QueryPlan::Node & root);
void checkCascadesSupported(const QueryPlan::Node & root);
void validateDistributedPlanBucketCounts(const QueryPlanOptimizationSettings & optimization_settings);
Strings makeListOfShardsForReadStep(const IQueryPlanStep * read_step);
String dumpQueryPlanShort(const QueryPlan & query_plan);
DistributedQueryPlan makeDistributedPlan(QueryPlan::Nodes nodes, QueryPlan::Node * root, const QueryPlanOptimizationSettings & optimization_settings);
std::optional<PreformattedMessage> getReasonAggregationCannotBeDistributed(QueryPlan::Node & node, bool enable_cascades_optimizer);
std::optional<PreformattedMessage> getReasonStateCannotBeShipped(const IQueryPlanStep & step);
std::optional<PreformattedMessage> getReasonCascadesCannotDistribute(const IQueryPlanStep & step);
std::optional<PreformattedMessage> getReasonStepCannotBeDistributed(const IQueryPlanStep & step);
std::optional<PreformattedMessage>
getReasonPlanCannotBeDistributed(QueryPlan::Node & root, const QueryPlanOptimizationSettings & optimization_settings);
std::optional<PreformattedMessage>
getReasonNodeCannotBeDistributed(QueryPlan::Node & node, const QueryPlanOptimizationSettings & optimization_settings);
std::optional<PreformattedMessage> getReasonChildPlanSetsCannotBeShipped(QueryPlan::Node & root);


/// Returns the reason a `ReadFromMergeTree` cannot ship as a distributed read, or nullopt.
std::optional<PreformattedMessage> getReasonReadCannotBeDistributed(const ReadFromMergeTree * read);

/// Returns the reason a single step cannot run in a distributed plan, or nullopt: WITH TOTALS
/// (TotalsHaving) and extremes need a separate stream that the exchange protocol does not carry,
/// and a PASTE join pairs rows by position, which no exchange preserves.
std::optional<PreformattedMessage> getReasonStepCannotBeDistributed(const IQueryPlanStep & step)
{
    /// These steps produce non-Main pipe streams; exchanges only carry the Main stream.
    if (typeid_cast<const TotalsHavingStep *>(&step))
        return PreformattedMessage::create("make_distributed_plan does not support WITH TOTALS");
    if (typeid_cast<const ExtremesStep *>(&step))
        return PreformattedMessage::create("make_distributed_plan does not support extremes");
    /// A PASTE join pairs rows by position. An exchange below it (e.g. a gather over a
    /// distributed read) reorders rows arbitrarily and silently changes the pairing.
    if (const auto * join_step = typeid_cast<const JoinStepLogical *>(&step);
        join_step && join_step->getJoinOperator().kind == JoinKind::Paste)
        return PreformattedMessage::create("make_distributed_plan does not support PASTE JOIN");
    return std::nullopt;
}


/// Rejects distributed reads a worker cannot reproduce: a pinned snapshot boundary
/// (select_sequential_consistency) or the part-order virtual columns `_part_index` /
/// `_part_starting_offset`. Done at planning time so it fails cleanly before the pipeline is built.
std::optional<PreformattedMessage> getReasonReadCannotBeDistributed(const ReadFromMergeTree * read)
{
    /// The read-in-order optimization is skipped while a distributed plan is being made, so a read
    /// that already carries an order was ordered before this pass (for example, a child plan that was
    /// optimized on its own). It is the read half of the FinishSorting rejected in
    /// getReasonNodeCannotBeDistributed.
    if (read->getQueryInfo().input_order_info)
        return std::make_optional(PreformattedMessage::create("make_distributed_plan does not support a read-in-order distributed read"));

    if (read->hasPinnedBlockNumbers())
        return std::make_optional(
            PreformattedMessage::create(
                "make_distributed_plan does not support a distributed read with a pinned block-number "
                "boundary (for example select_sequential_consistency)"));

    /// The transaction is not shipped with the tasks, so a worker would read the parts its snapshot does not see.
    if (read->getContext()->getCurrentTransaction())
        return std::make_optional(
            PreformattedMessage::create("make_distributed_plan does not support a distributed read inside a transaction"));

    /// TODO(unique-key): support distributed plans.
    if (read->getStorageMetadata()->hasUniqueKey())
        return std::make_optional(
            PreformattedMessage::create("make_distributed_plan does not support a distributed read of a UNIQUE KEY table"));

    for (const auto & column : read->getAllColumnNames())
        if (column == "_part_index" || column == "_part_starting_offset")
            return std::make_optional(
                PreformattedMessage::create(
                    "make_distributed_plan does not support a distributed read exposing the {} virtual column", column));

    /// A worker rebuilds the read from the table name alone (`ReadFromMergeTree::deserialize`), so the read must be of that
    /// table, and the name must resolve to it in a non-internal context, as in a worker's copy of the global context.
    const auto & data = read->getMergeTreeData();
    const auto table_id = data.getStorageID();
    bool resolves_to_read = &read->getStorageSnapshot()->storage == static_cast<const IStorage *>(&data);
    if (resolves_to_read)
    {
        const auto table = DatabaseCatalog::instance().tryGetTable(
            StorageID(table_id.database_name, table_id.table_name), read->getContext()->getGlobalContext());
        resolves_to_read = castStorage<MergeTreeData>(table, DeferredTable::Load).get() == &data;
    }
    if (!resolves_to_read)
        return std::make_optional(PreformattedMessage::create(
            "make_distributed_plan does not support a distributed read of table {}: its name does not resolve to the table being read",
            table_id.getNameForLogs()));

    return std::nullopt;
}


/// True if the plan contains an in-order aggregation (the planner builds one when
/// `force_aggregation_in_order` is set). It relies on its input arriving ordered by the
/// group keys, which the exchanges do not preserve.
/// Also true if contains a global GROUP BY limit since it can't be enforced once aggregation is split per bucket.
/// Also true if an aggregate function's state cannot be serialized, since a split aggregation may ship it.
std::optional<PreformattedMessage> getReasonAggregationCannotBeDistributed(QueryPlan::Node & node, bool enable_cascades_optimizer)
{
    auto * aggregating_step = typeid_cast<AggregatingStep *>(node.step.get());
    if (!aggregating_step)
        return {};

    /// An in-order aggregation (or one that requires explicit sorting, `force_aggregation_in_order`)
    /// relies on its input arriving ordered by the group keys, which neither the rule-based exchanges
    /// nor the ones Cascades inserts preserve, so check it for both planners. Note that
    /// `explicitSortingRequired` can be true while `inOrder` is false (a keyless aggregation), and
    /// `AggregatingStep::isSerializable` refuses to ship either.
    if (aggregating_step->inOrder() || aggregating_step->explicitSortingRequired())
    {
        return PreformattedMessage::create("make_distributed_plan does not support in-order aggregation");
    }

    for (const auto & aggregate : aggregating_step->getParams().aggregates)
    {
        if (!aggregate.function->isStateSerializable())
            return PreformattedMessage::create(
                "make_distributed_plan does not support the aggregate function {}: its state cannot be serialized",
                aggregate.function->getName());
    }

    /// The checks below mirror the rule-based `tryMakeDistributedAggregation`; the Cascades planner
    /// splits aggregation by its own rules.
    if (enable_cascades_optimizer)
        return {};


    if (aggregating_step->getSettings().max_rows_to_group_by != 0)
        return PreformattedMessage::create(
            "make_distributed_plan does not support aggregation with a global GROUP BY limit (max_rows_to_group_by): "
            "the limit cannot be enforced once aggregation is split per bucket");

    return {};
}

static AggregateFunctionPtr findUnserializableState(const IDataType & type)
{
    AggregateFunctionPtr function;
    anyInTypeTree(type, [&](const IDataType & subtype)
    {
        const auto * state_type = typeid_cast<const DataTypeAggregateFunction *>(&subtype);
        if (!state_type)
            return false;
        if (!state_type->getFunction()->isStateSerializable())
            function = state_type->getFunction();
        else
            /// A state may hold values of the argument types, e.g. the state of `any`.
            for (const auto & argument_type : state_type->getArgumentsDataTypes())
                if ((function = findUnserializableState(*argument_type)))
                    break;
        return function != nullptr;
    });
    return function;
}

/// Looks at the constants only: the fragment carries their values, the other nodes are computed by the worker.
static AggregateFunctionPtr findUnserializableStateInConstants(const ActionsDAG & dag)
{
    for (const auto & node : dag.getNodes())
        if (node.column)
            if (auto function = findUnserializableState(*node.result_type))
                return function;
    return nullptr;
}

/// The `ActionsDAG`s that `serialize` of the step writes.
static VectorWithMemoryTracking<const ActionsDAG *> getSerializedActionsDAGs(const IQueryPlanStep & step)
{
    if (const auto * expression = typeid_cast<const ExpressionStep *>(&step))
        return {&expression->getExpression()};
    if (const auto * filter = typeid_cast<const FilterStep *>(&step))
        return {&filter->getExpression()};
    if (const auto * join = typeid_cast<const JoinStepLogical *>(&step))
        return {&join->getActionsDAG()};
    if (const auto * array_join = typeid_cast<const ArrayJoinStep *>(&step); array_join && array_join->getElementFilter())
        return {&*array_join->getElementFilter()};
    if (const auto * limit_range = typeid_cast<const LimitRangeStep *>(&step))
        return {&limit_range->getConditions()};
    if (const auto * object_filter = typeid_cast<const ObjectFilterStep *>(&step))
        return {&object_filter->getExpression()};
    if (const auto * filling = typeid_cast<const FillingStep *>(&step); filling && filling->getInterpolateDescription())
        return {&filling->getInterpolateDescription()->actions};
    if (const auto * source = dynamic_cast<const SourceStepWithFilterBase *>(&step))
    {
        VectorWithMemoryTracking<const ActionsDAG *> dags;
        if (const auto prewhere_info = source->getPrewhereInfo())
            dags.push_back(&prewhere_info->prewhere_actions);
        if (const auto row_level_filter = source->getRowLevelFilter())
            dags.push_back(&row_level_filter->actions);
        return dags;
    }
    return {};
}

/// True if the step ships an aggregate function state that cannot be serialized: in its output (e.g. a `-State`
/// result or a window function), which an exchange may send, or as a constant of its expressions.
std::optional<PreformattedMessage> getReasonStateCannotBeShipped(const IQueryPlanStep & step)
{
    AggregateFunctionPtr function;
    if (step.hasOutputHeader())
        for (const auto & column : *step.getOutputHeader())
            if ((function = findUnserializableState(*column.type)))
                break;

    if (!function)
        for (const auto * dag : getSerializedActionsDAGs(step))
            if ((function = findUnserializableStateInConstants(*dag)))
                break;

    if (!function)
        return {};

    return PreformattedMessage::create(
        "make_distributed_plan does not support the aggregate function {}: its state cannot be serialized", function->getName());
}

std::optional<PreformattedMessage> getReasonCascadesCannotDistribute(const IQueryPlanStep & step)
{
    /// These reads have no `clone` support, and the Cascades plan builder clones every step of
    /// the winning plan; reject them up front instead of failing in the middle of optimization.
    /// (`ReadFromStorageStep`, e.g. a `viewExplain` read, derives from `ReadFromPreparedSource`.)
    if (dynamic_cast<const ReadFromPreparedSource *>(&step) || typeid_cast<const ReadFromDictionaryStep *>(&step))
        return PreformattedMessage::create(
            "make_distributed_plan with enable_cascades_optimizer does not support the '{}' step", step.getName());

    /// A read from a `Distributed` table (or the `remote`/`cluster` table functions) with remote
    /// shards fans out by itself and cannot be planned as part of the distributed plan; without
    /// this check the plan builder would fail on cloning the step in the middle of optimization.
    /// (Localhost shards do not reach this point: their subplans are inlined and planned locally.)
    if (dynamic_cast<const ReadFromRemote *>(&step) || dynamic_cast<const ReadFromParallelRemoteReplicasStep *>(&step))
        return PreformattedMessage::create(
            "make_distributed_plan with enable_cascades_optimizer does not support reading from remote shards "
            "(a `Distributed` table or the `remote`/`cluster` table functions)");

    /// A LOCAL JOIN must use only co-located data, but Cascades would implement it as a
    /// gathered, broadcast or shuffle join over non-co-located data (the rule-based planner
    /// refuses to distribute such joins too).
    if (const auto * join_step = typeid_cast<const JoinStepLogical *>(&step);
        join_step && join_step->getJoinOperator().locality == JoinLocality::Local)
        return PreformattedMessage::create("make_distributed_plan with enable_cascades_optimizer does not support LOCAL JOIN");

    /// An in-order aggregation assumes its input arrives ordered by the group keys, which the
    /// exchanges Cascades inserts do not guarantee, and `AggregatingStep::isSerializable` refuses
    /// to ship it. Reject it up front instead of failing later while serializing a fragment.
    if (const auto * aggregating_step = typeid_cast<const AggregatingStep *>(&step);
        aggregating_step && aggregating_step->inOrder())
        return PreformattedMessage::create("make_distributed_plan with enable_cascades_optimizer does not support in-order aggregation");

    /// Defensive, same as above. A non-Full sorting step (FinishSorting, MergingSorted)
    /// requires ordered input, which Cascades does not model, and no rule implements it.
    if (const auto * sorting_step = typeid_cast<const SortingStep *>(&step);
        sorting_step && sorting_step->getType() != SortingStep::Type::Full)
        return PreformattedMessage::create("make_distributed_plan with enable_cascades_optimizer supports only full sorting steps");

    return std::nullopt;
}

/// Returns a reason why the plan can't be executed in distributed way if such reason exists, or std::nullopt otherwise
std::optional<PreformattedMessage>
getReasonNodeCannotBeDistributed(QueryPlan::Node & node, const QueryPlanOptimizationSettings & optimization_settings)
{
    const auto & step = *node.step;

    /// `CommonSubplanStep` and `CommonSubplanReferenceStep` are tolerated: `make_distributed_plan`
    /// the second optimization pass is guaranteed to
    /// materialize them away (`materializeQueryPlanReferences` / `optimizeUnusedCommonSubplans`)
    if (typeid_cast<const CommonSubplanStep *>(&step) || typeid_cast<const CommonSubplanReferenceStep *>(&step))
        return std::nullopt;

    if (auto reason = getReasonStepUnsupportedForRemoteExecution(step); reason.has_value())
        return reason;

    /// Sets backed by an external table cannot be shipped with the worker tasks.
    if (const auto * delayed = typeid_cast<const DelayedCreatingSetsStep *>(&step))
        if (auto reason = getReasonSetsCannotBeShipped(*delayed); reason.has_value())
            return reason;

    /// Rejects distributed reads a worker cannot reproduce: a pinned snapshot boundary
    /// (select_sequential_consistency) or the part-order virtual columns `_part_index` /
    /// `_part_starting_offset`.
    if (const auto * read = typeid_cast<const ReadFromMergeTree *>(&step))
    {
        if (auto reason = getReasonReadCannotBeDistributed(read); reason.has_value())
            return reason;
        if (auto reason = getReasonColumnDefaultsCannotBeShipped(*read, optimization_settings); reason.has_value())
            return reason;
    }

    /// A FinishSorting expects rows already sorted by the read below it. This optimizer creates one
    /// only from a Full sorting, and only when no exchange separates the read from the sort. A
    /// FinishSorting that is already in the plan was created without that check, so a scatter
    /// inserted below it would break the order it relies on.
    if (const auto * sorting = typeid_cast<const SortingStep *>(&step);
        sorting && (sorting->getType() == SortingStep::Type::FinishSorting || sorting->getType() == SortingStep::Type::PartitionedFinishSorting))
        return PreformattedMessage::create("make_distributed_plan does not support a read-in-order distributed read");

    if (auto reason = getReasonStepCannotBeDistributed(step); reason.has_value())
        return reason;

    if (auto reason = getReasonAggregationCannotBeDistributed(node, optimization_settings.enable_cascades_optimizer); reason.has_value())
        return reason;

    if (auto reason = getReasonStateCannotBeShipped(step); reason.has_value())
        return reason;

    if (optimization_settings.enable_cascades_optimizer)
        if (auto reason = getReasonCascadesCannotDistribute(step); reason.has_value())
            return reason;

    return std::nullopt;
}

/// Sets inside a step-owned child plan (e.g. the per-table plans of `ReadFromMerge`) are detached
/// and shipped by value like the main tree's (`extractSetsForDistributedPlan`), so they must pass
/// the same check. Nothing else in a child plan is checked here: it is serialized, or not, as part
/// of its owner, which the main walk judges by `isSerializable`.
std::optional<PreformattedMessage> getReasonChildPlanSetsCannotBeShipped(QueryPlan::Node & root)
{
    VectorWithMemoryTracking<QueryPlan::Node *> stack{&root};
    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();
        if (!node || !node->step)
            continue;
        if (const auto * delayed = typeid_cast<const DelayedCreatingSetsStep *>(node->step.get()))
            if (auto reason = getReasonSetsCannotBeShipped(*delayed); reason.has_value())
                return reason;
        for (auto * child : node->children)
            stack.push_back(child);
        for (auto * child_plan : node->step->getChildPlans(/*for_explain=*/ false))
            if (child_plan && child_plan->getRootNode())
                stack.push_back(child_plan->getRootNode());
    }
    return std::nullopt;
}


std::optional<PreformattedMessage>
getReasonPlanCannotBeDistributed(QueryPlan::Node & root, const QueryPlanOptimizationSettings & optimization_settings)
{
    /// A plan built outside of a query runs locally.
    const auto query_context = CurrentThread::tryGetQueryContext();
    if (!query_context)
        return PreformattedMessage::create("make_distributed_plan requires a query context, and the plan is built outside of a query");

    /// A process without an enabled stateless worker client (e.g. `clickhouse-client`) has no workers for the default cluster.
    /// An explicitly named cluster is refused later, when its workers are resolved.
    if (!optimization_settings.distributed_plan_execute_locally
        && query_context->getSettingsRef()[Setting::distributed_plan_worker_cluster].value.empty()
        && !query_context->getConfigRefSlow().getBool("stateless_worker_client.enabled", false))
        return PreformattedMessage::create(
            "make_distributed_plan requires stateless workers, and the stateless worker client is not enabled in the configuration");

    /// `disableProjectionsForDistributedPlan` turns the implicit projections off for a distributed plan, and the
    /// forced projection can be one of them. A query that forces a projection therefore cannot be
    /// distributed. Settings only, so it goes first.
    if (optimization_settings.force_use_projection || !optimization_settings.force_projection_name.empty())
        return PreformattedMessage::create(
            "make_distributed_plan cannot use a forced projection: a distributed plan does not use implicit projections");

    /// The tasks of a distributed plan wait for CPU slots in the workload of this query. On a lease that cannot be
    /// parked, this thread would keep its slot while it waits for them.
    if (const auto * lease = getCurrentCPUSlot(); lease && !lease->isParkingEnabled())
        return PreformattedMessage::create(
            "make_distributed_plan does not support a query planned on a thread that holds a CPU slot it cannot park "
            "(`cpu_slot_parking` is disabled, or MASTER THREAD and WORKER THREAD are not one resource): "
            "the tasks of the plan would wait for that slot");

    /// One walk over the main tree, stopping at the first reason. The order of the checks inside
    /// `getReasonNodeCannotBeDistributed` decides which reason a plan with several defects reports.
    VectorWithMemoryTracking<QueryPlan::Node *> stack{&root};
    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();

        /// Before visiting the node and verifying if it can run in distributed way, we need to fetch child plan.
        /// `ReadFromMerge` builds its per-table plans lazily on getChildPlan() call, copying the query context
        /// while it still carries the caller's `make_distributed_plan=1`. Hence, each child
        /// can run make optimization decision for itself whether or not to run the subplan in distributed way
        /// (i.e. 04367_distributed_plan_merge_scatter_multishard).
        const auto child_plans = node->step->getChildPlans(/*for_explain=*/ false);

        if (auto reason = getReasonNodeCannotBeDistributed(*node, optimization_settings); reason.has_value())
            return reason;

        for (auto * child_plan : child_plans)
            if (child_plan && child_plan->getRootNode())
                if (auto reason = getReasonChildPlanSetsCannotBeShipped(*child_plan->getRootNode()); reason.has_value())
                    return reason;

        for (auto * child : node->children)
            stack.push_back(child);
    }


    /// A dictionary, embedded dictionary or `Join` table the query resolved by name while it was analyzed exists on
    /// the initiator, not necessarily on a worker, and the fragment ships only the name. Read before the walk; the
    /// column-default check inside the walk records for reads whose defaults the query text never touched.
    const auto & used = optimization_settings.distributed_plan_local_object;
    if (!used)
    {
        /// No query context, so nothing could have been recorded; the plan is taken as free of such objects.
        LOG_TRACE(getLogger("makeDistributedPlan"), "No record of the server-local objects the query resolved; assuming none");
        return std::nullopt;
    }
    if (const auto entry = used->get())
        return PreformattedMessage::create(
            "make_distributed_plan does not support {} {}: it is an object of the initiator",
            DistributedPlanLocalObject::kindName(entry->kind), entry->name);

    return std::nullopt;
}


/// Throws if the Cascades optimizer cannot distribute this step correctly.
static void checkStepSupportedByCascades(const IQueryPlanStep & step)
{
    if (auto maybe_step = getReasonCascadesCannotDistribute(step); maybe_step.has_value())
    {
        throw Exception(*maybe_step, ErrorCodes::SUPPORT_IS_DISABLED);
    }
}

/// Rejects plans with steps the Cascades optimizer cannot distribute correctly.
void checkCascadesSupported(const QueryPlan::Node & root)
{
    VectorWithMemoryTracking<const QueryPlan::Node *> stack = {&root};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();

        checkStepSupportedByCascades(*node->step);

        for (const auto * child : node->children)
            stack.push_back(child);
    }
}

/// True if every equi-join key pair has a common supertype. Must run before preCalculateKeys()
/// mutates the join step. Key selection mirrors JoinStepLogical::preCalculateKeys.
static bool shuffleJoinKeysHaveCommonType(const JoinOperator & join_info)
{
    for (const auto & expr : join_info.expression)
    {
        auto [predicate_op, lhs, rhs] = expr.asBinaryPredicate();
        if (predicate_op != JoinConditionOperator::Equals)
            continue;
        if (!((lhs.fromLeft() && rhs.fromRight()) || (lhs.fromRight() && rhs.fromLeft())))
            continue;

        const auto & left_type = lhs.getType();
        const auto & right_type = rhs.getType();
        if (left_type->equals(*right_type))
            continue;

        try
        {
            getLeastSupertype(DataTypes{left_type, right_type});
        }
        catch (const Exception &)
        {
            return false;
        }
    }
    return true;
}

/// One read task per `distributed_plan_min_rows_per_reader` rows, at most one per worker.
static size_t chooseReaderBucketCount(size_t rows, const QueryPlanOptimizationSettings & optimization_settings)
{
    size_t bucket_count = std::max<size_t>(1, rows / optimization_settings.distributed_plan_min_rows_per_reader);
    if (optimization_settings.get_distributed_plan_worker_count)
        if (const size_t worker_count = optimization_settings.get_distributed_plan_worker_count())
            bucket_count = std::min(bucket_count, worker_count);
    return std::min<size_t>(bucket_count, MAX_DISTRIBUTED_PLAN_BUCKET_COUNT);
}

/// A keyless scatter with the bucket count of the distributed input below it is removed by
/// `optimizeExchanges`, so the step above it runs in the tasks that produce its input.
static size_t getKeylessScatterBucketCount(const QueryPlan::Node * source, const QueryPlanOptimizationSettings & optimization_settings)
{
    while (source->children.size() == 1 && canHoistGatherThroughStep(*source->step))
        source = source->children.front();
    if (const auto * gather_step = typeid_cast<const GatherExchangeStep *>(source->step.get()))
        return gather_step->getSourceBucketCount();
    return optimization_settings.distributed_plan_default_shuffle_join_bucket_count;
}

/// Replaces LogicalJoin step with a subtree like this:
///
///   GatherExchange
///     LogicalJoin
///       ScatterExchange by hash(join_key)
///         Expression: compute join key for right source
///         ...
///       ScatterExchange by hash(join_key)
///         Expression: compute join key for left source
///         ...
void tryMakeDistributedJoin(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings)
{
    /// Is this a join step?
    auto * join_step = typeid_cast<JoinStepLogical *>(node.step.get());
    if (!join_step)
        return;

    /// Joining two sources?
    if (node.children.size() != 2)
        return;

    /// Check if join is possible to be distributed.
    const auto & join_info = join_step->getJoinOperator();

    /// Must have a known locality.
    if (join_info.locality != JoinLocality::Unspecified && join_info.locality != JoinLocality::Global)
        return;

    /// Must have at least one equi-join predicate (required for shuffle partitioning).
    if (std::ranges::all_of(join_info.expression, [](const auto & expr) { return !expr.isFunction(JoinConditionOperator::Equals); }))
        return;

    QueryPlan::Node * source_a = node.children[0];
    QueryPlan::Node * source_b = node.children[1];

    auto row_count_b = estimateReadRowsCount(*source_b).estimated_rows;

    enum DistributedJoinStrategy
    {
        Shuffle,
        Broadcast
    } strategy = Shuffle;

    /// In a broadcast join, the right side is replicated to all workers and the left side is scattered.
    const bool broadcast_unsafe = !JoinCommon::canSplitLeftInput(join_info.kind, join_info.strictness);

    /// Check if right table is small enough for broadcast
    if (!broadcast_unsafe && row_count_b && row_count_b <= optimization_settings.distributed_plan_max_rows_to_broadcast)
        strategy = Broadcast;

    QueryPlan::Node * exchange_scatter_a_node = nullptr;
    QueryPlan::Node * exchange_scatter_b_node = nullptr;

    size_t bucket_count = optimization_settings.distributed_plan_default_shuffle_join_bucket_count;

    if (strategy == Broadcast)
    {
        bucket_count = getKeylessScatterBucketCount(source_a, optimization_settings);

        LOG_DEBUG(getLogger("tryMakeDistributedJoin"),
            "Estimated number of rows in right source: {}. Using broadcast join",
            row_count_b.transform(toString<UInt64>).value_or("unknown"));

        exchange_scatter_a_node = &nodes.emplace_back();
        exchange_scatter_b_node = &nodes.emplace_back();

        /// Add scatter exchange step above read from left source
        exchange_scatter_a_node->step = std::make_unique<ScatterExchangeStep>(source_a->step->getOutputHeader(), Names{}, bucket_count);
        exchange_scatter_a_node->step->setStepDescription("any scatter");

        /// Add broadcast exchange step above read from right source
        exchange_scatter_b_node->step = std::make_unique<BroadcastExchangeStep>(source_b->step->getOutputHeader(), bucket_count);
        exchange_scatter_b_node->step->setStepDescription("");
    }
    else
    {
        LOG_DEBUG(getLogger("tryMakeDistributedJoin"),
            "Estimated number of rows in right source: {}. Using {} buckets for shuffle join",
            row_count_b.transform(toString<UInt64>).value_or("unknown"),
            bucket_count);

        /// Keep type-incompatible joins single-node. Must precede preCalculateKeys(): bailing after
        /// it would leave the step with an input no child produces (LOGICAL_ERROR on deserialize).
        if (!shuffleJoinKeysHaveCommonType(join_info))
            return;

        /// Extract expressions for calculating join on keys
        auto key_dags = join_step->preCalculateKeys(source_a->step->getOutputHeader(), source_b->step->getOutputHeader());
        if (!key_dags)
            return;

        auto get_node_name = [](const auto * e) { return e->result_name; };
        auto join_keys_a = std::ranges::to<Names>(key_dags->first.keys | std::views::transform(get_node_name));
        auto join_keys_b = std::ranges::to<Names>(key_dags->second.keys | std::views::transform(get_node_name));

        /// For mismatched key types, hash both sides at their common supertype so matching
        /// rows colocate. The cast is internal to scatter; output rows keep their types.
        chassert(key_dags->first.keys.size() == key_dags->second.keys.size());
        DataTypes hash_cast_types_a;
        DataTypes hash_cast_types_b;
        bool any_cast_needed = false;
        for (size_t i = 0; i < key_dags->first.keys.size(); ++i)
        {
            const auto & left_type = key_dags->first.keys[i]->result_type;
            const auto & right_type = key_dags->second.keys[i]->result_type;
            if (left_type->equals(*right_type))
            {
                hash_cast_types_a.push_back(nullptr);
                hash_cast_types_b.push_back(nullptr);
                continue;
            }

            DataTypePtr common_type;
            try
            {
                common_type = getLeastSupertype(DataTypes{left_type, right_type});
            }
            catch (const Exception &)
            {
                return;
            }
            hash_cast_types_a.push_back(common_type);
            hash_cast_types_b.push_back(common_type);
            any_cast_needed = true;
        }
        if (!any_cast_needed)
        {
            hash_cast_types_a.clear();
            hash_cast_types_b.clear();
        }

        if (!isPassthroughActions(key_dags->first.actions_dag))
            makeExpressionNodeOnTopOf(*source_a, std::move(key_dags->first.actions_dag), nodes, makeDescription("Calculate left join keys"));
        if (!isPassthroughActions(key_dags->second.actions_dag))
            makeExpressionNodeOnTopOf(*source_b, std::move(key_dags->second.actions_dag), nodes, makeDescription("Calculate right join keys"));

        /// Add scatter exchange step above read from left source
        exchange_scatter_a_node = &nodes.emplace_back();
        exchange_scatter_a_node->step = std::make_unique<ScatterExchangeStep>(source_a->step->getOutputHeader(), join_keys_a, bucket_count, hash_cast_types_a);
        exchange_scatter_a_node->step->setStepDescription(fmt::format("by hash([{}])", fmt::join(join_keys_a, ", ")), optimization_settings.max_step_description_length);

        /// Add scatter exchange step above read from right source
        exchange_scatter_b_node = &nodes.emplace_back();
        exchange_scatter_b_node->step = std::make_unique<ScatterExchangeStep>(source_b->step->getOutputHeader(), join_keys_b, bucket_count, hash_cast_types_b);
        exchange_scatter_b_node->step->setStepDescription(fmt::format("by hash([{}])", fmt::join(join_keys_b, ", ")), optimization_settings.max_step_description_length);
    }

    exchange_scatter_a_node->children = {source_a};
    exchange_scatter_b_node->children = {source_b};

    /// Move join step to a new node
    auto & new_join_node = nodes.emplace_back();
    new_join_node.step = std::move(node.step);
    new_join_node.children = {exchange_scatter_a_node, exchange_scatter_b_node};

    /// Add gather exchange step above join
    QueryPlan::Node gather_node;
    QueryPlanStepPtr exchange_gather_step = std::make_unique<GatherExchangeStep>(new_join_node.step->getOutputHeader(), bucket_count);
    gather_node.step = std::move(exchange_gather_step);
    gather_node.children = {&new_join_node};

    /// Replace join node with gather node
    node = std::move(gather_node);
}


/// One way to parallelize aggregation is to split data into buckets by hash of aggregation keys.
/// Then results of aggregation of all buckets can just be united.
/// The other approach is to do partial aggregation on data into aggregation states regardless of how it is split and
/// then gather partial results and merge them finalizing aggregation states.
///
/// In the first approach the AggregatingStep is replaced with a subtree like this:
///
///   GatherExchange
///     AggregatingStep
///       ScatterExchange by hash(aggregation_keys)
///
/// In the second approach the AggregatingStep is replaced with a subtree like this:
///
///   MergingAggregated (merge)
///     GatherExchange
///       Aggregating (partial)
///         ScatterExchange (any)
///
/// Do not add rejection checks that throw inside this or the other `tryMakeDistributed*` transforms:
/// they run after the fallback decision (`QueryPlan::applyDistributedPlanFallbackToLocal`), so a throw
/// here surfaces as an exception even with `distributed_plan_fallback_to_local_execution = 1`. New
/// rejections go to `getReasonAggregationCannotBeDistributed` and the other pre-optimization
/// checks, which is where the former `max_rows_to_group_by` throw from this function moved.
/// Adds a partial copy of `aggregating_step` over an "any" scatter of `source`, so it runs where the
/// data is read, and returns its node.
static QueryPlan::Node & addPartialAggregation(
    const AggregatingStep & aggregating_step, QueryPlan::Node * source, QueryPlan::Nodes & nodes, size_t bucket_count,
    bool produce_results_in_bucket_order)
{
    auto & exchange_scatter_node = nodes.emplace_back();
    exchange_scatter_node.step = std::make_unique<ScatterExchangeStep>(source->step->getOutputHeader(), Names{}, bucket_count);
    exchange_scatter_node.step->setStepDescription("any");
    exchange_scatter_node.children = {source};

    auto & partial_aggregation_node = nodes.emplace_back();
    partial_aggregation_node.step = aggregating_step.clone();
    auto * partial_aggregation_step = typeid_cast<AggregatingStep *>(partial_aggregation_node.step.get());
    partial_aggregation_step->setFinal(false);
    partial_aggregation_step->setProduceResultsInBucketOrder(produce_results_in_bucket_order);
    partial_aggregation_node.step->setStepDescription("partial");
    partial_aggregation_node.children = {&exchange_scatter_node};
    return partial_aggregation_node;
}

/// The step that merges the partial states of `aggregating_step` into its results.
static QueryPlanStepPtr makeMergeOfPartialStates(
    const AggregatingStep & aggregating_step, const SharedHeader & input_header, bool memory_efficient_merge,
    bool produce_results_in_bucket_order, bool memory_bound_merging)
{
    auto merge_step = MergingAggregatedStep::makeForPartialStates(
        aggregating_step, input_header, memory_efficient_merge, produce_results_in_bucket_order, memory_bound_merging);
    merge_step->setStepDescription("merge");
    return merge_step;
}

/// True if a sorting step produces the input of `node`, through steps with one main input and no aggregation.
static bool hasSortedInput(const QueryPlan::Node & node)
{
    const QueryPlan::Node * current = &node;
    while (true)
    {
        const IQueryPlanStep * step = current->step.get();
        const bool builds_beside_main_input = typeid_cast<const CreatingSetsStep *>(step) || typeid_cast<const MaterializingCTEsStep *>(step);
        if (current->children.empty() || (current->children.size() > 1 && !builds_beside_main_input))
            return false;

        current = current->children.front();
        step = current->step.get();
        if (typeid_cast<const SortingStep *>(step))
            return true;
        if (typeid_cast<const AggregatingStep *>(step) || typeid_cast<const MergingAggregatedStep *>(step))
            return false;
    }
}

void tryMakeDistributedAggregation(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings)
{
    /// Is this an aggregating step?
    auto * aggregating_step = typeid_cast<AggregatingStep *>(node.step.get());
    if (!aggregating_step)
        return;

    /// Only one source is expected for aggregation step
    if (node.children.size() != 1)
        return;
    QueryPlan::Node * source = node.children[0];

    /// The sorted gather below merges the sorted streams into one, so the aggregation stays above it and reads its input in order.
    if (aggregationDependsOnInputOrder(*aggregating_step) && hasSortedInput(node))
        return;

    Names aggregation_keys = aggregating_step->getKeyNames();

    enum AggregationStrategy
    {
        PartialAggregation,   /// Do partial aggregation and then merge aggregation states
        Shuffle,              /// Partition data by aggregation keys and do aggregation in disjoint buckets, then just unite the results
        ShufflePartialStates, /// Do partial aggregation, partition the states by aggregation keys and merge them in disjoint buckets, then unite the results
    } strategy = PartialAggregation;

    /// True when column statistics show fewer than two input rows per group, so partial aggregation
    /// would cost a hash table pass without making the shuffled data smaller.
    bool partial_aggregation_reduces_little = false;

    /// Choose Shuffle when the estimated number of groups is high.
    if (!aggregation_keys.empty())
    {
        auto input_stats = estimateReadRowsCount(*source);

        /// Use max NDV among GROUP BY keys as a lower-bound estimate for groups.
        std::optional<UInt64> estimated_groups;
        for (const auto & key : aggregation_keys)
        {
            auto it = input_stats.column_stats.find(key);
            if (it != input_stats.column_stats.end() && it->second.num_distinct_values > 0)
                estimated_groups = std::max(estimated_groups.value_or(0), it->second.num_distinct_values);
        }

        if (estimated_groups && input_stats.estimated_rows && *estimated_groups * 2 > *input_stats.estimated_rows)
            partial_aggregation_reduces_little = true;

        /// Fall back to input row count as an upper bound when NDV is unavailable.
        if (!estimated_groups && input_stats.estimated_rows)
            estimated_groups = input_stats.estimated_rows;

        if (estimated_groups && *estimated_groups > optimization_settings.distributed_plan_max_rows_to_broadcast)
            strategy = Shuffle;
        else if (!estimated_groups)
            /// No stats at all - default to Shuffle to be safe.
            strategy = Shuffle;
    }

    /// Fallback to Shuffle strategy for the cases when partial aggregation is not supported
    const bool can_use_partial_aggregation = !aggregating_step->inOrder() && !aggregating_step->explicitSortingRequired();
    if (!can_use_partial_aggregation)
        strategy = Shuffle;

    if (optimization_settings.distributed_plan_force_shuffle_aggregation && !aggregation_keys.empty())
        strategy = Shuffle;

    /// Shuffle moves the aggregation step unchanged, so each of the `bucket_count` instances keeps the
    /// promise of bucket order while ordering only its own share, and the gather cannot restore a global
    /// order: it merges by a sort description, and the bucket number is chunk metadata, not a column.
    /// Shuffle is therefore impossible here, so `distributed_plan_force_shuffle_aggregation` cannot
    /// apply either, as with `GROUPING SETS` below.
    if (aggregating_step->shouldProduceResultsInBucketOrder())
    {
        if (!can_use_partial_aggregation)
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "make_distributed_plan does not support aggregation in order which must produce results in bucket order");
        strategy = PartialAggregation;
    }

    /// Shuffle scatters by the full key set, so GROUPING SETS subtotals (over key subsets) would be
    /// produced in several buckets and duplicated. Partial aggregation has no such problem: every
    /// worker produces partial states for every grouping set over its share of the data, tagged with
    /// `__grouping_set`, and the merge combines them per set - the same split the shard-based
    /// distributed path uses. Shuffle is impossible here, so
    /// `distributed_plan_force_shuffle_aggregation` cannot apply either.
    if (aggregating_step->isGroupingSets())
    {
        strategy = PartialAggregation;
    }

    /// A shuffle of input rows sends every row over the network, even when each node sees each key
    /// many times. Shuffling partial states sends at most one row per group from each node instead.
    /// `distributed_plan_force_shuffle_aggregation` asks for the shuffle of input rows without a partial
    /// aggregation, the same as in the Cascades optimizer.
    if (strategy == Shuffle && optimization_settings.distributed_plan_partial_aggregation_before_shuffle
        && !optimization_settings.distributed_plan_force_shuffle_aggregation
        && can_use_partial_aggregation && !aggregating_step->getDescription().overflow_row && !partial_aggregation_reduces_little)
        strategy = ShufflePartialStates;

    const size_t bucket_count = optimization_settings.distributed_plan_default_shuffle_join_bucket_count;    /// TODO: estimate number of buckets based on statistics and available nodes and memory

    if (strategy == PartialAggregation)
    {
        const size_t keyless_bucket_count = getKeylessScatterBucketCount(source, optimization_settings);
        const bool should_produce_results_in_order_of_bucket_number = aggregating_step->shouldProduceResultsInBucketOrder();

        /// The memory-efficient merge does not support grouping sets.
        const bool use_memory_efficient_merge
            = optimization_settings.distributed_aggregation_memory_efficient && !aggregating_step->isGroupingSets();

        /// The memory-efficient merge consumes each input as a stream of buckets in ascending
        /// order, so the partial aggregation must produce its result in bucket order; without
        /// that its multi-stream output would reach the exchange in arbitrary order and the
        /// merge would emit duplicated groups for buckets that arrive late.
        /// Keep the bucket order when the original step already promised it to its consumer.
        auto & partial_aggregation_node = addPartialAggregation(
            *aggregating_step, source, nodes, keyless_bucket_count,
            should_produce_results_in_order_of_bucket_number || use_memory_efficient_merge);

        /// Add gather
        auto & gather_node = nodes.emplace_back();
        gather_node.step = std::make_unique<GatherExchangeStep>(partial_aggregation_node.step->getOutputHeader(), keyless_bucket_count);
        gather_node.children = {&partial_aggregation_node};

        /// Replace original aggregation step with MergingAggregated step
        node.step = makeMergeOfPartialStates(
            *aggregating_step, gather_node.step->getOutputHeader(), use_memory_efficient_merge,
            should_produce_results_in_order_of_bucket_number, aggregating_step->usingMemoryBoundMerging());
        node.children = {&gather_node};
    }
    else if (strategy == ShufflePartialStates)
    {
        /// Gather + keyed scatter become one shuffle, and the gather + "any" scatter under the partial
        /// aggregation disappear, in `optimizeExchanges`:
        ///
        ///   GatherExchange
        ///     MergingAggregated (merge)
        ///       ShuffleExchange (by hash(keys))
        ///         Aggregating (partial)
        ///           <source>
        const size_t keyless_bucket_count = getKeylessScatterBucketCount(source, optimization_settings);
        auto & partial_aggregation_node = addPartialAggregation(*aggregating_step, source, nodes, keyless_bucket_count, /*produce_results_in_bucket_order=*/false);

        auto & partial_gather_node = nodes.emplace_back();
        partial_gather_node.step = std::make_unique<GatherExchangeStep>(partial_aggregation_node.step->getOutputHeader(), keyless_bucket_count);
        partial_gather_node.children = {&partial_aggregation_node};

        auto & exchange_scatter_node = nodes.emplace_back();
        exchange_scatter_node.step = std::make_unique<ScatterExchangeStep>(partial_gather_node.step->getOutputHeader(), aggregation_keys, bucket_count);
        exchange_scatter_node.step->setStepDescription(fmt::format("by hash([{}])", fmt::join(aggregation_keys, ", ")), optimization_settings.max_step_description_length);
        exchange_scatter_node.children = {&partial_gather_node};

        /// Each bucket receives the states of its keys from every sender in no particular bucket order,
        /// which the memory-efficient merge cannot consume.
        auto & merge_node = nodes.emplace_back();
        merge_node.step = makeMergeOfPartialStates(
            *aggregating_step, exchange_scatter_node.step->getOutputHeader(), /*memory_efficient_merge=*/false,
            /*produce_results_in_bucket_order=*/false, /*memory_bound_merging=*/false);
        merge_node.children = {&exchange_scatter_node};

        QueryPlan::Node gather_node;
        gather_node.step = std::make_unique<GatherExchangeStep>(merge_node.step->getOutputHeader(), bucket_count);
        gather_node.children = {&merge_node};
        node = std::move(gather_node);
    }
    else if (strategy == Shuffle)
    {
        /// Add scatter exchange step above source
        auto & exchange_scatter_node = nodes.emplace_back();
        exchange_scatter_node.step = std::make_unique<ScatterExchangeStep>(source->step->getOutputHeader(), aggregation_keys, bucket_count);
        exchange_scatter_node.step->setStepDescription(fmt::format("by hash([{}])", fmt::join(aggregation_keys, ", ")), optimization_settings.max_step_description_length);
        exchange_scatter_node.children = {source};

        /// Move aggregation step to a new node
        auto & new_aggregation_node = nodes.emplace_back();
        new_aggregation_node.step = std::move(node.step);
        new_aggregation_node.children = {&exchange_scatter_node};

        /// Add gather exchange step above aggregation
        QueryPlan::Node gather_node;
        QueryPlanStepPtr exchange_gather_step = std::make_unique<GatherExchangeStep>(new_aggregation_node.step->getOutputHeader(), bucket_count);
        gather_node.step = std::move(exchange_gather_step);
        gather_node.children = {&new_aggregation_node};

        /// Replace aggregation node with gather node
        node = std::move(gather_node);
    }
}

/// Replaces SortingStep step with a subtree like this:
///
///   GatherExchange (merge sorted streams)
///     LimitStep (only for a top-N sort)
///       SortingStep
///         ScatterExchange (any partitioning)
///
/// NOTE: GatherExchange step is aware of sort descripiton and merges multiple sorted streams into one sorted stream.
/// The `LimitStep` restates the bound `SortingStep::serialize` drops, so the worker still sees a top-N read.

/// Find if the LimitStep must read till end (setting exact_rows_before_limit)
static bool mustReadTillEnd(const Stack & stack)
{
    for (const auto & frame : stack)
        if (const auto * limit = typeid_cast<const LimitStep *>(frame.node->step.get()))
            if (limit->alwaysReadTillEnd())
                return true;

    return false;
}

void tryMakeDistributedSorting(const Stack & stack, QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings)
{
    /// Is this a sorting step?
    auto * sorting_step = typeid_cast<SortingStep *>(node.step.get());
    if (!sorting_step)
        return;

    /// Only one source is expected for sorting step
    if (node.children.size() != 1)
        return;
    QueryPlan::Node * source = node.children[0];

    const size_t bucket_count = getKeylessScatterBucketCount(source, optimization_settings);
    auto sort_description = sorting_step->getSortDescription();

    /// Add "any" scatter exchange step above source. It will allow to optimize out unnecessary shuffle if the input is already parallelized in any way.
    /// TODO: need a special step with "any" partitioning?
    auto & exchange_scatter_node = nodes.emplace_back();
    exchange_scatter_node.step = std::make_unique<ScatterExchangeStep>(source->step->getOutputHeader(), Names{}, bucket_count);
    exchange_scatter_node.step->setStepDescription("any scatter");
    exchange_scatter_node.children = {source};

    /// Move sorting step to a new node
    auto & new_sorting_node = nodes.emplace_back();
    new_sorting_node.step = std::move(node.step);
    new_sorting_node.children = {&exchange_scatter_node};

    /// The gather merges the sort's streams, so a split by the window's partitions would only stall that merge.
    if (sorting_step->hasPartitions())
        sorting_step->setPartitionByDescription({});

    QueryPlan::Node * gather_input = &new_sorting_node;

    if (const size_t local_limit = mustReadTillEnd(stack) ? 0 : sorting_step->getLimit())
    {
        auto & limit_node = nodes.emplace_back();
        limit_node.step = std::make_unique<LimitStep>(new_sorting_node.step->getOutputHeader(), local_limit, 0);
        limit_node.step->setStepDescription("local top-N");
        limit_node.children = {&new_sorting_node};
        gather_input = &limit_node;
    }

    /// Add merge sorted gather exchange step above sorting
    QueryPlan::Node gather_node;
    QueryPlanStepPtr exchange_gather_step = std::make_unique<GatherExchangeStep>(gather_input->step->getOutputHeader(), bucket_count, sort_description);
    exchange_gather_step->setStepDescription(fmt::format("sorted by ({})", dumpSortDescription(sort_description)), optimization_settings.max_step_description_length);
    gather_node.step = std::move(exchange_gather_step);
    gather_node.children = {gather_input};

    /// Replace sorting node with gather node
    node = std::move(gather_node);
}

/// A read that is not bucketed is planned again where it runs, over the parts of that node. For a projection read, a part
/// that has the projection here but not there would be skipped there, and its rows lost. So a projection read too small
/// to distribute gets one bucket, which pins it to the parts selected here, without an exchange. A projection read that
/// selects nothing is left to `tryMakeDistributedProjectionUnion`, which also needs to see it.
static void pinProjectionReadToOneBucket(ReadFromMergeTree & read)
{
    if (!read.readsProjectionParts() || read.getDistributedReadBucketCount() > 0)
        return;

    auto analysis = read.getOrCreateAnalyzedResult();
    if (!analysis || analysis->parts_with_ranges.empty())
        return;

    if (!read.supportsBucketedRead())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "make_distributed_plan cannot read a projection of table {}: the read cannot be bucketed",
            read.getMergeTreeData().getStorageID().getNameForLogs());

    const size_t actual_buckets = read.setupDistributedReadBuckets(1, MAX_DISTRIBUTED_PLAN_BUCKET_COUNT);
    if (actual_buckets != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A projection read has {} buckets instead of 1", actual_buckets);
}

/// Replaces ReadFromMergeTree step with a subtree like this:
///
///   GatherExchange
///     (Distributed)ReadFromMergeTree
void tryMakeDistributedRead(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings)
{
    /// Is this a read from MergeTree step?
    auto * read_from_merge_tree_step = typeid_cast<ReadFromMergeTree *>(node.step.get());
    auto * read_from_object_storage_step = typeid_cast<ReadFromObjectStorageStep *>(node.step.get());

    if (!read_from_merge_tree_step && !read_from_object_storage_step)
        return;

    /// Should not have children
    if (!node.children.empty())
        return;

    /// TODO: estimate number of buckets based on statistics and memory
    const size_t configured_bucket_count = optimization_settings.distributed_plan_default_reader_bucket_count;
    size_t bucket_count = configured_bucket_count;

    if (read_from_merge_tree_step)
    {
        /// Check if table is big enough for distributed read
        /// TODO: implement better logic for choosing number of parallel readers
        /// A read narrowed to its top-K granules (see `tryOptimizeTopK`) is small for this reason only. Only the buckets
        /// carry the narrowed marks to the workers, which read the whole table otherwise.
        auto analysis_result = read_from_merge_tree_step->getOrCreateAnalyzedResult();
        if (analysis_result && analysis_result->selected_rows <= optimization_settings.distributed_plan_max_rows_to_broadcast
            && !read_from_merge_tree_step->isSelectedForTopKFilterOptimization())
        {
            pinProjectionReadToOneBucket(*read_from_merge_tree_step);
            return;
        }

        if (configured_bucket_count == 0)
        {
            if (!analysis_result)
                return;
            bucket_count = chooseReaderBucketCount(analysis_result->selected_rows, optimization_settings);
        }

        /// The coordinator computes each bucket's authoritative marks: contiguous mark slices for a plain
        /// read, primary-key-range layers for FINAL (one merge per layer, so rows sharing a sort key are
        /// not split across buckets). Fall back to a serial read when a FINAL read cannot be range-split
        /// (SAMPLE, unsafe or mixed-order primary key, a single layer).
        const size_t actual_buckets = read_from_merge_tree_step->setupDistributedReadBuckets(
            bucket_count, MAX_DISTRIBUTED_PLAN_BUCKET_COUNT);
        if (actual_buckets == 0)
        {
            pinProjectionReadToOneBucket(*read_from_merge_tree_step);
            return;
        }
        bucket_count = actual_buckets;
    }
    else if (read_from_object_storage_step)
    {
#if CLICKHOUSE_CLOUD
        /// Check if table is big enough for distributed read
        /// TODO: implement better logic for choosing number of parallel readers
        const auto total_rows = read_from_object_storage_step->totalRows();
        if (total_rows <= optimization_settings.distributed_plan_max_rows_to_broadcast)
            return;

        if (configured_bucket_count == 0)
            bucket_count = chooseReaderBucketCount(*total_rows, optimization_settings);

        read_from_object_storage_step->setDistributedRead(bucket_count);
#else
        return;
#endif
    }

    auto & new_read_node = nodes.emplace_back();
    new_read_node.step = std::move(node.step);

    /// Add gather exchange step above read
    QueryPlan::Node gather_node;
    QueryPlanStepPtr exchange_gather_step = std::make_unique<GatherExchangeStep>(new_read_node.step->getOutputHeader(), bucket_count);
    gather_node.step = std::move(exchange_gather_step);
    gather_node.children = {&new_read_node};

    /// Replace aggregation node with gather node
    node = std::move(gather_node);
}


namespace
{

/// A branch of the `Union` that `optimizeUseNormalProjections` or `optimizeUseAggregateProjections` builds: a read under
/// `Expression` and `Filter` steps and a partial aggregation, and the gather `tryMakeDistributedRead` put right above
/// the read, if any.
struct ProjectionUnionBranch
{
    /// The link to the read node, or to the gather above it.
    QueryPlan::Node ** read_link = nullptr;
    QueryPlan::Node * read_node = nullptr;
    ReadFromMergeTree * read = nullptr;
    bool gathered = false;
    /// Whether a gather can be moved above all steps of the branch.
    bool hoistable = true;
};

std::optional<ProjectionUnionBranch> findProjectionUnionBranch(QueryPlan::Node *& branch_root)
{
    ProjectionUnionBranch branch;
    QueryPlan::Node ** link = &branch_root;
    while ((*link)->children.size() == 1)
    {
        const auto * step = (*link)->step.get();
        if (const auto * aggregating = typeid_cast<const AggregatingStep *>(step))
        {
            /// The partial aggregation of the parts without an aggregate projection: its states are merged above the union.
            if (aggregating->getFinal())
                return {};
        }
        else if (typeid_cast<const ExpressionStep *>(step) || typeid_cast<const FilterStep *>(step))
            branch.hoistable = branch.hoistable && canHoistGatherThroughStep(*step);
        else
            break;
        link = &(*link)->children.front();
    }

    branch.read_link = link;
    branch.read_node = *link;
    if (const auto * gather = typeid_cast<const GatherExchangeStep *>((*link)->step.get()))
    {
        if (gather->getMaintainSortDescription() || (*link)->children.size() != 1)
            return {};
        branch.gathered = true;
        branch.read_node = (*link)->children.front();
    }

    branch.read = typeid_cast<ReadFromMergeTree *>(branch.read_node->step.get());
    if (!branch.read || !branch.read_node->children.empty())
        return {};
    return branch;
}

}

bool isPartialAggregationInProjectionUnion(const Stack & stack)
{
    if (stack.size() < 2)
        return false;

    const auto * node = stack.back().node;
    const auto * aggregating = typeid_cast<const AggregatingStep *>(node->step.get());
    const auto & parent = *stack[stack.size() - 2].node;
    if (!aggregating || aggregating->getFinal() || !typeid_cast<const UnionStep *>(parent.step.get()) || parent.children.size() != 2)
        return false;

    QueryPlan::Node * sibling = parent.children[0] == node ? parent.children[1] : parent.children[0];
    auto branch = findProjectionUnionBranch(sibling);
    return branch && branch->read->readsProjectionParts();
}

/// `optimizeUseNormalProjections` reads the parts that have the projection from it, and the other parts from the table:
///
///   Union
///     Filter
///       ReadFromMergeTree (the parts without the projection)
///     Expression
///       ReadFromMergeTree (the projection parts)
///
/// A read that is not bucketed is planned again where it runs, over all parts of that node, so it would also read the
/// parts the other branch reads. Both reads are therefore bucketed, which pins them to the marks selected here. If they
/// are big enough to distribute, they get the same number of buckets and one gather above the union, so that the
/// steps above it run in the tasks that read:
///
///   GatherExchange
///     Union
///       Filter
///         ReadFromMergeTree (bucket i)
///       Expression
///         ReadFromMergeTree (bucket i)
///
/// `optimizeUseAggregateProjections` builds the same union, with a partial aggregation of the parts without the projection
/// in the branch of the table. It runs with the reads, and its states are merged above the union with those of the
/// projection; see `isPartialAggregationInProjectionUnion`, which keeps it from being distributed by itself.
///
/// Otherwise, a read that is not bucketed yet gets a single bucket, and the plan keeps its shape.
void tryMakeDistributedProjectionUnion(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings)
{
    if (!typeid_cast<const UnionStep *>(node.step.get()) || node.children.size() != 2)
        return;

    auto first = findProjectionUnionBranch(node.children[0]);
    auto second = findProjectionUnionBranch(node.children[1]);
    if (!first || !second || first->read->readsProjectionParts() == second->read->readsProjectionParts()
        || &first->read->getMergeTreeData() != &second->read->getMergeTreeData())
        return;

    auto & table_branch = first->read->readsProjectionParts() ? *second : *first;
    table_branch.read->setReadAlongsideProjection();

    size_t total_rows = 0;
    for (auto * branch : {&*first, &*second})
    {
        auto analysis = branch->read->getOrCreateAnalyzedResult();
        if (!analysis || analysis->parts_with_ranges.empty())
        {
            /// The projection may select no marks. A bucketed read needs some, and a read that is not bucketed reads the
            /// parts the node has.
            chassert(!branch->gathered);
            branch->read_node->step = ReadNothingStep::create(branch->read->getOutputHeader());
            branch->read = nullptr;
            continue;
        }

        if (!branch->read->supportsBucketedRead())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "make_distributed_plan cannot read table {} both from the table and from a projection: the read cannot be bucketed",
                branch->read->getMergeTreeData().getStorageID().getNameForLogs());

        total_rows += analysis->selected_rows;
    }

    const bool distribute = first->hoistable && second->hoistable
        && total_rows > optimization_settings.distributed_plan_max_rows_to_broadcast;
    size_t bucket_count = 1;
    if (distribute)
    {
        bucket_count = optimization_settings.distributed_plan_default_reader_bucket_count;
        if (bucket_count == 0)
            bucket_count = chooseReaderBucketCount(total_rows, optimization_settings);
    }

    for (auto * branch : {&*first, &*second})
    {
        if (!branch->read || (branch->gathered && !distribute))
            continue;

        if (branch->gathered)
            *branch->read_link = branch->read_node;

        const size_t actual_buckets = branch->read->setupDistributedReadBuckets(bucket_count, MAX_DISTRIBUTED_PLAN_BUCKET_COUNT);
        if (actual_buckets != bucket_count)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "A read alongside a projection has {} buckets instead of {}", actual_buckets, bucket_count);
    }

    if (!distribute)
        return;

    auto & union_node = nodes.emplace_back();
    union_node.step = std::move(node.step);
    union_node.children = std::move(node.children);
    node.step = std::make_unique<GatherExchangeStep>(union_node.step->getOutputHeader(), bucket_count);
    node.children = {&union_node};
}

/// If there is a Scatter step on top of Gather step then they can be replaced with Shuffle step that just
/// repartitions data from the source set of buckets to the destination set of buckets.
void tryReplaceScatterGatherWithShuffle(QueryPlan::Node * node)
{
    if (node->children.size() != 1)
        return;

    auto * scatter_step = typeid_cast<ScatterExchangeStep *>(node->step.get());
    if (!scatter_step)
        return;

    auto * gather_step = typeid_cast<GatherExchangeStep *>(node->children[0]->step.get());
    if (!gather_step)
        return;

    auto shuffle_step = std::make_unique<ShuffleExchangeStep>(node->children[0]->step->getOutputHeader(), scatter_step->getKeys(),
        gather_step->getSourceBucketCount(), scatter_step->getResultBucketCount(), scatter_step->getHashCastTypes());
    shuffle_step->setStepDescription(*scatter_step);
    node->step = std::move(shuffle_step);
    node->children = std::move(node->children[0]->children);
}

/// True if `column_name` reaches the step's output with its value unchanged, so a merge by it stays
/// sort-preserving. A column the `dag` does not mention is preserved: the step forwards it untouched.
/// A column the `dag` does mention is preserved only if it is the input column of the same name.
static bool isSortColumnPreserved(const ActionsDAG & dag, const String & column_name)
{
    const auto * node = dag.tryFindInOutputs(column_name);
    if (!node)
        return true;
    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.front();
    return node->type == ActionsDAG::ActionType::INPUT && node->result_name == column_name;
}

/// Parallelizes a `PARTITION BY` window across buckets. `tryMakeDistributedSorting` plans the window's
/// feeding sort as
///
///   Window (PARTITION BY p ORDER BY o)
///     GatherExchange (sorted by p+o)
///     Sorting (full, p+o)
///       ScatterExchange (any)
///         <source>
///
/// which computes the whole window on one node over fully gathered input. When the scatter is keyed by
/// the partition columns instead, every bucket receives complete partitions, so the sort and the window
/// run in parallel per bucket and the gather receives already-windowed data:
///
///   GatherExchange (sorted by p+o)
///     Window
///       Sorting (full, p+o)
///         ScatterExchange (hash by p)
///           <source>
///
/// The gather stays sorted: each bucket's window output is sorted by p+o (`WindowTransform` preserves the
/// input order), and the sorted merge reproduces the exact global order of the single-node plan -
/// otherwise a downstream step whose sort was removed based on the window's output order would silently
/// receive unordered data. This must run before the exchange rewrites below, which replace the matched
/// scatter/gather pairs with shuffles.
static void tryPushWindowBelowSortedGather(QueryPlan::Node & subtree_root, const QueryPlanOptimizationSettings & optimization_settings)
{
    if (subtree_root.children.size() != 1)
        return;
    auto * window_step = typeid_cast<WindowStep *>(subtree_root.step.get());
    if (!window_step)
        return;

    const auto & window_description = window_step->getWindowDescription();
    const auto & partition_by = window_description.partition_by;
    const auto & full_sort_description = window_description.full_sort_description;
    /// Without `PARTITION BY` every row belongs to one global partition; it cannot be split by hashing.
    if (partition_by.empty())
        return;

    auto & root_child = *subtree_root.children.front();
    const auto * expression_step = typeid_cast<const ExpressionStep *>(root_child.step.get());
    if (expression_step)
    {
        if (root_child.children.size() != 1 || !canHoistGatherThroughStep(*expression_step))
            return;

        for (const auto & sort_column : full_sort_description)
            if (!isSortColumnPreserved(expression_step->getExpression(), sort_column.column_name))
                return;
    }

    auto & gather_source = expression_step ? *root_child.children.front() : root_child;
    auto * gather_step = typeid_cast<GatherExchangeStep *>(gather_source.step.get());
    if (!gather_step || gather_source.children.size() != 1)
        return;
    /// The gather must guarantee exactly the order the window needs; that is the evidence this
    /// gather-sort chain was built for this window.
    if (!gather_step->getMaintainSortDescription() || *gather_step->getMaintainSortDescription() != full_sort_description)
        return;

    QueryPlan::Node * sorting_node = gather_source.children[0];
    auto * sorting_step = typeid_cast<SortingStep *>(sorting_node->step.get());
    if (!sorting_step || sorting_node->children.size() != 1)
        return;
    if (sorting_step->getType() != SortingStep::Type::Full)
        return;
    /// A pushed-down limit truncates per bucket; retargeting the scatter would change which rows
    /// survive it. Limit pushdown keeps the `Limit` step above the gather today, so this does not
    /// match - the guard keeps the rule sound if that ever changes.
    if (sorting_step->getLimit() != 0)
        return;
    const auto & sorting_description = sorting_step->getSortDescription();
    if (sorting_description.size() < full_sort_description.size()
        || !std::equal(full_sort_description.begin(), full_sort_description.end(), sorting_description.begin()))
        return;

    QueryPlan::Node * scatter_node = sorting_node->children[0];
    auto * scatter_step = typeid_cast<ScatterExchangeStep *>(scatter_node->step.get());
    if (!scatter_step || scatter_node->children.size() != 1)
        return;
    /// Only retarget the free "any" scatter the sorting transform inserted; a keyed scatter serves
    /// some other operator's placement.
    if (!scatter_step->getKeys().empty())
        return;
    if (scatter_step->getResultBucketCount() <= 1)
        return;

    /// The partition keys must survive as plain columns at the scatter input, or they cannot be hashed.
    /// Types whose hash disagrees with `compareAt` (floats, `JSON`, `Dynamic` - see
    /// `keyTypeBreaksHashSharding`) would split one logical partition across buckets and produce wrong
    /// window values, so such windows stay gathered.
    const auto & scatter_input_header = scatter_step->getInputHeaders().front();
    Names partition_names;
    partition_names.reserve(partition_by.size());
    for (const auto & partition_column : partition_by)
    {
        if (!scatter_input_header->has(partition_column.column_name))
            return;
        if (keyTypeBreaksHashSharding(*scatter_input_header->getByName(partition_column.column_name).type))
            return;
        partition_names.push_back(partition_column.column_name);
    }

    const size_t bucket_count = scatter_step->getResultBucketCount();
    const String window_name = window_description.window_name;

    /// The per-bucket window must not fan out: `streams_fan_out` resizes the output across threads
    /// after the window, which destroys the per-stream order the sorted gather merges by. The fan-out
    /// exists to re-parallelize downstream work on a single node; in the distributed shape that
    /// parallelism comes from the buckets themselves.
    const auto & window_input_header = root_child.step->getOutputHeader();
    auto bucket_window = std::make_unique<WindowStep>(
        window_input_header, window_description, window_step->getWindowFunctions(), /*streams_fan_out_=*/false,
        window_step->getSortSettings(), window_step->getFunctionSettings(), window_step->getContext());
    bucket_window->setStepDescription(*window_step);
    gather_step->updateInputHeader(bucket_window->getOutputHeader());

    sorting_step->setPartitionByDescription(partition_by);

    /// Move the gather above the window; the children links already form the target chain.
    subtree_root.step = std::move(gather_source.step);
    if (expression_step)
        gather_source.step = std::move(root_child.step);
    root_child.step = std::move(bucket_window);

    auto keyed_scatter = std::make_unique<ScatterExchangeStep>(
        scatter_node->children[0]->step->getOutputHeader(), partition_names, bucket_count);
    keyed_scatter->setStepDescription(
        fmt::format("scatter by ({})", fmt::join(partition_names, ", ")), optimization_settings.max_step_description_length);
    scatter_node->step = std::move(keyed_scatter);

    LOG_DEBUG(getLogger("tryPushWindowBelowSortedGather"),
        "Distributing window '{}' across {} buckets by ({})",
        window_name, bucket_count, fmt::join(partition_names, ", "));
}

/// 1. Moves exchanges where possible to parallelize more work. Example: if there is a Filter step on top of an GatherExchange step
/// then filter step can be moved below the exchange step to allow parallel processing.
/// 2. Removes unnecessary exchanges. Example: if there is a ShuffleExchange step on top of another exchange step then child
/// exchange step can be removed.
void optimizeExchanges(QueryPlan::Node & root, const QueryPlanOptimizationSettings & optimization_settings)
{
    Stack stack;

    /// Window push-down first, on the exact shapes the `tryMakeDistributed*` pass produced - the
    /// walk below replaces the matched scatter/gather pairs with shuffles.
    stack.push_back({.node = &root});
    while (!stack.empty())
    {
        auto & frame = stack.back();
        if (frame.next_child < frame.node->children.size())
        {
            auto next_frame = Frame{.node = frame.node->children[frame.next_child]};
            ++frame.next_child;
            stack.push_back(next_frame);
            continue;
        }
        tryPushWindowBelowSortedGather(*frame.node, optimization_settings);
        stack.pop_back();
    }

    stack.push_back({.node = &root});
    while (!stack.empty())
    {
        auto & frame = stack.back();

        /// Traverse all children first.
        if (frame.next_child < frame.node->children.size())
        {
            auto next_frame = Frame{.node = frame.node->children[frame.next_child]};
            ++frame.next_child;
            stack.push_back(next_frame);
            continue;
        }
        else /// After all children were processed
        {
            /// Try to push up GatherExchange above Expression or Filter step
            if (frame.node->children.size() == 1 && canHoistGatherThroughStep(*frame.node->step))
            {
                auto & child_node = *frame.node->children[0];
                auto * gather_step = typeid_cast<GatherExchangeStep *>(child_node.step.get());
                if (gather_step)
                {
                    SharedHeader expression_header = frame.node->step->getOutputHeader();

                    const ActionsDAG * dag = nullptr;
                    if (auto * expr = typeid_cast<ExpressionStep *>(frame.node->step.get()))
                        dag = &expr->getExpression();
                    else if (auto * filter = typeid_cast<FilterStep *>(frame.node->step.get()))
                        dag = &filter->getExpression();

                    bool can_move_gather_up = true;

                    /// Moving the sorted GatherExchange above the step is only valid if every sort column
                    /// survives the step unchanged - otherwise GatherReceive would merge by a sort
                    /// description that no longer matches the data. Expression/Filter may recompute or
                    /// rename columns, so check their DAG; BuildRuntimeFilter leaves column values intact.
                    if (can_move_gather_up && gather_step->getMaintainSortDescription())
                    {
                        const auto & sort_description = gather_step->getMaintainSortDescription().value();
                        for (const auto & column : sort_description)
                        {
                            if (!expression_header->has(column.column_name)
                                || (dag && !isSortColumnPreserved(*dag, column.column_name)))
                            {
                                can_move_gather_up = false;
                                break;
                            }
                        }
                    }

                    if (can_move_gather_up)
                    {
                        std::swap(frame.node->step, child_node.step);
                        frame.node->step->updateInputHeader(expression_header);
                    }
                }
            }

            tryReplaceScatterGatherWithShuffle(frame.node);

            if (const auto * shuffle = dynamic_cast<const ShuffleExchangeStep *>(frame.node->step.get()))
            {
                /// Remove shuffle with empty keys as redundant
                if (shuffle->getKeys().empty() && shuffle->getResultBucketCount() == shuffle->getSourceBucketCount())
                {
                    frame.node->step = std::move(frame.node->children[0]->step);
                    frame.node->children = std::move(frame.node->children[0]->children);
                }
            }
        }

        stack.pop_back();
    }
}


/// Wraps every constant column produced by a `UNION` branch in `materialize`, so the branch exposes
/// a full column instead of a constant.
static void materializeBranchConstants(QueryPlan::Node & branch, QueryPlan::Nodes & nodes)
{
    const auto & header = branch.step->getOutputHeader();

    bool has_constants = false;
    for (const auto & column : *header)
    {
        if (column.column && isColumnConst(*column.column))
        {
            has_constants = true;
            break;
        }
    }

    if (!has_constants)
        return;

    ActionsDAG materialize_dag(header->getColumnsWithTypeAndName());
    for (auto *& output : materialize_dag.getOutputs())
    {
        if (output->column && isColumnConst(*output->column))
            output = &materialize_dag.materializeNode(*output);
    }

    makeExpressionNodeOnTopOf(branch, std::move(materialize_dag), nodes, makeDescription("Materialize constants for set operation"));
}

/// Plan serialization stores only column names and types, so constness is re-derived per step on
/// deserialize. A set-operation branch can then end up with a full column (aliased from an exchange,
/// which produces full columns) while a sibling keeps a freshly computed constant, and the strict
/// header check of `UnionStep` and `IntersectOrExceptStep` rejects the mismatch. Materialize constants
/// on every branch so all branches are full and agree.
///
/// `IntersectOrExceptStep` is not itself distributed, but a materialized `UnionStep` beneath one of its
/// inputs changes that input's constness, so it needs the same treatment to keep its header check
/// satisfied when its input headers are refreshed.
void materializeConstantsForSetOperationBranches(QueryPlan::Node & root, QueryPlan::Nodes & nodes)
{
    struct Frame
    {
        QueryPlan::Node * node = nullptr;
        size_t next_child = 0;
    };

    VectorWithMemoryTracking<Frame> stack;
    stack.push_back({.node = &root});

    while (!stack.empty())
    {
        auto & frame = stack.back();

        if (frame.next_child < frame.node->children.size())
        {
            /// Advance and read the child before pushing: push_back may reallocate the stack and
            /// invalidate `frame`, so it must not be touched afterwards.
            auto * child = frame.node->children[frame.next_child];
            ++frame.next_child;
            stack.push_back({.node = child});
            continue;
        }

        auto & node = *frame.node;

        if (typeid_cast<UnionStep *>(node.step.get()) || typeid_cast<IntersectOrExceptStep *>(node.step.get()))
        {
            for (auto * branch : node.children)
                materializeBranchConstants(*branch, nodes);
        }

        /// Materializing a branch changed a child output header, so refresh this step's input headers
        /// to keep the plan consistent up to the root. Update all inputs at once: a set-operation step
        /// rechecks its header on every update, so a per-input update would run the check on a
        /// half-refreshed set.
        SharedHeaders child_headers;
        child_headers.reserve(node.children.size());
        bool headers_changed = false;
        for (size_t i = 0; i < node.children.size(); ++i)
        {
            auto child_output = node.children[i]->step->getOutputHeader();
            if (!blocksHaveEqualStructure(*node.step->getInputHeaders()[i], *child_output))
                headers_changed = true;
            child_headers.push_back(std::move(child_output));
        }
        if (headers_changed)
            node.step->updateInputHeaders(std::move(child_headers));

        stack.pop_back();
    }
}


/// Tries to build list of possible shards for the read steps that can be processed in parallel.
Strings makeListOfShardsForReadStep(const IQueryPlanStep * read_step)
{
    const auto * read_from_mt = dynamic_cast<const ReadFromMergeTree *>(read_step);
    if (read_from_mt)
        return read_from_mt->getShardsForDistributedRead();

#if CLICKHOUSE_CLOUD
    const auto * read_from_object_storage = dynamic_cast<const ReadFromObjectStorageStep *>(read_step);
    if (read_from_object_storage)
        return read_from_object_storage->getShardsForDistributedRead();
#endif

    return {"0"};   /// One shard by default if read step is not distributed
}

String dumpQueryPlanShort(const QueryPlan & query_plan)
{
    WriteBufferFromOwnString query_plan_buffer;
    query_plan.explainPlan(query_plan_buffer, ExplainPlanOptions{});

    return query_plan_buffer.str();
}


/// Builds distributed plan by splitting the query plan into multiple stages connected by exchanges.
/// Exchange steps are split into ExchangeSink and ExchangeSource.
/// This allows to build a separate plan fragment (a part of the original full plan) for each stage.
namespace
{

/// The source shard of an input stream of a read of a common subplan result whose writer is not cut yet.
constexpr std::string_view pending_shared_result_source = "pending";

/// The `Persisted` exchange that carries the result of a common subplan from its writer to all its readers.
struct SharedResultExchange
{
    String exchange_name;
    String stage_name;
    UInt32 id = 0;
    size_t bucket_count = 0;
    /// The writer sends all its columns, and a reader keeps the ones it uses.
    SharedHeader header;
    /// The tasks of the writer, known when the writer is cut.
    std::optional<Strings> source_shards;
    /// Receive steps of the readers that the cutter reached before the writer.
    VectorWithMemoryTracking<ShuffleReceiveStep *> pending_receives;
};

/// Reserves an exchange for each writer of a common subplan result, so that a reader can refer to it before the
/// writer is cut. An inner writer gets a smaller id than an outer one that contains it.
MapWithMemoryTracking<UUID, SharedResultExchange> reserveSharedResultExchanges(QueryPlan::Node * root)
{
    VectorWithMemoryTracking<const QueryPlan::Node *> preorder;
    VectorWithMemoryTracking<const QueryPlan::Node *> stack{root};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        preorder.push_back(node);
        for (const auto * child : node->children)
            stack.push_back(child);
    }

    MapWithMemoryTracking<UUID, SharedResultExchange> exchanges;
    UInt32 next_id = 0;
    for (const auto * node : preorder | std::views::reverse)
    {
        const auto * writer = typeid_cast<const CommonBufferExchangeStep *>(node->step.get());
        if (!writer)
            continue;
        SharedResultExchange exchange;
        exchange.id = next_id;
        ++next_id;
        exchange.exchange_name = "exchange_" + std::to_string(exchange.id);
        exchange.stage_name = "stage_" + std::to_string(exchange.id);
        exchange.bucket_count = writer->getResultBucketCount();
        exchange.header = writer->getOutputHeader();
        if (!exchanges.emplace(writer->getBufferId(), std::move(exchange)).second)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Two writers of the common subplan result {}", writer->getBufferId());
    }
    return exchanges;
}

/// Gives the reads that the cutter reached before their writer the tasks of the writer.
void fillPendingSharedResultReads(DistributedQueryPlan & distributed_plan, MapWithMemoryTracking<UUID, SharedResultExchange> & shared_results)
{
    UnorderedMapWithMemoryTracking<String, const Strings *> source_shards_by_exchange;
    for (auto & [_, exchange] : shared_results)
    {
        if (!exchange.source_shards)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The writer of exchange {} was not cut", exchange.exchange_name);
        for (auto * receive : exchange.pending_receives)
            receive->setSourceShards(*exchange.source_shards);
        source_shards_by_exchange[exchange.exchange_name] = &*exchange.source_shards;
    }

    for (auto & [_, stage] : distributed_plan.stages)
    {
        for (auto & task : stage.tasks)
        {
            VectorWithMemoryTracking<ExchangeStreamId> streams;
            for (auto & stream : task.input_exchange_streams)
            {
                if (stream.source_bucket != pending_shared_result_source)
                {
                    streams.push_back(std::move(stream));
                    continue;
                }
                for (const auto & source_shard : *source_shards_by_exchange.at(stream.exchange_id))
                    streams.emplace_back(stream.exchange_id, source_shard, stream.destination_bucket);
            }
            task.input_exchange_streams = std::move(streams);
        }
    }
}

/// A stage that reads one common subplan result twice depends on its writer once, and each of its tasks reads each
/// file once. Otherwise both receive steps would read every file, and each reader would get the rows twice.
void removeDuplicateSharedResultReads(DistributedQueryPlan & distributed_plan)
{
    for (auto & [_, dependencies] : distributed_plan.stage_depends_on)
    {
        SetWithMemoryTracking<std::pair<String, String>> seen;
        std::erase_if(dependencies, [&](const StageDependency & dependency) { return !seen.emplace(dependency.stage, dependency.exchange).second; });
    }

    for (auto & [_, stage] : distributed_plan.stages)
    {
        for (auto & task : stage.tasks)
        {
            SetWithMemoryTracking<String> seen;
            std::erase_if(task.input_exchange_streams, [&](const ExchangeStreamId & stream) { return !seen.emplace(stream.toString()).second; });
        }
    }
}

}

DistributedQueryPlan makeDistributedPlan(QueryPlan::Nodes /*nodes*/, QueryPlan::Node * root, const QueryPlanOptimizationSettings & optimization_settings)
{
    auto logger = getLogger("makeDistributedPlan");

    /// The cap can be raised once the planner sizes bucket counts from statistics, available nodes
    /// and memory (see the TODO at the bucket_count reads) instead of using the raw setting value.
    validateDistributedPlanBucketCounts(optimization_settings);

    if (optimization_settings.distributed_plan_join_runtime_filters)
    {
        /// Stamp build-side row estimates before the cut. After the cut a build that is another
        /// stage's output ends at an exchange source and has nothing to estimate from.
        VectorWithMemoryTracking<QueryPlan::Node *> annotation_stack{root};
        while (!annotation_stack.empty())
        {
            auto * node = annotation_stack.back();
            annotation_stack.pop_back();
            if (auto * build_step = typeid_cast<BuildRuntimeFilterStep *>(node->step.get()); build_step && !node->children.empty())
                build_step->setEstimatedBuildRows(
                    estimateReadRowsCount(*node->children.front(), RelationStatsOptions{.for_runtime_filter_transport = true})
                        .estimated_rows);
            for (auto * child : node->children)
                annotation_stack.push_back(child);
        }
    }

    auto shared_results = reserveSharedResultExchanges(root);
    size_t exchange_id = shared_results.size();

    DistributedQueryPlan distributed_plan;
    distributed_plan.formats_version = resolveDistributedExecutionFormatsVersion(optimization_settings.distributed_execution_formats_version);
    const DistributedExecutionFormatsVersion formats = getDistributedExecutionFormats(distributed_plan.formats_version);
    DistributedQueryTask main_task;

    QueryPlan plan_fragment;
    StageDependencies main_stage_depends_on;

    {
        struct Frame
        {
            QueryPlan::Node * node = nullptr;
            size_t next_child = 0;
            VectorWithMemoryTracking<std::unique_ptr<QueryPlan>> child_plans{};
            UnorderedMapWithMemoryTracking<String, DistributedQueryTask> list_of_shards{};
            StageDependencies depends_on_stages{};
            /// True if the tasks in list_of_shards produce copies of the same data (the case right
            /// after a BroadcastExchange) rather than a partition of it.
            bool shards_are_copies = false;
        };

        VectorWithMemoryTracking<Frame> stack;
        stack.push_back({.node = root});

        std::unique_ptr<QueryPlan> current_plan = std::make_unique<QueryPlan>();
        UnorderedMapWithMemoryTracking<String, DistributedQueryTask> current_list_of_shards;     /// Tasks for shards that can be processed in parallel by the current_plan
        StageDependencies current_stage_depends_on;
        bool current_shards_are_copies = false;

        while (!stack.empty())
        {
            /// NOTE: frame cannot be safely used after stack was modified.
            auto & frame = stack.back();

            /// On entering the node.
            if (frame.next_child == 0)
            {
                /// Nothing to do
            }

            /// Returned from child
            if (frame.next_child > 0)
            {
                if (frame.next_child == 1)
                {
                    /// First child, take its list of shards
                    frame.list_of_shards = std::move(current_list_of_shards);
                    current_list_of_shards = {};
                    frame.shards_are_copies = current_shards_are_copies;
                }
                else
                {
                    /// Reconcile shard counts: when one child has 1 shard and the
                    /// other has N, replicate the single-shard task to all N shards.
                    /// This handles `ReplicatedRead` (data available on every node) and
                    /// single-node subplans feeding into multi-node broadcast joins.
                    /// A single-shard leaf task (it carries `bucket_description`) reads the same data
                    /// on every node, so drop its routing parameters: the read ignores them, and they
                    /// would collide with the per-shard values of the other child in the merge below.
                    /// A single-destination exchange task keeps its parameters because its receive
                    /// step reads `bucket_id`.
                    auto replicate_single_task = [](DistributedQueryTask single_task, const auto & shards)
                    {
                        if (single_task.parameters.parameters.contains("bucket_description"))
                        {
                            single_task.parameters.parameters.erase("bucket_id");
                            single_task.parameters.parameters.erase("total_buckets");
                            single_task.parameters.parameters.erase("bucket_description");
                        }
                        UnorderedMapWithMemoryTracking<String, DistributedQueryTask> replicated;
                        for (const auto & [shard_id, _] : shards)
                            replicated[shard_id] = single_task;
                        return replicated;
                    };
                    /// A replicated single-shard side yields the same data on every shard, so it
                    /// counts as copies for the fold below.
                    if (frame.list_of_shards.size() == 1 && current_list_of_shards.size() > 1)
                    {
                        frame.list_of_shards = replicate_single_task(
                            std::move(frame.list_of_shards.begin()->second), current_list_of_shards);
                        frame.shards_are_copies = true;
                    }
                    else if (current_list_of_shards.size() == 1 && frame.list_of_shards.size() > 1)
                    {
                        current_list_of_shards = replicate_single_task(
                            std::move(current_list_of_shards.begin()->second), frame.list_of_shards);
                        current_shards_are_copies = true;
                    }
                    else if (frame.list_of_shards.size() != current_list_of_shards.size())
                    {
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Different list of shards in child plans {} and {}, last child plan: \n{}",
                            frame.list_of_shards.size(), current_list_of_shards.size(),
                            dumpQueryPlanShort(*frame.child_plans.back()));
                    }

                    /// The outputs stay copies only if every input is a copy; one partitioned input
                    /// (e.g. the probe side of a broadcast join) makes the per-bucket results distinct.
                    frame.shards_are_copies = frame.shards_are_copies && current_shards_are_copies;

                    /// Add parameters and temporary files from the child plan
                    for (auto & [shard, task] : current_list_of_shards)
                    {
                        auto it = frame.list_of_shards.find(shard);
                        if (it == frame.list_of_shards.end())
                            throw Exception(ErrorCodes::LOGICAL_ERROR, "Shard {} is missing in the list of shards", shard);

                        /// The task parameters are one flat map shared by all steps of the fragment,
                        /// so silently keeping one of two different values could make a step read
                        /// another step's routing values. No supported plan shape produces a
                        /// conflict; throw if one ever does.
                        for (const auto & [key, value] : task.parameters.parameters)
                        {
                            auto existing = it->second.parameters.parameters.find(key);
                            if (existing != it->second.parameters.parameters.end() && existing->second != value)
                                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                    "Conflicting task parameter '{}' for shard {} when combining child plans: '{}' vs '{}'",
                                    key, shard, existing->second.dump(), value.dump());
                        }

                        it->second.parameters.parameters.insert(task.parameters.parameters.begin(), task.parameters.parameters.end());
                        it->second.input_exchange_streams.insert(it->second.input_exchange_streams.end(),
                            task.input_exchange_streams.begin(), task.input_exchange_streams.end());
                    }
                }

                frame.child_plans.emplace_back(std::move(current_plan));
                /// A join reads no probe rows until its build side is complete, so the stages that feed the
                /// build side start before those that feed the probe side.
                const size_t child_index = frame.next_child - 1;
                const bool build_side = typeid_cast<const JoinStepLogical *>(frame.node->step.get())
                    && child_index == JoinStepLogical::getInputIndex(JoinStepLogical::getBuildSide());
                frame.depends_on_stages.insert(build_side ? frame.depends_on_stages.begin() : frame.depends_on_stages.end(),
                    current_stage_depends_on.begin(), current_stage_depends_on.end());
                current_stage_depends_on.clear();
            }

            /// Traverse next child
            if (frame.next_child < frame.node->children.size())
            {
                auto next_frame = Frame{.node = frame.node->children[frame.next_child]};
                ++frame.next_child;
                stack.push_back(std::move(next_frame));
                continue;
            }

            /// All children were traversed;
            chassert(frame.next_child == frame.node->children.size());

            if (frame.child_plans.size() > 1)
            {
                /// Step has multiple inputs
                current_plan = std::make_unique<QueryPlan>();
                current_plan->unitePlans(std::move(frame.node->step), std::move(frame.child_plans));
            }
            else if (frame.child_plans.size() == 1)
            {
                /// Step has only one input
                current_plan = std::move(frame.child_plans.front());

                const auto * exchange_step = dynamic_cast<const LogicalExchangeStep *>(frame.node->step.get());
                /// The writer of a common subplan result is always cut: its readers read the result from files.
                const auto * result_writer = typeid_cast<const CommonBufferExchangeStep *>(exchange_step);

                if (exchange_step && (result_writer || !optimization_settings.distributed_plan_single_stage))
                {
                    if (frame.shards_are_copies)
                        throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Exchange step {} consumes the output buckets of a broadcast exchange; "
                            "they are copies of the same data and re-distributing them would duplicate rows",
                            frame.node->step->getName());

                    SharedResultExchange * shared_result = result_writer ? &shared_results.at(result_writer->getBufferId()) : nullptr;

                    /// Make unique name for the exchange
                    ExchangeDescription exchange_description;
                    if (shared_result)
                    {
                        exchange_description.name = shared_result->exchange_name;
                        exchange_description.id = shared_result->id;
                        /// The readers start after the writer finished, which only a `Persisted` exchange gives.
                        exchange_description.kind = ExchangeDescription::Kind::Persisted;
                    }
                    else
                    {
                        exchange_description.name = "exchange_" + std::to_string(exchange_id);
                        exchange_description.id = static_cast<UInt32>(exchange_id);
                        ++exchange_id;
                        exchange_description.kind = optimization_settings.distributed_plan_force_exchange_kind == "Persisted" ?
                            ExchangeDescription::Kind::Persisted : ExchangeDescription::Kind::Streaming;
                    }
                    exchange_description.destination_bucket_count = exchange_step->getResultBucketCount();
                    const String stage_name = "stage_" + std::to_string(exchange_description.id);
                    exchange_description.source_bucket_count = frame.list_of_shards.size();
                    exchange_description.exchange_step_name = frame.node->step->getName();
                    if (const auto * shuffle_step = typeid_cast<const ShuffleExchangeStep *>(exchange_step))
                        exchange_description.keys = shuffle_step->getKeys();
                    else if (const auto * scatter_step = typeid_cast<const ScatterExchangeStep *>(exchange_step))
                        exchange_description.keys = scatter_step->getKeys();
                    exchange_description.sort_description = exchange_step->getMaintainSortDescription();

                    distributed_plan.exchange_descriptions[exchange_description.name] = exchange_description;

                    Strings source_shards;
                    for (auto & [source_shard, _] : frame.list_of_shards)
                        source_shards.push_back(source_shard);

                    if (shared_result)
                        shared_result->source_shards = source_shards;

                    auto send_and_receive_steps = exchange_step->createSinkAndSourcePair(exchange_description.name, source_shards);
                    send_and_receive_steps.first->setStepDescription(exchange_description.name, optimization_settings.max_step_description_length);
                    send_and_receive_steps.second->setStepDescription(exchange_description.name, optimization_settings.max_step_description_length);

                    Strings list_of_exchange_shards;
                    list_of_exchange_shards.reserve(exchange_description.destination_bucket_count);
                    for (size_t bucket = 0; bucket < exchange_description.destination_bucket_count; ++bucket)
                        list_of_exchange_shards.push_back(toString(bucket));

                    /// Finish current plan fragment with exchange sink
                    current_plan->addStep(std::move(send_and_receive_steps.first));
                    /// Create stage with the current plan fragment
                    {
                        DistributedQueryStage stage;
                        stage.id = exchange_description.id;

                        /// Create a task for each of the current shards
                        for (auto & [source_shard, source_task] : frame.list_of_shards)
                        {
                            source_task.task_id = stage_name + "_" + source_shard;

                            /// List of output streams for the exchange sink
                            for (const auto & destination_shard : list_of_exchange_shards)
                                source_task.output_exchange_streams.emplace_back(ExchangeStreamId(exchange_description.name, source_shard, destination_shard));

                            /// Move source tasks to the source stage
                            stage.tasks.emplace_back(std::move(source_task));
                        }
                        stage.query_plan_fragment = std::move(*current_plan);
                        distributed_plan.stages[stage_name] = std::move(stage);
                        /// Add dependency from previous stages if any
                        distributed_plan.stage_depends_on[stage_name] = std::move(frame.depends_on_stages);
                        frame.depends_on_stages = {};
                    }

                    /// Prepare tasks for the next stage
                    UnorderedMapWithMemoryTracking<String, DistributedQueryTask> destination_stage_tasks;
                    for (const auto & destination_shard : list_of_exchange_shards)
                    {
                        DistributedQueryTask destination_task;
                        destination_task.parameters.parameters["bucket_id"] = Field(destination_shard);
                        destination_task.parameters.parameters["total_buckets"] = Field(list_of_exchange_shards.size());

                        /// List of input streams for the exchange source
                        for (auto & [source_shard, source_task] : frame.list_of_shards)
                            destination_task.input_exchange_streams.emplace_back(ExchangeStreamId(exchange_description.name, source_shard, destination_shard));

                        destination_stage_tasks[destination_shard] = std::move(destination_task);
                    }

                    /// Add previous stage to the current list of dependencies
                    frame.depends_on_stages.push_back({stage_name, exchange_description.name});

                    /// And start a new plan fragment with exchange source
                    current_plan = std::make_unique<QueryPlan>();
                    current_plan->addStep(std::move(send_and_receive_steps.second));
                    frame.list_of_shards = std::move(destination_stage_tasks);
                    frame.shards_are_copies = typeid_cast<const BroadcastExchangeStep *>(exchange_step) != nullptr;
                }
                else
                {
                    /// Add current step on top of the current plan
                    current_plan->addStep(std::move(frame.node->step));
                }
            }
            else
            {
                /// No children, this means that this is a leaf step.

                auto populate_shards = [&](Strings shards_for_read, VectorWithMemoryTracking<String> read_buckets = {}, const String & read_bucket_param_name = {})
                {
                    if (!read_buckets.empty() && read_buckets.size() != shards_for_read.size())
                        throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "Distributed read has {} bucket blobs but {} shards", read_buckets.size(), shards_for_read.size());
                    for (size_t bucket = 0; bucket < shards_for_read.size(); ++bucket)
                    {
                        String shard_id = toString(bucket);
                        DistributedQueryTask task;
                        task.parameters.parameters["bucket_id"] = Field(shard_id);
                        task.parameters.parameters["bucket_description"] = Field(shards_for_read[bucket]);
                        task.parameters.parameters["total_buckets"] = Field(shards_for_read.size());
                        /// A MergeTree distributed read ships this bucket's authoritative marks (and, for a
                        /// FINAL merge layer, its borders + index) under this read's own parameter key.
                        if (!read_buckets.empty())
                            task.parameters.parameters[read_bucket_param_name] = Field(read_buckets[bucket]);
                        frame.list_of_shards[shard_id] = std::move(task);
                    }
                };

                if (const auto * result_reader = typeid_cast<const ReadFromCommonBufferStep *>(frame.node->step.get()))
                {
                    /// Every read of a common subplan result reads all its rows: each of its tasks reads one bucket from
                    /// all tasks of the writer.
                    auto & shared_result = shared_results.at(result_reader->getBufferId());
                    auto receive = std::make_unique<ShuffleReceiveStep>(
                        shared_result.header, shared_result.exchange_name, shared_result.source_shards.value_or(Strings{}));
                    if (!shared_result.source_shards)
                        shared_result.pending_receives.push_back(receive.get());
                    current_plan = std::make_unique<QueryPlan>();
                    current_plan->addStep(std::move(receive));
                    current_plan->addStep(projectOnlyUsedColumns(shared_result.header, result_reader->getOutputHeader()->getNames()));

                    for (size_t bucket = 0; bucket < shared_result.bucket_count; ++bucket)
                    {
                        const String destination_shard = toString(bucket);
                        DistributedQueryTask destination_task;
                        destination_task.parameters.parameters["bucket_id"] = Field(destination_shard);
                        destination_task.parameters.parameters["total_buckets"] = Field(shared_result.bucket_count);
                        if (shared_result.source_shards)
                        {
                            for (const auto & source_shard : *shared_result.source_shards)
                                destination_task.input_exchange_streams.emplace_back(shared_result.exchange_name, source_shard, destination_shard);
                        }
                        else
                        {
                            destination_task.input_exchange_streams.emplace_back(
                                shared_result.exchange_name, String(pending_shared_result_source), destination_shard);
                        }
                        frame.list_of_shards[destination_shard] = std::move(destination_task);
                    }
                    frame.depends_on_stages.push_back({shared_result.stage_name, shared_result.exchange_name});
                }
                else
                {
#if CLICKHOUSE_CLOUD
                    ReadFromMergeTree * read_merge_tree = typeid_cast<ReadFromMergeTree *>(frame.node->step.get());
                    /// A read using a feature the worker step cannot reproduce from shipped parts (see
                    /// `canCreateFrom`) goes to a full replica below, which re-plans the read locally.
                    if (read_merge_tree && !optimization_settings.distributed_plan_prefer_replicas_over_workers
                        && ReadFromMergeTreeAtWorker::canCreateFrom(*read_merge_tree))
                    {
                        /// Ship each bucket's authoritative marks (and FINAL borders + index) the same way the
                        /// replica path does, so the worker reads exactly its slice and does FINAL per-lane.
                        VectorWithMemoryTracking<String> read_buckets = read_merge_tree->serializeDistributedReadBuckets(formats);
                        String read_bucket_param_name = read_merge_tree->getDistributedReadParamName();

                        auto worker_step = ReadFromMergeTreeAtWorker::createFrom(*read_merge_tree);
                        auto shards_for_read = worker_step->getShardsForDistributedRead();

                        current_plan = std::make_unique<QueryPlan>();
                        current_plan->addStep(std::move(worker_step));

                        populate_shards(std::move(shards_for_read), std::move(read_buckets), read_bucket_param_name);
                    }
                    else
#endif
                    {
                        auto shards_for_read = makeListOfShardsForReadStep(frame.node->step.get());

                        /// Ship each MergeTree bucket its authoritative marks as a task parameter (object-storage
                        /// reads carry no per-bucket marks and keep using only `bucket_id` / `total_buckets`).
                        VectorWithMemoryTracking<String> read_buckets;
                        String read_bucket_param_name;
                        if (auto * read_merge_tree_step = typeid_cast<ReadFromMergeTree *>(frame.node->step.get()))
                        {
                            read_buckets = read_merge_tree_step->serializeDistributedReadBuckets(formats);
                            read_bucket_param_name = read_merge_tree_step->getDistributedReadParamName();
                        }

                        current_plan = std::make_unique<QueryPlan>();
                        current_plan->addStep(std::move(frame.node->step));

                        populate_shards(std::move(shards_for_read), std::move(read_buckets), read_bucket_param_name);
                    }
                }
            }

            /// The rebuilt node has no estimate, so carry over the one of the original node. For an exchange the
            /// root is the receive step: it outputs the rows of the exchange.
            current_plan->getRootNode()->cost_estimation = frame.node->cost_estimation;

            current_stage_depends_on = std::move(frame.depends_on_stages);
            current_list_of_shards = std::move(frame.list_of_shards);
            current_shards_are_copies = frame.shards_are_copies;

            LOG_TEST(logger, "Current plan:\n{}\nshard count: {}\n",
                dumpQueryPlanShort(*current_plan), current_list_of_shards.size());

            /// On leaving the last node.
            if (stack.size() == 1)
            {
                plan_fragment = std::move(*current_plan);
                main_stage_depends_on = std::move(current_stage_depends_on);
                current_stage_depends_on = {};
            }

            stack.pop_back();
        }

        chassert(current_list_of_shards.size() == 1);
        main_task = std::move(current_list_of_shards.begin()->second);
    }

    /// Add last plan fragment as the main stage
    {
        DistributedQueryStage stage;
        /// The initiator stage takes the number after the last worker stage.
        stage.id = static_cast<UInt32>(exchange_id);
        stage.query_plan_fragment = std::move(plan_fragment);

        main_task.task_id = "main";
        stage.tasks.emplace_back(std::move(main_task));

        distributed_plan.stages["main"] = std::move(stage);
        distributed_plan.stage_depends_on["main"] = main_stage_depends_on;
    }

    if (!shared_results.empty())
    {
        fillPendingSharedResultReads(distributed_plan, shared_results);
        removeDuplicateSharedResultReads(distributed_plan);
    }

    /// Add exchanges for runtime filters whose build and apply sites are in different stages.
    if (optimization_settings.distributed_plan_join_runtime_filters)
        wireRuntimeFilterExchangeTopology(
            distributed_plan,
            exchange_id,
            optimization_settings.distributed_plan_force_exchange_kind == "Persisted" ? ExchangeDescription::Kind::Persisted
                                                                                      : ExchangeDescription::Kind::Streaming);

    return distributed_plan;
}

}

}
