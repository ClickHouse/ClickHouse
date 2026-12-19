#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/QueryNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/UnionNode.h>
#include <Analyzer/Utils.h>
#include <Analyzer/traverseQueryTree.h>
#include <Columns/IColumn.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/TypeTree.h>
#include <Functions/IFunction.h>
#include <Interpreters/ClusterProxy/SelectStreamFactory.h>
#include <Interpreters/ClusterProxy/executeQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Planner/PlannerContext.h>
#include <Planner/Utils.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/IntersectOrExceptStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/ReadFromRemote.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Storages/StorageDistributed.h>
#include <Storages/StorageDummy.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/buildQueryTreeForShard.h>
#include <Common/DateLUT.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>

#include <algorithm>

namespace DB
{
namespace Setting
{
    extern const SettingsMap additional_table_filters;
    extern const SettingsBool extremes;
    extern const SettingsUInt64 force_optimize_skip_unused_shards;
    extern const SettingsUInt64 max_bytes_in_join;
    extern const SettingsUInt64 max_rows_in_join;
    extern const SettingsBool throw_on_unsupported_query_inside_transaction;
}

namespace ErrorCodes
{
    extern const int ALL_CONNECTION_TRIES_FAILED;
}

namespace QueryPlanOptimizations
{
namespace
{
using Node = QueryPlan::Node;

/// Before expression merging, the only actions between a set operation and its arms should be
/// positional renames, conversions to the common header and materialization of constants.
bool isPositionalConversion(const ExpressionStep & step)
{
    const auto & dag = step.getExpression();
    const auto & inputs = dag.getInputs();
    const auto & outputs = dag.getOutputs();
    if (inputs.size() != outputs.size())
        return false;

    for (size_t i = 0; i < outputs.size(); ++i)
    {
        const auto * node = outputs[i];
        while (node->type == ActionsDAG::ActionType::ALIAS || node->type == ActionsDAG::ActionType::FUNCTION)
        {
            if (node->type == ActionsDAG::ActionType::FUNCTION)
            {
                const auto & name = node->function_base->getName();
                if (name != "_CAST" && name != "materialize")
                    return false;
            }
            node = node->children.front();
        }
        if (node != inputs[i])
            return false;
    }
    return true;
}

const Node * skipConversions(const Node * node)
{
    while (const auto * expression = typeid_cast<const ExpressionStep *>(node->step.get()))
    {
        if (!isPositionalConversion(*expression))
            break;
        node = node->children.front();
    }
    return node;
}

bool hasLimits(const DistinctStep & step)
{
    return step.getLimitHint() || step.getSettings().set_size_limits.hasLimits();
}

/// Match the whole operator, including the final `DISTINCT`. Never match a bare join under
/// a `DISTINCT` with limits: those limits must be enforced on the initiator, not per shard.
const Node * matchIntersect(const Node & root, SelectUnionMode & mode)
{
    using Operator = IntersectOrExceptStep::Operator;
    if (const auto * step = typeid_cast<const IntersectOrExceptStep *>(root.step.get()))
    {
        if (step->getOperator() != Operator::INTERSECT_ALL)
            return nullptr;
        mode = SelectUnionMode::INTERSECT_ALL;
        return &root;
    }

    const auto * distinct = typeid_cast<const DistinctStep *>(root.step.get());
    if (!distinct || distinct->isPreliminary() || hasLimits(*distinct))
        return nullptr;

    mode = SelectUnionMode::INTERSECT_DISTINCT;
    const auto * child = root.children.front();
    if (const auto * step = typeid_cast<const IntersectOrExceptStep *>(child->step.get()))
        return step->getOperator() == Operator::INTERSECT_DISTINCT ? child : nullptr;

    /// `buildIntersectOrExceptDistinctAsJoin` renames the left output back to the union header.
    const auto * rename = typeid_cast<const ExpressionStep *>(child->step.get());
    if (!distinct->isDeduplicationSkipped() || !rename || !isPositionalConversion(*rename))
        return nullptr;
    const auto * join_node = child->children.front();
    const auto * join = typeid_cast<const JoinStepLogical *>(join_node->step.get());
    return join && join->getJoinOperator().set_operation == JoinSetOperation::IntersectDistinct ? join_node : nullptr;
}

bool isSupportedExpression(const QueryTreeNodePtr & expression, const TableNode & table)
{
    const auto & columns = table.getStorageSnapshot()->metadata->getColumns();
    bool valid = true;
    traverseQueryTree(
        expression,
        [&](const QueryTreeNodePtr &, const QueryTreeNodePtr &) { return valid; },
        [&](const QueryTreeNodePtr & node)
        {
            if (!valid)
                return;
            if (const auto * column = node->as<ColumnNode>())
            {
                valid = !column->hasExpression() && column->getColumnSourceOrNull().get() == &table
                    && columns.hasPhysical(column->getColumnName());
            }
            else if (const auto * function = node->as<FunctionNode>())
            {
                if (!function->isOrdinaryCall())
                {
                    valid = false;
                    return;
                }
                const auto & impl = function->getFunction();
                valid = impl && !impl->isStateful() && impl->isDeterministicInScopeOfQuery() && !impl->isServerConstant();
            }
            else
                valid = node->getNodeType() == QueryTreeNodeType::CONSTANT || node->getNodeType() == QueryTreeNodeType::LIST;
        });
    return valid;
}

bool isSupportedQuery(const QueryNode & query, const DistributedReadMetadata & metadata, size_t columns)
{
    /// Positional conversions can also lead to a read inside a subquery or a view. Its query is
    /// a table expression, not a set-operation arm, and the outer conversions must be preserved.
    /// An alias alone is not a barrier: the analyzer assigns aliases to direct `INTERSECT` arms too.
    if (query.isSubquery() || query.getContext()->isViewInnerQuery())
        return false;

    if (query.isCTE() || query.isMaterialized() || query.isRecursiveWith() || query.isCorrelated() || query.hasWith()
        || query.hasPrewhere() || query.hasGroupBy() || query.isGroupByAll() || query.hasHaving() || query.hasWindow()
        || query.hasQualify() || query.hasOrderBy() || query.isOrderByAll() || query.hasInterpolate() || query.hasLimitBy()
        || query.isLimitByAll() || query.hasLimitByLimit() || query.hasLimitByOffset() || query.hasLimit() || query.hasLimitAfter()
        || query.isLimitAfterAll() || query.hasLimitUntil() || query.hasOffset() || query.isShuffle() || query.isLimitWithTies()
        || query.isGroupByWithTotals() || query.isGroupByWithRollup() || query.isGroupByWithCube() || query.isGroupByWithGroupingSets())
        return false;

    const auto * table = query.getJoinTreeNode()->as<TableNode>();
    if (!table || table->getStorage() != metadata.storage || table->hasTableExpressionModifiers() || table->isMaterializedCTE())
        return false;

    const auto & projection = query.getProjectionColumns();
    if (projection.size() != columns || query.getProjection().getNodes().size() != columns)
        return false;

    /// The target type name does not encode the implicit time zone captured by the `Distributed`
    /// header. It need not match either the current session or the shard's default time zone.
    const auto has_implicit_time_zone = [](const IDataType & type)
    {
        return isDateTimeOrDateTime64(type) && getDateTimeTimezone(type).empty();
    };
    for (const auto & column : projection)
        if (isNothingOrNullableNothing(column.type) || anyInTypeTree(*column.type, has_implicit_time_zone))
            return false;

    return isSupportedExpression(query.getProjectionNode(), *table)
        && (!query.hasWhere() || isSupportedExpression(query.getWhere(), *table));
}

struct Branch
{
    const ReadFromRemote & read;
    const DistributedReadMetadata & metadata;
    const QueryNode & query;
};

using Branches = VectorWithMemoryTracking<Branch>;

/// Preserve the nesting of `ALL` and `DISTINCT`, including each intermediate common type.
/// A leaf refers to its already planned read; no query trees are changed while matching.
struct IntersectTree
{
    SelectUnionMode mode = SelectUnionMode::INTERSECT_ALL;
    VectorWithMemoryTracking<IntersectTree> children;
    size_t branch_index = 0;
};

bool collectBranches(const Node & root, IntersectTree & tree, Branches & branches, size_t columns)
{
    checkStackSize();
    if (const auto * op = matchIntersect(root, tree.mode))
    {
        tree.children.resize(op->children.size());
        for (size_t i = 0; i < op->children.size(); ++i)
        {
            const auto * child = skipConversions(op->children[i]);
            if (!collectBranches(*child, tree.children[i], branches, columns))
                return false;
        }
        return true;
    }

    /// A `SELECT DISTINCT` arm can still need a final deduplication on the initiator. A
    /// `FilterStep` (in particular `additional_result_filter`) or any other step is a barrier.
    const auto * node = &root;
    const auto * distinct = typeid_cast<const DistinctStep *>(node->step.get());
    if (distinct)
    {
        if (distinct->isPreliminary() || hasLimits(*distinct))
            return false;
        /// The names of the remote columns can be reconciled below the final `DISTINCT`.
        node = skipConversions(node->children.front());
    }

    const auto * read = typeid_cast<const ReadFromRemote *>(node->step.get());
    if (!read || !read->getDistributedReadMetadata() || read->hasSerializedPlan() || read->getFilterActionsDAG())
        return false;
    const auto & metadata = *read->getDistributedReadMetadata();
    if (!metadata.query_tree || !metadata.cluster || !metadata.planner_context || !metadata.query_context)
        return false;
    const auto * query = metadata.query_tree->as<QueryNode>();
    if (!query || !isSupportedQuery(*query, metadata, columns))
        return false;
    if (distinct ? (!query->isDistinct() || read->getStage() != QueryProcessingStage::WithMergeableState)
                 : read->getStage() != QueryProcessingStage::Complete)
        return false;

    const auto & settings = metadata.query_context->getSettingsRef();
    if (!branches.empty())
    {
        const auto & first = branches.front().metadata;
        if (metadata.cluster != first.cluster || !(settings == first.query_context->getSettingsRef()))
            return false;
    }
    else if (settings[Setting::extremes] || !settings[Setting::additional_table_filters].value.empty()
        || settings[Setting::force_optimize_skip_unused_shards] || settings[Setting::max_rows_in_join] || settings[Setting::max_bytes_in_join]
        || metadata.query_context->canUseParallelReplicasCustomKeyForCluster(*metadata.cluster)
        || (metadata.query_context->getCurrentTransaction() && settings[Setting::throw_on_unsupported_query_inside_transaction]))
        return false;

    tree.branch_index = branches.size();
    branches.push_back({*read, metadata, *query});
    return true;
}

/// Equal result rows must have equal sharding keys. Column names may differ, but one projection
/// position must be a direct physical input of the same sharding expression in every arm.
bool hasCommonShardingKey(const Branches & branches, size_t columns)
{
    const auto & first = branches.front().metadata;
    const auto & settings = first.query_context->getSettingsRef();
    for (size_t pos = 0; pos < columns; ++pos)
    {
        const auto * first_key = branches.front().query.getProjection().getNodes()[pos]->as<ColumnNode>();
        if (!first_key)
            continue;
        const NameAndTypePair key{first_key->getColumnName(), first_key->getColumnType()};
        if (std::ranges::all_of(branches, [&](const Branch & branch)
        {
            const auto * column = branch.query.getProjection().getNodes()[pos]->as<ColumnNode>();
            if (!column)
                return false;
            const auto * description = branch.metadata.storage_snapshot->metadata->getColumns().tryGet(column->getColumnName());
            return description && !description->default_desc.expression
                && first.storage->hasSameShardingKeyForColocatedRead(
                    *branch.metadata.storage, first.cluster, settings, key, {column->getColumnName(), column->getColumnType()});
        }))
            return true;
    }
    return false;
}

/// The reads already reflect `optimize_skip_unused_shards`. Subclusters retain the original
/// shard numbers, whereas `getClusterWithMultipleShards` takes zero-based positions.
VectorWithMemoryTracking<size_t> intersectShards(const Branches & branches)
{
    const auto & shards = branches.front().metadata.cluster->getShardsInfo();
    VectorWithMemoryTracking<size_t> indices;
    for (size_t i = 0; i < shards.size(); ++i)
        indices.push_back(i);
    for (const auto & branch : branches)
    {
        UnorderedSetWithMemoryTracking<UInt32> selected;
        for (const auto & shard : branch.read.getShards())
            selected.insert(shard.shard_info.shard_num);
        std::erase_if(indices, [&](size_t i) { return !selected.contains(shards[i].shard_num); });
    }
    return indices;
}

/// Use the same names in all arms, including for repeated projections. A generated alias must not
/// shadow a column referenced by another projection or the `WHERE` clause on the shard.
Names makeAliases(const Branches & branches, size_t columns)
{
    Names aliases;
    aliases.reserve(columns);
    for (size_t i = 0; i < columns; ++i)
    {
        String name = "__intersect_col_" + std::to_string(i);
        while (std::ranges::any_of(branches, [&](const Branch & branch)
        {
            return branch.metadata.storage_snapshot->metadata->getColumns().has(name);
        }))
            name += '_';
        aliases.push_back(std::move(name));
    }
    return aliases;
}

StorageID remoteTableID(const StorageDistributed & storage)
{
    return {storage.getRemoteDatabaseName(), storage.getRemoteTableName()};
}

QueryTreeNodePtr buildLocalQuery(const Branch & branch, const Names & aliases, const ContextPtr & context)
{
    const auto & table = branch.query.getJoinTreeNode();
    auto options = GetColumnsOptions(GetColumnsOptions::All).withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);
    auto columns = branch.metadata.storage_snapshot->getColumns(options);
    auto storage = std::make_shared<StorageDummy>(remoteTableID(*branch.metadata.storage), ColumnsDescription{columns});
    auto local_table = std::make_shared<TableNode>(std::move(storage), context);
    local_table->setAlias(table->getAlias());

    auto result = branch.query.cloneAndReplace(std::static_pointer_cast<ITableExpressionNode>(table), std::move(local_table));
    auto & query = result->as<QueryNode &>();
    query.getMutableContext() = Context::createCopy(context);
    query.clearSettingsChanges();
    query.setProjectionAliasesToOverride({});

    /// Match `RemoteQueryExecutor::adaptBlockStructure` before the set operation, including the
    /// initiator's effective time zone when `session_timezone` is unset and server defaults differ.
    const auto & initiator_time_zone = getDateLUTTimeZone(DateLUT::instance());
    auto & expressions = query.getProjection().getNodes();
    NamesAndTypes projection;
    projection.reserve(aliases.size());
    for (size_t i = 0; i < aliases.size(); ++i)
    {
        auto expression = expressions[i]->clone();
        expression->setAlias("");
        const auto & type = branch.query.getProjectionColumns()[i].type;
        auto type_name = std::make_shared<ConstantNode>(type->getName(), make_intrusive<DataTypeString>());
        auto time_zone = std::make_shared<ConstantNode>(initiator_time_zone, make_intrusive<DataTypeString>());
        auto cast = createResolvedFunction(context, "__castColumn", {std::move(expression), std::move(type_name), std::move(time_zone)});
        cast->setAlias(aliases[i]);
        expressions[i] = std::move(cast);
        projection.emplace_back(aliases[i], type);
    }
    query.resolveProjectionColumns(std::move(projection));
    return result;
}

QueryTreeNodePtr buildShardQuery(const IntersectTree & tree, const Branches & branches, const Names & aliases, const ContextPtr & context)
{
    auto build_union = [&](auto && self, const IntersectTree & op) -> UnionNodePtr
    {
        checkStackSize();
        auto result = std::make_shared<UnionNode>(Context::createCopy(context), op.mode);
        auto & queries = result->getQueries().getNodes();
        for (const auto & child : op.children)
        {
            if (child.children.empty())
                queries.push_back(buildLocalQuery(branches[child.branch_index], aliases, context));
            else
                queries.push_back(self(self, child));
        }
        return result;
    };

    /// The distributed read expects a single `SELECT`, not a set operation at the root.
    auto intersection = build_union(build_union, tree);
    intersection->setIsSubquery(true);
    auto outer = std::make_shared<QueryNode>(Context::createCopy(context));
    outer->getJoinTreeNode() = intersection;
    auto projection = intersection->computeProjectionColumns();
    for (const auto & column : projection)
    {
        auto node = std::make_shared<ColumnNode>(column, intersection);
        node->setAlias(column.name);
        outer->getProjection().getNodes().push_back(std::move(node));
    }
    outer->resolveProjectionColumns(std::move(projection));
    return buildQueryTreeForShard(branches.front().metadata.planner_context, std::move(outer), /*allow_global_join_for_right_table=*/ false);
}

QueryPlan buildRemotePlan(const IntersectTree & tree, const Branches & branches, const SharedHeader & expected_header)
{
    QueryPlan plan;
    auto indices = intersectShards(branches);
    if (indices.empty())
    {
        plan.addStep(std::make_unique<ReadNothingStep>(expected_header));
        return plan;
    }

    const auto & first = branches.front().metadata;
    const auto & context = first.query_context;
    auto shard_context = Context::createCopy(context);
    auto settings = context->getSettingsCopy();
    ClusterProxy::stripInitiatorOnlySettings(settings);
    shard_context->setSettings(settings);

    SelectQueryInfo info;
    info.cluster = first.cluster;
    if (indices.size() < first.cluster->getShardCount())
        info.optimized_cluster = first.cluster->getClusterWithMultipleShards({indices.begin(), indices.end()});
    info.planner_context = first.planner_context;
    info.storage_limits = branches.front().read.getStorageLimits();
    info.query_tree = buildShardQuery(tree, branches, makeAliases(branches, expected_header->columns()), shard_context);
    info.query = queryNodeToDistributedSelectQuery(info.query_tree);

    Block block = *InterpreterSelectQueryAnalyzer::getSampleBlock(
        info.query_tree, shard_context, SelectQueryOptions(QueryProcessingStage::Complete).analyze().subquery());
    for (auto & column : block)
        column.column = column.column->convertToFullColumnIfConst();
    auto header = std::make_shared<const Block>(std::move(block));
    ClusterProxy::SelectStreamFactory factory(header, first.storage_snapshot, QueryProcessingStage::Complete);
    ClusterProxy::executeQuery(
        plan,
        header,
        QueryProcessingStage::Complete,
        remoteTableID(*first.storage),
        /*table_func_ptr=*/ nullptr,
        factory,
        getLogger("ColocatedIntersect"),
        context,
        info,
        /*sharding_key_expr=*/ nullptr,
        /*sharding_key_column_name=*/ "",
        first.storage->getDistributedSettingsRef(),
        /*shard_filter_generator=*/ {},
        /*is_remote_function=*/ false);
    if (!plan.isInitialized())
        throw Exception(ErrorCodes::ALL_CONNECTION_TRIES_FAILED, "No available shards to query");

    /// Restore the original header by position, not by the generated internal names.
    auto dag = ActionsDAG::makeConvertingActions(
        plan.getCurrentHeader()->getColumnsWithTypeAndName(),
        expected_header->getColumnsWithTypeAndName(),
        ActionsDAG::MatchColumnsMode::Position,
        context);
    auto conversion = std::make_unique<ExpressionStep>(plan.getCurrentHeader(), std::move(dag));
    conversion->setStepDescription("Conversion after distributed INTERSECT");
    plan.addStep(std::move(conversion));
    return plan;
}

}

void optimizeColocatedIntersect(QueryPlan & query_plan)
{
    /// Prefer the largest eligible subtree, but still try its children if some arm is not eligible.
    VectorWithMemoryTracking<Node *> stack{query_plan.getRootNode()};
    while (!stack.empty())
    {
        auto * node = stack.back();
        stack.pop_back();
        if (typeid_cast<const DistinctStep *>(node->step.get()) || typeid_cast<const IntersectOrExceptStep *>(node->step.get()))
        {
            IntersectTree tree;
            Branches branches;
            const auto & header = node->step->getOutputHeader();
            if (collectBranches(*node, tree, branches, header->columns()) && branches.size() > 1
                && hasCommonShardingKey(branches, header->columns()))
            {
                query_plan.replaceNodeWithPlan(node, buildRemotePlan(tree, branches, header));
                continue;
            }
        }
        stack.insert(stack.end(), node->children.begin(), node->children.end());
    }
}

}
}
