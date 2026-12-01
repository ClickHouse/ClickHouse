#include <Columns/ColumnConst.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Columns/ColumnSet.h>
#include <Core/Block.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeSet.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/tuple.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/MaterializedCTE.h>
#include <Interpreters/TableJoin.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/CommonSubplanReferenceStep.h>
#include <Processors/QueryPlan/CommonSubplanStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/LimitRangeStep.h>
#include <Processors/QueryPlan/MaterializingCTEStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/ReadFromLocalReplica.h>
#include <Processors/QueryPlan/ReadFromMemoryStorageStep.h>
#include <Processors/QueryPlan/ReadFromRemote.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>
#include <Processors/QueryPlan/TotalsHavingStep.h>
#include <Storages/StorageMemory.h>
#include <Storages/StorageMerge.h>


namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace DB::QueryPlanOptimizations
{

struct InConversion
{
    ActionsDAG dag;
    std::shared_ptr<FutureSetFromSubquery> set;
};

struct NamePair
{
    std::string_view lhs_name;
    std::string_view rhs_name;
};

using NamePairs = VectorWithMemoryTracking<NamePair>;

static InConversion buildInConversion(
    const SharedHeader & lhs_input_header,
    const NamePairs & name_pairs,
    std::unique_ptr<QueryPlan> in_source,
    FutureSetSettings set_settings)
{
    ActionsDAG lhs_dag(lhs_input_header->getColumnsWithTypeAndName());
    UnorderedMapWithMemoryTracking<std::string_view, const ActionsDAG::Node *> lhs_outputs;
    for (const auto & output : lhs_dag.getOutputs())
        lhs_outputs.emplace(output->result_name, output);

    ActionsDAG rhs_dag(in_source->getCurrentHeader()->getColumnsWithTypeAndName());
    UnorderedMapWithMemoryTracking<std::string_view, const ActionsDAG::Node *> rhs_outputs;
    for (const auto & output : rhs_dag.getOutputs())
        rhs_outputs.emplace(output->result_name, output);

    rhs_dag.getOutputs().clear();

    ActionsDAG::NodeRawConstPtrs left_columns;
    for (const auto & name_pair : name_pairs)
    {
        auto it = lhs_outputs.find(name_pair.lhs_name);
        if (it == lhs_outputs.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find left key {} in JOIN step", name_pair.lhs_name);
        left_columns.push_back(it->second);

        auto jt = rhs_outputs.find(name_pair.rhs_name);
        if (jt == rhs_outputs.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find right key {} in JOIN step", name_pair.lhs_name);
        rhs_dag.getOutputs().push_back(jt->second);
    }

    auto rhs_expression = std::make_unique<ExpressionStep>(in_source->getCurrentHeader(), std::move(rhs_dag));
    rhs_expression->setStepDescription("JOIN keys");
    in_source->addStep(std::move(rhs_expression));

    /// left parameter of IN function
    FunctionOverloadResolverPtr func_tuple_builder =
        std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionTuple>());
    const ActionsDAG::Node * in_lhs_arg = left_columns.size() == 1 ?
        left_columns.front() :
        &lhs_dag.addFunction(func_tuple_builder, std::move(left_columns), {});

    auto get_random_hash = []()
    {
        auto uuid = UUIDHelpers::generateV4();
        return FutureSet::Hash(UUIDHelpers::getLowBytes(uuid), UUIDHelpers::getHighBytes(uuid));
    };

    /// right parameter of IN function
    auto future_set = std::make_shared<FutureSetFromSubquery>(
        get_random_hash(), nullptr, std::move(in_source), nullptr, nullptr, std::move(set_settings));

    ColumnConst::Ptr set_col = ColumnConst::create(ColumnSet::create(1, future_set), 0);
    /// The set is filled from the right side at execution time, so it is not a constant across queries.
    const ActionsDAG::Node * in_rhs_arg = &lhs_dag.addColumn(
        std::move(set_col), std::make_shared<DataTypeSet>(), "set column", /*is_deterministic_constant=*/false);

    /// IN function
    auto func_in = FunctionFactory::instance().get("in", nullptr);
    const auto & in_node = lhs_dag.addFunction(func_in, {in_lhs_arg, in_rhs_arg}, "");
    lhs_dag.getOutputs().insert(lhs_dag.getOutputs().begin(), &in_node);

    return {std::move(lhs_dag), std::move(future_set)};
}

static void remapNodes(ActionsDAG::NodeRawConstPtrs & keys, const ActionsDAG::NodeMapping & node_map)
{
    for (const auto *& key : keys)
    {
        if (auto it = node_map.find(key); it != node_map.end())
            key = it->second;
    }
}

static ActionsDAG cloneSubDAGWithHeader(const SharedHeader & stream_header, ActionsDAG second_dag)
{
    ActionsDAG dag(stream_header->getColumnsWithTypeAndName());

    auto outputs = second_dag.getOutputs();

    ActionsDAG::NodeMapping node_map;
    dag.mergeInplace(std::move(second_dag), node_map, true);
    remapNodes(outputs, node_map);

    dag.getOutputs() = outputs;

    return dag;
}

static bool hasCommonSubplanNodes(const QueryPlan::Node & root)
{
    VectorWithMemoryTracking<const QueryPlan::Node *> stack{&root};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();

        if (typeid_cast<const CommonSubplanStep *>(node->step.get())
            || typeid_cast<const CommonSubplanReferenceStep *>(node->step.get()))
            return true;

        stack.insert(stack.end(), node->children.begin(), node->children.end());
    }
    return false;
}

/// The unbuilt `MATERIALIZED` CTEs a plan reads and leaves to the gate of an outer plan, dependencies first.
struct CTEsToMaterialize
{
    VectorWithMemoryTracking<MaterializedCTEPtr> ctes;
    UnorderedSetWithMemoryTracking<const MaterializedCTE *> seen;
    /// A CTE without a plan to materialize here: claimed by another plan and not built yet, or a by-name reference.
    bool unsatisfiable = false;

    void addCTE(MaterializedCTEPtr cte)
    {
        if (!cte || cte->isBuilt() || !seen.insert(cte.get()).second)
            return;

        if (!cte->plan || !cte->plan->getRootNode())
        {
            unsatisfiable = true;
            return;
        }

        collect(*cte->plan->getRootNode());
        ctes.push_back(std::move(cte));
    }

    void collect(const QueryPlan::Node & root)
    {
        VectorWithMemoryTracking<const QueryPlan::Node *> stack{&root};
        auto add_plan = [&](const QueryPlan * plan)
        {
            if (plan && plan->getRootNode())
                stack.push_back(plan->getRootNode());
        };

        while (!stack.empty())
        {
            const auto * node = stack.back();
            stack.pop_back();
            const auto * step = node->step.get();

            if (const auto * read = typeid_cast<const ReadFromMemoryStorageStep *>(step))
            {
                if (const auto * memory = typeid_cast<const StorageMemory *>(read->getStorage().get()))
                    addCTE(memory->getMaterializedCTE());
            }
            /// The child plans are created later and leave the CTEs of this query tree to the outer gate.
            else if (const auto * merge = typeid_cast<const ReadFromMerge *>(step))
            {
                for (const auto & cte : collectMaterializedCTEsFromQueryTree(merge->getQueryInfo().query_tree))
                    addCTE(cte);
            }
            /// The shards read these CTEs by name, and an unbuilt one is not sent.
            else if (const auto * remote = typeid_cast<const ReadFromRemote *>(step))
            {
                for (const auto & shard : remote->getShards())
                    for (const auto & cte : collectMaterializedCTEsFromQueryTree(shard.query_tree))
                        addCTE(cte);
            }
            else if (const auto * replicas = typeid_cast<const ReadFromParallelRemoteReplicasStep *>(step))
            {
                for (const auto & cte : collectMaterializedCTEsFromQueryTree(replicas->getQueryTree()))
                    addCTE(cte);
            }
            /// A deferred build of these sets strips the gates of their own plans.
            else if (const auto * delayed = typeid_cast<const DelayedCreatingSetsStep *>(step))
            {
                for (const auto & set : delayed->getSets())
                    if (set && !set->get())
                        add_plan(set->getQueryPlan());
            }
            else if (const auto * local = typeid_cast<const ReadFromLocalParallelReplicaStep *>(step))
                add_plan(local->getQueryPlan());

            stack.insert(stack.end(), node->children.begin(), node->children.end());
        }
    }
};

/// The unbuilt sets that the plan reads and an outer plan builds: a filter pushed into it, or any set of a
/// received plan, which builds all of them at its root. None if one of them is a `GLOBAL IN` set.
static std::optional<VectorWithMemoryTracking<FutureSetFromSubqueryPtr>> collectSetsBuiltOutside(const QueryPlan::Node & root, const ActionsDAG & keys)
{
    VectorWithMemoryTracking<FutureSetFromSubqueryPtr> candidates;
    UnorderedSetWithMemoryTracking<const FutureSetFromSubquery *> owned;

    auto add_sets_of = [&](const ActionsDAG & dag)
    {
        for (const auto & node : dag.getNodes())
        {
            if (node.type != ActionsDAG::ActionType::COLUMN || !node.column)
                continue;
            if (const auto * column_set = checkAndGetColumn<const ColumnSet>(&node.column->getDataColumn()))
                if (auto set = std::dynamic_pointer_cast<FutureSetFromSubquery>(column_set->getData()))
                    candidates.push_back(std::move(set));
        }
    };

    add_sets_of(keys);

    VectorWithMemoryTracking<const QueryPlan::Node *> stack{&root};
    while (!stack.empty())
    {
        const auto * node = stack.back();
        stack.pop_back();
        const auto * step = node->step.get();

        if (const auto * delayed = typeid_cast<const DelayedCreatingSetsStep *>(step))
        {
            for (const auto & set : delayed->getSets())
            {
                if (!set)
                    continue;
                owned.insert(set.get());
                /// A join below rewritten the same way: built inside our set, that set needs these.
                const auto & inherited = set->getInplaceBuildPrerequisites();
                candidates.insert(candidates.end(), inherited.begin(), inherited.end());
            }
        }
        else if (const auto * expression = typeid_cast<const ExpressionStep *>(step))
            add_sets_of(expression->getExpression());
        else if (const auto * filter = typeid_cast<const FilterStep *>(step))
            add_sets_of(filter->getExpression());
        else if (const auto * join = typeid_cast<const JoinStepLogical *>(step))
            add_sets_of(join->getActionsDAG());
        else if (const auto * totals = typeid_cast<const TotalsHavingStep *>(step))
        {
            if (const auto * actions = totals->getActions())
                add_sets_of(*actions);
        }
        else if (const auto * array_join = typeid_cast<const ArrayJoinStep *>(step))
        {
            if (const auto & element_filter = array_join->getElementFilter())
                add_sets_of(*element_filter);
        }
        else if (const auto * limit_range = typeid_cast<const LimitRangeStep *>(step))
            add_sets_of(limit_range->getConditions());
        else if (const auto * source = dynamic_cast<const SourceStepWithFilterBase *>(step))
        {
            if (auto prewhere = source->getPrewhereInfo())
                add_sets_of(prewhere->prewhere_actions);
            if (auto row_level = source->getRowLevelFilter())
                add_sets_of(row_level->actions);
            /// A filter pushed into a `Merge` read is applied in the child plans it creates later.
            if (const auto * merge = typeid_cast<const ReadFromMerge *>(step))
                for (const auto & pushed : merge->getPushedDownFilters())
                    add_sets_of(pushed.actions);
        }

        stack.insert(stack.end(), node->children.begin(), node->children.end());
    }

    VectorWithMemoryTracking<FutureSetFromSubqueryPtr> sets;
    UnorderedSetWithMemoryTracking<const FutureSetFromSubquery *> seen;
    for (auto & set : candidates)
    {
        if (set->get() || owned.contains(set.get()) || !seen.insert(set.get()).second)
            continue;
        if (set->hasExternalTable() || set->getSetAndKey()->external_table_expected)
            return std::nullopt;
        sets.push_back(std::move(set));
    }
    return sets;
}

size_t tryConvertJoinToIn(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings)
{
    auto & parent = parent_node->step;

    if (parent_node->children.size() != 2)
        return 0;

    auto * join = typeid_cast<JoinStepLogical *>(parent.get());
    if (!join)
        return 0;

    /// The set created here uses `transform_null_in = false` and transfer limits, which the
    /// serialized set record does not carry; a distributed-plan worker would rebuild the set
    /// with its task settings and could get a different membership policy. Keep the join.
    if (settings.make_distributed_plan)
        return 0;

    /// Let's support only hash algorithm, because full sorting join may be more memory efficient than IN.
    const auto & join_algorithms = join->getJoinSettings().join_algorithms;
    if (!TableJoin::isEnabledAlgorithm(join_algorithms, JoinAlgorithm::HASH))
        return 0;

    const auto & join_operator = join->getJoinOperator();

    /// An `IN` filter would keep the duplicate rows that the set-operation join removes.
    if (join_operator.set_operation != JoinSetOperation::None)
        return 0;

    /// Let's allow Strictness::All with a wrong result for now.
    if (join_operator.strictness != JoinStrictness::Any && join_operator.strictness != JoinStrictness::All)
        return 0;

    /// TODO: support left in the future
    if (!isInner(join_operator.kind)/*&& !isLeft(join_operator.kind) && !isRight(join_operator.kind)*/)
        return 0;

    /// Do not support many condition for now.
    if (join_operator.expression.empty())
        return 0;

    /// Only equality expressions are supported.
    VectorWithMemoryTracking<std::pair<JoinActionRef, JoinActionRef>> key_pairs;
    for (const auto & predicate : join_operator.expression)
    {
        auto [op, lhs, rhs] = predicate.asBinaryPredicate();
        if (op != JoinConditionOperator::Equals)
            return 0;

        /// `IN` casts the probe key to the type of the set, so `toFixedString('a', 3) IN ('a\0\0')` is false
        /// while the JOIN matches these keys.
        if (!JoinCommon::isExactJoinKeyEquality(lhs.getType(), rhs.getType()))
            return 0;

        if (lhs.fromLeft() && rhs.fromRight())
            key_pairs.emplace_back(lhs, rhs);
        else if (lhs.fromRight() && rhs.fromLeft())
            key_pairs.emplace_back(rhs, lhs);
        else
            return 0;
    }

    bool build_set_from_left_part = false;

    auto join_output_actions = join->getOutputActions();
    /// Check output columns come from one side.
    if (!isInnerOrLeft(join_operator.kind) || std::ranges::any_of(join_output_actions, &JoinActionRef::fromRight))
        return 0;

    /// Check input and output type match
    if (!join->typeChangingSides().empty())
        return 0;

    /// A `CommonSubplanReferenceStep` holds a raw pointer to a node that must still hold a
    /// `CommonSubplanStep` when the second pass resolves it. The rewrite below installs new steps at
    /// both input node addresses and splices the right input into the IN set's own plan.
    if (hasCommonSubplanNodes(*parent_node->children.at(0))
        || hasCommonSubplanNodes(*parent_node->children.at(1)))
        return 0;

    CTEsToMaterialize right_ctes;
    right_ctes.collect(*parent_node->children.at(1));
    if (right_ctes.unsatisfiable)
        return 0;

    // {
    //     WriteBufferFromOwnString buf;
    //     IQueryPlanStep::FormatSettings s{.out=buf, .write_header=true};
    //     join->describeActions(s);
    //     std::cerr << buf.stringView() << std::endl;
    // }

    if (build_set_from_left_part)
    {
        for (auto & p : key_pairs)
            std::swap(p.first, p.second);
    }

    NamePairs name_pairs;
    for (auto & [lhs, rhs] : key_pairs)
        name_pairs.emplace_back(lhs.getColumnName(), rhs.getColumnName());

    auto left_pre_join_actions = JoinExpressionActions::getSubDAG(key_pairs | std::views::transform([](const auto & key_pair) { return key_pair.first; }));
    auto right_pre_join_actions = JoinExpressionActions::getSubDAG(key_pairs | std::views::transform([](const auto & key_pair) { return key_pair.second; }));

    auto right_sets = collectSetsBuiltOutside(*parent_node->children.at(1), right_pre_join_actions);
    /// A `GLOBAL IN` set must not be built before `ReadFromRemote` attaches its external table.
    if (!right_sets)
        return 0;

    /// Decline the conversion if the rewritten plan could not resolve some
    /// input of `join_output_actions`: `mergeInplace` with
    /// `remove_dangling_inputs = true` would drop the unmatched INPUT (e.g.
    /// source `L.col` whose only forwarded form is `arrayJoin(L.col)`),
    /// causing a `NOT_FOUND_COLUMN_IN_BLOCK` exception at execution. The
    /// check must happen before any plan mutation below. Compare against the
    /// real post-expression header (`ActionsDAG::updateHeader`: DAG outputs
    /// plus input columns the DAG does not consume), counting occurrences
    /// per name, because both `updateHeader` and `mergeInplace` match
    /// duplicate names by multiplicity.
    ///
    /// NB: `ActionsDAG::hasArrayJoin()` on the key sub-DAGs cannot be used to
    /// gate this — an `arrayJoin` in a JOIN ON key is not represented as an
    /// `ARRAY_JOIN` DAG node here, so `hasArrayJoin()` returns false and the
    /// dangling input would slip through. The header-resolution check below is
    /// what actually detects the consumed column.
    {
        auto join_output_actions_subdag = JoinExpressionActions::getSubDAG(join_output_actions);
        const auto & left_input_header = parent_node->children.at(0)->step->getOutputHeader();
        auto post_left_header = left_pre_join_actions.updateHeader(*left_input_header);

        UnorderedMapWithMemoryTracking<std::string_view, size_t> forwarded_columns;
        for (const auto & column : post_left_header)
            ++forwarded_columns[column.name];

        for (const auto * input : join_output_actions_subdag.getInputs())
        {
            auto it = forwarded_columns.find(input->result_name);
            if (it == forwarded_columns.end() || it->second == 0)
                return 0;
            --it->second;
        }
    }

    auto * lhs_in_node = parent_node->children.at(0);
    makeExpressionNodeOnTopOf(*lhs_in_node, std::move(left_pre_join_actions), nodes, makeDescription("Calculate join left keys"));
    auto * rhs_in_node = parent_node->children.at(1);
    makeExpressionNodeOnTopOf(*rhs_in_node, std::move(right_pre_join_actions), nodes, makeDescription("Calculate join right keys"));
    parent_node->children.pop_back();

    auto set_settings = settings.set_settings;
    /// Join equality does not match Nulls.
    /// In case we support NullSafeEquals, we should set transform_null_in = true.
    /// But it would require proper support for sets with multiple keys.
    set_settings.transform_null_in = false;
    set_settings.size_limits = settings.network_transfer_limits;

    /// The set plan is put back into the source plan by `addPlansForSets`, so it must not copy its resources.
    auto in_source = std::make_unique<QueryPlan>(QueryPlan::extractSubplan(rhs_in_node, nodes));
    in_source->setMaxThreads(settings.source_plan->getMaxThreads());
    in_source->setConcurrencyControl(settings.source_plan->getConcurrencyControl());
    /// An in-place build of the set materializes these CTEs first; a deferred build strips the steps and uses the outer gate.
    for (auto it = right_ctes.ctes.rbegin(); it != right_ctes.ctes.rend(); ++it)
        in_source->addStep(std::make_unique<DelayedMaterializingCTEsStep>(
            in_source->getCurrentHeader(), VectorWithMemoryTracking<MaterializedCTEPtr>{*it}));

    auto in_conversion = buildInConversion(
        lhs_in_node->step->getOutputHeader(),
        name_pairs,
        std::move(in_source),
        std::move(set_settings));
    in_conversion.set->setInplaceBuildPrerequisites(std::move(*right_sets));

    {
        auto filter_name = in_conversion.dag.getOutputs().front()->result_name;
        const auto & header = lhs_in_node->step->getOutputHeader();
        auto step = std::make_unique<FilterStep>(header, std::move(in_conversion.dag), filter_name, true);
        lhs_in_node = &nodes.emplace_back(QueryPlan::Node{std::move(step), {lhs_in_node}});
    }

    auto output_header = lhs_in_node->step->getOutputHeader();
    auto creating_sets_step = std::make_unique<DelayedCreatingSetsStep>(
        output_header,
        PreparedSets::Subqueries{std::move(in_conversion.set)},
        settings.network_transfer_limits,
        nullptr);

    auto join_output_actions_dag = cloneSubDAGWithHeader(output_header, JoinExpressionActions::getSubDAG(join_output_actions));

    /// Materialize constant columns in the join output actions DAG.
    /// JoinStepLogical materializes the `__join_result_dummy` constant column in its output header,
    /// but the replacement ExpressionStep does not, causing a block structure mismatch.
    for (auto & output_node : join_output_actions_dag.getOutputs())
        if (output_node->column)
            output_node = &join_output_actions_dag.materializeNode(*output_node, /*materialize_sparse=*/ false);

    creating_sets_step->setStepDescription("Create sets after JOIN -> IN optimization");
    parent = std::move(creating_sets_step);
    parent_node->children = {lhs_in_node};

    makeExpressionNodeOnTopOf(*parent_node, std::move(join_output_actions_dag), nodes, makeDescription("Join output actions"));

    /// JoinLogical is replaced to [Expression(left_pre_join_actions), Expression(IN), DelayedCreatingSets, Expression(join_output_actions)]
    return 5;
}

}
