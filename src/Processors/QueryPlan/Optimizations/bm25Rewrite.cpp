#include <Processors/QueryPlan/Optimizations/bm25Rewrite.h>

#include <Columns/ColumnConst.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionTopKFilter.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>

#include <algorithm>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
}

namespace DB::Setting
{
    extern const SettingsBool allow_experimental_bm25_scoring;
}

namespace DB::QueryPlanOptimizations
{

bool isScoringSearchQuery(const TextSearchQuery & search_query)
{
    const auto & function_name = search_query.getFunctionName();
    return (function_name == "hasToken" || function_name == "hasAnyTokens" || function_name == "hasAllTokens") && !search_query.getTokens().empty();
}

bool isScoringTextIndex(const IMergeTreeIndex * index)
{
    const auto * text_index = typeid_cast<const MergeTreeIndexText *>(index);
    return text_index && text_index->getParams().hasScoring();
}

bool isFunction(const ActionsDAG::Node & node, std::string_view name)
{
    return node.type == ActionsDAG::ActionType::FUNCTION && node.function_base && node.function_base->getName() == name;
}

namespace
{

/// The base name of the column that carries the `bm25()` score from the DAG computing it to the DAGs calling the
/// function. A table can have a column of that name, so `BM25Rewrite` adds a suffix until no column of the fragment has it.
const String BM25_SCORE_COLUMN = "__bm25_score";

const ActionsDAG * getStepDAG(const IQueryPlanStep * step)
{
    if (const auto * filter_step = typeid_cast<const FilterStep *>(step))
        return &filter_step->getExpression();
    if (const auto * expression_step = typeid_cast<const ExpressionStep *>(step))
        return &expression_step->getExpression();
    return nullptr;
}

ActionsDAG::NodeRawConstPtrs collectBM25Calls(const ActionsDAG & dag)
{
    ActionsDAG::NodeRawConstPtrs calls;
    for (const auto & node : dag.getNodes())
    {
        if (isFunction(node, "bm25"))
            calls.push_back(&node);
    }

    return calls;
}

BM25Params parseBM25Call(const ActionsDAG::Node & call)
{
    ColumnsWithTypeAndName arguments;
    for (const auto * child : call.children)
    {
        if (child->type != ActionsDAG::ActionType::COLUMN || !child->column)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Arguments of function bm25 must be constants");

        arguments.emplace_back(child->column, child->result_type, child->result_name);
    }

    return parseBM25FunctionArguments(arguments);
}

using BM25Dependencies = AbslFlatHashMap<const ActionsDAG::Node *, bool>;

/// Whether `node` depends on a `bm25()` call. `cache` keeps the answers for the visited nodes.
bool dependsOnBM25(const ActionsDAG::Node * node, BM25Dependencies & cache)
{
    if (auto it = cache.find(node); it != cache.end())
        return it->second;

    bool result = isFunction(*node, "bm25") || std::ranges::any_of(node->children, [&](const auto * child) { return dependsOnBM25(child, cache); });
    cache.emplace(node, result);
    return result;
}

/// Makes `dag` use `score`, its node with the score, in place of its `bm25()` calls, and output it as
/// `score_column_name` when a DAG above calls the function too.
/// The outputs keep their names: the filter column of the step and the steps above refer to them.
void replaceBM25Calls(ActionsDAG & dag, const ActionsDAG::Node & score, const String & score_column_name, bool is_used_above)
{
    NodesReplacementMap replacements;
    for (const auto * call : collectBM25Calls(dag))
        replacements[call] = &dag.addAlias(score, call->result_name);

    auto & outputs = dag.getOutputs();
    for (auto & output : outputs)
        output = replaceNodes(dag, output, replacements);

    if (is_used_above)
        outputs.push_back(score.result_name == score_column_name ? &score : &dag.addAlias(score, score_column_name));

    dag.removeUnusedActions(/*allow_remove_inputs=*/ false);
}

/// Makes `dag`, which does not compute the score, take it as the input `score_column_name` in place of its
/// `bm25()` calls. Does nothing if there is no call: the column then passes through the step of the DAG as is.
void replaceBM25CallsWithInput(ActionsDAG & dag, const String & score_column_name, bool is_used_above)
{
    if (collectBM25Calls(dag).empty())
        return;

    replaceBM25Calls(dag, dag.addInput(score_column_name, make_intrusive<DataTypeFloat32>()), score_column_name, is_used_above);
}

/// Gives `step` the new header of its child. A filter or an expression stores the positions of the columns that its
/// inputs read, and the columns can have moved, so its inputs are bound to the new header by names again.
void updateStepInputHeader(IQueryPlanStep & step, const SharedHeader & child_header, size_t child_idx)
{
    if (auto * filter_step = typeid_cast<FilterStep *>(&step))
        filter_step->replaceExpression(child_header, BoundActions::bindByNames(filter_step->takeExpression().dag, *child_header), filter_step->getFilterOutput());
    else if (auto * expression_step = typeid_cast<ExpressionStep *>(&step))
        expression_step->replaceExpression(child_header, BoundActions::bindByNames(expression_step->takeExpression().dag, *child_header));
    else
        step.updateInputHeader(child_header, child_idx);
}

/// Assembles the `bm25()` score of a filter condition rewritten for the direct read, mirroring its boolean structure:
/// - a scoring predicate (one of the three scoring functions read exactly from an index with scoring) is its score column;
/// - `OR` adds the scores of its arguments;
/// - `AND` adds them where the whole conjunction holds; the root conjunction needs no mask, the filter drops the other rows;
/// - anything else (`NOT`, non-text predicates, a condition on `bm25()` itself) adds nothing.
class BM25ScoreAssembler
{
public:
    /// The score columns are added as inputs to `dag_` and as columns to the read tasks of their match columns.
    BM25ScoreAssembler(ActionsDAG & dag_, IndexReadTasks & index_read_tasks_, const TextIndexReadInfos & text_index_read_infos_, ContextPtr context_)
        : dag(dag_)
        , index_read_tasks(index_read_tasks_)
        , text_index_read_infos(text_index_read_infos_)
        , context(std::move(context_))
    {
        for (const auto & [task_index_name, task] : index_read_tasks)
        {
            if (!isScoringTextIndex(task.index.index.get()))
                continue;

            for (const auto & column : task.columns)
            {
                if (isScoringSearchQuery(*column.search_query) && column.search_query->getDirectReadMode() == TextIndexDirectReadMode::Exact)
                    scoring_predicates.emplace(column.name, ScoringPredicate{task_index_name, column.search_query});
            }
        }
    }

    /// Returns the score (`Float32`) of the condition at `filter_node`, or null if it has no scoring predicate.
    const ActionsDAG::Node * assemble(const ActionsDAG::Node * filter_node)
    {
        const auto * score = assembleImpl(filter_node, /*on_root_conjunction=*/ true);
        if (score && !WhichDataType(score->result_type).isFloat32())
            score = &dag.addCast(*score, make_intrusive<DataTypeFloat32>(), "", context);

        return score;
    }

    /// The text index of the scoring predicates of the score.
    [[nodiscard]] const String & getIndexName() const { return index_name; }
    [[nodiscard]] bool isScoreColumn(const String & name) const { return score_columns.contains(name); }

private:
    struct ScoringPredicate
    {
        String index_name;
        TextSearchQueryPtr search_query;
    };

    ActionsDAG & dag;
    IndexReadTasks & index_read_tasks;
    const TextIndexReadInfos & text_index_read_infos;
    ContextPtr context;

    /// The scoring predicates of the read tasks, by the names of their match columns.
    UnorderedMapWithMemoryTracking<String, ScoringPredicate> scoring_predicates;
    /// The inputs of the score columns added to the DAG, by name.
    UnorderedMapWithMemoryTracking<String, const ActionsDAG::Node *> score_columns;
    String index_name;
    BM25Dependencies dependencies;
    const ActionsDAG::Node * float32_zero = nullptr;

    /// Returns the score column of the scoring predicate at `node`, or null if the node is not one. A predicate is
    /// replaced by its match column, possibly under a cast to the type of the predicate and an alias with its name.
    const ActionsDAG::Node * tryGetScoreColumn(const ActionsDAG::Node * node)
    {
        while (node->type == ActionsDAG::ActionType::ALIAS || isFunction(*node, "_CAST"))
            node = node->children.front();

        if (node->type != ActionsDAG::ActionType::INPUT)
            return nullptr;

        auto predicate = scoring_predicates.find(node->result_name);
        if (predicate == scoring_predicates.end())
            return nullptr;

        const auto & [predicate_index_name, search_query] = predicate->second;
        if (!index_name.empty() && index_name != predicate_index_name)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Function bm25 with predicates on multiple scoring text indexes ({} and {}) is not supported",
                index_name, predicate_index_name);
        }

        index_name = predicate_index_name;
        const auto & condition = typeid_cast<const MergeTreeIndexConditionText &>(*text_index_read_infos.at(index_name).condition);
        String score_column_name = condition.getScoreVirtualColumnName(*search_query, index_name);

        auto [it, inserted] = score_columns.try_emplace(score_column_name);
        if (inserted)
        {
            /// No default expression: only a part with the materialized index can score, and `buildBM25State` rejects the others.
            auto score_type = make_intrusive<DataTypeFloat32>();
            it->second = &dag.addInput(score_column_name, score_type);
            /// The reader fills the score column in the same pass over the postings as the match column.
            index_read_tasks.at(index_name).columns.push_back(
                {score_column_name, std::move(score_type), search_query, nullptr, /*read_together_with=*/ node->result_name});
        }

        return it->second;
    }

    const ActionsDAG::Node * assembleImpl(const ActionsDAG::Node * node, bool on_root_conjunction)
    {
        if (const auto * score_column = tryGetScoreColumn(node))
            return score_column;

        if (node->type == ActionsDAG::ActionType::ALIAS)
            return assembleImpl(node->children.front(), on_root_conjunction);

        const bool is_conjunction = isFunction(*node, "and");
        if (!is_conjunction && !isFunction(*node, "or"))
            return nullptr;

        ActionsDAG::NodeRawConstPtrs scores;
        for (const auto * child : node->children)
        {
            if (const auto * score = assembleImpl(child, on_root_conjunction && is_conjunction))
                scores.push_back(score);
        }

        if (scores.empty())
            return nullptr;

        const ActionsDAG::Node * sum = scores.front();
        auto plus = FunctionFactory::instance().get("plus", context);
        for (size_t i = 1; i < scores.size(); ++i)
            sum = &dag.addFunction(plus, {sum, scores[i]}, "");

        if (is_conjunction && !on_root_conjunction)
        {
            /// Not null: an argument that has a score keeps its scoring predicates.
            const auto * mask = removeConditionsOnScore(node);
            chassert(mask);
            sum = &dag.addFunction(FunctionFactory::instance().get("if", context), {mask, sum, &getFloat32Zero()}, "");
        }

        return sum;
    }

    /// Returns the condition at `node` without the conditions that call `bm25()`, removed from its conjunctions and
    /// disjunctions, so that the score does not depend on itself. Null when nothing remains.
    const ActionsDAG::Node * removeConditionsOnScore(const ActionsDAG::Node * node)
    {
        if (!dependsOnBM25(node, dependencies))
            return node;

        if (node->type == ActionsDAG::ActionType::ALIAS)
            return removeConditionsOnScore(node->children.front());

        if (!isFunction(*node, "and") && !isFunction(*node, "or"))
            return nullptr;

        ActionsDAG::NodeRawConstPtrs children;
        for (const auto * child : node->children)
        {
            if (const auto * remaining = removeConditionsOnScore(child))
                children.push_back(remaining);
        }

        if (children.size() <= 1)
            return children.empty() ? nullptr : children.front();

        return &dag.addFunction(FunctionFactory::instance().get(node->function_base->getName(), context), children, "");
    }

    const ActionsDAG::Node & getFloat32Zero()
    {
        if (!float32_zero)
        {
            auto type = make_intrusive<DataTypeFloat32>();
            float32_zero = &dag.addColumn(type->createColumnConst(1, Float32(0)), type, "_CAST(0, 'Float32')");
        }

        return *float32_zero;
    }
};

}

bool dagCallsBM25(const ActionsDAG & dag)
{
    return !collectBM25Calls(dag).empty();
}

std::optional<BM25Rewrite> BM25Rewrite::tryCreate(
    const ReadFromMergeTree & read_step,
    const Stack & stack,
    Stack::const_reverse_iterator walk_begin,
    Stack::const_reverse_iterator walk_end)
{
    BM25Rewrite rewrite;
    std::optional<BM25Params> params;
    BM25Dependencies dependencies;
    /// The names of the columns of the fragment, which the score column must not take: the DAGs and the steps bind
    /// their inputs by name, so a stored column of the same name would be read as the score, or the other way round.
    NameSet used_names;

    auto add_header = [&](const Block & header)
    {
        for (const auto & column : header)
            used_names.insert(column.name);
    };

    auto add_calls = [&](const ActionsDAG & dag, size_t position, const String & filter_column_name)
    {
        for (const auto & node : dag.getNodes())
            used_names.insert(node.result_name);

        auto calls = collectBM25Calls(dag);
        if (calls.empty())
            return;

        for (const auto * call : calls)
        {
            auto call_params = parseBM25Call(*call);
            if (params && (params->k1 != call_params.k1 || params->b != call_params.b))
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Function bm25 is used with two different parameter pairs in one query, (k1 = {}, b = {}) and (k1 = {}, b = {}), which is not supported",
                    params->k1, params->b, call_params.k1, call_params.b);
            }

            params = call_params;
            rewrite.call_names.insert(call->result_name);
        }

        rewrite.last_position = position;
        if (!filter_column_name.empty())
            rewrite.is_in_filter_condition |= dependsOnBM25(&dag.findInOutputs(filter_column_name), dependencies);
    };

    if (auto prewhere_info = read_step.getPrewhereInfo())
    {
        add_calls(prewhere_info->prewhere_actions, PREWHERE, prewhere_info->prewhere_column_name);
        rewrite.is_needed_in_prewhere = params.has_value();
    }

    add_header(*read_step.getOutputHeader());

    size_t position = WHERE;
    for (auto it = walk_begin; it != walk_end; ++it, ++position)
    {
        const auto * step = it->node->step.get();
        const auto * filter_step = typeid_cast<const FilterStep *>(step);
        if (const auto * dag = getStepDAG(step))
            add_calls(*dag, position, filter_step ? filter_step->getFilterColumnName() : String{});
        add_header(*step->getOutputHeader());
    }

    for (auto it = walk_end; it != stack.rend(); ++it)
    {
        const auto * dag = getStepDAG(it->node->step.get());
        if (dag && !collectBM25Calls(*dag).empty())
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Function bm25 cannot be computed above the '{}' step: the score exists only in the query fragment "
                "reading the table with the text index", walk_end->node->step->getName());
        }
    }

    if (!params)
        return {};

    if (!read_step.getContext()->getSettingsRef()[Setting::allow_experimental_bm25_scoring])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Function bm25 is experimental. Enable it with the setting `allow_experimental_bm25_scoring = 1`");

    rewrite.params = *params;
    rewrite.score_column_name = BM25_SCORE_COLUMN;
    for (size_t i = 1; used_names.contains(rewrite.score_column_name); ++i)
        rewrite.score_column_name = fmt::format("{}_{}", BM25_SCORE_COLUMN, i);

    return rewrite;
}

void BM25Rewrite::claimTopKDynamicFilter(ReadFromMergeTree & read_step)
{
    if (!read_step.hasPendingTopKDynamicFilter() || !call_names.contains(read_step.getTopKFilterInfo()->column_name))
        return;

    read_step.clearPendingTopKDynamicFilter();
    if (!read_step.getPrewhereInfo())
        is_needed_in_prewhere = true;
}

void BM25Rewrite::assembleScore(
    ActionsDAG & dag,
    const ActionsDAG::Node * filter_node,
    size_t position,
    IndexReadTasks & index_read_tasks,
    const TextIndexReadInfos & text_index_read_infos,
    const ContextPtr & context)
{
    chassert(index_name.empty());

    if (position == WHERE && is_needed_in_prewhere)
    {
        ActionsDAG score_dag = ActionsDAG::cloneSubDAG({filter_node}, /*remove_aliases=*/ false);
        BM25ScoreAssembler assembler(score_dag, index_read_tasks, text_index_read_infos, context);
        const auto * score = assembler.assemble(score_dag.getOutputs().front());
        if (!score)
            return;

        /// The score columns are consumed, and the columns of the masks pass through to the filters that read them.
        auto & outputs = score_dag.getOutputs();
        outputs = {&score_dag.addAlias(*score, score_column_name)};
        score_dag.removeUnusedActions();

        for (const auto * input : score_dag.getInputs())
        {
            if (!assembler.isScoreColumn(input->result_name))
                outputs.push_back(input);
        }

        index_name = assembler.getIndexName();
        score_for_prewhere = ScoreActions{.dag = std::move(score_dag), .score = score};
    }
    else
    {
        BM25ScoreAssembler assembler(dag, index_read_tasks, text_index_read_infos, context);
        const auto * score = assembler.assemble(filter_node);
        if (!score)
            return;

        replaceBM25Calls(dag, *score, score_column_name, isUsedAbove(position));
        index_name = assembler.getIndexName();
    }
}

void BM25Rewrite::apply(
    ReadFromMergeTree & read_step,
    const ScoringPredicates & scoring_predicates,
    const Stack & stack,
    Stack::const_reverse_iterator walk_begin,
    Stack::const_reverse_iterator walk_end)
{
    if (scoring_predicates.indexes.size() > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function bm25 with predicates on multiple scoring text indexes is not supported");

    /// Only the filter read directly computes the score, so a predicate of another filter (e.g. a WHERE above a
    /// PREWHERE read directly, or a PREWHERE deferred after FINAL) would silently be left out of it.
    if (!scoring_predicates.row_wise_predicate.empty())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Function bm25 requires every text-search predicate on the scoring text index '{}' to be evaluated by the direct read "
            "from the text index, but the predicate '{}' is evaluated row-wise in this query, so it cannot contribute to the score",
            scoring_predicates.row_wise_index, scoring_predicates.row_wise_predicate);
    }

    if (index_name.empty())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Function bm25 requires a `hasToken`, `hasAnyTokens` or `hasAllTokens` predicate "
            "on a column with a text index created with `scoring = 'bm25'`");
    }

    LOG_TRACE(getLogger("optimizeDirectReadFromTextIndex"), "BM25 score: index '{}', k1: {}, b: {}", index_name, params.k1, params.b);
    read_step.attachTextIndexScoring(index_name, params);

    /// The score of a row depends on the statistics of all parts the query reads, so the result of a condition on it
    /// cannot be kept per granule of a part in the query condition cache. The rewritten PREWHERE no longer calls
    /// `bm25()`, so nothing else would notice it.
    if (is_in_filter_condition)
        read_step.disableQueryConditionCache();

    if (score_for_prewhere)
        computeScoreInPrewhere(read_step);

    /// The steps of the walk take the score as an input, and their headers follow the read step's.
    QueryPlan::Node * child = stack.back().node;
    size_t position = WHERE;
    for (auto it = walk_begin; it != walk_end; ++it, ++position)
    {
        QueryPlan::Node * node = it->node;
        IQueryPlanStep * step = node->step.get();
        auto child_header = child->step->getOutputHeader();

        const auto * step_dag = getStepDAG(step);
        if (step_dag && dagCallsBM25(*step_dag))
        {
            ActionsDAG dag = step_dag->clone();
            replaceBM25CallsWithInput(dag, score_column_name, isUsedAbove(position));

            if (const auto * filter_step = typeid_cast<const FilterStep *>(step))
            {
                auto new_filter_step = std::make_unique<FilterStep>(child_header, std::move(dag), filter_step->getFilterColumnName(), filter_step->removesFilterColumn());
                new_filter_step->setOptimizeConstantColumnsAfterFilter(filter_step->getOptimizeConstantColumnsAfterFilter());
                node->step = std::move(new_filter_step);
            }
            else
                node->step = std::make_unique<ExpressionStep>(child_header, std::move(dag));
        }
        else
        {
            size_t child_idx = std::ranges::find(node->children, child) - node->children.begin();
            if (!blocksHaveEqualStructure(*step->getInputHeaders().at(child_idx), *child_header))
                updateStepInputHeader(*step, child_header, child_idx);
        }

        child = node;
    }

    /// Above the walk, refresh the input headers until the outputs stop changing.
    for (auto it = walk_end; it != stack.rend(); ++it)
    {
        QueryPlan::Node * node = it->node;
        size_t child_idx = std::ranges::find(node->children, child) - node->children.begin();
        auto child_header = child->step->getOutputHeader();

        if (blocksHaveEqualStructure(*node->step->getInputHeaders().at(child_idx), *child_header))
            break;

        auto old_output_header = node->step->getOutputHeader();
        updateStepInputHeader(*node->step, child_header, child_idx);

        if (blocksHaveEqualStructure(*old_output_header, *node->step->getOutputHeader()))
            break;

        child = node;
    }
}

void BM25Rewrite::computeScoreInPrewhere(ReadFromMergeTree & read_step)
{
    auto & [score_dag, score] = *score_for_prewhere;

    if (auto prewhere_info = read_step.getPrewhereInfo())
    {
        auto new_prewhere_info = prewhere_info->clone();
        replaceBM25CallsWithInput(new_prewhere_info.prewhere_actions, score_column_name, isUsedAbove(PREWHERE));
        new_prewhere_info.prewhere_actions = ActionsDAG::merge(std::move(score_dag), std::move(new_prewhere_info.prewhere_actions));
        read_step.updatePrewhereInfo(std::make_shared<PrewhereInfo>(std::move(new_prewhere_info)));
    }
    else
    {
        auto filter_function = createInternalFunctionTopKFilterResolver(read_step.getTopKFilterInfo()->threshold_tracker);
        const auto * filter_node = &score_dag.addFunction(filter_function, {score}, {});
        score_dag.getOutputs().push_back(filter_node);

        auto new_prewhere_info = std::make_shared<PrewhereInfo>();
        new_prewhere_info->prewhere_actions = std::move(score_dag);
        new_prewhere_info->prewhere_column_name = filter_node->result_name;
        new_prewhere_info->remove_prewhere_column = true;
        new_prewhere_info->need_filter = true;
        read_step.updatePrewhereInfo(new_prewhere_info);
    }
}

}
