#include <Access/ContextAccess.h>
#include <Common/AbslFlatHashMap.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFunction.h>
#include <Columns/ColumnSet.h>
#include <Common/FieldVisitorToString.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Functions/IFunction.h>
#include <Functions/hasPhrase.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ITokenizer.h>
#include <Interpreters/PreparedSets.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/FractionalLimitStep.h>
#include <Processors/QueryPlan/FractionalOffsetStep.h>
#include <Processors/QueryPlan/LimitByStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/NegativeLimitByStep.h>
#include <Processors/QueryPlan/NegativeLimitStep.h>
#include <Processors/QueryPlan/NegativeOffsetStep.h>
#include <Processors/QueryPlan/OffsetStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/WindowStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeDataSelectExecutor.h>
#include <Storages/MergeTree/MergeTreeIndexBloomSliced.h>
#include <Storages/MergeTree/MergeTreeIndexConditionText.h>
#include <Storages/MergeTree/MergeTreeIndexTextPostprocessor.h>
#include <Storages/MergeTree/MergeTreeIndexTextPreprocessor.h>
#include <Storages/MergeTree/RangesInDataPart.h>
#include <Storages/MergeTree/StreamFromMergeTree.h>
#include <base/defines.h>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace DB::QueryPlanOptimizations
{

namespace
{

using NodesReplacementMap = AbslFlatHashMap<const ActionsDAG::Node *, const ActionsDAG::Node *>;

struct TextIndexReadInfo
{
    MergeTreeIndexConditionPtr condition;
    const MergeTreeIndexWithCondition * index = nullptr;
    /// Keeps the index helper alive, `condition` holds a non-owning pointer into its tokenizer.
    MergeTreeIndexPtr index_helper = nullptr;
    bool is_materialized = false;
    bool is_fully_materialized = false;
};

using TextIndexReadInfos = AbslFlatHashMap<String, TextIndexReadInfo>;
/// The same information is collected for the `bloom_sliced` indexes used for token hints.
using BloomSlicedIndexReadInfos = TextIndexReadInfos;

/// A rebuilt node keeps its name, because the steps above look it up by name.
const ActionsDAG::Node * replaceNodes(ActionsDAG & dag, const ActionsDAG::Node * node, NodesReplacementMap & replacements)
{
    if (auto it = replacements.find(node); it != replacements.end())
        return it->second;

    const ActionsDAG::Node * result = node;
    if (node->type == ActionsDAG::ActionType::ALIAS)
    {
        const auto * new_child = replaceNodes(dag, node->children[0], replacements);
        if (new_child != node->children[0])
            result = &dag.addAlias(*new_child, node->result_name);
    }
    else if (node->type == ActionsDAG::ActionType::FUNCTION)
    {
        ActionsDAG::NodeRawConstPtrs new_children;
        for (const auto * child : node->children)
            new_children.push_back(replaceNodes(dag, child, replacements));

        if (new_children != node->children)
            result = &dag.addFunction(node->function_base, std::move(new_children), node->result_name);
    }

    replacements.emplace(node, result);
    return result;
}

/// Returns the inputs that the outputs depend on. Expects the unused actions to be removed.
UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> getUsedInputs(const ActionsDAG & dag)
{
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> used_nodes(dag.getOutputs().begin(), dag.getOutputs().end());
    for (const auto & node : dag.getNodes())
        used_nodes.insert(node.children.begin(), node.children.end());

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> used_inputs;
    for (const auto * input : dag.getInputs())
        if (used_nodes.contains(input))
            used_inputs.insert(input);

    return used_inputs;
}

String optimizationInfoToString(const IndexReadTasks & index_read_tasks, const Names & removed_columns)
{
    chassert(!index_read_tasks.empty());

    String result = "Added: [";

    /// This will list the index and the new associated columns
    size_t idx = 0;
    for (const auto & [_, index_read_task] : index_read_tasks)
    {
        for (const auto & added_virtual_column : index_read_task.columns)
        {
            ++idx;
            if (idx > 1)
                result += ", ";
            result += added_virtual_column.name;
        }
    }
    result += "]";

    if (!removed_columns.empty())
    {
        result += ", Removed: [";
        for (size_t i = 0; i < removed_columns.size(); ++i)
        {
            if (i > 0)
                result += ", ";
            result += removed_columns[i];
        }
        result += "]";
    }
    return result;
}

/// Columns changed on the fly by patches, mutations and masking policies. The index is not used for them in the
/// whole query: the preprocessor rewrite and the on-fly mutation steps do not depend on the part. They are taken
/// from the whole snapshot to avoid looking up the patches of each part.
/// Also includes every name touched by a pending `DROP COLUMN` or `RENAME COLUMN` of the parts: such a name can be
/// reused by a new column right away, while the part still holds the index file built over the old column.
NameSet getColumnsUpdatedOnFly(const ReadFromMergeTree & read_from_merge_tree_step, const UnorderedSetWithMemoryTracking<DataPartPtr> & parts)
{
    const auto & mutations_snapshot = read_from_merge_tree_step.getMutationsSnapshot();
    NameSet updated_columns = mutations_snapshot->getColumnsChangedOnFly();

    if (mutations_snapshot->hasMetadataMutations())
    {
        for (const auto & part : parts)
        {
            for (const auto & command : mutations_snapshot->getOnFlyMutationCommandsForPart(part))
            {
                if (command.type == MutationCommand::DROP_COLUMN)
                {
                    updated_columns.insert(command.column_name);
                }
                else if (command.type == MutationCommand::RENAME_COLUMN)
                {
                    updated_columns.insert(command.column_name);
                    updated_columns.insert(command.rename_to);
                }
            }
        }
    }

#if CLICKHOUSE_CLOUD
    /// Masking policies are the same for all parts.
    const auto & context = read_from_merge_tree_step.getContext();
    const auto & storage_id = read_from_merge_tree_step.getMergeTreeData().getStorageID();

    for (const auto & command : MergeTreeData::getMaskingPolicyCommands(storage_id, context->getAccess()->getEnabledMaskingPolicies()))
        AlterConversions::addUpdatedColumns(command, updated_columns);
#endif

    return updated_columns;
}

/// Helper function.
/// Collects index conditions from the given ReadFromMergeTree step and stores them in text_index_read_infos.
/// A read of the probe plan of automatic parallel replicas has none of its own; it takes the conditions of the
/// single-node read it stands for, so that both plans rewrite the same functions.
void collectTextIndexReadInfos(
    const ReadFromMergeTree * read_from_merge_tree_step,
    const FindSingleNodeRead & find_single_node_read,
    TextIndexReadInfos & text_index_read_infos)
{
    auto component_guard = Coordination::setCurrentComponent("optimizeDirectReadFromTextIndex");

    const ReadFromMergeTree * indexes_source = read_from_merge_tree_step;
    if (!read_from_merge_tree_step->getIndexes() && find_single_node_read)
        indexes_source = find_single_node_read(*read_from_merge_tree_step);
    if (!indexes_source)
        return;

    /// Everything below is needed only for text indexes.
    const auto & indexes = indexes_source->getIndexes();
    if (!indexes || std::ranges::none_of(indexes->skip_indexes.useful_indices, [](const auto & index) { return index.index->isTextIndex(); }))
        return;

    const RangesInDataParts & parts_with_ranges = read_from_merge_tree_step->getParts();
    if (parts_with_ranges.empty())
        return;

    auto logger = getLogger("optimizeDirectReadFromTextIndex");
    auto metadata_snapshot = read_from_merge_tree_step->getStorageMetadata();

    UnorderedSetWithMemoryTracking<DataPartPtr> unique_parts;
    for (const auto & part : parts_with_ranges)
        unique_parts.insert(part.data_part);

    auto updated_columns = getColumnsUpdatedOnFly(*read_from_merge_tree_step, unique_parts);

    for (const auto & index : indexes->skip_indexes.useful_indices)
    {
        if (!index.index->isTextIndex())
            continue;

        /// The set is query-wide, so no per-part type record can relax a type change: pass it as both sets,
        /// so any on-the-fly change disables the index.
        if (auto result = MergeTreeDataSelectExecutor::canUseIndex(
                index.index, metadata_snapshot, updated_columns, updated_columns, read_from_merge_tree_step->getContext());
            !result)
        {
            LOG_TRACE(logger, "Cannot use direct reading from text index. Reason: {}", result.error().text);
            continue;
        }

        /// Index may be not materialized in some parts, e.g. after ALTER ADD INDEX query.
        size_t num_materialized_parts = std::ranges::count_if(unique_parts, [&](const auto & part)
        {
            return !!index.index->getDeserializedFormat(*part, index.index->getFileName());
        });

        text_index_read_infos[index.index->index.name] =
        {
            .condition = index.condition_template->generateUnsubstituted(),
            .index = &index,
            .is_materialized = num_materialized_parts > 0,
            .is_fully_materialized = num_materialized_parts == unique_parts.size(),
        };
    }
}

/// Collects the `bloom_sliced` indexes usable for token hints.
/// The hint is a fail-open pre-filter that is always AND-ed with the original predicate, see `buildBloomSlicedHintDAG`.
/// Like `collectTextIndexReadInfos`, a read of the probe plan of automatic parallel replicas takes the analyzed
/// conditions of the single-node read it stands for.
void collectBloomSlicedIndexReadInfos(
    const ReadFromMergeTree * read_from_merge_tree_step,
    const FindSingleNodeRead & find_single_node_read,
    BloomSlicedIndexReadInfos & bloom_sliced_index_read_infos)
{
    if (read_from_merge_tree_step->isQueryWithFinal())
        return;

    const ReadFromMergeTree * indexes_source = read_from_merge_tree_step;
    if (!read_from_merge_tree_step->getIndexes() && find_single_node_read)
        indexes_source = find_single_node_read(*read_from_merge_tree_step);
    if (!indexes_source)
        return;

    const auto & indexes = indexes_source->getIndexes();
    if (!indexes || std::ranges::none_of(indexes->skip_indexes.useful_indices, [](const auto & index) { return index.index->isBloomSlicedIndex(); }))
        return;

    const RangesInDataParts & parts_with_ranges = read_from_merge_tree_step->getParts();
    if (parts_with_ranges.empty())
        return;

    auto logger = getLogger("optimizeDirectReadFromIndex");
    auto metadata_snapshot = read_from_merge_tree_step->getStorageMetadata();

    UnorderedSetWithMemoryTracking<DataPartPtr> unique_parts;
    for (const auto & part : parts_with_ranges)
        unique_parts.insert(part.data_part);

    auto updated_columns = getColumnsUpdatedOnFly(*read_from_merge_tree_step, unique_parts);

    for (const auto & index : indexes->skip_indexes.useful_indices)
    {
        if (!index.index->isBloomSlicedIndex())
            continue;

        if (auto result = MergeTreeDataSelectExecutor::canUseIndex(
                index.index, metadata_snapshot, updated_columns, updated_columns, read_from_merge_tree_step->getContext());
            !result)
        {
            LOG_TRACE(logger, "Cannot add bloom_sliced token hint. Reason: {}", result.error().text);
            continue;
        }

        size_t num_materialized_parts = std::ranges::count_if(unique_parts, [&](const auto & part)
        {
            return !!index.index->getDeserializedFormat(*part, index.index->getFileName());
        });

        bloom_sliced_index_read_infos[index.index->index.name] =
        {
            .condition = index.condition_template->generateUnsubstituted(),
            .index = &index,
            .is_materialized = num_materialized_parts > 0,
            .is_fully_materialized = num_materialized_parts == unique_parts.size(),
        };
    }
}

/// Adds an inject-only condition (from the index definition, null predicate) for every text index not already
/// collected as a direct-read entry, so the rewrite covers all text indexes even without skip-index analysis.
void collectTextIndexInjectInfos(
    const StorageMetadataPtr & metadata_snapshot,
    const MergeTreeSettings & merge_tree_settings,
    const ContextPtr & context,
    TextIndexReadInfos & text_index_infos)
{
    const auto & all_indexes = metadata_snapshot->getSecondaryIndices();
    if (all_indexes.empty())
        return;

    for (const auto & index_description : all_indexes)
    {
        /// Cheap pre-filter to skip constructing helpers for unrelated secondary indexes.
        if (index_description.type != "text")
            continue;

        /// Already collected as a direct-read entry (from useful_indices); keep its analyzed condition.
        if (text_index_infos.contains(index_description.name))
            continue;

        auto index_helper = MergeTreeIndexFactory::instance().get(metadata_snapshot, index_description, merge_tree_settings);
        if (!index_helper->isTextIndex())
            continue;

        auto condition = index_helper->createIndexCondition(/*predicate=*/ nullptr, context);
        text_index_infos[index_description.name] = TextIndexReadInfo
        {
            .condition = std::move(condition),
            .index_helper = std::move(index_helper),
        };
    }
}

void collectTextIndexInjectInfos(const SourceStepWithFilter & read_step, const MergeTreeData & data, TextIndexReadInfos & text_index_infos)
{
    collectTextIndexInjectInfos(read_step.getStorageSnapshot()->metadata, *data.getSettings(), read_step.getContext(), text_index_infos);
}

ASTPtr convertSetColumnToAST(const IColumn & column)
{
    const auto * column_set = checkAndGetColumnConstData<const ColumnSet>(&column);
    if (!column_set)
        column_set = checkAndGetColumn<const ColumnSet>(&column);
    if (!column_set)
        return nullptr;

    auto future_set = column_set->getData();
    const auto * set_from_tuple = dynamic_cast<const FutureSetFromTuple *>(future_set.get());
    if (!set_from_tuple)
        return nullptr;

    const Columns key_columns = set_from_tuple->getKeyColumns();
    if (key_columns.empty() || key_columns.front()->empty())
        return nullptr;

    const size_t num_elements = key_columns.front()->size();
    auto elements = makeASTFunction("tuple");
    elements->arguments->children.reserve(num_elements);

    for (size_t i = 0; i < num_elements; ++i)
    {
        if (key_columns.size() == 1)
        {
            elements->arguments->children.push_back(make_intrusive<ASTLiteral>((*key_columns.front())[i]));
            continue;
        }

        /// A set over a tuple left-hand side, e.g. `(a, b) IN ((1, 2), (3, 4))`.
        Tuple key;
        key.reserve(key_columns.size());
        for (const auto & key_column : key_columns)
            key.push_back((*key_column)[i]);
        elements->arguments->children.push_back(make_intrusive<ASTLiteral>(Field(std::move(key))));
    }

    return elements;
}

/// Converts an ActionsDAG node to an AST node.
/// It is not correct in the general case, but is
/// sufficient for expressions that can be used with a text index.
/// Returns `nullptr` if any part has no AST representation: a partial conversion would change the meaning.
/// `captured` maps a lambda's captured-column names to the ASTs of the values supplied for them,
/// so references to them inside the lambda body are inlined (typically as literals)
/// instead of being emitted as bare, unresolvable identifiers.
ASTPtr convertNodeToAST(const ActionsDAG::Node & node, const UnorderedMapWithMemoryTracking<std::string, ASTPtr> & captured = {});

/// Reconstructs a captured lambda (e.g. the `x -> f(x)` inside arrayMap) as `lambda(tuple(args), body)`.
/// `captured_values` are the ASTs of the columns supplied for the capture, aligned with capture.captured_names.
ASTPtr convertCapturedLambdaToAST(const LambdaCapture & capture, const ActionsDAG & capture_dag, const ASTs & captured_values)
{
    if (capture_dag.getOutputs().size() != 1 || captured_values.size() != capture.captured_names.size())
        return nullptr;

    /// Bind each captured column to the value passed into the capture so the body has no dangling refs.
    UnorderedMapWithMemoryTracking<std::string, ASTPtr> body_captured;
    for (size_t i = 0; i < capture.captured_names.size(); ++i)
    {
        if (!captured_values[i])
            return nullptr;
        body_captured.emplace(capture.captured_names[i], captured_values[i]);
    }

    auto arguments = make_intrusive<ASTFunction>();
    arguments->name = "tuple";
    arguments->arguments = make_intrusive<ASTExpressionList>();
    arguments->children.push_back(arguments->arguments);
    for (const auto & lambda_argument : capture.lambda_arguments)
        arguments->arguments->children.push_back(make_intrusive<ASTIdentifier>(lambda_argument.name));

    auto lambda = make_intrusive<ASTFunction>();
    lambda->name = "lambda";
    lambda->arguments = make_intrusive<ASTExpressionList>();
    lambda->children.push_back(lambda->arguments);
    lambda->arguments->children.push_back(std::move(arguments));

    auto body = convertNodeToAST(*capture_dag.getOutputs().front(), body_captured);
    if (!body)
        return nullptr;

    lambda->arguments->children.push_back(std::move(body));
    return lambda;
}

ASTPtr convertNodeToAST(const ActionsDAG::Node & node, const UnorderedMapWithMemoryTracking<std::string, ASTPtr> & captured)
{
    switch (node.type)
    {
        case ActionsDAG::ActionType::INPUT:
            if (auto it = captured.find(node.result_name); it != captured.end())
                return it->second->clone();
            return make_intrusive<ASTIdentifier>(node.result_name);

        case ActionsDAG::ActionType::COLUMN:
        {
            if (!node.column)
                return nullptr;

            /// A `Set` column has no `Field`, so emitting it as a literal would give `x IN NULL`.
            if (WhichDataType(node.result_type).isSet())
                return convertSetColumnToAST(*node.column);

            /// A lambda that the analyzer has already folded into a constant (e.g. `x -> lower(x)`, which
            /// captures nothing) is a `ColumnFunction`, whose `Field` is an empty tuple.
            if (const auto * column_function = checkAndGetColumn<ColumnFunction>(&node.column->getDataColumn()))
            {
                const auto * function_expression = typeid_cast<const FunctionExpression *>(column_function->getFunction().get());
                if (!function_expression)
                    return nullptr;

                /// A captured value is a constant: a set (e.g. the `('a', 'b')` of `x -> x IN ('a', 'b')`) has no
                /// `Field` and must be rebuilt from its elements, and a captured lambda cannot be represented as
                /// a literal at all, so decline instead of emitting a wrong value.
                ASTs captured_values;
                for (const auto & captured_column : column_function->getCapturedColumns())
                {
                    if (!captured_column.column || captured_column.column->empty())
                        return nullptr;

                    if (WhichDataType(captured_column.type).isSet())
                        captured_values.push_back(convertSetColumnToAST(*captured_column.column));
                    else if (WhichDataType(captured_column.type).isFunction()
                        || checkAndGetColumnConstData<ColumnFunction>(captured_column.column.get())
                        || checkAndGetColumn<ColumnFunction>(captured_column.column.get()))
                        return nullptr;
                    else
                        captured_values.push_back(make_intrusive<ASTLiteral>((*captured_column.column)[0]));
                }

                return convertCapturedLambdaToAST(function_expression->getCapture(), function_expression->getAcionsDAG(), captured_values);
            }

            return make_intrusive<ASTLiteral>((*node.column)[0]);
        }

        case ActionsDAG::ActionType::ALIAS:
            return node.children.empty() ? nullptr : convertNodeToAST(*node.children[0], captured);

        case ActionsDAG::ActionType::FUNCTION:
        {
            if (!node.function_base)
                return nullptr;

            if (const auto * function_capture = dynamic_cast<const FunctionCapture *>(node.function_base.get()))
            {
                ASTs captured_values;
                /// A captured value may itself refer to a column captured by an enclosing lambda.
                for (const auto * child : node.children)
                    captured_values.push_back(convertNodeToAST(*child, captured));

                return convertCapturedLambdaToAST(function_capture->getCapture(), function_capture->getAcionsDAG(), captured_values);
            }

            auto function = make_intrusive<ASTFunction>();
            function->arguments = make_intrusive<ASTExpressionList>();
            function->children.push_back(function->arguments);
            function->name = node.function_base->getName();
            for (const auto * child : node.children)
            {
                auto arg_ast = convertNodeToAST(*child, captured);
                if (!arg_ast)
                    return nullptr;

                function->arguments->children.push_back(std::move(arg_ast));
            }

            return function;
        }
        default:
            return nullptr;
    }
}

}

/// This class substitutes filters with text-search functions by virtual columns which skip IO and read less data.
///
/// The substitution is performed after the index analysis and before PREWHERE optimization:
/// 1, We need the result of index analysis.
/// 2. We want to leverage the PREWHERE for virtual columns, because text index
///    is usually created with high granularity and PREWHERE with virtual columns
///    may significantly reduce the amount of data to read.
///
/// For example, for a query like:
///     SELECT count() FROM table WHERE hasToken(text_col, 'token')
/// if 1) text_col has an associated text index called text_col_idx, and 2) hasToken is an replaceable function,
/// then this class replaces some nodes in the ActionsDAG (and references to them) to generate an equivalent query:
///     SELECT count() FROM table where __text_index_text_col_idx_hasToken_0
///
/// Also this class processes text index functions (hasToken, hasAllTokens, hasAnyTokens):
/// applies tokenizer and preprocessors (lower, upper, etc.) for the haystack and needles arguments.
/// It allows their stadalone executions without the direct read from text index.
/// It is required to return the the same results as with the direct read.
///
/// For example, for the index `idx_s (s) type = text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s))`
/// the function `hasAllTokens(s, 'some needles')` will be replaced by `hasAllTokens(lower(s), ['some', 'needles'], 'splitByNonAlpha')`.
class TextIndexDAGReplacer
{
public:
    TextIndexDAGReplacer(ActionsDAG & actions_dag_, const TextIndexReadInfos & text_index_read_infos_, bool direct_read_from_text_index_)
        : actions_dag(actions_dag_)
        , text_index_read_infos(text_index_read_infos_)
        , direct_read_from_text_index(direct_read_from_text_index_)
    {
        /// Register the text-index virtual column inputs that are already present in this DAG from a previous
        /// optimization pass. This prevents them from being re-added to `index_read_tasks` when the same DAG is processed again.
        for (const auto * input : actions_dag.getInputs())
        {
            if (input->result_name.starts_with(TEXT_INDEX_VIRTUAL_COLUMN_PREFIX))
                virtual_column_inputs.emplace(input->result_name, input);
        }
    }

    struct ResultReplacement
    {
        IndexReadTasks index_read_tasks;
        Names removed_columns;
        const ActionsDAG::Node * filter_node = nullptr;
    };

    /// Replaces text-search functions by virtual columns.
    /// Example: hasToken(text_col, 'token') -> __text_index_text_col_idx_hasToken_0.
    ///
    /// Applies preprocessor, tokenizer and postprocessor in chain for text-search functions.
    /// Example: hasAllTokens(text_col, 'token1 token2') -> hasAllTokens(lower(text_col), ['token1', 'token2'], 'splitByNonAlpha').
    /// Pass an empty `filter_column_name` for DAGs without a single filter output (e.g. a SELECT-list ExpressionStep).
    /// Returns `std::nullopt` if no function node was rewritten.
    std::optional<ResultReplacement> replace(const ContextPtr & context, const String & filter_column_name)
    {
        NodesReplacementMap replacements;
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> original_inputs(actions_dag.getInputs().begin(), actions_dag.getInputs().end());
        const auto * filter_node = filter_column_name.empty() ? nullptr : &actions_dag.findInOutputs(filter_column_name);

        /// Copy pointers to nodes to avoid the modification of nodes in the dag while iterating over them.
        auto nodes_ptrs = actions_dag.getNodesPointers();

        for (const auto * node : nodes_ptrs)
        {
            const auto * replaced_node = processFunctionNode(*node, context);
            if (replaced_node != node)
                replacements[node] = replaced_node;
        }

        if (replacements.empty())
            return std::nullopt;

        for (auto & output : actions_dag.outputs)
        {
            bool is_filter_node = output == filter_node;
            output = replaceNodes(actions_dag, output, replacements);

            if (is_filter_node)
                filter_node = output;
        }

        /// Keep the original inputs, even unused ones: the step consumes them, and without an input for a column
        /// `ActionsDAG::updateHeader` would pass it through, widening the step's output header. They are reported in
        /// `removed_columns`, so that direct read removes them when it stops reading the columns.
        actions_dag.removeUnusedActions(original_inputs);

        ResultReplacement result;
        result.filter_node = filter_node;

        auto used_inputs = getUsedInputs(actions_dag);
        NameSet used_columns;

        for (const auto * input : actions_dag.getInputs())
        {
            if (used_inputs.contains(input))
                used_columns.insert(input->result_name);
            else if (original_inputs.contains(input))
                result.removed_columns.push_back(input->result_name);
        }

        /// A virtual column is read only if its input is still used: the rewrite can keep
        /// a different index's virtual (or the original expression) instead, leaving this one unused.
        for (auto & [index_name, index_read_task] : index_read_tasks)
        {
            std::erase_if(index_read_task.columns, [&](const auto & column) { return !used_columns.contains(column.name); });
            if (!index_read_task.columns.empty())
                result.index_read_tasks.emplace(index_name, std::move(index_read_task));
        }

        return result;
    }

    static bool needTransformFunction(const String & function_name)
    {
        return MergeTreeIndexConditionText::needApplyTokenizer(function_name) || MergeTreeIndexConditionText::needApplyPreprocessor(function_name);
    }

private:
    /// A text index selected to process a text-search function.
    struct SelectedCondition
    {
        String index_name;
        const TextIndexReadInfo * info = nullptr;
        /// The virtual column replacing the function. An empty name means the inject-only rewrite (no direct read).
        IndexReadTask::Column virtual_column;
        bool haystack_is_index_expression = false;
    };

    ActionsDAG & actions_dag;
    TextIndexReadInfos text_index_read_infos;
    bool direct_read_from_text_index = false;
    /// Input nodes of the virtual columns in the DAG, by column name.
    UnorderedMapWithMemoryTracking<String, const ActionsDAG::Node *> virtual_column_inputs;
    /// Read tasks of the virtual columns added to the DAG, by index name. `replace` keeps only the columns still used after the rewrite.
    IndexReadTasks index_read_tasks;

    VectorWithMemoryTracking<SelectedCondition> selectConditions(const ActionsDAG::Node & function_node, const ContextPtr & context)
    {
        /// Canonicalize the function-node subtree so that the serialized column names
        /// fed to MergeTreeIndexConditionText::traverseFunctionNode match the ones
        /// produced when the condition was originally constructed in ReadFromMergeTree::applyFilters.
        ActionsDAGWithInversionPushDown canonical_dag(&function_node, context, /* boolean_context */ false);
        const auto & canonical_node = canonical_dag.predicate ? *canonical_dag.predicate : function_node;

        /// The index is analyzed under a `CAST` that drops `Nullable` and throws on NULL. Direct read replaces or
        /// short-circuits the predicate, so `NOT hasToken(CAST(s, 'String'), 'a')` would return the NULL row
        /// instead of throwing. Use the index only to skip granules then.
        const bool drops_nullable = std::ranges::any_of(canonical_node.children, [](const auto * argument)
        {
            return unwrapLosslessConversion(argument, /*allow_drop_nullable=*/ false) != unwrapLosslessConversion(argument);
        });

        NameSet used_index_columns;
        VectorWithMemoryTracking<SelectedCondition> selected_conditions;

        for (const auto & [index_name, info] : text_index_read_infos)
        {
            const auto & text_index_condition = typeid_cast<const MergeTreeIndexConditionText &>(*info.condition);
            const auto & index_header = text_index_condition.getHeader();

            /// Take the first text index if there are multiple text indexes set for the same expression.
            /// It is ambiguous which index to use. However, we allow to use several indexes for different expressions.
            /// for example, we can use indexes both for mapKeys(m) and mapValues(m) in one function m['key'] = 'value'.
            if (index_header.columns() != 1 || used_index_columns.contains(index_header.begin()->name))
                continue;

            auto search_query = text_index_condition.createTextSearchQuery(canonical_node);
            if (!search_query)
                continue;

            /// The search query is built from the canonicalized subtree, but the rewrites below apply to
            /// the original node, so check that node as well.
            if (!text_index_condition.canAnswerFunctionNode(function_node))
                continue;

            SelectedCondition condition
            {
                .index_name = index_name,
                .info = &info,
                .virtual_column = {},
                .haystack_is_index_expression = !canonical_node.children.empty() && text_index_condition.isIndexExpression(*canonical_node.children.front()),
            };

            /// Use direct read only when enabled and the entry is direct-read-eligible (has `index`). Otherwise, or if
            /// the query has no virtual column, just inject the tokenizer/preprocessor/postprocessor, same as None mode.
            if (direct_read_from_text_index
                && info.index
                && !drops_nullable
                && search_query->getDirectReadMode() != TextIndexDirectReadMode::None)
            {
                if (auto virtual_column_name = text_index_condition.tryGetVirtualColumnName(*search_query, index_name))
                    condition.virtual_column = {*virtual_column_name, make_intrusive<DataTypeUInt8>(), search_query, nullptr};
            }

            selected_conditions.push_back(std::move(condition));
            used_index_columns.insert(index_header.begin()->name);
        }

        return selected_conditions;
    }

    /// Returns the node replacing `function_node`, or `function_node` itself if it is not rewritten.
    const ActionsDAG::Node * processFunctionNode(const ActionsDAG::Node & function_node, const ContextPtr & context)
    {
        if (function_node.type != ActionsDAG::ActionType::FUNCTION || !function_node.function || !function_node.function_base)
            return &function_node;

        /// Skip if function is not a predicate. It doesn't make sense to analyze it.
        if (!function_node.result_type->canBeUsedInBooleanContext())
            return &function_node;

        auto function_name = function_node.function_base->getName();
        bool need_transform_function = needTransformFunction(function_name);

        /// Early exit if there is nothing to process.
        if (!need_transform_function && !direct_read_from_text_index)
            return &function_node;

        auto selected_conditions = selectConditions(function_node, context);
        if (selected_conditions.empty())
            return &function_node;

        const ActionsDAG::Node * node = &function_node;

        if (need_transform_function)
            node = processTextIndexFunction(*node, selected_conditions, context);

        if (direct_read_from_text_index)
            node = replaceFunctionsToVirtualColumns(*node, std::move(selected_conditions), context);

        return node;
    }

    /// Applies preprocessor, tokenizer and postprocessor for text-search functions.
    const ActionsDAG::Node * processTextIndexFunction(
        const ActionsDAG::Node & function_node,
        const VectorWithMemoryTracking<SelectedCondition> & selected_conditions,
        const ContextPtr & context)
    {
        if (selected_conditions.size() != 1 || function_node.children.size() < 2 || function_node.children.size() > 3)
            return &function_node;

        auto new_children = function_node.children;
        const auto & arg_haystack = new_children[0];
        const auto & arg_needles = new_children[1];

        if (arg_needles->type != ActionsDAG::ActionType::COLUMN || !arg_needles->column)
            return &function_node;

        if (arg_needles->column->onlyNull())
            return &function_node;

        Field needles_field = (*arg_needles->column)[0];
        DataTypePtr needles_type = arg_needles->result_type;

        const auto & condition = selected_conditions.front();
        const auto & condition_text = typeid_cast<MergeTreeIndexConditionText &>(*condition.info->condition);
        auto preprocessor = condition_text.getPreprocessor();
        auto postprocessor = condition_text.getPostprocessor();
        const bool has_postprocessor = postprocessor && postprocessor->hasActions();
        const auto * tokenizer = condition_text.getTokenizer();
        auto function_name = function_node.function_base->getName();

        /// All three transforms follow the index definition, so they apply to every occurrence of the function.
        const bool apply_preprocessor = MergeTreeIndexConditionText::needApplyPreprocessor(function_name) && preprocessor && preprocessor->hasActions();
        const bool apply_tokenizer = MergeTreeIndexConditionText::needApplyTokenizer(function_name) && tokenizer;
        const bool apply_postprocessor = MergeTreeIndexConditionText::needApplyPostprocessor(function_name) && has_postprocessor;

        if (!apply_preprocessor && !apply_tokenizer && !apply_postprocessor)
            return &function_node;

        /// Spliced into the postprocessor DAG below: merging two DAGs would unify their `__lambda` nodes by name.
        ASTPtr preprocessor_source_ast;

        if (apply_preprocessor)
        {
            if (condition.haystack_is_index_expression)
            {
                /// Keep a `CAST` that drops `Nullable` under the preprocessor, so that the predicate still throws on NULL.
                new_children[0] = unwrapLosslessConversion(arg_haystack, /*allow_drop_nullable=*/ false);

                if (apply_postprocessor)
                {
                    preprocessor_source_ast = preprocessor->getExpressionAST(new_children[0]->result_name);
                }
                else
                {
                    ActionsDAG::NodeRawConstPtrs merged_outputs;
                    actions_dag.mergeNodes(
                        preprocessor->getActionsDAGForColumn(new_children[0]->result_name, new_children[0]->result_type),
                        &merged_outputs);

                    chassert(merged_outputs.size() == 1);
                    new_children[0] = merged_outputs.front();
                }

                /// Needles in array are not processed and passed as is.
                if (needles_field.getType() == Field::Types::String)
                {
                    needles_field = preprocessor->processConstant(needles_field.safeGet<String>());
                    needles_type = make_intrusive<DataTypeString>();
                }
            }
        }

        if (apply_tokenizer)
        {
            const String tokenizer_description = tokenizer->getDescription();

            /// Set the argument with the tokenizer definition. Assign when one is already present, so
            /// the argument count stays the same however often this runs over the same node.
            DataTypePtr arg_type = make_intrusive<DataTypeString>();
            MutableColumnConstPtr arg_column = arg_type->createColumnConst(0, Field(tokenizer_description));
            String name = quoteString(tokenizer_description);
            const ActionsDAG::Node & new_child = actions_dag.addColumn(std::move(arg_column), std::move(arg_type), std::move(name));
            if (new_children.size() == 3)
                new_children[2] = &new_child;
            else
                new_children.push_back(&new_child);

            /// Convert needles to array if they are a string by applying a tokenizer.
            /// For hasPhrase the phrase must stay as a string — tokenization is done inside hasPhrase itself.
            const bool convert_needle_to_array = function_name == "hasAnyTokens" || function_name == "hasAllTokens";
            if (convert_needle_to_array && needles_field.getType() == Field::Types::String)
            {
                VectorWithMemoryTracking<String> needles_array;
                const auto & needles_string = needles_field.safeGet<String>();
                tokenizer->stringToTokens(needles_string.data(), needles_string.size(), needles_array);
                /// Compaction is valid only for hasAllTokens and is unsound before a postprocessor.
                if (function_name == "hasAllTokens" && !apply_postprocessor)
                    needles_array = tokenizer->compactTokens(needles_array);
                needles_field = Array(needles_array.begin(), needles_array.end());
                needles_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>());
            }
        }

        /// Flattened tokens of an Array would let a phrase span elements.
        const bool match_phrase_per_element = apply_postprocessor && function_name == "hasPhrase" && isArray(new_children[0]->result_type);

        /// Rewrite the haystack into the postprocessed tokens the index stores, so the row-level
        /// function still matches when the index isn't read directly (direct read off, or unmaterialized
        /// parts). getOriginalActionsDAG yields an Array(String) of postprocessed tokens.
        if (apply_postprocessor && !match_phrase_per_element)
        {
            /// Name the postprocessor's haystack input after the haystack node's actual result_name so
            /// mergeNodes reuses that node (it matches by result_name). A reconstructed name can diverge for
            /// an ALIAS/expression haystack (e.g. `ifNull(str, 'default')`), leaving a dangling input.
            const auto & haystack_name = new_children[0]->result_name;
            ActionsDAG::NodeRawConstPtrs merged_outputs;
            actions_dag.mergeNodes(
                postprocessor->getOriginalActionsDAG(haystack_name, new_children[0]->result_type, tokenizer->getDescription(), preprocessor_source_ast),
                &merged_outputs);
            chassert(merged_outputs.size() == 1);
            new_children[0] = merged_outputs.front();
        }

        if (apply_postprocessor)
        {
            /// new_children[0] is now an Array(String) of postprocessed tokens. Switch the tokenizer argument
            /// to 'array' to match them verbatim, instead of re-splitting tokens the index stores whole.
            if (function_name == "hasAnyTokens" || function_name == "hasAllTokens")
            {
                chassert(new_children.size() == 3);
                DataTypePtr arg_type = make_intrusive<DataTypeString>();
                const String array_tokenizer_desc = ArrayTokenizer::getName();
                MutableColumnConstPtr arg_column = arg_type->createColumnConst(0, Field(array_tokenizer_desc));
                new_children[2] = &actions_dag.addColumn(std::move(arg_column), arg_type, quoteString(array_tokenizer_desc));
            }

            /// hasToken takes a String haystack, so rejoin the tokens for it to re-tokenize; dropped tokens are
            /// empty elements that collapse into adjacent separators, keeping positions dense. Its index
            /// tokenizer is always splitByNonAlpha, which splits on this space.
            if (function_name == "hasToken")
            {
                DataTypePtr separator_type = make_intrusive<DataTypeString>();
                MutableColumnConstPtr separator_column = separator_type->createColumnConst(0, Field(String(" ")));
                const ActionsDAG::Node & separator = actions_dag.addColumn(std::move(separator_column), separator_type, "' '");
                FunctionOverloadResolverPtr concat = FunctionFactory::instance().get("arrayStringConcat", context);
                new_children[0] = &actions_dag.addFunction(concat, {new_children[0], &separator}, "");
            }

            if (function_name == "hasPhrase" && needles_field.getType() == Field::Types::String)
            {
                /// Compare token sequences: rejoining into strings assumed the index tokenizer splits on the
                /// separator used, which is false for e.g. splitByString(['()']). An emptied phrase never matches.
                const auto & phrase = needles_field.safeGet<String>();
                VectorWithMemoryTracking<String> tokens;
                tokenizer->stringToTokens(phrase.data(), phrase.size(), tokens);
                tokens = postprocessor->processTokens(std::move(tokens));

                needles_field = Array(tokens.begin(), tokens.end());
                needles_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>());
            }
            else if (needles_field.getType() == Field::Types::String)
            {
                /// hasToken case: single token string. If the postprocessor drops the needle (stop-word
                /// filter, etc.), the empty needle is fine — hasToken returns 0 on it, matching the
                /// index-condition empty-sentinel that no granule contains.
                /// If the postprocessed token contains separator characters it would be ill-formed as a
                /// hasToken* needle (BAD_ARGUMENTS / NULL on non-indexed parts in Exact mode), so keep
                /// the original needle in that case.
                VectorWithMemoryTracking<String> tokens = postprocessor->processTokens(VectorWithMemoryTracking<String>{needles_field.safeGet<String>()});
                if (tokens.empty())
                    needles_field = String{};
                else if (std::ranges::any_of(tokens.front(), isTokenSeparator))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Text index postprocessor produced an invalid token '{}'", tokens.front());
                else
                    needles_field = tokens.front();
            }
            else if (needles_field.getType() == Field::Types::Array)
            {
                const auto & src_array = needles_field.safeGet<Array>();
                VectorWithMemoryTracking<String> tokens;
                /// `hasPhrase` ignores an empty element, the set predicates keep it as a token that never matches.
                const bool drop_empty_needles = function_name == "hasPhrase";
                for (const Field & element : src_array)
                {
                    if (element.getType() != Field::Types::String)
                        continue;

                    const auto & element_value = element.safeGet<String>();
                    if (!drop_empty_needles || !element_value.empty())
                        tokens.push_back(element_value);
                }
                /// Compaction is unsound after a postprocessor, and `hasPhrase` needs every duplicate, in order.
                tokens = postprocessor->processTokens(std::move(tokens));
                needles_field = Array(tokens.begin(), tokens.end());
                needles_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>());
            }
        }

        if (match_phrase_per_element)
        {
            ActionsDAG::NodeRawConstPtrs merged_outputs;
            actions_dag.mergeNodes(
                postprocessor->getPhraseActionsDAG(
                    new_children[0]->result_name,
                    new_children[0]->result_type,
                    tokenizer->getDescription(),
                    needles_field.safeGet<Array>(),
                    preprocessor_source_ast),
                &merged_outputs);
            chassert(merged_outputs.size() == 1);

            const ActionsDAG::Node * phrase_node = merged_outputs.front();
            if (!phrase_node->result_type->equals(*function_node.result_type))
                phrase_node = &actions_dag.addCast(*phrase_node, function_node.result_type, "", context);

            return &actions_dag.addAlias(*phrase_node, function_node.result_name);
        }

        /// Recreate an argument with needles.
        auto needles_column = needles_type->createColumnConst(0, needles_field);
        new_children[1] = &actions_dag.addColumn(std::move(needles_column), needles_type, applyVisitor(FieldVisitorToString(), needles_field));

        String new_function_name = function_name;
        if (apply_postprocessor && function_name == "hasPhrase")
        {
            /// The postprocessed tokens of the value are one sequence, which `hasPhrase` would match per element.
            new_function_name = FunctionHasPhraseInTokenSequences::name;
            const auto & sequences = actions_dag.addFunction(FunctionFactory::instance().get("array", context), {new_children[0]}, "");
            new_children = {&sequences, new_children[1]};
        }

        /// Recreate a function object because we have modified the arguments.
        FunctionOverloadResolverPtr new_function_base = FunctionFactory::instance().get(new_function_name, context);
        const ActionsDAG::Node * new_function_node = &actions_dag.addFunction(new_function_base, new_children, "");

        if (!new_function_node->result_type->equals(*function_node.result_type))
            new_function_node = &actions_dag.addCast(*new_function_node, function_node.result_type, "", context);

        return &actions_dag.addAlias(*new_function_node, function_node.result_name);
    }

    /// Optimizes text-search functions by replacing them with virtual columns.
    const ActionsDAG::Node * replaceFunctionsToVirtualColumns(
        const ActionsDAG::Node & function_node,
        VectorWithMemoryTracking<SelectedCondition> selected_conditions,
        const ContextPtr & context)
    {
        std::erase_if(selected_conditions, [](const auto & condition) { return condition.virtual_column.name.empty(); });
        if (selected_conditions.empty())
            return &function_node;

        /// Sort conditions to produce stable output for EXPLAIN query.
        std::ranges::sort(selected_conditions, [](const auto & lhs, const auto & rhs)
        {
            return lhs.virtual_column.name < rhs.virtual_column.name;
        });

        bool has_exact_search = false;
        bool has_materialized_index = false;

        for (const auto & condition : selected_conditions)
        {
            has_materialized_index |= condition.info->is_materialized;
            has_exact_search |= condition.virtual_column.search_query->getDirectReadMode() == TextIndexDirectReadMode::Exact;
        }

        /// It doesn't make sense to optimize if index is not materialized in any data part.
        if (!has_materialized_index)
            return &function_node;

        /// Convert up front: without an AST the optimization must be skipped, not registered with a different meaning.
        ASTPtr exact_default_expression;
        if (has_exact_search)
        {
            exact_default_expression = convertNodeToAST(function_node);
            if (!exact_default_expression)
            {
                LOG_TRACE(
                    getLogger("optimizeDirectReadFromTextIndex"),
                    "Cannot use direct reading from text index. Predicate '{}' has no AST representation",
                    function_node.result_name);
                return &function_node;
            }

            /// The index reader fills 0 for the rows where the predicate is NULL.
            if (canContainNull(*function_node.result_type))
                exact_default_expression = makeASTFunction("ifNull", exact_default_expression, make_intrusive<ASTLiteral>(Field(0)));
        }

        auto add_condition_to_input = [&](SelectedCondition & condition)
        {
            auto & column = condition.virtual_column;
            auto [it, inserted] = virtual_column_inputs.try_emplace(column.name);

            if (inserted)
            {
                /// Create a default expression for the virtual column.
                /// It will be executed by merge tree reader when index is not materialized in the data part.
                /// Shared, not cloned: a stored default expression is immutable, `addDefaultRequiredExpressionsRecursively` clones it before use.
                /// Do not execute the default expression for hint mode, because it will be executed anyway in the original predicate.
                if (column.search_query->getDirectReadMode() == TextIndexDirectReadMode::Exact)
                    column.default_expression = exact_default_expression;
                else if (column.search_query->getDirectReadMode() == TextIndexDirectReadMode::Hint)
                    column.default_expression = make_intrusive<ASTLiteral>(Field(1));

                it->second = &actions_dag.addInput(column.name, column.type);
                auto [task_it, task_inserted] = index_read_tasks.try_emplace(condition.index_name);

                if (task_inserted)
                    task_it->second.index = *condition.info->index;

                task_it->second.columns.push_back(std::move(column));
            }

            return it->second;
        };

        const ActionsDAG::Node * result_node = nullptr;

        /// If we have only one condition with exact search, we can use
        /// only virtual column and remove the original condition.
        if (selected_conditions.size() == 1 && has_exact_search)
        {
            result_node = add_condition_to_input(selected_conditions.front());
        }
        else /// Otherwise, combine all conditions with the AND function.
        {
            ActionsDAG::NodeRawConstPtrs children;
            auto function_builder = FunctionFactory::instance().get("and", context);

            /// A hint is 0 only where the predicate is 0 or NULL. Map it to NULL, so the conjunction keeps the predicate's NULL.
            const ActionsDAG::Node * zero = nullptr;
            if (!has_exact_search && canContainNull(*function_node.result_type))
            {
                auto zero_type = make_intrusive<DataTypeUInt8>();
                zero = &actions_dag.addColumn(zero_type->createColumnConst(0, 0), zero_type, "0");
            }

            for (auto & condition : selected_conditions)
            {
                const auto * hint = add_condition_to_input(condition);
                if (zero)
                    hint = &actions_dag.addFunction(FunctionFactory::instance().get("nullIf", context), {hint, zero}, "");
                children.push_back(hint);
            }

            if (!has_exact_search)
                children.push_back(&function_node);

            result_node = &actions_dag.addFunction(function_builder, children, "");
        }

        /// If the type of original function does not match the type of replacement,
        /// add a cast to the replacement to match the expected type (e.g. hasAnyTokens('hello world', toNullable('world'))).
        /// It can happen when the original function returns Nullable or LowCardinality type and replacement doesn't.
        if (!function_node.result_type->equals(*result_node->result_type))
            result_node = &actions_dag.addCast(*result_node, function_node.result_type, "", context);

        /// Preserve the original column name so that downstream steps (e.g. ExpressionStep for SELECT)
        /// that reference the predicate by its original name can still find it in the block.
        if (result_node->result_name != function_node.result_name)
            result_node = &actions_dag.addAlias(*result_node, function_node.result_name);

        return result_node;
    }
};

static const ActionsDAG::Node * processAndOptimizeTextIndexDAG(
    ReadFromMergeTree & read_from_merge_tree_step,
    ActionsDAG & filter_dag,
    const TextIndexReadInfos & text_index_read_infos,
    const String & filter_column_name,
    bool direct_read_from_text_index)
{
    TextIndexDAGReplacer replacer(filter_dag, text_index_read_infos, direct_read_from_text_index);
    auto result = replacer.replace(read_from_merge_tree_step.getContext(), filter_column_name);
    if (!result)
        return nullptr;

    /// Even when no virtual columns are added (index_read_tasks is empty),
    /// the DAG may have been modified by text index preprocessing
    /// (e.g. applying tokenizer/preprocessor to hasAnyTokens).
    /// In that case, we must return the filter node
    /// so the caller can update the filter column name to match the modified DAG.
    if (result->index_read_tasks.empty())
        return result->filter_node;

    /// Keep columns the PREWHERE or row-level filter still read, so this filter DAG's removal does not drop them from the shared read set.
    {
        NameSet required_columns_by_readers;
        if (auto prewhere = read_from_merge_tree_step.getPrewhereInfo())
            for (const auto & name : prewhere->prewhere_actions.getRequiredColumnsNames())
                required_columns_by_readers.insert(name);

        if (auto row_level_filter = read_from_merge_tree_step.getRowLevelFilter())
            for (const auto & name : row_level_filter->actions.getRequiredColumnsNames())
                required_columns_by_readers.insert(name);

        std::erase_if(result->removed_columns, [&](const String & column) { return required_columns_by_readers.contains(column); });
    }

    /// The step stops reading the removed columns, so the DAG must not take them as inputs.
    {
        NameSet removed_columns(result->removed_columns.begin(), result->removed_columns.end());
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> kept_inputs;
        for (const auto * input : filter_dag.getInputs())
            if (!removed_columns.contains(input->result_name))
                kept_inputs.insert(input);

        filter_dag.removeUnusedActions(kept_inputs);
    }

    auto logger = getLogger("processAndOptimizeTextIndexFunctions");
    LOG_DEBUG(logger, "Text index optimization: {}", optimizationInfoToString(result->index_read_tasks, result->removed_columns));

    /// Log partially materialized text indexes
    for (const auto & [index_name, info] : text_index_read_infos)
    {
        if (!info.is_fully_materialized)
            LOG_DEBUG(logger, "Text index '{}' is not fully materialized. In some parts, direct read from text index cannot be used.", index_name);
    }

    read_from_merge_tree_step.createReadTasksForTextIndex(std::move(result->index_read_tasks), result->removed_columns);
    return result->filter_node;
}

/// Applies the tokenizer/preprocessor/postprocessor rewrite to text-search functions in an arbitrary DAG,
/// without any direct read from the text index. Returns true if the DAG was modified.
static bool applyTextIndexInject(
    const ContextPtr & context,
    ActionsDAG & dag,
    const TextIndexReadInfos & text_index_infos,
    const NameToNameMap & source_columns)
{
    /// Match inputs renamed by a step below (e.g. `__table1.s`) by their scan column name, then restore the header names.
    /// A node with the scan column name blocks the rename, unless it is an alias of an input renamed to the same
    /// column (e.g. `__table1.s AS s` of the projection): it holds the same values, so matching it by name is fine.
    NameSet conflicting_names;
    for (const auto & node : dag.getNodes())
    {
        const auto * source_node = &node;
        while (source_node->type == ActionsDAG::ActionType::ALIAS)
            source_node = source_node->children.front();

        auto it = source_columns.end();
        if (source_node != &node && source_node->type == ActionsDAG::ActionType::INPUT)
            it = source_columns.find(source_node->result_name);

        if (it == source_columns.end() || it->second != node.result_name)
            conflicting_names.insert(node.result_name);
    }

    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, String> renamed_inputs;
    for (const auto * input : dag.getInputs())
    {
        auto it = source_columns.find(input->result_name);
        if (it == source_columns.end() || conflicting_names.contains(it->second))
            continue;

        renamed_inputs.emplace(input, input->result_name);
        const_cast<ActionsDAG::Node &>(*input).result_name = it->second;
    }

    TextIndexDAGReplacer replacer(dag, text_index_infos, /*direct_read_from_text_index=*/ false);
    bool is_rewritten = replacer.replace(context, /*filter_column_name=*/ String{}).has_value();

    for (const auto * input : dag.getInputs())
        if (auto it = renamed_inputs.find(input); it != renamed_inputs.end())
            const_cast<ActionsDAG::Node &>(*input).result_name = it->second;

    return is_rewritten;
}

static bool processAndOptimizeTextIndexFunctionsInPrewhere(
    ReadFromMergeTree & read_from_merge_tree_step,
    const PrewhereInfoPtr & prewhere_info,
    const TextIndexReadInfos & text_index_read_infos,
    bool direct_read_from_text_index)
{
    read_from_merge_tree_step.updatePrewhereInfo({});
    auto cloned_prewhere_info = prewhere_info->clone();
    const auto * result_filter_node = processAndOptimizeTextIndexDAG(read_from_merge_tree_step, cloned_prewhere_info.prewhere_actions, text_index_read_infos, cloned_prewhere_info.prewhere_column_name, direct_read_from_text_index);

    if (!result_filter_node)
    {
        read_from_merge_tree_step.updatePrewhereInfo(prewhere_info);
        return false;
    }

    cloned_prewhere_info.prewhere_column_name = result_filter_node->result_name;
    auto modified_prewhere_info = std::make_shared<PrewhereInfo>(std::move(cloned_prewhere_info));
    read_from_merge_tree_step.updatePrewhereInfo(modified_prewhere_info);
    return true;
}

namespace
{

/// `bloom_sliced` token hint helpers.

struct BloomSlicedHintDAG
{
    ActionsDAG actions;
    String filter_column_name;
    IndexReadTasks index_read_tasks;
};

struct BloomSlicedHintPredicate
{
    String index_name;
    BloomSlicedTokenPredicate predicate;
};

std::optional<BloomSlicedHintPredicate> tryCreateBloomSlicedTokenPredicate(
    ReadFromMergeTree & read_from_merge_tree_step,
    const ActionsDAG::Node & node,
    const BloomSlicedIndexReadInfos & bloom_sliced_index_read_infos)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function || !node.function_base)
        return std::nullopt;

    if (!node.result_type->canBeUsedInBooleanContext())
        return std::nullopt;

    ActionsDAGWithInversionPushDown canonical_dag(&node, read_from_merge_tree_step.getContext(), /* boolean_context */ false);
    const auto & canonical_node = canonical_dag.predicate ? *canonical_dag.predicate : node;

    for (const auto & [_, info] : bloom_sliced_index_read_infos)
    {
        if (!info.is_materialized)
            continue;

        auto & condition = typeid_cast<MergeTreeIndexConditionBloomSliced &>(*info.index->condition_template->generateUnsubstituted());
        auto predicate = condition.createTokenPredicate(canonical_node, read_from_merge_tree_step.getContext());
        if (predicate)
        {
            return BloomSlicedHintPredicate{
                .index_name = info.index->index->index.name,
                .predicate = std::move(*predicate)};
        }
    }

    return std::nullopt;
}

void collectBloomSlicedHintPredicatesFromConjunction(
    ReadFromMergeTree & read_from_merge_tree_step,
    const ActionsDAG::Node & node,
    const BloomSlicedIndexReadInfos & bloom_sliced_index_read_infos,
    VectorWithMemoryTracking<BloomSlicedHintPredicate> & predicates)
{
    if (node.type == ActionsDAG::ActionType::FUNCTION && node.function_base && node.function_base->getName() == "and")
    {
        for (const auto * child : node.children)
            collectBloomSlicedHintPredicatesFromConjunction(read_from_merge_tree_step, *child, bloom_sliced_index_read_infos, predicates);
        return;
    }

    if (auto predicate = tryCreateBloomSlicedTokenPredicate(read_from_merge_tree_step, node, bloom_sliced_index_read_infos))
        predicates.push_back(std::move(*predicate));
}

std::optional<BloomSlicedHintDAG> buildBloomSlicedHintDAG(
    ReadFromMergeTree & read_from_merge_tree_step,
    const VectorWithMemoryTracking<BloomSlicedHintPredicate> & predicates,
    const BloomSlicedIndexReadInfos & bloom_sliced_index_read_infos)
{
    if (predicates.empty())
        return std::nullopt;

    BloomSlicedHintDAG result;
    UnorderedMapWithMemoryTracking<String, const ActionsDAG::Node *> virtual_column_to_node;

    /// Hint columns already registered for reading, e.g. by the `PREWHERE` hint when the `WHERE` hint is built.
    /// A column must not be registered twice, the reader would throw "already added for reading".
    NameSet registered_virtual_columns;
    for (const auto & [_, task] : read_from_merge_tree_step.getIndexReadTasks())
        for (const auto & column : task.columns)
            registered_virtual_columns.insert(column.name);

    /// Every conjunct gets its own hint column, also several conjuncts on the same indexed column:
    /// the reader produces one bitmap per virtual column, and the hints are AND-ed.
    for (const auto & predicate : predicates)
    {
        auto info_it = bloom_sliced_index_read_infos.find(predicate.index_name);
        if (info_it == bloom_sliced_index_read_infos.end() || !info_it->second.is_materialized)
            continue;

        auto & condition = typeid_cast<MergeTreeIndexConditionBloomSliced &>(*info_it->second.index->condition_template->generateUnsubstituted());
        auto virtual_column_name = condition.replaceToVirtualColumn(predicate.predicate, predicate.index_name);
        if (virtual_column_to_node.contains(virtual_column_name) || registered_virtual_columns.contains(virtual_column_name))
            continue;

        /// The fail-open default is load-bearing: whenever the reader does not produce the hint
        /// virtual column (the index is not materialized in a part, or the hint step is not
        /// dispatched to the index reader), the column is default-filled with the literal 1 and
        /// every row passes the hint. Correctness then rests on the original predicate, which is
        /// always kept as a conjunct of the hint (see `prependBloomSlicedHintToPrewhereInfo` /
        /// `makeBloomSlicedHintPrewhereInfo` plus the plan-level filter). Do not replace this with
        /// an expression over the source column.
        IndexReadTask::Column virtual_column;
        virtual_column.name = virtual_column_name;
        virtual_column.type = make_intrusive<DataTypeUInt8>();
        virtual_column.default_expression = make_intrusive<ASTLiteral>(Field(1));

        const auto & input = result.actions.addInput(virtual_column_name, virtual_column.type);
        virtual_column_to_node.emplace(virtual_column_name, &input);

        auto [task_it, task_inserted] = result.index_read_tasks.try_emplace(predicate.index_name);
        if (task_inserted)
            task_it->second.index = *info_it->second.index;
        task_it->second.columns.push_back(std::move(virtual_column));
    }

    if (virtual_column_to_node.empty())
        return std::nullopt;

    VectorWithMemoryTracking<String> virtual_column_names;
    virtual_column_names.reserve(virtual_column_to_node.size());
    for (const auto & [virtual_column_name, _] : virtual_column_to_node)
        virtual_column_names.push_back(virtual_column_name);
    std::ranges::sort(virtual_column_names);

    ActionsDAG::NodeRawConstPtrs children;
    children.reserve(virtual_column_names.size());
    for (const auto & virtual_column_name : virtual_column_names)
        children.push_back(virtual_column_to_node.at(virtual_column_name));

    const ActionsDAG::Node * filter_node = nullptr;
    if (children.size() == 1)
    {
        filter_node = children.front();
    }
    else
    {
        auto function_builder = FunctionFactory::instance().get("and", read_from_merge_tree_step.getContext());
        filter_node = &result.actions.addFunction(function_builder, children, "");
    }

    result.filter_column_name = filter_node->result_name;
    result.actions.getOutputs().push_back(filter_node);

    auto logger = getLogger("processAndOptimizeBloomSlicedIndexFunctions");
    LOG_DEBUG(logger, "bloom_sliced index optimization: {}", optimizationInfoToString(result.index_read_tasks, {}));

    return result;
}

PrewhereInfoPtr makeBloomSlicedHintPrewhereInfo(BloomSlicedHintDAG hint)
{
    auto prewhere_info = std::make_shared<PrewhereInfo>();
    prewhere_info->prewhere_actions = std::move(hint.actions);
    prewhere_info->prewhere_column_name = std::move(hint.filter_column_name);
    prewhere_info->remove_prewhere_column = true;
    prewhere_info->need_filter = true;
    return prewhere_info;
}

PrewhereInfoPtr prependBloomSlicedHintToPrewhereInfo(
    ReadFromMergeTree & read_from_merge_tree_step,
    BloomSlicedHintDAG hint,
    const PrewhereInfoPtr & prewhere_info)
{
    auto result = std::make_shared<PrewhereInfo>();
    result->prewhere_actions = std::move(hint.actions);
    const auto * hint_filter_node = &result->prewhere_actions.findInOutputs(hint.filter_column_name);

    auto cloned_prewhere_info = prewhere_info->clone();
    const String original_filter_column_name = cloned_prewhere_info.prewhere_column_name;
    const bool original_remove_prewhere_column = cloned_prewhere_info.remove_prewhere_column;

    ActionsDAG::NodeRawConstPtrs original_outputs_in_combined;
    result->prewhere_actions.mergeNodes(std::move(cloned_prewhere_info.prewhere_actions), &original_outputs_in_combined);

    const ActionsDAG::Node * original_filter_node = nullptr;
    for (const auto * node : original_outputs_in_combined)
    {
        if (node->result_name == original_filter_column_name)
        {
            original_filter_node = node;
            break;
        }
    }

    if (!original_filter_node)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Original PREWHERE filter column {} not found after adding bloom_sliced hint", original_filter_column_name);

    auto & outputs = result->prewhere_actions.getOutputs();
    outputs.clear();
    for (const auto * node : original_outputs_in_combined)
        if (std::ranges::find(outputs, node) == outputs.end())
            outputs.push_back(node);

    if (original_remove_prewhere_column)
        std::erase(outputs, original_filter_node);

    auto function_builder = FunctionFactory::instance().get("and", read_from_merge_tree_step.getContext());
    const auto * combined_filter_node = &result->prewhere_actions.addFunction(function_builder, {hint_filter_node, original_filter_node}, "");
    outputs.push_back(combined_filter_node);

    result->prewhere_column_name = combined_filter_node->result_name;
    result->remove_prewhere_column = true;
    result->need_filter = prewhere_info->need_filter;
    return result;
}

void processAndOptimizeBloomSlicedIndexFunctionsInPrewhere(
    ReadFromMergeTree & read_from_merge_tree_step,
    const PrewhereInfoPtr & prewhere_info,
    const BloomSlicedIndexReadInfos & bloom_sliced_index_read_infos)
{
    const auto & filter_node = prewhere_info->prewhere_actions.findInOutputs(prewhere_info->prewhere_column_name);
    VectorWithMemoryTracking<BloomSlicedHintPredicate> predicates;
    collectBloomSlicedHintPredicatesFromConjunction(read_from_merge_tree_step, filter_node, bloom_sliced_index_read_infos, predicates);

    auto hint = buildBloomSlicedHintDAG(read_from_merge_tree_step, predicates, bloom_sliced_index_read_infos);
    if (!hint)
        return;

    auto index_read_tasks = std::move(hint->index_read_tasks);
    auto modified_prewhere_info = prependBloomSlicedHintToPrewhereInfo(read_from_merge_tree_step, std::move(*hint), prewhere_info);
    read_from_merge_tree_step.createReadTasksForTextIndex(std::move(index_read_tasks), /*removed_columns=*/ {});
    read_from_merge_tree_step.updatePrewhereInfo(modified_prewhere_info);
}

const ActionsDAG::Node * processAndOptimizeBloomSlicedIndexFunctionsInWhere(
    ReadFromMergeTree & read_from_merge_tree_step,
    ActionsDAG & filter_dag,
    const BloomSlicedIndexReadInfos & bloom_sliced_index_read_infos,
    const String & filter_column_name)
{
    const auto & filter_node = filter_dag.findInOutputs(filter_column_name);
    VectorWithMemoryTracking<BloomSlicedHintPredicate> predicates;
    collectBloomSlicedHintPredicatesFromConjunction(read_from_merge_tree_step, filter_node, bloom_sliced_index_read_infos, predicates);

    auto hint = buildBloomSlicedHintDAG(read_from_merge_tree_step, predicates, bloom_sliced_index_read_infos);
    if (!hint)
        return nullptr;

    auto index_read_tasks = std::move(hint->index_read_tasks);

    /// The read step may already have a PrewhereInfo (e.g. an explicit user PREWHERE
    /// without token predicates). `updatePrewhereInfo` replaces the existing PrewhereInfo,
    /// so the hint must be prepended to it instead of overwriting it - otherwise the
    /// user predicate would be dropped from the plan and wrong rows would be returned.
    PrewhereInfoPtr hint_prewhere_info;
    if (auto existing_prewhere_info = read_from_merge_tree_step.getPrewhereInfo())
        hint_prewhere_info = prependBloomSlicedHintToPrewhereInfo(read_from_merge_tree_step, std::move(*hint), existing_prewhere_info);
    else
        hint_prewhere_info = makeBloomSlicedHintPrewhereInfo(std::move(*hint));

    read_from_merge_tree_step.createReadTasksForTextIndex(std::move(index_read_tasks), /*removed_columns=*/ {});
    read_from_merge_tree_step.updatePrewhereInfo(hint_prewhere_info);

    return &filter_dag.findInOutputs(filter_column_name);
}

}

/// Steps that keep the indexed column intact (WindowStep only appends columns), so the injection walk can
/// traverse past them to reach a projection/filter lifted above them.
static bool isRowScanPassThroughStep(const IQueryPlanStep * step)
{
    return typeid_cast<const SortingStep *>(step)
        || typeid_cast<const LimitStep *>(step)
        || typeid_cast<const NegativeLimitStep *>(step)
        || typeid_cast<const FractionalLimitStep *>(step)
        || typeid_cast<const OffsetStep *>(step)
        || typeid_cast<const NegativeOffsetStep *>(step)
        || typeid_cast<const FractionalOffsetStep *>(step)
        || typeid_cast<const LimitByStep *>(step)
        || typeid_cast<const NegativeLimitByStep *>(step)
        || typeid_cast<const DistinctStep *>(step)
        || typeid_cast<const WindowStep *>(step);
}

/// Applies text index optimizations to the query plan.
///
/// Always preprocesses `hasAllTokens`/`hasAnyTokens` arguments with text index metadata
/// (preprocessor wrapping, string-to-array tokenization, tokenizer arguments). Besides the WHERE/PREWHERE
/// filter, this also runs for Expression/Filter steps above the scan (e.g. the SELECT list) and does not
/// require skip-index analysis.
///
/// When `direct_read_from_text_index` is true, also replaces text-search functions
/// with virtual columns for direct text index reads (both WHERE and PREWHERE clauses).
/// When `direct_read_from_bloom_sliced_index` is true, may add `bloom_sliced` token
/// hint virtual columns as staged PREWHERE filters.
///
/// See `TextIndexDAGReplacer` and the `bloom_sliced` helpers above for more details.
void processAndOptimizeIndexFunctions(
    const Stack & stack,
    QueryPlan::Nodes & nodes,
    bool direct_read_from_text_index,
    bool direct_read_from_bloom_sliced_index,
    bool rewrite_read_filters,
    const FindSingleNodeRead & find_single_node_read,
    const Optimization::ExtraSettings & settings,
    bool stream_reads)
{
    const auto & frame = stack.back();
    /// The read rounds of a stream read analyze the text index on its PREWHERE and rewrite it over their own `ReadFromMergeTree`,
    /// so the steps above a stream read are rewritten only after PREWHERE optimization, without direct read.
    ReadFromMergeTree * read_from_merge_tree_step = stream_reads ? nullptr : typeid_cast<ReadFromMergeTree *>(frame.node->step.get());
    const auto * stream_step = stream_reads ? typeid_cast<const StreamFromMergeTree *>(frame.node->step.get()) : nullptr;
    if (!read_from_merge_tree_step && !stream_step)
        return;

    /// Text index conditions used to rewrite text-search functions. Direct-read-eligible entries come from the
    /// analyzed skip indexes; the rest are filled in from the index definitions, so the rewrite also covers the
    /// SELECT list, steps above the scan, and queries that did not run skip-index analysis.
    TextIndexReadInfos text_index_infos;
    /// A text index usable for direct read wins over a `bloom_sliced` hint on the same column, but only
    /// when it is materialized in every part: otherwise (e.g. after `ALTER ADD INDEX`) the parts without
    /// it keep the `bloom_sliced` hint. The hint for the other columns is independent: both are
    /// conjunctive pre-filters of the same read. The hint is only added to a `ReadFromMergeTree`.
    BloomSlicedIndexReadInfos bloom_sliced_index_read_infos;
    if (read_from_merge_tree_step)
    {
        collectTextIndexReadInfos(read_from_merge_tree_step, find_single_node_read, text_index_infos);

        if (direct_read_from_bloom_sliced_index)
        {
            collectBloomSlicedIndexReadInfos(read_from_merge_tree_step, find_single_node_read, bloom_sliced_index_read_infos);

            if (direct_read_from_text_index)
            {
                NameSet text_index_columns;
                for (const auto & [_, info] : text_index_infos)
                    if (info.is_fully_materialized)
                        text_index_columns.insert(info.index->index->index.column_names.begin(), info.index->index->index.column_names.end());

                absl::erase_if(bloom_sliced_index_read_infos, [&](const auto & entry)
                {
                    return std::ranges::any_of(entry.second.index->index->index.column_names, [&](const auto & column) { return text_index_columns.contains(column); });
                });
            }
        }

        collectTextIndexInjectInfos(*read_from_merge_tree_step, read_from_merge_tree_step->getMergeTreeData(), text_index_infos);
    }
    else
        collectTextIndexInjectInfos(*stream_step, stream_step->getMergeTreeData(), text_index_infos);
    if (text_index_infos.empty() && bloom_sliced_index_read_infos.empty())
        return;

    const ContextPtr scan_context = read_from_merge_tree_step ? read_from_merge_tree_step->getContext() : stream_step->getContext();

    /// This step can be visited by the pass more than once, because a Merge child plan is optimized
    /// again after ReadFromMerge pushes a filter down into it (StorageMerge), and because the same
    /// text-index predicate can reach the step from several filter stages. Direct read replaces a
    /// text-search function with a synthetic __text_index_..._has_<hash> column that is registered
    /// into the step's read set exactly once (ReadFromMergeTree::createReadTasksForTextIndex). If the
    /// step already carries index read tasks, direct read has already been applied to it, so a later
    /// visit must not register the column a second time -- doing so throws "already added for reading"
    /// (e.g. an identical predicate in both PREWHERE and WHERE over Merge -> Distributed -> MergeTree).
    /// The tokenizer/preprocessor rewrite below still runs regardless: it is needed for correctness
    /// (row-level evaluation when direct read is off or a part is not fully materialized) and does not
    /// register any read column.
    bool already_has_direct_read = read_from_merge_tree_step && !read_from_merge_tree_step->getIndexReadTasks().empty();

    /// The filters of the read itself, its PREWHERE and the filter right above it, are where the direct read applies. They are
    /// left as written unless `rewrite_read_filters`.

    /// --- PREWHERE ---
    bool prewhere_optimized = false;
    if (auto prewhere_info = read_from_merge_tree_step ? read_from_merge_tree_step->getPrewhereInfo() : nullptr;
        prewhere_info && rewrite_read_filters)
    {
        /// virtual-column/direct-read rewrite is pointless for a deferred PREWHERE (the filter never runs during reading)
        bool is_deferred_after_final = read_from_merge_tree_step->isPrewhereDeferredAfterFinal();
        if (!text_index_infos.empty())
        {
            bool direct_read_allowed = direct_read_from_text_index && !already_has_direct_read && !is_deferred_after_final;
            prewhere_optimized = processAndOptimizeTextIndexFunctionsInPrewhere(*read_from_merge_tree_step, prewhere_info, text_index_infos, direct_read_allowed);
        }

        /// The hint registers index read tasks, so it must not be added twice to a revisited step.
        if (!bloom_sliced_index_read_infos.empty() && !already_has_direct_read && !is_deferred_after_final)
            processAndOptimizeBloomSlicedIndexFunctionsInPrewhere(
                *read_from_merge_tree_step, read_from_merge_tree_step->getPrewhereInfo(), bloom_sliced_index_read_infos);
    }

    /// A first-pass optimization can leave an `ExpressionStep` on top of the read step and hide the
    /// filter. Merge it into the filter above so direct read stays possible.
    auto walk_begin = stack.rbegin() + 1;
    if (read_from_merge_tree_step && stack.size() >= 3 && typeid_cast<ExpressionStep *>(walk_begin->node->step.get()))
    {
        QueryPlan::Node * node_above = (stack.rbegin() + 2)->node;
        if (typeid_cast<FilterStep *>(node_above->step.get()) && tryMergeExpressions(node_above, nodes, settings))
            ++walk_begin; /// the merged-away step is detached now, the filter sits directly above the scan
    }

    /// The scan column that each output of the steps walked so far is an alias of, e.g. `__table1.s` -> `s`.
    NameToNameMap source_columns;
    auto update_source_columns = [&](const ActionsDAG & dag)
    {
        NameSet input_names;
        for (const auto * input : dag.getInputs())
            input_names.insert(input->result_name);

        /// A column that is not an input of the DAG passes through the step unchanged (see `ActionsDAG::updateHeader`).
        NameToNameMap updated;
        for (const auto & [name, source] : source_columns)
            if (!input_names.contains(name))
                updated.emplace(name, source);

        for (const auto * output : dag.getOutputs())
        {
            updated.erase(output->result_name);

            const auto * node = output;
            while (node->type == ActionsDAG::ActionType::ALIAS)
                node = node->children.front();

            if (node->type != ActionsDAG::ActionType::INPUT)
                continue;

            auto it = source_columns.find(node->result_name);
            const String & source = it == source_columns.end() ? node->result_name : it->second;
            if (source != output->result_name)
                updated.emplace(output->result_name, source);
        }
        source_columns = std::move(updated);
    };

    /// The filters and expressions right above the read, up to the first other step, are the read's filters too: like the
    /// PREWHERE, they are left as written unless `rewrite_read_filters`. The steps from the first other step on are rewritten.
    bool skipping_read_filters = !rewrite_read_filters;

    /// Walk the steps above the scan; traverse row-preserving pass-throughs (liftUpFunctions may hoist a projection above a sort) and stop where the column set changes (aggregation, join).
    for (auto it = walk_begin; it != stack.rend(); ++it)
    {
        QueryPlan::Node * node = it->node;
        IQueryPlanStep * step = node->step.get();

        auto * filter_step = typeid_cast<FilterStep *>(step);
        auto * expression_step = typeid_cast<ExpressionStep *>(step);

        /// Only a filter directly above the scan can carry the virtual column; otherwise the whole text column is read.
        if (read_from_merge_tree_step && it == walk_begin && !filter_step)
            LOG_TRACE(
                getLogger("optimizeDirectReadFromTextIndex"),
                "Cannot use direct reading from text index. Reason: the parent of ReadFromMergeTree is a '{}' step, not a filter",
                step->getName());

        if (!filter_step && !expression_step)
        {
            skipping_read_filters = false;
            if (isRowScanPassThroughStep(step))
                continue;
            break;
        }

        if (skipping_read_filters)
        {
            update_source_columns(filter_step ? filter_step->getExpression() : expression_step->getExpression());
            continue;
        }

        if (read_from_merge_tree_step && filter_step && it == walk_begin)
        {
            ActionsDAG & filter_dag = filter_step->getExpression();
            const ActionsDAG::Node * result_filter_node = nullptr;
            if (!text_index_infos.empty())
            {
                bool direct_read_allowed = direct_read_from_text_index && !prewhere_optimized && !already_has_direct_read;
                result_filter_node = processAndOptimizeTextIndexDAG(
                    *read_from_merge_tree_step, filter_dag, text_index_infos, filter_step->getFilterColumnName(), direct_read_allowed);
            }

            /// Independent of a `PREWHERE` hint: the hint columns of `WHERE` are appended to it,
            /// skipping the ones the `PREWHERE` hint already reads (see `buildBloomSlicedHintDAG`).
            if (!bloom_sliced_index_read_infos.empty() && !already_has_direct_read)
            {
                const String & current_filter_column_name = result_filter_node ? result_filter_node->result_name : filter_step->getFilterColumnName();
                if (const auto * hinted_filter_node = processAndOptimizeBloomSlicedIndexFunctionsInWhere(
                        *read_from_merge_tree_step, filter_dag, bloom_sliced_index_read_infos, current_filter_column_name))
                    result_filter_node = hinted_filter_node;
            }

            update_source_columns(filter_dag);
            if (!result_filter_node)
                continue;

            bool removes_filter_column = filter_step->removesFilterColumn();
            auto new_filter_column_name = result_filter_node->result_name;
            auto new_filter_step = std::make_unique<FilterStep>(read_from_merge_tree_step->getOutputHeader(), filter_dag.clone(), new_filter_column_name, removes_filter_column);
            new_filter_step->setOptimizeConstantColumnsAfterFilter(filter_step->getOptimizeConstantColumnsAfterFilter());
            new_filter_step->setStepDescription(*step);
            node->step = std::move(new_filter_step);
            continue;
        }

        /// Inject-only rewrite: a merged postprocessor DAG reads only the indexed column, so inputs and output names are unchanged -- reuse the step's input header.
        if (text_index_infos.empty())
            break;

        ActionsDAG & dag = filter_step ? filter_step->getExpression() : expression_step->getExpression();
        bool is_rewritten = applyTextIndexInject(scan_context, dag, text_index_infos, source_columns);
        update_source_columns(dag);
        if (!is_rewritten)
            continue;

        const SharedHeader & input_header = step->getInputHeaders().front();
        QueryPlanStepPtr new_step;
        if (filter_step)
        {
            auto new_filter_step = std::make_unique<FilterStep>(input_header, dag.clone(), filter_step->getFilterColumnName(), filter_step->removesFilterColumn());
            new_filter_step->setOptimizeConstantColumnsAfterFilter(filter_step->getOptimizeConstantColumnsAfterFilter());
            new_step = std::move(new_filter_step);
        }
        else
            new_step = std::make_unique<ExpressionStep>(input_header, dag.clone());
        new_step->setStepDescription(*step);
        node->step = std::move(new_step);
    }
}

void applyTextIndexTransforms(
    ActionsDAG & dag, const StorageMetadataPtr & metadata_snapshot, const MergeTreeSettings & merge_tree_settings, const ContextPtr & context)
{
    if (!std::ranges::any_of(dag.getNodes(), [](const auto & node)
        {
            return node.type == ActionsDAG::ActionType::FUNCTION && node.function_base
                && TextIndexDAGReplacer::needTransformFunction(node.function_base->getName());
        }))
        return;

    TextIndexReadInfos text_index_infos;
    collectTextIndexInjectInfos(metadata_snapshot, merge_tree_settings, context, text_index_infos);
    if (text_index_infos.empty())
        return;

    Names output_names;
    for (const auto * output : dag.getOutputs())
        output_names.push_back(output->result_name);

    TextIndexDAGReplacer replacer(dag, text_index_infos, /*direct_read_from_text_index=*/ false);
    if (!replacer.replace(context, /*filter_column_name=*/ {}))
        return;

    /// `replace` gives a rewritten function output a new name.
    auto & outputs = dag.getOutputs();
    for (size_t i = 0; i < outputs.size(); ++i)
        if (outputs[i]->result_name != output_names[i])
            outputs[i] = &dag.addAlias(*outputs[i], output_names[i]);
}

}
