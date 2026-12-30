#include <algorithm>

#include <Columns/ColumnConst.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Field.h>
#include <Core/SortDescription.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/optimizePrewhere.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MergeTree/MergeTreeIndices.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}
}

namespace DB::QueryPlanOptimizations
{

/// Vector search queries have this form:
///     SELECT [...]
///     FROM tab, [...]
///     WHERE [...]      -- optional
///     ORDER BY distance_function(vec, reference_vec), [...]
///     LIMIT N
/// where
/// - distance_function is function 'L2Distance', 'cosineDistance', or 'dotProduct',
/// - vec is a column of tab (*),
/// - reference_vec is a literal of type Array(Float32 / Float64 / BFloat16 / (U)Int8 / (U)Int16 / (U)Int32 / (U)Int64)
///
/// This function extracts distance_function, reference_vec, and N from the query plan without rewriting it.
/// The extracted values are then passed to ReadFromMergeTree which can then use the vector similarity index
/// to speed up the search.
///
/// (*) Vector search only makes sense if a vector similarity index exists on vec. In the scope of this
///     function, we check that the table has a vector similarity index built on vec or an expression based
///     on vec. Other checks are left to query runtime, ReadFromMergeTree specifically.
size_t tryUseVectorSearchWithVectorIndexFirstPass(QueryPlan::Node * parent_node, QueryPlan::Nodes & /*nodes*/, const Optimization::ExtraSettings & settings)
{
    QueryPlan::Node * node = parent_node;

    /// In the first pass, we do not modify the plan
    constexpr size_t no_layers_updated = 0;

    bool additional_filters_present = false; /// WHERE or PREWHERE

    /// Expect this query plan:
    /// LimitStep
    ///    ^
    ///    |
    /// SortingStep
    ///    ^
    ///    |
    /// ExpressionStep
    ///    ^
    ///    |
    /// (optional: FilterStep)
    ///    ^
    ///    |
    /// ReadFromMergeTree

    auto * limit_step = typeid_cast<LimitStep *>(node->step.get());
    if (!limit_step)
        return no_layers_updated;

    if (node->children.size() != 1)
        return no_layers_updated;
    node = node->children.front();
    auto * sorting_step = typeid_cast<SortingStep *>(node->step.get());
    if (!sorting_step)
        return no_layers_updated;

    if (node->children.size() != 1)
        return no_layers_updated;
    node = node->children.front();
    auto * expression_step = typeid_cast<ExpressionStep *>(node->step.get());
    if (!expression_step)
        return no_layers_updated;

    /// A row-changing action (e.g. `arrayJoin`) below the sort expands or drops rows before the sort and the
    /// limit. Vector search shortlists a few base rows and feeds only those to this `ExpressionStep`, so the
    /// rows a later base row would have contributed are never produced and the query returns fewer rows than
    /// the `LIMIT` - e.g. the nearest base rows hold empty arrays, `arrayJoin` drops them, and the result is
    /// empty. This mirrors the `hasArrayJoin` guard in `optimizeTopK`. See #82279.
    if (expression_step->getExpression().hasArrayJoin() || hasRowDependentFunctions(expression_step->getExpression()))
        return no_layers_updated;

    if (node->children.size() != 1)
        return no_layers_updated;
    node = node->children.front();
    auto * read_from_mergetree_step = typeid_cast<ReadFromMergeTree *>(node->step.get());
    FilterStep * filter_step = nullptr;
    if (!read_from_mergetree_step)
    {
        /// Do we have a FilterStep on top of ReadFromMergeTree?
        filter_step = typeid_cast<FilterStep *>(node->step.get());
        if (!filter_step)
            return no_layers_updated;
        /// Same reasoning as above: `arrayJoin` inside a `FilterStep` below the sort changes the number of rows
        /// before the sort and the limit, but vector search prunes rows before it.
        if (filter_step->getExpression().hasArrayJoin() || hasRowDependentFunctions(filter_step->getExpression()))
            return no_layers_updated;
        if (node->children.size() != 1)
            return no_layers_updated;
        node = node->children.front();
        read_from_mergetree_step = typeid_cast<ReadFromMergeTree *>(node->step.get());
        if (!read_from_mergetree_step)
            return no_layers_updated;
        additional_filters_present = true;
    }

    if (const auto & prewhere_info = read_from_mergetree_step->getPrewhereInfo())
        additional_filters_present = true;

    /// A row-level policy filter is reader-side as well: it restricts the set of rows just like a `WHERE` or a
    /// `PREWHERE`, so it must participate in `additional_filters_present`. Otherwise a query filtered only by a
    /// policy is treated as unfiltered: the `vector_search_filter_strategy = 'prefilter'` bailout below is
    /// skipped, so an explicit request for exact search is ignored, and `MergeTreeIndexConditionVectorSimilarity`
    /// fetches only `LIMIT` neighbours without the `vector_search_index_fetch_multiplier` compensation, which the
    /// policy can then discard.
    if (read_from_mergetree_step->getRowLevelFilter())
        additional_filters_present = true;

    /// `SAMPLE` restricts the set of rows as well: Bernoulli sampling (a table without a `SAMPLE BY` key) drops rows
    /// inside the reader, and a sampling key adds a filter on the sampling expression. Both run after the vector index
    /// shortlisted its candidates, so they can discard every shortlisted row. Treat sampling as an additional filter:
    /// with `vector_search_filter_strategy = 'prefilter'` the exact search below is used, and otherwise the index
    /// fetches more candidates to compensate.
    if (read_from_mergetree_step->isQueryWithSampling())
        additional_filters_present = true;

    /// The index must not skip the rows that a stateful function sees before the sort.
    if (hasRowDependentFilters(*read_from_mergetree_step))
        return no_layers_updated;

    if (additional_filters_present && settings.vector_search_filter_strategy == VectorSearchFilterStrategy::PREFILTER)
        return no_layers_updated; /// user explicitly wanted exact (brute-force) vector search

    /// Extract N
    size_t n = limit_step->getLimitForSorting();

    /// LIMIT ... WITH TIES can return more rows than n. The vector search optimization
    /// bounds the ANN search to exactly n candidates, so rows tied with the n-th row
    /// are never retrieved. Skip the optimization and fall back to brute force.
    if (limit_step->withTies())
        return no_layers_updated;

    /// Check that the LIMIT specified by the user isn't too big - otherwise the cost of vector search outweighs the benefit.
    if (n > settings.max_limit_for_vector_search_queries)
        return no_layers_updated;

    /// Not 100% sure but other sort types are likely not what we want
    SortingStep::Type sorting_step_type = sorting_step->getType();
    if (sorting_step_type != SortingStep::Type::Full)
        return no_layers_updated;

    /// Read ORDER BY clause
    const auto & sort_description = sorting_step->getSortDescription();
    if (sort_description.size() > 1)
        return no_layers_updated;
    const String & sort_column = sort_description.front().column_name;

    /// The ActionDAG of the ExpressionStep underneath SortingStep may have arbitrary output nodes (e.g. stuff
    /// in the SELECT clause). Find the output node which corresponds to the first ORDER BY clause.
    const ActionsDAG::Node * sort_column_node = expression_step->getExpression().tryFindInOutputs(sort_column);
    if (sort_column_node == nullptr || sort_column_node->type != ActionsDAG::ActionType::FUNCTION)
        return no_layers_updated;

    /// Extract distance_function
    const String & function_name = sort_column_node->function_base->getName();
    String distance_function;
    if (function_name == "L2Distance" || function_name == "cosineDistance" || function_name == "dotProduct")
        distance_function = function_name;
    else
        return no_layers_updated;

    /// Validate sort direction:
    /// - L2Distance and cosineDistance require ascending sort order (smaller means more similar)
    /// - dotProduct requires descending sort order (larger means more similar)
    const int sort_direction = sort_description.front().direction;
    if ((distance_function == "L2Distance" || distance_function == "cosineDistance") && sort_direction != 1)
        return no_layers_updated;
    if (distance_function == "dotProduct" && sort_direction != -1)
        return no_layers_updated;

    /// Extract stuff from the ORDER BY clause. It is expected to look like this: ORDER BY cosineDistance(vec1, [1.0, 2.0 ...])
    /// - The search column is 'vec1'.
    /// - The reference vector is [1.0, 2.0, ...].
    const ActionsDAG::NodeRawConstPtrs & sort_column_node_children = sort_column_node->children;
    VectorWithMemoryTracking<Float64> reference_vector;
    String search_column;

    for (const auto * child : sort_column_node_children)
    {
        if (child->type == ActionsDAG::ActionType::ALIAS) /// the analyzer
        {
            const auto * search_column_node = child->children.at(0);
            if (search_column_node->type == ActionsDAG::ActionType::INPUT)
                search_column = search_column_node->result_name;
        }
        else if (child->type == ActionsDAG::ActionType::INPUT) /// old analyzer
        {
            search_column = child->result_name;
        }
        else if (child->type == ActionsDAG::ActionType::COLUMN)
        {
            /// Is it an Array(Float32), Array(Float64), Array(BFloat16), Array((U)Int8/16/32/64) column?
            const DataTypePtr & data_type = child->result_type;
            const auto * data_type_array = typeid_cast<const DataTypeArray *>(data_type.get());
            if (data_type_array == nullptr)
                continue;
            WhichDataType which_data_type_array_nested(data_type_array->getNestedType());
            if (!which_data_type_array_nested.isFloat() && !which_data_type_array_nested.isNativeInteger())
                continue;

            /// Read value from column
            Field field = child->column->getField();
            Field::Types::Which field_type = field.getType();
            if (field_type != Field::Types::Array)
                continue;
            Array field_array = field.safeGet<Array>();
            for (const auto & field_array_value : field_array)
            {
                Field::Types::Which field_array_value_type = field_array_value.getType();
                if (field_array_value_type != Field::Types::Float64 && field_array_value_type != Field::Types::UInt64
                    && field_array_value_type != Field::Types::Int64)
                    return no_layers_updated;
                Float64 float64 = applyVisitor(FieldVisitorConvertToNumber<Float64>(), field_array_value);
                reference_vector.push_back(float64);
            }
        }
    }

    if (search_column.empty() || reference_vector.empty())
        return no_layers_updated;

    /// Check if a vector similarity index exists on top of the search column.
    /// Multi-column indexes cannot be used
    const auto & indexes = read_from_mergetree_step->getStorageMetadata()->getSecondaryIndices();
    auto has_vector_similarity_index_on = [&indexes](const String & column_name)
    {
        for (const auto & index : indexes)
        {
            if (index.type != "vector_similarity")
                continue;

            chassert(index.expression);
            auto required_columns = index.expression->getRequiredColumns();
            if (required_columns.size() == 1 && required_columns[0] == column_name)
                return true;
        }
        return false;
    };

    /// Resolve the name extracted from `ORDER BY` to the exact storage column. The name is either already a storage
    /// column - including a genuinely dotted one, such as a `Nested` component `n.vec` or even `n.values.id` - or it
    /// carries the table qualifier which the analyzer prepends (`__table1.vec`). Peel the leading component only when it
    /// is a proven qualifier, i.e. when the full name is not a column of this table while the remainder is. Peeling
    /// based on the index lookup alone would turn `n.values.id` into `values.id` and, if such a column happens to be
    /// indexed, rank candidates by a different vector column instead of falling back to an exact scan.
    const ColumnsDescription & storage_columns = read_from_mergetree_step->getStorageMetadata()->getColumns();
    auto is_storage_column = [&storage_columns](const String & column_name)
    {
        return storage_columns.hasColumnOrSubcolumn(GetColumnsOptions::All, column_name);
    };

    if (!is_storage_column(search_column) && search_column.contains('.'))
    {
        const String unqualified = search_column.substr(search_column.find('.') + 1);
        if (is_storage_column(unqualified))
            search_column = unqualified;
    }

    if (!has_vector_similarity_index_on(search_column))
        return no_layers_updated;

    if (storage_columns.has("_distance"))
        return no_layers_updated;

    /// The `_distance` column is an internal virtual column populated by the vector search optimization.
    /// It must not be referenced directly in queries.
    if (read_from_mergetree_step->isVectorColumnReplaced())
        throw Exception(ErrorCodes::ILLEGAL_COLUMN,
            "The `_distance` column is an internal virtual column of vector search and cannot be referenced directly in queries. "
            "Use the distance function (e.g. `L2Distance`, `cosineDistance`) in ORDER BY instead");

    if (n == 0)
        return no_layers_updated;

    /// All set for 2nd pass
    auto vector_search_parameters = std::make_optional<VectorSearchParameters>(search_column, distance_function, n, reference_vector, additional_filters_present, true);
    read_from_mergetree_step->setVectorSearchParameters(std::move(vector_search_parameters));

    return no_layers_updated;
}

bool optimizeVectorSearchWithVectorIndexSecondPass(QueryPlan::Node & /*root*/, Stack & stack, QueryPlan::Nodes & /*nodes*/, const Optimization::ExtraSettings & settings)
{
    /// QueryPlan::Node * node = parent_node;

    /// Expect this query plan:
    /// LimitStep
    ///    ^
    ///    |
    /// SortingStep
    ///    ^
    ///    |
    /// ExpressionStep
    ///    ^
    ///    |
    /// (FilterStep, optional) Or (ExpressionStep, if prewhere optimization)
    ///    ^
    ///    |
    /// ReadFromMergeTree
    ///
    const auto & frame = stack.back();

    if (frame.node->children.size() != 1)
        return false;

    QueryPlan::Node * node = frame.node;

    auto * limit_step = typeid_cast<LimitStep *>(node->step.get());
    if (!limit_step)
        return false;

    if (node->children.size() != 1)
        return false;
    node = node->children.front();
    auto * sorting_step = typeid_cast<SortingStep *>(node->step.get());
    if (!sorting_step)
        return false;

    if (node->children.size() != 1)
        return false;
    node = node->children.front();
    auto * expression_step = typeid_cast<ExpressionStep *>(node->step.get());
    if (!expression_step)
        return false;

    if (node->children.size() != 1)
        return false;

    auto * expression_node = node;
    node = node->children.front();

    auto * read_from_mergetree_step = typeid_cast<ReadFromMergeTree *>(node->step.get());

    FilterStep * filter_step = nullptr;
    ExpressionStep * prewhere_expression_step = nullptr;
    QueryPlan::Node * filter_or_prewhere_node = nullptr;
    if (!read_from_mergetree_step)
    {
        /// Do we have a FilterStep Or ExpressionStep (PREWHERE) on top of ReadFromMergeTree?
        filter_step = typeid_cast<FilterStep *>(node->step.get());
        prewhere_expression_step = typeid_cast<ExpressionStep *>(node->step.get());
        if (!filter_step && !prewhere_expression_step)
            return false;

        if (node->children.size() != 1)
            return false;

        filter_or_prewhere_node = node;
        node = node->children.front();

        read_from_mergetree_step = typeid_cast<ReadFromMergeTree *>(node->step.get());
        if (!read_from_mergetree_step)
            return false;
    }

    /// Check if first pass has indicated vector index usage
    auto vector_search_parameters = read_from_mergetree_step->getVectorSearchParameters();
    if (!vector_search_parameters.has_value())
        return false;

    /// The `_distance` column is an internal virtual column populated by the vector search optimization.
    /// It must not be referenced directly in queries.
    if (read_from_mergetree_step->isVectorColumnReplaced())
        throw Exception(ErrorCodes::ILLEGAL_COLUMN,
            "The `_distance` column is an internal virtual column of vector search and cannot be referenced directly in queries. "
            "Use the distance function (e.g. `L2Distance`, `cosineDistance`) in ORDER BY instead");

    /// The optimization is only possible if the index-analyis and query execution
    /// are both executed on the same node.
    if (read_from_mergetree_step->isParallelReadingFromReplicas())
        return false;

    /// If there is an explicit PREWHERE, we disable the optimization. The PREWHERE optimization
    /// is slightly at odds with vector search optimizations. There are two optimizations in vector
    /// search -
    /// 1. Lookup the vector index and shortlist a handful of granules containing neighbours.
    /// 2. Apply the candidate-row filter from the vector index before distance
    ///    computation for rescoring queries, or use `_distance` from the index
    ///    for non-rescoring queries.
    /// Thus, explicit or implicit PREWHERE after above two optimizations does not bring additional benefit. Also,
    /// the PREWHERE filter implementation conflicts with the vector-search candidate-row filter. If explicit PREWHERE
    /// is requested, we turn the vector-search optimization off. If there is a WHERE clause and even with
    /// optimize_move_to_prewhere = 1, we retain vector-search optimization and disable the implicit PREWHERE
    /// optimization. (check optimizePrewhere.cpp)
    if (read_from_mergetree_step->getPrewhereInfo() || read_from_mergetree_step->getDeferredPrewhereInfo())
        return false;

    /// Not 100% sure but other sort types are likely not what we want
    SortingStep::Type sorting_step_type = sorting_step->getType();
    if (sorting_step_type != SortingStep::Type::Full)
        return false;

    /// Read ORDER BY clause
    const auto & sort_description = sorting_step->getSortDescription();
    if (sort_description.size() > 1)
        return false;
    const String & sort_column = sort_description.front().column_name;

    /// The Usearch index calculates and returns (at index granule level) the row ID(s) + corresponding distances for the top-N most similar
    /// matches to the given reference vector. This creates a mismatch to the granule-based interface of skip indexes in ClickHouse.
    /// To bridge this gap, MergeTreeVectorSimilarityIndex historically extrapolated the result from USearch to granule level. This caused
    /// vector search queries to slow down as ClickHouse subsequently loaded the returned granules from disk and applied the distance
    /// function to _all_ contained rows (e.g. 8191 out of 8192 rows). This is maximally silly but we decided to give this mode the fancy
    /// name "rescoring mode" and turn a weakness into a strength (in terms of feature completeness).
    ///
    /// A more natural way (called "optimized plan" below) goes like this: We rewrite the query plan and
    /// - remove the vector_column from the read list in ReadFromMergeTreeStep,
    /// - remove the L2Distance(...) function OUTPUT node from the expressions ActionsDAG,
    /// - adds back the L2Distance(...) as ALIAS to a "_distance" INPUT node.
    /// "_distance" node is a virtual column.
    /// The row IDs + distances returned from Usearch are bundled as RangesInDataPartHints and reach the MergeTreeRangeReader.
    /// MergeTreeRangeReader::executeActionsForReadHints() is the key - it creates and populates a filter that is True only for the exact
    /// row IDs/part offsets returned by vector search and the routine populates a virtual column named _distance for distance corresponding
    /// to the exact Row ID. The filter is then applied on the columns in the read list.

    const ActionsDAG & expression = expression_step->getExpression();

    bool optimize_plan = !settings.vector_search_with_rescoring;
    /// FINAL may add PK-overlapping ranges after vector index analysis. In that case,
    /// vector row hints only describe the original candidates and must not filter
    /// rows added for the final merge.
    bool apply_row_filter_for_rescoring = settings.vector_search_with_rescoring && !read_from_mergetree_step->isQueryWithFinal();
    if (optimize_plan)
    {
        auto search_column = vector_search_parameters.value().column;
        /// The name of the search column extracted from the `ORDER BY` clause is sometimes the plain column name
        /// (the qualifier is stripped when the distance function reads an `INPUT` node directly), while the nodes of
        /// the DAGs checked below keep the qualified name, e.g. `__table1.vec`. Recover the exact name among the
        /// DAG inputs from the distance function's argument and match both forms exactly - a suffix match would
        /// conflate an unrelated dotted column such as `n.vec` with a search column `vec`.
        String search_column_input_name = search_column;
        if (const auto * sort_output_node = expression.tryFindInOutputs(sort_column))
        {
            for (const auto * child : sort_output_node->children)
            {
                const auto * maybe_input = child;
                if (maybe_input->type == ActionsDAG::ActionType::ALIAS)
                    maybe_input = maybe_input->children.at(0);
                if (maybe_input->type == ActionsDAG::ActionType::INPUT)
                    search_column_input_name = maybe_input->result_name;
            }
        }
        auto is_search_column = [&search_column, &search_column_input_name](const String & name)
        {
            return name == search_column || name == search_column_input_name;
        };

        /// Remove the distance-sort output from a copy of the projection DAG before checking
        /// inputs. Apart from the distance expression itself, every remaining dependency must
        /// be satisfiable from the reader header after the rewrite. In particular, a projection
        /// such as `length(vec)` needs the physical vector column even though `vec` is not an
        /// output node of the DAG.
        auto pruned_projection_expression = expression.clone();
        pruned_projection_expression.removeFromOutputs(sort_column);
        pruned_projection_expression.removeUnusedActions();

        for (const auto * input : pruned_projection_expression.getInputs())
        {
            if (is_search_column(input->result_name))
            {
                optimize_plan = false;
                break;
            }
        }

        /// If the row policy reads the vector column (rare situation), skip the optimization as well. The policy
        /// filter runs inside the reader on the read columns, and `replaceVectorColumnWithDistanceColumn` would
        /// remove the physical vector column from the read list, leaving the policy without its input.
        /// With FINAL, `deferFiltersAfterFinalIfNeeded` additionally carries the policy in the deferred filter,
        /// which is applied after the merge on the read columns all the same. It copies the filter and clears
        /// `query_info.row_level_filter` only when the pipeline is built, i.e. past every query plan
        /// optimization, so today either carrier alone would do - both are checked so that the guard does not
        /// depend on that ordering.
        if (optimize_plan)
        {
            for (const auto & row_level_filter :
                 {read_from_mergetree_step->getRowLevelFilter(), read_from_mergetree_step->getDeferredRowLevelFilter()})
            {
                if (!row_level_filter)
                    continue;

                /// The analyzer keeps pass-through table columns among the policy DAG outputs.
                /// Keep only the actual predicate before checking its dependencies: otherwise the
                /// vector column used only by the distance sort looks like a policy input.
                auto pruned_row_level_filter = row_level_filter->actions.clone();
                pruned_row_level_filter.getOutputs() = {
                    &pruned_row_level_filter.findInOutputs(row_level_filter->column_name)};
                pruned_row_level_filter.removeUnusedActions();

                for (const auto * input : pruned_row_level_filter.getInputs())
                {
                    if (is_search_column(input->result_name))
                    {
                        optimize_plan = false;
                        break;
                    }
                }

                if (!optimize_plan)
                    break;
            }
        }

        /// If the filter (or intermediate expression) step below the sort itself reads the vector column - e.g.
        /// a plain `WHERE length(vec) > 0` that was not moved to `PREWHERE` - skip the optimization as well.
        /// The step is rebuilt below on top of the reader header without the physical vector column, so a
        /// predicate that reads it would be left without its input and the query would fail with
        /// `NOT_FOUND_COLUMN_IN_BLOCK`. Detect it by pruning a copy of the step's DAG the same way the rebuild
        /// does and checking whether the vector column survives among the required inputs.
        /// The read step builds its new header from names, so the names must connect the steps above it to their inputs.
        if (optimize_plan
            && !(expression_step->readsByNames()
                && (!filter_step || filter_step->readsByNames())
                && (!prewhere_expression_step || prewhere_expression_step->readsByNames())))
            optimize_plan = false;

        std::optional<ActionsDAG> pruned_filter_expression;
        if (optimize_plan && filter_or_prewhere_node)
        {
            const ActionsDAG & filter_expression
                = prewhere_expression_step ? prewhere_expression_step->getExpression() : filter_step->getExpression();
            pruned_filter_expression = filter_expression.clone();

            String output_result_to_delete;
            for (const auto * output_node : pruned_filter_expression->getOutputs())
            {
                if (output_node->type == ActionsDAG::ActionType::ALIAS && output_node->children.at(0)->result_name == search_column)
                {
                    output_result_to_delete = output_node->result_name;
                    break;
                }
            }
            if (output_result_to_delete.empty())
                output_result_to_delete = search_column; /// old analyzer
            pruned_filter_expression->removeUnusedResult(output_result_to_delete);
            pruned_filter_expression->removeUnusedActions();

            for (const auto * input : pruned_filter_expression->getInputs())
            {
                if (is_search_column(input->result_name))
                {
                    optimize_plan = false;
                    break;
                }
            }
        }

        if (optimize_plan)
        {
            auto analyzed_result = read_from_mergetree_step->getAnalyzedResult();
            analyzed_result = analyzed_result ? analyzed_result : read_from_mergetree_step->selectRangesToRead();

            /// Only if full parts were candidates and vector index was used to fetch
            /// distances, we can proceed with the optimization.
            for (const auto & part_with_ranges : analyzed_result->parts_with_ranges)
            {
                if (!part_with_ranges.ranges.empty())
                {
                    if (!part_with_ranges.read_hints.vector_search_results.has_value() ||
                        !part_with_ranges.read_hints.vector_search_results.value().distances.has_value())
                    {
                        optimize_plan = false;
                        break;
                    }
                }
            }
        }

        /// Nothing below declines, so the step gives its expression to the step that replaces it.
        auto rewritten_actions = expression_step->takeExpression();

        if (optimize_plan)
        {
            auto & rewritten_expression = rewritten_actions.dag;

            /// Remove the physical vector column from ReadFromMergeTreeStep, add virtual "_distance" column
            read_from_mergetree_step->replaceVectorColumnWithDistanceColumn(search_column);

            /// Bug #85514: cosineDistance/L2Distance can have return types Float64 or Float32, depending on the
            /// input types but the "_distance" column is always of type Float32. Add a CAST if needed.
            ///
            /// The sort column node will be removed first from the DAG, hence remember the datatype of final result
            const ActionsDAG::Node * sort_column_node = rewritten_expression.tryFindInOutputs(sort_column); /// "cosine/L2Distance(..., ...)"
            const auto result_type = sort_column_node->result_type;

            /// Remember the position of the sort column among the outputs: the rewritten node must be
            /// reinserted at the same position, because parent steps (e.g. a Limit above the Sorting, or
            /// exchange steps in a distributed plan) were created with this output order and their headers
            /// are not updated by this optimization. Appending it at the end would swap the header column
            /// order and `makeDistributedPlan` would fail to rebuild the plan fragments with a logical error.
            const auto & outputs = rewritten_expression.getOutputs();
            const size_t sort_column_pos = std::find(outputs.begin(), outputs.end(), sort_column_node) - outputs.begin();

            /// Now replace the "cosineDistance(vec, [1.0, 2.0...])" node in the DAG by the "_distance" node
            rewritten_expression.removeFromOutputs(sort_column); /// Removes the OUTPUT cosineDistance(...) FUNCTION Node
            rewritten_expression.removeUnusedActions(); /// Removes the vector column INPUT node (it is no longer needed)
            const auto * distance_node = &rewritten_expression.addInput("_distance",make_intrusive<DataTypeFloat32>());

            const String & distance_function = vector_search_parameters->distance_function;
            if (distance_function == "L2Distance") /// usearch returns L2 squared distance to save repeated sqrt computations.
            {
                auto sqrt_function = FunctionFactory::instance().get("sqrt", read_from_mergetree_step->getContext());
                distance_node = &rewritten_expression.addFunction(sqrt_function, {distance_node}, {});
            }
            else if (distance_function == "dotProduct") /// usearch returns `1 - dotProduct`.
            {
                auto float64_type = make_intrusive<DataTypeFloat64>();
                const auto & one_node = rewritten_expression.addColumn(float64_type->createColumnConst(1, Field(1.0)), float64_type, "1.");
                auto minus_function = FunctionFactory::instance().get("minus", read_from_mergetree_step->getContext());
                distance_node = &rewritten_expression.addFunction(minus_function, {&one_node, distance_node}, {});
            }

            if (!distance_node->result_type->equals(*result_type))
                distance_node = &rewritten_expression.addCast(*distance_node, result_type, "_CAST_distance", nullptr);

            const auto * new_output = &rewritten_expression.addAlias(*distance_node, sort_column);
            rewritten_expression.getOutputs().insert(rewritten_expression.getOutputs().begin() + sort_column_pos, new_output);

            /// Need to do same removal of the vector column from the Filter step. The removal has already been
            /// done on `pruned_filter_expression` above (where it also served as the bailout check).
            if (filter_or_prewhere_node)
            {
                /// Update the node with new Step
                QueryPlanStepPtr new_step;
                if (prewhere_expression_step)
                    new_step = std::make_unique<ExpressionStep>(read_from_mergetree_step->getOutputHeader(), std::move(*pruned_filter_expression));
                else
                {
                    auto new_filter_step = std::make_unique<FilterStep>(read_from_mergetree_step->getOutputHeader(), std::move(*pruned_filter_expression), filter_step->getFilterColumnName(), filter_step->removesFilterColumn());
                    new_filter_step->setOptimizeConstantColumnsAfterFilter(filter_step->getOptimizeConstantColumnsAfterFilter());
                    new_step = std::move(new_filter_step);
                }
                new_step->setStepDescription(*filter_or_prewhere_node->step);
                filter_or_prewhere_node->step = std::move(new_step);
            }
        }

        /// Update the node with new Step
        const auto & new_input_header
            = filter_or_prewhere_node ? filter_or_prewhere_node->step.get()->getOutputHeader() : read_from_mergetree_step->getOutputHeader();
        if (optimize_plan)
            rewritten_actions = BoundActions::bindByNames(std::move(rewritten_actions.dag), *new_input_header);
        auto new_step = std::make_unique<ExpressionStep>(new_input_header, std::move(rewritten_actions));
        new_step->setStepDescription(*expression_node->step);
        expression_node->step = std::move(new_step);

        /// The SortingStep's input header must reflect the new ExpressionStep output header
        /// (which now has _distance consumed and L2Distance(...) produced via ALIAS).
        sorting_step->updateInputHeader(expression_node->step->getOutputHeader());
    }

    if (apply_row_filter_for_rescoring)
    {
        auto analyzed_result = read_from_mergetree_step->getAnalyzedResult();
        analyzed_result = analyzed_result ? analyzed_result : read_from_mergetree_step->selectRangesToRead();

        bool can_apply_row_filter = analyzed_result != nullptr;
        if (can_apply_row_filter)
        {
            for (const auto & part_with_ranges : analyzed_result->parts_with_ranges)
            {
                if (!part_with_ranges.ranges.empty() && !part_with_ranges.read_hints.vector_search_results.has_value())
                {
                    can_apply_row_filter = false;
                    break;
                }
            }
        }

        if (can_apply_row_filter)
        {
            for (auto & part_with_ranges : analyzed_result->parts_with_ranges)
            {
                if (!part_with_ranges.ranges.empty())
                    part_with_ranges.read_hints.use_vector_search_result_filter = true;
            }
        }
        else
        {
            apply_row_filter_for_rescoring = false;
        }
    }

    const bool vector_optimization_applied = optimize_plan || apply_row_filter_for_rescoring;

    /// Both vector-search optimizations narrow each granule to the candidate rows returned by the
    /// vector index before the WHERE/PREWHERE filter runs. The query condition cache key encodes
    /// only the filter predicate, so a granule whose candidates all fail the filter would be
    /// recorded as "the predicate matches nothing" and a later ordinary query with the same
    /// predicate would skip it and lose rows. Same reasoning as the SAMPLE exclusion in
    /// ReadFromMergeTree::initializePipeline. Reading and index analysis are already excluded for
    /// vector search (MergeTreeDataSelectExecutor::filterPartsByQueryConditionCache and
    /// ReadFromMergeTree::selectRangesToRead); this covers the remaining write paths.
    if (vector_optimization_applied)
        read_from_mergetree_step->disableQueryConditionCache();

    if (!vector_optimization_applied && settings.optimize_prewhere && filter_step)
        optimizePrewhere(*filter_or_prewhere_node, settings.remove_unused_columns, false);

    return vector_optimization_applied;
}

}
