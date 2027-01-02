#pragma once

#include <Interpreters/ActionsDAG.h>
#include <Parsers/IAST_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>

#include <expected>
#include <unordered_map>

namespace DB
{

struct HypotheticalProjection;

struct ProjectionDescription;
class MergeTreeDataSelectExecutor;

}

namespace DB::QueryPlanOptimizations
{

/// Common checks that projection can be used for this step.
std::expected<void, std::string> canUseProjectionForReadingStep(ReadFromMergeTree * reading);

/// A projection read beats the read of the base table with fewer marks, or with as many marks when the base table
/// reads none or `wins_tie` holds.
bool projectionBeatsParent(size_t projection_marks, size_t parent_marks, bool wins_tie);
/// The same with the marks of the projection that can be fractional, see `ProjectionCandidate::sum_cost`.
/// Equal costs within the rounding errors of their computation also count as a tie.
bool projectionBeatsParent(double projection_marks, size_t parent_marks, bool wins_tie);
/// Whether two costs of reads in marks, see `ProjectionCandidate::sum_cost`, are equal up to the rounding errors.
bool projectionCostsEqual(double lhs, double rhs);

struct ProjectionCandidate;

/// Whether an aggregate projection `candidate` wins a tie of its `sum_cost` with the `parent_marks` and `parent_rows`
/// that the read of the base table selects. Aggregated rows save the work of the aggregation, so they win a tie of the
/// marks. But a projection with a smaller `index_granularity` can tie by cost with many more marks than the base table,
/// and then it wins only by reading fewer rows: otherwise it saves nothing and pays for the extra granules.
bool aggregateProjectionWinsTie(const ProjectionCandidate & candidate, size_t parent_marks, size_t parent_rows);

/// The marks that `candidate` reads, for the descriptions of the decisions of the optimizer: `N marks`, and the cost
/// in marks of the granularity of the table when the projection has another `index_granularity`.
String describeMarksToRead(const ProjectionCandidate & candidate);

/// Keeps only the projection named `preferred_name` when it is in the list, otherwise leaves the list as is.
void filterProjectionCandidates(VectorWithMemoryTracking<const ProjectionDescription *> & projections, const String & preferred_name);

/// Records `reason` in `reject_reasons` for every projection of `projections` that is not in `kept`, keeping a reason that is already there.
void rejectProjections(
    UnorderedMapWithMemoryTracking<String, String> & reject_reasons,
    const VectorWithMemoryTracking<const ProjectionDescription *> & projections,
    const VectorWithMemoryTracking<const ProjectionDescription *> & kept,
    const String & reason);

/// Max blocks for sequential consistency reading from replicated table.
PartitionIdToMaxBlockPtr getMaxAddedBlocks(ReadFromMergeTree * reading);

/// Each conjunct of the projection's `WHERE` must match a conjunct of the query filter, including its types.
bool doesQueryFilterImplyProjectionWhere(
    const ActionsDAG::Node * query_filter_node,
    const ASTPtr & projection_where,
    const ASTPtr & projection_query_ast,
    const ContextPtr & context);

/// Remove conjuncts covered by the projection's `WHERE`, preserving the written order of the rest.
/// Returns `nullptr` if no filter remains. A new conjunction, if needed, belongs to `dag`.
const ActionsDAG::Node * buildResidualFilterNode(
    const ActionsDAG::Node * query_filter_node,
    const ASTPtr & projection_where,
    ActionsDAG & dag,
    const ContextPtr & context);

/// This is a common DAG which is a merge of DAGs from Filter and Expression steps chain.
/// Additionally, for all the Filter steps, we collect filter conditions into filter_nodes.
struct QueryDAG
{
    std::optional<ActionsDAG> dag;
    const ActionsDAG::Node * filter_node = nullptr;
    /// The combined value of `optimize_constant_columns_after_filter` of the collected filters,
    /// to be set on a `FilterStep` that replaces them.
    std::optional<bool> optimize_constant_columns_after_filter;
    /// The descriptions of the collected steps, combined as merging the steps combines them, for a step that replaces them.
    String description;

    bool build(QueryPlan::Node & node);

private:
    bool buildImpl(QueryPlan::Node & node, ActionsDAG::NodeRawConstPtrs & filter_nodes);
    void appendExpression(const ActionsDAG & expression);
    void appendDescription(const IQueryPlanStep & step);
};

struct ProjectionCandidate
{
    const ProjectionDescription * projection{};

    /// Estimated total marks to read (including parent and projection)
    size_t sum_marks = 0;

    /// The cost of the read to compare the candidates and the read of the base table by, in marks of the base table.
    /// A projection can have a smaller `index_granularity` than the table (`WITH SETTINGS`), and then each of its marks
    /// holds fewer rows than a mark of the table. So the marks of such a projection part are scaled by the larger of the
    /// ratio of the configured `index_granularity` of the projection to the one of the table and the ratio of the rows
    /// per mark that the projection part and its parent part actually hold, because granules can be limited by
    /// `index_granularity_bytes` rather than by the rows. The marks of a projection with a larger `index_granularity`
    /// are not scaled: fewer marks to read are cheaper anyway. Equals `sum_marks` when the granularities are the same.
    double sum_cost = 0;

    /// `selected_marks` scaled as in `sum_cost`.
    double selected_cost = 0;

    /// The costs of the parts of `merge_tree_projection_select_result_ptr->parts_with_ranges`, in the same order,
    /// that sum to `selected_cost`.
    VectorWithMemoryTracking<double> part_costs;

    /// Number of parts, marks, and ranges selected during projection read
    size_t selected_parts = 0;
    size_t selected_marks = 0;
    size_t selected_ranges = 0;
    size_t selected_rows = 0;

    /// Number of parent parts fully pruned by this projection
    size_t filtered_parts = 0;

    /// If applicable, pointing to projection stats for EXPLAIN projections = 1 introspection
    ReadFromMergeTree::ProjectionStat * stat = nullptr;

    /// Analysis result, separate for parts with and without projection.
    /// Analysis is done in order to estimate the number of marks we are going to read.
    /// For chosen projection, it is reused for reading step.
    ReadFromMergeTree::AnalysisResultPtr merge_tree_projection_select_result_ptr;

    /// Parent parts that need to be read due to missing this projection
    UnorderedSetWithMemoryTracking<const IMergeTreeDataPart *> parent_parts;
    /// Rows of the parent parts that need to be read due to missing this projection
    size_t parent_rows = 0;
};

struct UseProjectionsResult;

/// the candidate of the projection, or nullptr if the optimizer did not analyze it
template <typename Candidates>
const ProjectionCandidate * findCandidate(const Candidates & candidates, const ProjectionDescription * projection)
{
    for (const auto & candidate : candidates)
        if (candidate.projection == projection)
            return &candidate;
    return nullptr;
}

/// fills the outcome of the hypothetical projection from its candidate, or only the reject reason with no candidate
void recordHypotheticalOutcome(
    HypotheticalProjection & hypothetical, const UseProjectionsResult & result, const ProjectionCandidate * candidate, bool chosen);

/// Removes parts not in valid_parts from reading_select_result and updates related counters.
/// Returns the number of parts removed.
size_t filterPartsByProjection(
    ReadFromMergeTree::AnalysisResult & reading_select_result, const UnorderedSetWithMemoryTracking<const IMergeTreeDataPart *> & valid_parts);

/// This function fills ProjectionCandidate structure for specified projection.
/// It returns false if for some reason we cannot read from projection.
/// `parent_mutations_snapshot` is the snapshot of the parent read: a part with a pending
/// `RENAME COLUMN` / `DROP COLUMN` mutation is read from the parent part, not from its projection part.
/// `top_k_filter_info` is the TopK stamp of the read the projection would replace (if any), so
/// that the query condition cache consult inside the candidate analysis observes the same TopK
/// gating and key salting as the read itself.
/// `lazily_read_column_names` are the columns a lazy read reads from the projection parts the candidate serves, which
/// each of those parts must have as well as `required_column_names`; a part without them is read from its parent part.
bool analyzeProjectionCandidate(
    ProjectionCandidate & candidate,
    const MergeTreeDataSelectExecutor & reader,
    const MergeTreeData::MutationsSnapshotPtr & parent_mutations_snapshot,
    MergeTreeData::MutationsSnapshotPtr empty_mutations_snapshot,
    const Names & required_column_names,
    const StorageMetadataPtr & parent_metadata,
    ReadFromMergeTree::AnalysisResult & parent_reading_select_result,
    const SelectQueryInfo & projection_query_info,
    const std::optional<TopKFilterInfo> & top_k_filter_info,
    bool allow_query_condition_cache,
    bool allow_top_k_prewhere_query_condition_cache,
    const ContextPtr & context,
    const HypotheticalProjection * hypothetical_projection = nullptr,
    const Names & lazily_read_column_names = {});

/// Performs part-level filtering using projection to skip irrelevant data parts.
/// Also collects projections to build filters that will be applied during MergeTree reading for fine-grained row-level filtering.
void filterPartsAndCollectProjectionCandidates(
    ReadFromMergeTree & reading,
    const ProjectionDescription & projection,
    const MergeTreeDataSelectExecutor & reader,
    MergeTreeData::MutationsSnapshotPtr empty_mutations_snapshot,
    ReadFromMergeTree::AnalysisResult & parent_reading_select_result,
    const SelectQueryInfo & projection_query_info,
    const ActionsDAG::Node * filter_node,
    const ContextPtr & context);

/// When parallel replicas are enabled, projections are read directly on the initial replica if both projection and part streams are present.
void fallbackToLocalProjectionReading(const QueryPlanStepPtr & projection_reading);

}
