#pragma once

#include <Interpreters/ActionsDAG.h>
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
class MaterializedColumnDependencies;

}

namespace DB::QueryPlanOptimizations
{

/// Common checks that projection can be used for this step.
std::expected<void, std::string> canUseProjectionForReadingStep(ReadFromMergeTree * reading);

/// The same checks as `canUseProjectionForReadingStep`, except for the data changes applied on the fly
/// (patch parts and data mutations, see `hasDataChangesOnFly`). Use it only for projections that are
/// used to filter the parent read, not to supply data instead of it.
std::expected<void, std::string> canUseProjectionForReadingStepIgnoringDataChangesOnFly(ReadFromMergeTree * reading);

/// Whether reads of some parts apply patch parts (lightweight updates and deletes) or data mutations on the fly.
/// They change the values the read of a parent part returns, but not its projection parts.
bool hasDataChangesOnFly(const ReadFromMergeTree & reading);

/// The columns that patch parts and data mutations change on the fly, per parent part.
/// The alter conversions of a part are built once and shared by all projections of the query.
class ColumnsChangedOnFlyByPart
{
public:
    explicit ColumnsChangedOnFlyByPart(const ReadFromMergeTree & reading_);
    ~ColumnsChangedOnFlyByPart();

    /// Whether the patch parts or mutations of `part` make its projection part unsafe for filtering.
    /// The projection part keeps the old values, so it is unsafe when a change touches a column the
    /// projection uses (or a column computed from one), or may restore a deleted row.
    /// A plain delete is safe: the projection only returns extra rows, which the read drops.
    bool changesProjectionColumns(const MergeTreeData::DataPartPtr & part, const ProjectionDescription & projection);

private:
    const ReadFromMergeTree & reading;
    const bool has_data_changes;
    UnorderedMapWithMemoryTracking<const IMergeTreeDataPart *, NameSet> changed_columns_by_part;
    /// Built on the first part with data changes.
    std::unique_ptr<MaterializedColumnDependencies> materialized_column_dependencies;
};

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

/// Whether `node` of a query filter is the constant that the literal `literal` of a projection `WHERE` gives.
bool isConstantOfLiteral(const ActionsDAG::Node & node, const Field & literal);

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
/// A part whose patch parts or data mutations change a column the filter by the projection depends on
/// (see `ColumnsChangedOnFlyByPart`) is read from the parent part without filtering by the projection.
void filterPartsAndCollectProjectionCandidates(
    ReadFromMergeTree & reading,
    const ProjectionDescription & projection,
    const MergeTreeDataSelectExecutor & reader,
    ColumnsChangedOnFlyByPart & columns_changed_on_fly,
    MergeTreeData::MutationsSnapshotPtr empty_mutations_snapshot,
    ReadFromMergeTree::AnalysisResult & parent_reading_select_result,
    const SelectQueryInfo & projection_query_info,
    const ActionsDAG::Node * filter_node,
    const ContextPtr & context);

/// When parallel replicas are enabled, projections are read directly on the initial replica if both projection and part streams are present.
void fallbackToLocalProjectionReading(const QueryPlanStepPtr & projection_reading);

}
