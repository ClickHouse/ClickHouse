#pragma once
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Core/SortDescription.h>

#include <optional>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/// Executes LIMIT. See LimitTransform.
class LimitStep : public ITransformingStep
{
public:
    LimitStep(
        const SharedHeader & input_header_,
        size_t limit_, size_t offset_,
        bool always_read_till_end_ = false, /// Read all data even if limit is reached. Needed for totals.
        bool with_ties_ = false, /// Limit with ties.
        const SortDescription & description_ = {});

    [[nodiscard]] String getName() const override { return "Limit"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] size_t getLimit() const { return limit; }
    [[nodiscard]] size_t getOffset() const { return offset; }

    /// Number of leading rows a source must produce for this `LIMIT` to be satisfiable,
    /// i.e. `limit + offset`. Empty when that sum does not fit in `UInt64`, so there is no
    /// representable bound to push down.
    [[nodiscard]] std::optional<size_t> getLimitWithOffset() const
    {
        if (limit > std::numeric_limits<UInt64>::max() - offset)
            return {};

        return limit + offset;
    }

    /// 0 means unlimited, as everywhere in the sorting code.
    [[nodiscard]] size_t getLimitForSorting() const { return getLimitWithOffset().value_or(0); }

    [[nodiscard]] bool withTies() const { return with_ties; }
    /// The columns `WITH TIES` compares rows by.
    [[nodiscard]] SortDescription getTiesDescription() const { return getNamedSortDescription(description, *input_headers.front()); }
    [[nodiscard]] const PositionalSortDescription & getPositionalTiesDescription() const { return description; }
    [[nodiscard]] bool alwaysReadTillEnd() const { return always_read_till_end; }

    void markAsShardLimit() { is_shard_limit = true; }

    void setDistributedTopKCandidateLimit(SortDescription sort_description)
    {
        distributed_top_k_candidate_sort_description = std::move(sort_description);
        markAsShardLimit();
    }

    [[nodiscard]] const std::optional<SortDescription> & getDistributedTopKCandidateSortDescription() const
    {
        return distributed_top_k_candidate_sort_description;
    }

    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    [[nodiscard]] bool hasCorrelatedExpressions() const override { return false; }

    /// Passes every column through, so it drops what its child drops and needs nothing more, except the
    /// columns `WITH TIES` compares rows by.
    [[nodiscard]] bool canRemoveUnusedColumns() const override { return true; }
    [[nodiscard]] UnneededInputPositions getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const override;
    RemoveUnusedColumnsResult removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs) override;

    [[nodiscard]] VectorWithMemoryTracking<ColumnsToSubcolumns> getNeededSubcolumns(const ColumnsToSubcolumns & needed) const override;

    /// A `Limit` at the replica-output boundary is a shard limit, so its output is replicated, not
    /// partitioned: every replica emits up to `limit` rows and ships all of them.
    [[nodiscard]] bool supportsDataflowStatisticsCollection() const override { return true; }

private:
    void updateOutputHeader() override;

    size_t limit;
    size_t offset;
    bool always_read_till_end;

    bool with_ties;
    /// The columns `WITH TIES` compares rows by, as positions in the input header.
    PositionalSortDescription description;
    bool is_shard_limit = false;
    std::optional<SortDescription> distributed_top_k_candidate_sort_description;
};

}
