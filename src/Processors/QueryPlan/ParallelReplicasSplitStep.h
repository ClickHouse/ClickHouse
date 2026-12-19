#pragma once

#include <Processors/QueryPlan/ITransformingStep.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/PreparedSets.h>

namespace DB
{

/// Marks the parallel replicas local/remote boundary in a query plan.
///
/// Inserted above the reading step and (later) pushed up the plan; everything below it becomes the
/// fragment that runs on the replicas. A dedicated phase replaces this step with a UNION of a local
/// read and a remote read of that fragment (see ClusterProxy::applyParallelReplicasSplit). It is a
/// transient marker: it never reaches pipeline generation in a parallel-replicas query. If a plan that
/// still contains it is executed directly, the step is a pass-through, so the query runs single-node.
class ParallelReplicasSplitStep final : public ITransformingStep
{
public:
    explicit ParallelReplicasSplitStep(SharedHeader input_header_)
        : ITransformingStep(input_header_, input_header_, {})
    {
    }

    [[nodiscard]] String getName() const override { return "ParallelReplicasSplit"; }

    /// Pass-through when executed directly (no split was applied). Out-of-line to anchor the vtable.
    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    /// The `IN` sets of the subqueries in the fragment whose `DelayedCreatingSetsStep`s were taken out of it, as that step cannot
    /// be cloned. They are built right above the step that replaces the marker, where the local replica uses them; the remote
    /// replicas build their own from the plans the fragment carries.
    void addSets(PreparedSets::Subqueries sets_, SizeLimits network_transfer_limits_, PreparedSetsCachePtr prepared_sets_cache_)
    {
        if (sets.empty())
        {
            network_transfer_limits = std::move(network_transfer_limits_);
            prepared_sets_cache = std::move(prepared_sets_cache_);
        }
        std::move(sets_.begin(), sets_.end(), std::back_inserter(sets));
    }

    /// Moves the sets of `other` to this marker, when the marker replaces `other` higher in the plan.
    void takeSetsOf(ParallelReplicasSplitStep & other)
    {
        addSets(std::move(other.sets), std::move(other.network_transfer_limits), std::move(other.prepared_sets_cache));
        other.sets.clear();
    }

    [[nodiscard]] const PreparedSets::Subqueries & getSets() const { return sets; }
    PreparedSets::Subqueries detachSets() { return std::move(sets); }
    [[nodiscard]] const SizeLimits & getNetworkTransferLimits() const { return network_transfer_limits; }
    [[nodiscard]] const PreparedSetsCachePtr & getPreparedSetsCache() const { return prepared_sets_cache; }

private:
    void updateOutputHeader() override { output_header = input_headers.front(); }

    PreparedSets::Subqueries sets;
    SizeLimits network_transfer_limits;
    PreparedSetsCachePtr prepared_sets_cache;
};

}
