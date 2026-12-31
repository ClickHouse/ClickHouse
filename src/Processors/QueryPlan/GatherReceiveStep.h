#pragma once

#include <Processors/QueryPlan/ISourceStep.h>

namespace DB
{

/// Receive part of GatherExchangeStep
class GatherReceiveStep : public ISourceStep
{
public:
    GatherReceiveStep(SharedHeader header_, const String & exchange_id_, size_t num_buckets_,
                      std::optional<SortDescription> maintain_sort_description_ = std::nullopt)
        : ISourceStep(std::move(header_))
        , exchange_id(exchange_id_)
        , num_buckets(num_buckets_)
        , maintain_sort_description(std::move(maintain_sort_description_))
    {
        /// The exchange name in `EXPLAIN`, to join the step with the exchanges of the query fragments.
        setStepDescription(exchange_id, exchange_id.size());
    }

    [[nodiscard]] String getName() const override { return "GatherReceive"; }

    [[nodiscard]] const String & getExchangeId() const { return exchange_id; }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static std::unique_ptr<IQueryPlanStep> deserialize(Deserialization & ctx);

private:
    const String exchange_id;
    const size_t num_buckets;
    /// Set but empty: the output is one stream in any order.
    const std::optional<SortDescription> maintain_sort_description;
};


}
