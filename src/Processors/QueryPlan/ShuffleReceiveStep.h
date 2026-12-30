#pragma once

#include <Processors/QueryPlan/ISourceStep.h>

namespace DB
{

/// Reads data corresponding to one shuffle bucket.
/// The data itself might have multiple shards (files) and we read them all.
class ShuffleReceiveStep : public ISourceStep
{
public:
    ShuffleReceiveStep(SharedHeader header_, const String & exchange_id_, const Strings & source_shards_)
        : ISourceStep(std::move(header_))
        , exchange_id(exchange_id_)
        , source_shards(source_shards_)
    {
        /// The exchange name in `EXPLAIN`, to join the step with the exchanges of the query fragments.
        setStepDescription(exchange_id, exchange_id.size());
    }

    [[nodiscard]] String getName() const override { return "ShuffleReceive"; }

    [[nodiscard]] const String & getExchangeId() const { return exchange_id; }

    /// For a read of the result of a common subplan that the plan cutter reaches before the writer of the result.
    void setSourceShards(Strings source_shards_) { source_shards = std::move(source_shards_); }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static std::unique_ptr<IQueryPlanStep> deserialize(Deserialization & ctx);

private:
    const String exchange_id;
    Strings source_shards;
};

}
