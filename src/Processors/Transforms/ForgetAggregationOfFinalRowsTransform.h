#pragma once

#include <Processors/ISimpleTransform.h>
#include <Processors/Transforms/AggregatingTransform.h>

namespace DB
{

/// Ends the pipeline of a final aggregation. Its chunks are ordinary rows, so they lose `AggregatedChunkInfo`: the
/// bucket number of a two-level aggregation means something only to a merge of aggregation states. Without the info,
/// later steps treat the chunks like any other rows, for example an exchange combines small ones before it sends them.
/// The overflow row of `max_rows_to_group_by` keeps its info, because `TotalsHavingTransform` keeps it apart.
class ForgetAggregationOfFinalRowsTransform final : public ISimpleTransform
{
public:
    explicit ForgetAggregationOfFinalRowsTransform(SharedHeader header)
        : ISimpleTransform(header, header, false)
    {
    }

    String getName() const override { return "ForgetAggregationOfFinalRowsTransform"; }

protected:
    void transform(Chunk & chunk) override
    {
        const auto info = chunk.getChunkInfos().get<AggregatedChunkInfo>();
        if (info && !info->is_overflows)
            chunk.getChunkInfos().extract<AggregatedChunkInfo>();
    }
};

}
