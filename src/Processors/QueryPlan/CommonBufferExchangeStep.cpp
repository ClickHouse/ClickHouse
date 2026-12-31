#include <Processors/QueryPlan/CommonBufferExchangeStep.h>
#include <Processors/QueryPlan/ShuffleReceiveStep.h>
#include <Processors/QueryPlan/ShuffleSendStep.h>

namespace DB
{

std::pair<QueryPlanStepPtr, QueryPlanStepPtr> CommonBufferExchangeStep::createSinkAndSourcePair(const String & exchange_id, const Strings & source_shards) const
{
    /// A shuffle without keys sends each chunk to one of the buckets in turn.
    auto sink = std::make_unique<ShuffleSendStep>(input_headers.front(), exchange_id, Names{}, result_bucket_count);
    auto source = std::make_unique<ShuffleReceiveStep>(output_header, exchange_id, source_shards);
    return {std::move(sink), std::move(source)};
}

}
