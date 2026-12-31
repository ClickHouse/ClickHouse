#include <Processors/QueryPlan/GatherExchangeStep.h>
#include <Processors/QueryPlan/GatherSendStep.h>
#include <Processors/QueryPlan/GatherReceiveStep.h>

namespace DB
{

std::pair<QueryPlanStepPtr, QueryPlanStepPtr> GatherExchangeStep::createSinkAndSourcePair(const String & exchange_id, const Strings & source_shards) const
{
    auto sink = std::make_unique<GatherSendStep>(input_headers.front(), exchange_id, maintain_sort_description);

    /// Merging by constant keys reads the buckets one after another, and a shuffle below that feeds all of them
    /// stops when one is not read. Checked here: a deserialized receive step does not see the constants.
    auto receive_sort_description = maintain_sort_description;
    if (receive_sort_description
        && sortDescriptionIsAllConstant(bindSortDescription(*receive_sort_description, *output_header), *output_header))
        receive_sort_description->clear();

    auto source = std::make_unique<GatherReceiveStep>(output_header, exchange_id, source_shards.size(), std::move(receive_sort_description));

    return {std::move(sink), std::move(source)};
}

}
