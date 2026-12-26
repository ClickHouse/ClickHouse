#pragma once

#include <Storages/MergeTree/Streaming/ReadRound/Plan/ReadRoundContext.h>
#include <Storages/MergeTree/Streaming/ReadRound/PartitionsClassification.h>
#include <Storages/MergeTree/Streaming/ReadRound/ReadState.h>

#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPlanResourceHolder.h>

#include <Common/Logger.h>
#include <Common/MonotonicClock.h>

#include <optional>

namespace DB
{

struct ReadRoundPipeline
{
    Pipe pipe;
    QueryPlanResourceHolder resources;
};

/// Builds the reading pipeline for the next reading round, covering all readable partitions.
std::optional<ReadRoundPipeline> buildReadRoundPipeline(
    const ReadRoundContext & reading_context,
    const ReadState & state,
    const MonotonicClock & clock,
    const ClassifiedPartitions & partitions,
    const std::map<String, Int64> & end_block_numbers);

}
