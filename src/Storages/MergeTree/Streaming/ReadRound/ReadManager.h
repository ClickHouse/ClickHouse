#pragma once

#include <Storages/MergeTree/Streaming/ReadRound/Plan/ReadRoundContext.h>
#include <Storages/MergeTree/Streaming/ReadRound/Plan/buildReadRoundPipeline.h>
#include <Storages/MergeTree/Streaming/ReadRound/PartitionsClassification.h>
#include <Storages/MergeTree/Streaming/ReadRound/ReadBudget.h>
#include <Storages/MergeTree/Streaming/ReadRound/ReadState.h>

#include <Common/MonotonicClock.h>

#include <map>
#include <optional>
#include <string>

namespace DB
{

struct ReadRound
{
    std::optional<ReadRoundPipeline> pipeline;
    std::map<std::string, int64_t> end_block_numbers;
    ClassifiedPartitions partitions;
};

class ReadManager
{
public:
    ReadManager(const ReadRoundContext & context_, const MonotonicClock & clock_, ReadBudget & budget_);

    [[nodiscard]] ReadRound buildReadRound(const ReadState & state, const ClassifiedPartitions & partitions, const std::map<std::string, int64_t> & safe_block_numbers) const;

private:
    const ReadRoundContext & context;
    const MonotonicClock & clock;
    ReadBudget & budget;
};

}
