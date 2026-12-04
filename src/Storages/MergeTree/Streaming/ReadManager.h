#pragma once

#include <Storages/MergeTree/Streaming/ReadingPlan/ReadRoundContext.h>
#include <Storages/MergeTree/Streaming/ReadingPlan/buildReadRoundPipeline.h>
#include <Storages/MergeTree/Streaming/PartitionsClassification.h>
#include <Storages/MergeTree/Streaming/ReadBudget.h>
#include <Storages/MergeTree/Streaming/ReadState.h>

#include <map>
#include <optional>
#include <set>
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
    ReadManager(ReadRoundContextPtr context_, ReadBudgetPtr budget_);

    [[nodiscard]] std::set<std::string> findExhaustedPartitions(const ReadState & state, const ClassifiedPartitions & partitions, const std::map<std::string, int64_t> & safe_block_numbers) const;
    [[nodiscard]] ReadRound build(const ReadState & state, ClassifiedPartitions partitions, std::map<std::string, int64_t> safe_block_numbers) const;

private:
    const ReadRoundContextPtr context;
    const ReadBudgetPtr budget;
};

}
