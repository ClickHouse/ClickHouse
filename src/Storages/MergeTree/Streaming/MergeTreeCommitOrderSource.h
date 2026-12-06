#pragma once

#include <Storages/MergeTree/Streaming/Subscription/MergeTreeBoundsSubscription.h>
#include <Storages/MergeTree/Streaming/ReadingPlan/buildReadRoundPipeline.h>
#include <Storages/MergeTree/Streaming/PartitionsClassification.h>
#include <Storages/MergeTree/Streaming/ReadState.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/MergeTree/MergeTreeData.h>

#include <Core/Streaming/Settings.h>

#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPlanResourceHolder.h>

#include <Processors/IProcessor.h>

#include <map>
#include <optional>
#include <string>

namespace DB
{

#if defined(OS_LINUX) || defined(OS_DARWIN)

/// Read-round loop streaming source.
class MergeTreeCommitOrderSource final : public IProcessor
{
    struct ReadRound
    {
        std::optional<ReadRoundPipeline> pipeline;
        std::map<std::string, int64_t> safe_block_numbers;
        ClassifiedPartitions partitions;
    };

    Status handleRunningPipeline();
    Status handleShutdown();
    Status handleReconfiguration(const ClassifiedPartitions & partitions, bool subscription_updated);
    Status handleBoundedReconfiguration(const ClassifiedPartitions & partitions, bool subscription_updated);
    void startRound();
    void finishRound();
    void surfaceFinalCursor();

    bool needToEmitGlobalIdle(const ClassifiedPartitions & partitions, bool subscription_updated);
    Status handleEmitGlobalIdle();

public:
    MergeTreeCommitOrderSource(
        SharedHeader header_,
        const MergeTreeData & storage_,
        const SelectQueryInfo & query_info_,
        ContextPtr context_,
        Names user_requested_columns_,
        size_t requested_num_streams_,
        UInt64 max_block_size_,
        MergeTreeBoundsSubscriptionPtr subscription_);

    String getName() const override { return "MergeTreeCommitOrderSource"; }

    /// A subscription for updates keeps waiting for new data, so it never ends by itself.
    bool isUnboundedSource() const override { return stream_settings.subscribe_for_updates; }

    Status prepare() override;
    void work() override;
    std::tuple<int, uint32_t, Int64> scheduleForEvent() override;
    void updatePipeline(PipelineUpdate & update) override;

    void onUpdatePorts() override;
    void onCancel() noexcept override;

private:
    const SharedHeader header;
    const MergeTreeBoundsSubscriptionPtr subscription;
    const StreamSettings stream_settings;
    const ReadRoundContext reading_context;
    const LoggerPtr log;

    /// Runtime information
    ReadState read_state;
    int64_t finished_rounds = 0;

    /// Reconfiguration
    std::optional<ReadRound> pending_round;
    std::optional<ReadRound> current_round;
    std::optional<ReadRound> finished_round;
};

#endif

ProcessorPtr makeMergeTreeCommitOrderSource(
    SharedHeader header,
    const MergeTreeData & storage,
    const SelectQueryInfo & query_info,
    ContextPtr context,
    Names user_requested_columns,
    size_t requested_num_streams,
    UInt64 max_block_size,
    MergeTreeBoundsSubscriptionPtr subscription);

}
