#pragma once

#include <Storages/MergeTree/ReplicatedMergeTreeSink.h>

namespace DB
{
/// Inserts into a table with `assign_kafka_offsets`. Blocks from the Kafka protocol endpoint have an `InsertCommitParticipantInfo` already.
/// All others get a `KafkaInsert` here.
class KafkaTableSink final : public ReplicatedMergeTreeSink
{
public:
    using ReplicatedMergeTreeSink::ReplicatedMergeTreeSink;

    String getName() const override { return "KafkaTableSink"; }

    void consume(Chunk & chunk) override;

private:
    void consumeRows(Block block, const Chunk & source);
};
}
