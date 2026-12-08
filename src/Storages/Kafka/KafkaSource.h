#pragma once

#include <Formats/FormatSettings.h>
#include <Processors/ISource.h>


#include <Poco/Timespan.h>

#include <Storages/Kafka/StorageKafka.h>
#include <Storages/Kafka/KafkaConsumer.h>
#include <Common/Stopwatch.h>

#include <optional>


namespace Poco
{
    class Logger;
}
namespace DB
{

class KafkaSource final : public ISource
{
public:
    KafkaSource(
        StorageKafka & storage_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        const Names & columns,
        LoggerPtr log_,
        size_t max_block_size_,
        bool commit_in_suffix = false,
        std::optional<UInt64> cancel_epoch_ = {},
        std::optional<FormatSettings> format_settings_ = {});
    ~KafkaSource() override;

    String getName() const override { return storage.getName(); }

    Chunk generate() override;

    void commit();
    bool isStalled() const { return !consumer || consumer->isStalled(); }

    void setTimeLimit(Poco::Timespan max_execution_time_) { max_execution_time = max_execution_time_; }

private:
    StorageKafka & storage;
    StorageSnapshotPtr storage_snapshot;
    ContextPtr context;
    Names column_names;
    LoggerPtr log;
    UInt64 max_block_size;

    KafkaConsumerPtr consumer;
    bool broken = true;
    bool is_finished = false;
    bool commit_in_suffix;

    const Block non_virtual_header;
    const Block virtual_header;
    const StreamingHandleErrorMode handle_error_mode;
    const UInt64 cancel_epoch;
    const std::optional<FormatSettings> format_settings;

    Poco::Timespan max_execution_time = 0;
    Stopwatch total_stopwatch {CLOCK_MONOTONIC_COARSE};

    bool checkTimeLimit() const;

    Chunk generateImpl();
};

}
