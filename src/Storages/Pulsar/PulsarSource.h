#pragma once

#include <Formats/FormatSettings.h>
#include <Processors/ISource.h>
#include <Storages/Pulsar/StoragePulsar.h>

#include <functional>
#include <optional>

namespace DB
{

class PulsarSource final : public ISource
{
public:
    PulsarSource(
        StoragePulsar & storage_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        const Names & columns_,
        size_t max_block_size_,
        LoggerPtr log_,
        UInt64 max_execution_time_,
        bool commit_in_suffix_ = false,
        std::optional<UInt64> cancel_epoch_ = {},
        bool direct_reader_ = false,
        std::function<bool()> views_changed_ = {},
        std::optional<FormatSettings> format_settings_ = {});

    ~PulsarSource() override;

    String getName() const override { return "PulsarSource"; }

    Chunk generate() override;

    /// Acknowledge all messages polled by this source. Must be called only after
    /// the blocks built from them have been durably written.
    void commit();
    /// Give up all polled but unacknowledged messages, so that they are delivered again.
    void rollback();

    bool isStalled() const { return !consumer || consumer->isStalled(); }

private:
    StoragePulsar & storage;
    StorageSnapshotPtr storage_snapshot;
    ContextPtr context;
    Names column_names;
    const size_t max_block_size;
    LoggerPtr log;
    UInt64 max_execution_time;
    StreamingHandleErrorMode handle_error_mode;
    /// How many broken messages a block may skip in the `default` error handling mode.
    const UInt64 skip_broken_messages;
    bool commit_in_suffix;
    const bool direct_reader;
    /// SYSTEM STOP/CANCEL STREAMING advances the epoch; the source snapshots it at creation
    /// and stops polling (giving up its messages) once it moves.
    const UInt64 cancel_epoch;
    /// Set by a streaming cycle: whether the views that the cycle inserts into have changed since it was
    /// prepared. The source then stops reading and returns the block it has, so the cycle ends and stops
    /// using the views. Otherwise `DROP` or `DETACH` of a view would wait for a poll of an idle topic.
    const std::function<bool()> views_changed;
    const std::optional<FormatSettings> format_settings;

    bool is_finished = false;
    PulsarConsumerPtr consumer{nullptr};

    const Block non_virtual_header;
    const Block virtual_header;

    Chunk generateImpl();
};

}
