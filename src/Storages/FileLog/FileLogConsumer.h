#pragma once

#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <IO/ReadBuffer.h>
#include <Storages/FileLog/StorageFileLog.h>
#include <Common/AllocatorWithMemoryTracking.h>
#include <Common/StringWithMemoryTracking.h>

namespace DB
{
class FileLogConsumer
{
public:
    FileLogConsumer(
        StorageFileLog & storage_,
        size_t max_batch_size,
        size_t poll_timeout_,
        ContextPtr context_,
        size_t stream_number_,
        size_t max_streams_number_);

    [[nodiscard]] auto pollTimeout() const { return poll_timeout; }

    [[nodiscard]] bool hasMorePolledRecords() const { return current != records.end(); }

    ReadBufferPtr consume();

    /// The record that `consume` returned last and the records polled after it are not consumed: the files are
    /// read again from the first of them, by the next `consume` and by the next read of the table.
    void readAgainFromLastRecord();

    bool noRecords() { return buffer_status == BufferStatus::NO_RECORD_RETURNED; }

    [[nodiscard]] auto getFileName() const { return current[-1].file_name; }
    [[nodiscard]] auto getOffset() const { return current[-1].offset; }
    [[nodiscard]] const auto & getCurrentRecord() const { return current[-1].data; }

private:
    enum class BufferStatus : uint8_t
    {
        INIT,
        NO_RECORD_RETURNED,
        POLLED_OK,
    };

    BufferStatus buffer_status = BufferStatus::INIT;

    LoggerPtr log;

    StorageFileLog & storage;

    bool stream_out = false;

    size_t batch_size;
    size_t poll_timeout;

    ContextPtr context;

    size_t stream_number;
    size_t max_streams_number;

    struct Record
    {
        StringWithMemoryTracking data;
        std::string file_name;
        /// Offset is the start of a row, which is needed for virtual columns.
        UInt64 offset{};
    };
    using Records = std::vector<Record, AllocatorWithMemoryTracking<Record>>;

    Records records;
    Records::const_iterator current;

    using TaskThread = BackgroundSchedulePoolTaskHolder;

    Records pollBatch(size_t batch_size_);

    void readNewRecords(Records & new_records, size_t batch_size_);

    ReadBufferPtr getNextRecord();
};
}
