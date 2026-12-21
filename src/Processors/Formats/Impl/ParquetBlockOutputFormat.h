#pragma once
#include "config.h"

#if USE_PARQUET

#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Processors/Formats/Impl/Parquet/Write.h>
#include <Formats/FormatSettings.h>
#include <Formats/FormatEncodingWorkers.h>
#include <Formats/FormatFilterInfo.h>
#include <base/sanitizer_defs.h>

#include <atomic>
#include <condition_variable>
#include <mutex>

namespace DB
{

using FormatEncodingRunnerPtr = std::shared_ptr<FormatEncodingRunner>;

class ParquetBlockOutputFormat final : public IOutputFormat
{
public:
    ParquetBlockOutputFormat(
        WriteBuffer & out_,
        SharedHeader header_,
        const FormatSettings & format_settings_,
        FormatFilterInfoPtr format_filter_info_,
        FormatEncodingRunnerPtr encoding_runner_);
    ~ParquetBlockOutputFormat() override;

    String getName() const override { return "ParquetBlockOutputFormat"; }

    UnorderedMapWithMemoryTracking<String, size_t> getColumnSizesOnDisk() const override { return column_sizes_on_disk; }
    VectorWithMemoryTracking<UInt64> getRowGroupOffsets() const override { return row_group_offsets; }

    /// The row groups that are being encoded or wait to be written are assumed to take as many bytes of the file
    /// per byte of their memory as the row groups already written to it.
    size_t getPendingDataBytes(double default_ratio) const override;

private:
    struct MemoryToken
    {
        ParquetBlockOutputFormat * parent;
        size_t bytes = 0;

        explicit MemoryToken(ParquetBlockOutputFormat * p, size_t b = 0) : parent(p)
        {
            set(b);
        }

        MemoryToken(MemoryToken && t) /// NOLINT
          : parent(std::exchange(t.parent, nullptr)), bytes(std::exchange(t.bytes, 0)) {}

        MemoryToken & operator=(MemoryToken && t) /// NOLINT
        {
            parent = std::exchange(t.parent, nullptr);
            bytes = std::exchange(t.bytes, 0);
            return *this;
        }

        ~MemoryToken()
        {
            set(0);
        }

        NO_SANITIZE_UNSIGNED_OVERFLOW
        void set(size_t new_size)
        {
            if (new_size == bytes)
                return;
            parent->bytes_in_flight += new_size - bytes; // overflow is fine
            bytes = new_size;
        }
    };

    struct ColumnChunk
    {
        Parquet::ColumnChunkWriteState state;
        PODArray<char> serialized;

        MemoryToken mem;

        explicit ColumnChunk(ParquetBlockOutputFormat * p) : mem(p) {}
    };

    struct RowGroupState
    {
        size_t tasks_in_flight = 0;
        VectorWithMemoryTracking<VectorWithMemoryTracking<ColumnChunk>> column_chunks;
        size_t num_rows = 0;
        /// The memory of the columns of the row group as they arrived.
        size_t input_bytes = 0;
    };

    struct Task
    {
        RowGroupState * row_group;
        size_t column_idx;
        size_t subcolumn_idx = 0;

        MemoryToken mem;

        /// If not null, we need to call prepareColumnForWrite().
        /// Otherwise we need to call writeColumnChunkBody().
        DataTypePtr column_type;
        std::string column_name;
        Columns column_pieces;

        Parquet::ColumnChunkWriteState state;

        Task(RowGroupState * rg, size_t ci, ParquetBlockOutputFormat * p)
            : row_group(rg), column_idx(ci), mem(p) {}
    };

    void consume(Chunk) override;
    void finalizeImpl() override;
    void writePendingDataImpl() override;

    /// Waits for the row groups that are being encoded in background threads and writes them to the file.
    /// Returns false if the format has been stopped meanwhile.
    bool writeEncodedRowGroups();
    void collectColumnSizesOnDisk(const Block & header);
    void resetFormatterImpl() override;
    void onCancel() noexcept override;

    void writeRowGroup(Chunks chunks);
    void writeRowGroupInOneThread(Chunk chunk);
    void writeRowGroupInParallel(Chunks chunks);

    void stopThreads();
    void threadFunction() noexcept;
    void runTask(Task task, std::unique_lock<std::mutex> & lock);
    /// The thread that writes takes a task instead of waiting. Returns false if there is none.
    bool runTaskInThisThread(std::unique_lock<std::mutex> & lock);

    /// Called in single-threaded fashion. Writes to the file.
    void reapCompletedRowGroups(std::unique_lock<std::mutex> & lock);

    const FormatSettings format_settings;

    /// Chunks to squash together to form a row group.
    Chunks staging_chunks;
    size_t staging_rows = 0;
    size_t staging_bytes = 0;

    Parquet::WriteOptions options;
    /// Filled in by the ctor and read-only afterwards, so the encoder threads can share it.
    Parquet::IcebergOptionality iceberg_optionality;
    Parquet::SchemaElements schema;
    Parquet::FileWriteState file_state;
    UnorderedMapWithMemoryTracking<String, size_t> column_sizes_on_disk;
    VectorWithMemoryTracking<UInt64> row_group_offsets;
    size_t base_offset = 0; // initial out.count(), just for assert

    mutable std::mutex mutex;
    std::condition_variable condvar; // wakes up consume() and finalizeImpl()
    FormatEncodingRunnerPtr encoding_runner;
    /// Created with the first row group that several threads encode.
    std::optional<FormatEncodingWorkers> workers;

    std::atomic_bool is_stopped{false};
    std::exception_ptr background_exception = nullptr;

    std::atomic<size_t> bytes_in_flight{0};

    /// For `getPendingDataBytes`, under `mutex`: the `input_bytes` of the row groups in `row_groups`, and of the row groups
    /// that have been encoded in background threads and written to the file, with the bytes they took in the file.
    size_t pending_input_bytes = 0;
    size_t written_input_bytes = 0;
    size_t written_output_bytes = 0;

    DequeWithMemoryTracking<Task> task_queue;
    DequeWithMemoryTracking<RowGroupState> row_groups;
    FormatFilterInfoPtr format_filter_info;
};

}

#endif
