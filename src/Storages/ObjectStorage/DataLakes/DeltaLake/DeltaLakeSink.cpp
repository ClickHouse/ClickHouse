#include <Core/Settings.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/DeltaLakeSink.h>

#if USE_DELTA_KERNEL_RS
#include <Common/logger_useful.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Interpreters/Context.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLakeMetadataDeltaKernel.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/WriteTransaction.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelUtils.h>


namespace DB
{
namespace Setting
{
    extern const SettingsNonZeroUInt64 delta_lake_insert_max_rows_in_data_file;
    extern const SettingsNonZeroUInt64 delta_lake_insert_max_bytes_in_data_file;
    extern const SettingsBool delta_lake_accurate_write_cast;
}

namespace ErrorCodes
{
    extern const int FAULT_INJECTED;
}

namespace FailPoints
{
    extern const char delta_lake_write_cancel_in_commit_window[];
    extern const char delta_lake_write_throw_before_commit[];
}

DeltaLakeSink::DeltaLakeSink(
    DeltaLake::WriteTransactionPtr delta_transaction_,
    ObjectStoragePtr object_storage_,
    ContextPtr context_,
    SharedHeader sample_block_,
    const std::optional<FormatSettings> & format_settings_,
    FormatFilterInfoPtr format_filter_info_,
    const String & format,
    const String & compression_method)
    : SinkToStorage(sample_block_)
    , WithContext(context_)
    , delta_transaction(delta_transaction_)
    , object_storage(object_storage_)
    , format_settings(format_settings_)
    , format_filter_info(std::move(format_filter_info_))
    , sample_block(sample_block_)
    , write_header(DeltaLake::makeDeltaWriteHeader(*sample_block_, delta_transaction_->getWriteSchema()))
    , data_file_max_rows(context_->getSettingsRef()[Setting::delta_lake_insert_max_rows_in_data_file])
    , data_file_max_bytes(context_->getSettingsRef()[Setting::delta_lake_insert_max_bytes_in_data_file])
    , accurate_write_cast(context_->getSettingsRef()[Setting::delta_lake_accurate_write_cast])
    , write_format(format)
    , write_compression_method(compression_method)
{
    delta_transaction->validateSchema(getHeader());
}

DeltaLakeSink::~DeltaLakeSink()
{
    if (isCancelled())
        cancelBuffers();
}

void DeltaLakeSink::cancelBuffers()
{
    /// The inner sinks are plain members, not pipeline processors, so the
    /// pipeline-wide cancel does not reach them. Cancel each one explicitly:
    /// this flips its isCancelled(), so its destructor finalizes/cancels its
    /// WriteBuffer instead of tripping the "neither finalized nor canceled" assert.
    /// WriteBuffer::cancel does not unlink an already written data file, so also
    /// remove each uncommitted object (mirrors the commit-failure cleanup in
    /// onFinish); otherwise a failed insert leaves an orphan parquet file behind.
    for (auto & data_file : data_files)
    {
        data_file.sink->cancel();
        try
        {
            object_storage->removeObjectIfExists(StoredObject(data_file.sink->getPath()));
        }
        catch (...)
        {
            tryLogCurrentException("DeltaLakeSink", "Failed to remove uncommitted data file on cancel");
        }
    }
}

void DeltaLakeSink::onException(std::exception_ptr)
{
    cancelBuffers();
}

DeltaLakeSink::StorageSinkPtr DeltaLakeSink::createStorageSink() const
{
    return std::make_unique<StorageObjectStorageSink>(
        DeltaLake::generateWritePath(delta_transaction->getDataPath(), write_format),
        object_storage,
        format_settings,
        write_header,
        getContext(),
        write_format,
        write_compression_method,
        format_filter_info);
}

void DeltaLakeSink::consume(Chunk & chunk)
{
    if (isCancelled())
        return;

    /// Cast to the Delta write schema so the data files match the Delta log (e.g. `UInt8` -> `short`).
    Chunk write_chunk = DeltaLake::castChunkToDeltaWriteSchema(chunk, *sample_block, *write_header, accurate_write_cast);

    if (data_files.empty()
        || data_files.back().written_bytes >= data_file_max_bytes
        || data_files.back().written_rows >= data_file_max_rows)
    {
        data_files.emplace_back(createStorageSink());
    }

    auto & data_file = data_files.back();
    data_file.written_bytes += write_chunk.bytes();
    data_file.written_rows += write_chunk.getNumRows();
    data_file.sink->consume(write_chunk);

    if (auto * statistics_writer = delta_transaction->getStatisticsWriter())
        statistics_writer->update(write_chunk.getColumns());
}

void DeltaLakeSink::onFinish()
{
    /// A commit with an empty file list is not a no-op: it still appends a version holding only `commitInfo`.
    if (isCancelled() || data_files.empty())
        return;

    std::vector<DeltaLake::WriteTransaction::CommitFile> files;
    files.reserve(data_files.size());
    for (const auto & [sink, written_bytes, written_rows] : data_files)
    {
        sink->onFinish();
        auto file_location = sink->getPath().substr(delta_transaction->getDataPath().size());
        /// We use file size from sink to count all file, not just actual data.
        auto file_size = sink->getFileSize();
        files.emplace_back(std::move(file_location), file_size, written_rows, Map{});
    }

    /// Test-only hook for the commit window: the data files are finalized and the commit below has
    /// not run yet. `onFinish` runs inside `IProcessor::work()`, which must only use CPU and never
    /// wait, so the hook cancels the query the same way `KILL QUERY` does instead of blocking.
    fiu_do_on(FailPoints::delta_lake_write_cancel_in_commit_window, {
        if (auto query_context = CurrentThread::tryGetQueryContext())
            query_context->killCurrentQuery();
    });

    /// Test-only hook: fail between the finalized data files and the commit, exercising the
    /// cleanup of already-uploaded files for a failed commit.
    fiu_do_on(FailPoints::delta_lake_write_throw_before_commit, {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure before the Delta commit");
    });

    try
    {
        delta_transaction->commit(files, *object_storage);
    }
    catch (...)
    {
        if (delta_transaction->isCommitOutcomeUnknown())
        {
            /// `cancelBuffers()` and the destructor also unlink whatever is still tracked here.
            data_files.clear();
            throw;
        }

        for (const auto & [sink, written_bytes, written_rows] : data_files)
        {
            /// FIXME: this should be just removeObject,
            /// but IObjectStorage does not have such method.
            const auto & path = sink->getPath();
            try
            {
                object_storage->removeObjectIfExists(StoredObject(path));
            }
            catch (...)
            {
                /// Building the message allocates, and the memory tracker can throw inside an active handler.
                LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
                tryLogCurrentException("DeltaLakeSink", "Failed to remove uncommitted data file after a failed commit: " + path);
            }
        }
        throw;
    }

    /// The commit succeeded: the data files are now referenced by the Delta log.
    /// Drop the tracked sinks so a cancel that arrives after this point (the
    /// pipeline executor flips isCancelled() asynchronously, so it can race with
    /// this commit) does not make ~DeltaLakeSink -> cancelBuffers() unlink the
    /// just-committed files and leave the Delta log pointing at missing data.
    data_files.clear();
}

}

#endif
