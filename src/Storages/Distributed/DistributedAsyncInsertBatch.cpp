#include <base/pathToString.h>
#include <Storages/Distributed/DistributedAsyncInsertBatch.h>
#include <Storages/Distributed/DistributedAsyncInsertHelpers.h>
#include <Storages/Distributed/DistributedAsyncInsertHeader.h>
#include <Storages/Distributed/DistributedAsyncInsertDirectoryQueue.h>
#include <Storages/Distributed/DistributedSettings.h>
#include <Client/ConnectionPool.h>
#include <Client/ConnectionPoolWithFailover.h>
#include <Storages/StorageDistributed.h>
#include <QueryPipeline/RemoteInserter.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <Common/CurrentMetrics.h>
#include <Common/formatReadable.h>
#include <Common/quoteString.h>
#include <Core/Settings.h>
#include <Disks/IDisk.h>
#include <base/defines.h>
#include <Interpreters/Context.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/ReadHelpers.h>

#include <fmt/ranges.h>
#include <filesystem>
#include <optional>
#include <ranges>

namespace CurrentMetrics
{
    extern const Metric DistributedSend;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool distributed_insert_skip_read_only_replicas;
}

namespace DistributedSetting
{
    extern const DistributedSettingsBool fsync_after_insert;
}

namespace FailPoints
{
    extern const char distributed_async_insert_batch_pause_after_first_file[];
}

namespace ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int DISTRIBUTED_BROKEN_BATCH_INFO;
    extern const int DISTRIBUTED_BROKEN_BATCH_FILES;
    extern const int TOO_MANY_PARTS;
    extern const int TOO_MANY_BYTES;
    extern const int TOO_MANY_ROWS_OR_BYTES;
    extern const int TOO_MANY_PARTITIONS;
    extern const int DISTRIBUTED_TOO_MANY_PENDING_BYTES;
    extern const int ARGUMENT_OUT_OF_BOUND;
}

/// Can the batch be split and send files from batch one-by-one instead?
static bool isSplittableErrorCode(int code, bool remote)
{
    return code == ErrorCodes::MEMORY_LIMIT_EXCEEDED
        /// FunctionRange::max_elements and similar
        || code == ErrorCodes::ARGUMENT_OUT_OF_BOUND
        || code == ErrorCodes::TOO_MANY_PARTS
        || code == ErrorCodes::TOO_MANY_BYTES
        || code == ErrorCodes::TOO_MANY_ROWS_OR_BYTES
        || code == ErrorCodes::TOO_MANY_PARTITIONS
        || code == ErrorCodes::DISTRIBUTED_TOO_MANY_PENDING_BYTES
        || code == ErrorCodes::DISTRIBUTED_BROKEN_BATCH_INFO
        || isDistributedSendBroken(code, remote)
    ;
}

DistributedAsyncInsertBatch::DistributedAsyncInsertBatch(DistributedAsyncInsertDirectoryQueue & parent_)
    : parent(parent_)
    , split_batch_on_failure(parent.split_batch_on_failure)
    , fsync(parent.storage.getDistributedSettingsRef()[DistributedSetting::fsync_after_insert])
{}

bool DistributedAsyncInsertBatch::isEnoughSize() const
{
    return (!parent.min_batched_block_size_rows && !parent.min_batched_block_size_bytes)
        || (parent.min_batched_block_size_rows && total_rows >= parent.min_batched_block_size_rows)
        || (parent.min_batched_block_size_bytes && total_bytes >= parent.min_batched_block_size_bytes);
}

void DistributedAsyncInsertBatch::send(const SettingsChanges & settings_changes, bool update_current_batch)
{
    if (files.empty())
        return;

    CurrentMetrics::Increment metric_increment{CurrentMetrics::DistributedSend};

    Stopwatch watch;

    if (update_current_batch)
    {
        /// For deduplication in Replicated tables to work, in case of error
        /// we must try to re-send exactly the same batches.
        /// So we save contents of the current batch into the current_batch_file_path file
        /// and truncate it afterwards if all went well.
        serialize();
    }

    bool batch_broken = false;
    bool batch_marked_as_broken = false;
    try
    {
        try
        {
            sendBatch(settings_changes);
        }
        catch (const Exception & e)
        {
            if (split_batch_on_failure && files.size() > 1 && isSplittableErrorCode(e.code(), e.isRemoteException()))
            {
                tryLogCurrentException(parent.log, "Trying to split batch due to");
                sendSeparateFiles(settings_changes);
            }
            else
                throw;
        }
    }
    catch (Exception & e)
    {
        if (isDistributedSendBroken(e.code(), e.isRemoteException()))
        {
            tryLogCurrentException(parent.log, "Failed to send batch due to");
            batch_broken = true;
            if (!e.isRemoteException() && e.code() == ErrorCodes::DISTRIBUTED_BROKEN_BATCH_FILES)
                batch_marked_as_broken = true;
        }
        else
        {
            e.addMessage(fmt::format("While sending a batch of {} files, files: {}",
                files.size(),
                fmt::join(files | std::ranges::views::take(8), "\n")));

            /// Quarantine the files that have reached `background_insert_max_retries`,
            /// the rest of the batch is retried as usual.
            std::vector<std::string> exhausted_files;
            for (const auto & file : files)
                if (parent.registerFailedAttempt(file))
                    exhausted_files.push_back(file);

            if (exhausted_files.empty())
                throw;

            if (exhausted_files.size() == files.size())
            {
                batch_broken = true;
            }
            else
            {
                for (const auto & file : exhausted_files)
                    parent.markAsBroken(file);
                std::erase_if(files, [&](const std::string & file) { return std::ranges::find(exhausted_files, file) != exhausted_files.end(); });
                /// The batch has changed, so it has to be re-created on the next attempt to send it.
                serialize();
                throw;
            }
        }
    }

    if (!batch_broken)
    {
        LOG_TRACE(parent.log, "Sent a batch of {} files (took {} ms).", files.size(), watch.elapsedMilliseconds());

        auto dir_sync_guard = parent.getDirectorySyncGuard(parent.relative_path);
        for (const auto & file : files)
            parent.markAsSend(file);
    }
    else if (!batch_marked_as_broken)
    {
        LOG_ERROR(parent.log,
            "Marking a batch of {} files as broken, files: {}",
            files.size(),
            fmt::join(files | std::ranges::views::take(8), "\n"));

        for (const auto & file : files)
            parent.markAsBroken(file);
    }

    files.clear();
    total_rows = 0;
    total_bytes = 0;

    std::filesystem::resize_file(pathFromString(parent.current_batch_file_path), 0);
}

void DistributedAsyncInsertBatch::serialize()
{
    /// Temporary file is required for atomicity.
    String tmp_file{parent.current_batch_file_path + ".tmp"};

    auto dir_sync_guard = parent.getDirectorySyncGuard(parent.relative_path);
    if (std::filesystem::exists(pathFromString(tmp_file)))
        LOG_ERROR(parent.log, "Temporary file {} exists. Unclean shutdown?", backQuote(tmp_file));

    {
        WriteBufferFromFile out{tmp_file, O_WRONLY | O_TRUNC | O_CREAT};
        for (const auto & file : files)
        {
            UInt64 file_index = parse<UInt64>(pathToGenericString(pathFromString(file).stem()));
            out << file_index << '\n';
        }

        out.finalize();
        if (fsync)
            out.sync();
    }

    std::filesystem::rename(pathFromString(tmp_file), pathFromString(parent.current_batch_file_path));
}

bool DistributedAsyncInsertBatch::recoverBatch()
{
    /// Fill the files
    {
        ReadBufferFromFile in{parent.current_batch_file_path};
        while (!in.eof())
        {
            UInt64 idx = 0;
            in >> idx >> "\n";
            files.push_back(pathToGenericString(std::filesystem::absolute(pathFromString(fmt::format("{}/{}.bin", parent.path, idx)))));
        }
    }

    /// Files are removed in order, so a missing prefix was already processed
    /// before an abnormal shutdown. Keep the surviving suffix in its persisted order.
    ///
    /// A quarantined twin in the broken directory does not prove that the files listed
    /// before it were sent: older servers skipped files that failed with a transient
    /// error and went on with the next one, so a batch written by such a server can
    /// hold an unsent file in front of a quarantined one. Never finalize a file that
    /// still exists here. Resending it may duplicate rows, deleting it loses them.
    auto first_existing_file = files.begin();
    while (first_existing_file != files.end() && !fs::exists(pathFromString(*first_existing_file)))
    {
        LOG_WARNING(parent.log, "File {} does not exist, likely due abnormal shutdown", *first_existing_file);
        ++first_existing_file;
    }
    files.erase(files.begin(), first_existing_file);

    /// The batch is sent with the `ClientInfo` of its first file. Older servers could put files of different
    /// users (or originating hosts) into one batch, so a restored batch of mixed identities must not be resent
    /// as a whole: it is dropped, and its files are batched again by identity like any other pending files.
    std::optional<std::pair<String, String>> batch_identity;

    /// A missing file inside the surviving suffix cannot be recovered safely.
    for (const auto & file : files)
    {
        if (!fs::exists(pathFromString(file)))
        {
            LOG_WARNING(parent.log, "File {} does not exist, likely due abnormal shutdown", file);
            return false;
        }

        try
        {
            ReadBufferFromFile header_buffer(file);
            const DistributedAsyncInsertHeader & header = DistributedAsyncInsertHeader::read(header_buffer, parent.log);
            if (header.rows)
            {
                total_rows += header.rows;
                total_bytes += header.bytes;
            }

            auto identity = getRemoteAuthenticationIdentity(header.client_info);
            if (!batch_identity)
            {
                batch_identity = std::move(identity);
            }
            else if (identity != *batch_identity)
            {
                LOG_WARNING(parent.log, "File {} has a different user or originating host than the first file of the batch, "
                    "the files of the batch will be sent in new batches", file);
                return false;
            }
        }
        catch (Exception & e)
        {
            if (isDistributedSendBroken(e.code(), /*remote_error=*/ false))
            {
                tryLogCurrentException(parent.log, fmt::format("File {} is broken", file));
                return false;
            }
            throw;
        }
    }

    return true;
}

void DistributedAsyncInsertBatch::sendBatch(const SettingsChanges & settings_changes)
{
    /// `IConnectionPool::Entry` does not keep the pool alive: releasing the connection calls back into
    /// the pool through a raw pointer. Hold the pool this batch borrowed for the whole function, and
    /// declare it before `connection` and `remote` so it is destroyed after them on every exit,
    /// including exceptions. A concurrent `ALTER CLUSTER` may swap the queue's pool via `refreshPoolIfClustersChanged`;
    /// that swap must not free the pool while this send still uses it. The next `sendBatch` calls
    /// `getPool` again and observes the new secret.
    const auto pool = parent.getPool();

    IConnectionPool::Entry connection;
    std::unique_ptr<RemoteInserter> remote;
    Settings insert_settings;
    bool compression_expected = false;

    /// Since the batch is sent as a whole (in case of failure, the whole batch
    /// will be repeated), we need to mark the whole batch as failed in case of
    /// error).
    std::vector<OpenTelemetry::TracingContextHolderPtr> tracing_contexts;
    UInt64 batch_start_time = clock_gettime_ns();

    try
    {
        for (const auto & file : files)
        {
            ReadBufferFromFile in(file);
            const auto & distributed_header = DistributedAsyncInsertHeader::read(in, parent.log);

            tracing_contexts.emplace_back(distributed_header.createTracingContextHolder(
                __PRETTY_FUNCTION__,
                parent.storage.getContext()->getOpenTelemetrySpanLog()));
            tracing_contexts.back()->root_span.addAttribute("clickhouse.distributed_batch_start_time", batch_start_time);

            if (!remote)
            {
                insert_settings = *distributed_header.insert_settings;
                insert_settings.applyChanges(settings_changes);

                auto timeouts = ConnectionTimeouts::getTCPTimeoutsWithFailover(insert_settings);
                auto results = pool->getManyCheckedForInsert(timeouts, insert_settings, PoolMode::GET_ONE, parent.storage.remote_storage.getQualifiedName());
                auto result = pool->getValidTryResult(results, insert_settings[Setting::distributed_insert_skip_read_only_replicas]);
                connection = std::move(result.entry);
                compression_expected = connection->getCompression() == Protocol::Compression::Enable;

                LOG_DEBUG(parent.log, "Sending a batch of {} files to {} ({} rows, {} bytes).",
                    files.size(),
                    connection->getDescription(),
                    formatReadableQuantity(total_rows),
                    formatReadableSizeWithBinarySuffix(total_bytes));

                remote = std::make_unique<RemoteInserter>(*connection, timeouts,
                    distributed_header.insert_query,
                    insert_settings,
                    distributed_header.client_info);
                remote->initialize();
            }
            writeRemoteConvert(
                distributed_header, *remote, compression_expected, in, insert_settings,
                parent.storage.getContext(), parent.log);

            /// The connection stays borrowed for every remaining file and for `onFinish`.
            /// A test rotates the cluster secret here, after the old scope would have released the pool.
            if (tracing_contexts.size() == 1)
                FailPointInjection::pauseFailPoint(FailPoints::distributed_async_insert_batch_pause_after_first_file);
        }

        if (remote)
            remote->onFinish();
    }
    catch (...)
    {
        try
        {
            for (auto & tracing_context : tracing_contexts)
                tracing_context->root_span.addAttribute(std::current_exception());
        }
        catch (...)
        {
            tryLogCurrentException(parent.log, "Cannot append exception to tracing context");
        }
        throw;
    }
}

void DistributedAsyncInsertBatch::sendSeparateFiles(const SettingsChanges & settings_changes)
{
    size_t broken_files = 0;
    size_t processed_files = 0;

    auto finalize_processed_files = [&] -> bool
    {
        /// Every completed iteration sent or quarantined one file, so these entries form a prefix.
        if (!processed_files)
            return false;

        files.erase(files.begin(), files.begin() + processed_files);
        return true;
    };

    try
    {
        for (const auto & file : files)
        {
            OpenTelemetry::TracingContextHolderPtr trace_context;

            try
            {
                ReadBufferFromFile in(file);
                const auto & distributed_header = DistributedAsyncInsertHeader::read(in, parent.log);

                Settings insert_settings = *distributed_header.insert_settings;
                insert_settings.applyChanges(settings_changes);

                // This function is called in a separated thread, so we set up the trace context from the file
                trace_context = distributed_header.createTracingContextHolder(
                    __PRETTY_FUNCTION__,
                    parent.storage.getContext()->getOpenTelemetrySpanLog());

                auto timeouts = ConnectionTimeouts::getTCPTimeoutsWithFailover(insert_settings);
                const auto pool = parent.getPool();
                auto results = pool->getManyCheckedForInsert(timeouts, insert_settings, PoolMode::GET_ONE, parent.storage.remote_storage.getQualifiedName());
                auto result = pool->getValidTryResult(results, insert_settings[Setting::distributed_insert_skip_read_only_replicas]);
                auto connection = std::move(result.entry);
                bool compression_expected = connection->getCompression() == Protocol::Compression::Enable;

                RemoteInserter remote(*connection, timeouts,
                    distributed_header.insert_query,
                    insert_settings,
                    distributed_header.client_info);
                remote.initialize();

                writeRemoteConvert(
                    distributed_header, remote, compression_expected, in, insert_settings,
                    parent.storage.getContext(), parent.log);
                remote.onFinish();

                auto dir_sync_guard = parent.getDirectorySyncGuard(parent.relative_path);
                parent.markAsSend(file);
                ++processed_files;
            }
            catch (Exception & e)
            {
                if (trace_context)
                    trace_context->root_span.addAttribute(std::current_exception());

                if (!isDistributedSendBroken(e.code(), e.isRemoteException()))
                    throw;

                parent.markAsBroken(file);
                ++broken_files;
                ++processed_files;
            }
        }
    }
    catch (...)
    {
        if (finalize_processed_files())
            serialize();
        throw;
    }

    finalize_processed_files();
    if (broken_files)
    {
        throw Exception(ErrorCodes::DISTRIBUTED_BROKEN_BATCH_FILES,
            "Failed to send {} files", broken_files);
    }
}

}
