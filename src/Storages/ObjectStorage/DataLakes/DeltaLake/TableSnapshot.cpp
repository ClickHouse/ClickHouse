#include "config.h"

#if USE_DELTA_KERNEL_RS

#include <Storages/ObjectStorage/DataLakes/DeltaLake/TableSnapshot.h>
#include <AggregateFunctions/AggregateFunctionGroupBitmapData.h>

#include <Core/ColumnWithTypeAndName.h>
#include <Core/Types.h>
#include <Core/NamesAndTypes.h>
#include <Core/Field.h>
#include <Core/Settings.h>

#include <Columns/IColumn.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <Common/ThreadPool.h>
#include <Common/ThreadStatus.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/setThreadName.h>
#include <Common/Stopwatch.h>
#include <Common/CurrentMetrics.h>
#include <Common/MemoryTracker.h>

#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>

#include <Storages/ObjectStorage/DataLakes/DeltaLake/DataObjectInfo.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/getSchemaFromSnapshot.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/PartitionPruner.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/KernelUtils.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/ExpressionVisitor.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/EnginePredicate.h>
#include <Storages/ObjectStorage/Utils.h>
#include <delta_kernel_ffi.hpp>
#include <base/scope_guard.h>
#include <fmt/ranges.h>
#include <roaring/roaring.hh>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <future>

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int DELTA_KERNEL_ERROR;
    extern const int TIMEOUT_EXCEEDED;
    extern const int CANNOT_SCHEDULE_TASK;
    extern const int LOGICAL_ERROR;
}

namespace DB::Setting
{
    extern const SettingsBool delta_lake_enable_expression_visitor_logging;
    extern const SettingsInt64 delta_lake_snapshot_version;
    extern const SettingsBool delta_lake_throw_on_engine_predicate_error;
    extern const SettingsBool delta_lake_enable_engine_predicate;
    extern const SettingsMilliseconds delta_lake_snapshot_load_timeout_ms;
    extern const SettingsSeconds max_execution_time;
}

namespace ProfileEvents
{
    extern const Event DeltaLakePartitionPrunedFiles;
    extern const Event DeltaLakeSnapshotInitializations;
    extern const Event DeltaLakeScannedFiles;
}

namespace DB::FailPoints
{
    extern const char delta_kernel_force_stale_token_error[];
    extern const char delta_kernel_snapshot_load_pause[];
    extern const char delta_kernel_snapshot_load_worker_dropped[];
}

namespace CurrentMetrics
{
    extern const Metric DeltaLakeSnapshotLoadsStuck;
    extern const Metric DeltaLakeSnapshotLoadWorkers;
}

namespace DeltaLake
{

namespace
{

/// A file's `numRecords` statistic counts rows that a deletion vector still logically removes,
/// so it is not a row count for such a file.
bool hasDeletionVector(::SharedDvInfo * dv_info_ptr)
{
    return dv_info_ptr && ::dv_info_has_vector(dv_info_ptr);
}

}

class TableSnapshot::Iterator final : public DB::IObjectIterator, private DB::WithContext
{
private:
    /// Struct to hold ObjectInfo along with FFI handles for lazy parsing
    struct ScannedDataFile
    {
        DB::ObjectInfoPtr object;
        KernelDvInfo dv_info_handle;
        std::optional<KernelExpression> transform_handle;

        ScannedDataFile(
            DB::ObjectInfoPtr object_,
            KernelDvInfo dv_info_,
            std::optional<KernelExpression> transform_)
            : object(std::move(object_))
            , dv_info_handle(std::move(dv_info_))
            , transform_handle(std::move(transform_))
        {}
    };

public:
    using UpdateStatsFunc = std::function<void(SnapshotStats &&)>;

    Iterator(
        std::shared_ptr<KernelSnapshotState> kernel_snapshot_state_,
        KernelHelperPtr helper_,
        const ReadSchema & read_schema_,
        const TableSchema & table_schema_,
        const DB::NameToNameMap & physical_names_map_,
        const DB::Names & partition_columns_,
        const DB::ActionsDAG * filter_,
        DB::IDataLakeMetadata::FileProgressCallback callback_,
        size_t list_batch_size_,
        bool enable_expression_visitor_logging_,
        bool throw_on_engine_predicate_error_,
        bool enable_engine_predicate_,
        DB::ContextPtr query_context_,
        UpdateStatsFunc update_stats_func_,
        LoggerPtr log_)
        : DB::WithContext(query_context_)
        , kernel_snapshot_state(kernel_snapshot_state_)
        , captured_credentials_fingerprint(kernel_snapshot_state_->credentials_fingerprint)
        , helper(helper_)
        , read_schema(read_schema_)
        , table_schema(table_schema_)
        , expression_schema(table_schema_)
        , partition_columns(partition_columns_)
        , callback(callback_)
        , list_batch_size(list_batch_size_)
        , log(log_)
        , enable_expression_visitor_logging(enable_expression_visitor_logging_)
        , throw_on_engine_predicate_error(throw_on_engine_predicate_error_)
        , enable_engine_predicate(enable_engine_predicate_)
        , update_stats_func(update_stats_func_)
    {
        if (filter_)
        {
            filter = filter_->clone();
            pruner.emplace(
                *filter,
                table_schema_,
                partition_columns_,
                physical_names_map_,
                DB::Context::getGlobalContextInstance());

            LOG_TEST(log, "Using filter expression");
        }
        else
        {
            LOG_TEST(log, "No filter expression passed");
        }

        if (!physical_names_map_.empty())
        {
            /// The fields of structs have physical names too, as in the columns read from the data files: a requested
            /// subcolumn (e.g. `c-t.c-t-x` for `t.x`) is found by its physical name in the type of the transform output.
            for (auto & [name, type] : expression_schema)
            {
                const auto logical_path = appendToLogicalPath({}, name);
                name = getPhysicalName(logical_path, physical_names_map_);
                type = replaceTypeNamesToPhysicalRecursively(type, logical_path, name, physical_names_map_);
            }

            for (auto & name : partition_columns)
                name = getPhysicalName(appendToLogicalPath({}, name), physical_names_map_);
        }

        thread = ThreadFromGlobalPool(
            DB::attachedJob(DB::ThreadName::DATALAKE_TABLE_SNAPSHOT, [&]
            {
                /// Attached to the query thread group, to have the query id in logs and metrics from scanDataFunc.
                scanDataFunc();
            }));
    }

    ~Iterator() override
    {
        {
            /// Under the mutex, so that the scanning thread does not miss the notification between checking
            /// the condition and starting to wait.
            std::lock_guard lock(next_mutex);
            shutdown.store(true);
        }
        schedule_next_batch_cv.notify_one();
        if (thread.joinable())
            thread.join();
    }

    const std::string & getTableLocation() const { return helper->getTableLocation(); }

    /// Called on the scanning thread. Under the mutex, so that `next` does not miss the notification between
    /// checking the condition and starting to wait, and reads `scan_exception` after it is set.
    void setScanException()
    {
        std::lock_guard lock(next_mutex);
        if (!scan_exception)
        {
            scan_exception = std::current_exception();
            shutdown = true;
        }
    }

    void initScanState()
    {
        if (filter.has_value() && enable_engine_predicate)
        {
            auto predicate = getEnginePredicate(filter.value(), engine_predicate_exception, getContext(), table_schema);
            scan = KernelUtils::unwrapResult(
                ::scan(
                    kernel_snapshot_state->snapshot.get(),
                    kernel_snapshot_state->engine.get(),
                    predicate.get(),
                    /* schema */nullptr),
                "scan");
        }
        else
        {
            scan = KernelUtils::unwrapResult(
                ::scan(
                    kernel_snapshot_state->snapshot.get(),
                    kernel_snapshot_state->engine.get(),
                    /* predicate */nullptr,
                    /* schema */nullptr),
                "scan");
        }

        scan_data_iterator = KernelUtils::unwrapResult(
            ::scan_metadata_iter_init(kernel_snapshot_state->engine.get(), scan.get()),
            "scan_metadata_iter_init");
    }

    /// One-shot retry on stale-credentials errors. Safe only when no files have been
    /// enqueued yet — replaying would emit duplicates to the consumer.
    bool tryRefreshAndRetryScanState(const DB::Exception & e)
    {
        if (e.code() != DB::ErrorCodes::DELTA_KERNEL_ERROR)
            return false;
        const auto & msg = e.message();
        const bool stale_credentials_error =
            msg.contains("ExpiredToken")
            || msg.contains("InvalidToken")
            || msg.contains("TokenRefreshRequired");
        if (!stale_credentials_error)
            return false;

        {
            std::lock_guard lock(next_mutex);
            if (total_data_files > 0)
            {
                LOG_INFO(
                    log,
                    "Cannot safely retry DeltaLake scan iteration after stale-credentials error: "
                    "{} data file(s) already enqueued for the consumer. Propagating exception.",
                    total_data_files);
                return false;
            }
        }

        /// Two paths can yield fresh credentials:
        ///   1. Catalog-vended providers (Glue / Unity / REST) — `refreshCredentials`
        ///      explicitly swaps the underlying S3 client.
        ///   2. Rotating S3 providers (assume-role, web-identity, IMDS) — the C++ SDK
        ///      auto-refreshes its cached session on `getCredentials` when the cached
        ///      session expiry has passed. In that case the fingerprint changes versus
        ///      what we captured at engine-build time, without any callback firing.
        const bool refreshed_via_callback = helper->refreshCredentials();
        const DB::UInt128 post_fingerprint = helper->getCredentialsFingerprint();
        const bool fingerprint_drifted = post_fingerprint != captured_credentials_fingerprint;

        if (!refreshed_via_callback && !fingerprint_drifted)
        {
            LOG_INFO(
                log,
                "Delta kernel reported stale credentials during scan iteration, but neither "
                "a catalog refresh callback nor SDK-side credential rotation produced fresh "
                "credentials. Propagating exception.");
            return false;
        }

        LOG_INFO(
            log,
            "Delta kernel reported stale credentials during scan iteration; rebuilding "
            "scan state (refreshed via callback: {}, fingerprint drifted: {}). Original error: {}",
            refreshed_via_callback, fingerprint_drifted, msg);

        /// Through the interruptible load, so the rebuild stays killable on this thread too. The scope of the
        /// entrypoint lives on the thread which created the iterator; bound the rebuild by the same context.
        SnapshotLoadContextScope snapshot_load_context_scope(getContext());
        kernel_snapshot_state = loadKernelSnapshotState(
            helper, std::optional<size_t>(kernel_snapshot_state->snapshot_version), log);
        captured_credentials_fingerprint = kernel_snapshot_state->credentials_fingerprint;
        scan = KernelScan();
        scan_data_iterator = KernelScanDataIterator();
        return true;
    }

    void scanDataFunc()
    {
        bool retried = false;
        try
        {
            while (true)
            {
                try
                {
                    initScanState();

                    LOG_TEST(log, "Starting iterator loop (predicate exception: {})", bool(engine_predicate_exception));

                    while (!shutdown.load())
                    {
                        bool have_scan_data_res = KernelUtils::unwrapResult(
                            ::scan_metadata_next(scan_data_iterator.get(), this, visitData),
                            "scan_metadata_next");

                        if (have_scan_data_res)
                        {
                            std::unique_lock lock(next_mutex);
                            LOG_TEST(
                                log, "List batch size is {}/{}, shutdown: {}",
                                data_files.size(),
                                list_batch_size ? DB::toString(list_batch_size) : "Unlimitted",
                                shutdown.load());

                            if (!shutdown.load() && list_batch_size && data_files.size() >= list_batch_size)
                            {
                                schedule_next_batch_cv.wait(
                                    lock,
                                    [&]() { return (data_files.size() < list_batch_size) || shutdown.load(); });
                            }
                        }
                        else
                        {
                            {
                                std::lock_guard lock(next_mutex);
                                iterator_finished = true;
                                LOG_TEST(log, "Set finished");
                            }
                            data_files_cv.notify_all();

                            LOG_TRACE(
                                log, "All data files at version {} were listed "
                                "(scan exception: {}, total data files: {}, total rows: {}, total bytes: {})",
                                kernel_snapshot_state->snapshot_version,
                                bool(scan_exception),
                                total_data_files,
                                total_rows ? DB::toString(*total_rows) : "Unknown",
                                total_bytes);

                            if (update_stats_func
                                && !scan_exception
                                && (!filter.has_value() || !enable_engine_predicate))
                            {
                                update_stats_func(SnapshotStats{
                                    .total_bytes = total_bytes,
                                    /// total_rows is an optional statistic, but total_bytes is obligatory.
                                    .total_rows = total_rows
                                });
                            }
                            return;
                        }
                    }
                    return;
                }
                catch (const DB::Exception & e)
                {
                    if (retried || !tryRefreshAndRetryScanState(e))
                        throw;
                    retried = true;
                }
            }
        }
        catch (...) // Ok: exception saved via setScanException for later handling
        {
            setScanException();
            data_files_cv.notify_all();
            LOG_DEBUG(log, "Exception during scan_metadata_next");
        }
    }

    size_t estimatedKeysCount() override
    {
        /// For now do the same as StorageObjectStorageSource::GlobIterator.
        /// TODO: is it possible to do a precise estimation?
        return std::numeric_limits<size_t>::max();
    }

    std::optional<UInt64> getSnapshotVersion() const override
    {
        return kernel_snapshot_state->snapshot_version;
    }

    DB::ObjectInfoPtr next(size_t) override
    {
        while (true)
        {
            std::optional<ScannedDataFile> scan_item;
            {
                std::unique_lock lock(next_mutex);

                if (!iterator_finished && data_files.empty() && !shutdown)
                {
                    LOG_TEST(log, "Waiting for next data file");
                    schedule_next_batch_cv.notify_one();
                    data_files_cv.wait(lock, [&]() { return !data_files.empty() || iterator_finished || shutdown.load(); });
                }

                if (engine_predicate_exception && throw_on_engine_predicate_error)
                    std::rethrow_exception(engine_predicate_exception);

                if (scan_exception)
                    std::rethrow_exception(scan_exception);

                if (data_files.empty() || shutdown)
                {
                    LOG_TEST(log, "Data files: {}", data_files.size());
                    return nullptr;
                }

                LOG_TEST(log, "Current data files: {}", data_files.size());

                scan_item = std::move(data_files.front());
                data_files.pop_front();
            }

            schedule_next_batch_cv.notify_one();

            auto object = std::move(scan_item->object);

            /// Needed for partition values.
            parseTransformHandle(*scan_item, object);
            if (pruner.has_value() && pruner->canBePruned(*object))
            {
                ProfileEvents::increment(ProfileEvents::DeltaLakePartitionPrunedFiles);

                LOG_TEST(log, "Skipping file {} according to partition pruning", object->getPath());
                continue;
            }

            parseDVHandle(*scan_item, object);

            if (callback)
                callback(DB::FileProgress(0, object->getFileSizeHint().value_or(0)));
            return object;
        }
    }

    void parseTransformHandle(ScannedDataFile & scan_item, DB::ObjectInfoPtr & object)
    {
        auto & metadata = object->data_lake_metadata;
        chassert(metadata.has_value());

        if (scan_item.transform_handle.has_value())
        {
            if (!partition_columns.empty())
            {
                metadata->schema_transform = visitScanCallbackExpression(
                    scan_item.transform_handle->get(),
                    read_schema,
                    expression_schema,
                    enable_expression_visitor_logging);

                LOG_TEST(
                    log,
                    "Parsed transform for file: {}, transform: {}",
                    object->getPath(),
                    metadata->schema_transform->dumpNames());
            }
        }
    }

    void parseDVHandle(ScannedDataFile & scan_item, DB::ObjectInfoPtr & object)
    {
        auto & metadata = object->data_lake_metadata;
        chassert(metadata.has_value());

        if (auto * dv_info_ptr = scan_item.dv_info_handle.get(); dv_info_ptr && ::dv_info_has_vector(dv_info_ptr))
        {
            /// `row_indexes_from_dv` returns a vector of row indexes
            /// that should be *removed* from the result set
            ::KernelRowIndexArray row_indexes = KernelUtils::unwrapResult(
                ::row_indexes_from_dv(
                    dv_info_ptr,
                    kernel_snapshot_state->engine.get(),
                    KernelUtils::toDeltaString(getTableLocation())),
                "row_indexes_from_dv");

            SCOPE_EXIT({
                ::free_row_indexes(row_indexes);
            });

            if (row_indexes.len > 0)
            {
                LOG_TEST(log, "Row indexes size {} for file {}", row_indexes.len, object->getPath());

                auto bitmap = std::make_shared<DB::DataLakeObjectMetadata::ExcludedRows>();
                for (size_t i = 0; i < row_indexes.len; ++i)
                {
                    bitmap->add(row_indexes.ptr[i]);
                }
                metadata->excluded_rows = std::move(bitmap);
            }
        }
    }

    static void visitData(
        void * engine_context,
        ::SharedScanMetadata * scan_metadata)
    {
        auto * iter = static_cast<Iterator *>(engine_context);
        /// Release the handle on all exit paths to avoid leaking it.
        SCOPE_EXIT({
            ::free_scan_metadata(scan_metadata);
        });
        /// Runs inside Rust's `scan_metadata_next`: a C++ exception must not cross the `extern "C"`
        /// frame, so store it (like `scanCallback`) and let `scanDataFunc` rethrow after it returns.
        try
        {
            KernelUtils::unwrapResult(
                ::visit_scan_metadata(
                    scan_metadata,
                    iter->kernel_snapshot_state->engine.get(),
                    engine_context,
                    Iterator::scanCallback),
                "visit_scan_metadata");
        }
        catch (...) // Ok: exception saved via setScanException, rethrown by scanDataFunc
        {
            iter->setScanException();
            iter->data_files_cv.notify_all();
        }
    }

    static bool scanCallback(
        ::NullableCvoid engine_context,
        struct ::KernelStringSlice path,
        int64_t size,
        int64_t /*mod_time*/,
        const ::Stats * stats,
        ::SharedDvInfo * dv_info,
        ::SharedExpression * transform,
        const struct ::CStringMap * deprecated)
    {
        try
        {
            return scanCallbackImpl(engine_context, path, size, stats, dv_info, transform, deprecated);
        }
        catch (...)
        {
            auto * context = static_cast<TableSnapshot::Iterator *>(engine_context);
            /// We cannot allow to throw exceptions from ScanCallback,
            /// otherwise delta-kernel will panic and call terminate.
            context->setScanException();
            context->data_files_cv.notify_all();

            return false;  /// Stop iteration on exception
        }
    }

    static bool scanCallbackImpl(
        ::NullableCvoid engine_context,
        struct ::KernelStringSlice path,
        int64_t size,
        const ::Stats * stats,
        ::SharedDvInfo * dv_info,
        ::SharedExpression * transform,
        const struct ::CStringMap * /* deprecated */)
    {
        /// Wrap handles in RAII immediately to ensure cleanup on any exit path
        KernelDvInfo dv_info_handle(dv_info);
        std::optional<KernelExpression> transform_handle;
        if (transform)
            transform_handle.emplace(transform);

        /// Read before `dv_info_handle` is moved into `data_files` below.
        const bool has_deletion_vector = hasDeletionVector(dv_info_handle.get());

        auto * context = static_cast<TableSnapshot::Iterator *>(engine_context);
        if (context->shutdown)
        {
            LOG_TEST(
                context->log, "Callback: shutdown detected at first check");

            context->data_files_cv.notify_all();
            return false; /// Break iteration
        }

        if (context->list_batch_size > 0)
        {
            std::unique_lock lock(context->next_mutex);
            if (context->data_files.size() >= context->list_batch_size
                && !context->shutdown.load())
            {
                LOG_TEST(
                    context->log, "Callback pausing: queue size {}/{}",
                    context->data_files.size(), context->list_batch_size);

                context->schedule_next_batch_cv.wait(lock, [&]()
                {
                    return (context->data_files.size() < context->list_batch_size)
                        || context->shutdown.load();
                });
            }

            if (context->shutdown.load())
            {
                LOG_TEST(
                    context->log,
                    "Callback: shutdown detected after queue wait");

                context->data_files_cv.notify_all();
                return false; /// Break iteration
            }
        }

        ProfileEvents::increment(ProfileEvents::DeltaLakeScannedFiles);

        std::string full_path = context->helper->resolveDataFilePath(KernelUtils::fromDeltaString(path), context->getContext());
        DB::ObjectInfoPtr object = size > 0
            ? std::make_shared<DB::ObjectInfoWithFileSizeHint>(DB::RelativePathWithMetadata(std::move(full_path)), static_cast<size_t>(size))
            : std::make_shared<DB::ObjectInfo>(DB::RelativePathWithMetadata(std::move(full_path)));
        object->data_lake_metadata.emplace();
        if (stats)
            object->data_lake_metadata->num_rows = stats->num_records;

        LOG_TEST(
            context->log,
            "Scanned file: {}, size: {}, num records: {}",
            object->getPath(), size, stats ? DB::toString(stats->num_records) : "Unknown");

        {
            std::lock_guard lock(context->next_mutex);
            context->data_files.emplace_back(std::move(object), std::move(dv_info_handle), std::move(transform_handle));
        }

        context->total_data_files += 1;
        context->total_bytes += size;
        if (stats && !has_deletion_vector && context->total_rows.has_value())
            context->total_rows.value() += stats->num_records;
        else
            context->total_rows = std::nullopt;

        context->data_files_cv.notify_one();
        return true;  /// Continue iteration
    }

private:
    using KernelScan = KernelPointerWrapper<::SharedScan, ::free_scan>;
    using KernelScanDataIterator = KernelPointerWrapper<::SharedScanMetadataIterator, ::free_scan_metadata_iter>;

    std::shared_ptr<KernelSnapshotState> kernel_snapshot_state;
    /// Fingerprint of the credentials embedded in `kernel_snapshot_state` at build time.
    /// Used by the retry path to detect SDK-side auto-refresh of rotating S3 providers
    /// (assume-role, web-identity, IMDS) — those have no `credentials_refresh_callback`,
    /// but `helper->getCredentialsFingerprint()` re-reads from the live S3 client and
    /// reflects any refresh the SDK performed transparently between attempts.
    DB::UInt128 captured_credentials_fingerprint;
    KernelScan scan;
    KernelScanDataIterator scan_data_iterator;
    std::optional<PartitionPruner> pruner;
    std::optional<DB::ActionsDAG> filter;

    KernelHelperPtr helper;
    DB::NamesAndTypesList read_schema;
    /// The logical schema of the table, for the engine predicate.
    const DB::NamesAndTypesList table_schema;
    DB::NamesAndTypesList expression_schema;
    DB::Names partition_columns;
    const DB::IDataLakeMetadata::FileProgressCallback callback;
    const size_t list_batch_size;
    const LoggerPtr log;
    const bool enable_expression_visitor_logging;
    const bool throw_on_engine_predicate_error;
    const bool enable_engine_predicate;
    const UpdateStatsFunc update_stats_func;

    std::exception_ptr scan_exception;
    std::exception_ptr engine_predicate_exception;

    /// Whether scanDataFunc should stop scanning.
    /// Set in destructor.
    std::atomic<bool> shutdown = false;
    /// A CV to notify that new data_files are available.
    std::condition_variable data_files_cv;
    /// A flag meaning that all data files were scanned
    /// and data scanning thread is finished.
    bool iterator_finished = false;

    std::optional<size_t> total_rows = 0;
    size_t total_bytes = 0;
    size_t total_data_files = 0;

    /// A CV to notify data scanning thread to continue,
    /// as current data batch is fully read.
    std::condition_variable schedule_next_batch_cv;

    std::deque<ScannedDataFile> data_files;
    std::mutex next_mutex;

    /// A thread for async data scanning.
    ThreadFromGlobalPool thread;
};

TableSnapshot::TableSnapshot(
    std::optional<size_t> version_,
    KernelHelperPtr helper_,
    DB::ObjectStoragePtr object_storage_,
    LoggerPtr log_)
    : helper(helper_)
    , object_storage(object_storage_)
    , log(log_)
    , snapshot_version_to_read(version_)
{
    chassert(object_storage);
}

size_t TableSnapshot::getVersion() const
{
    initOrUpdateSnapshot();
    std::lock_guard lock(mutex);
    return getVersionUnlocked();
}

TableSnapshot::VersionAndTableId TableSnapshot::getVersionAndTableId() const
{
    initOrUpdateSnapshot();
    std::lock_guard lock(mutex);
    auto state = getKernelSnapshotState();
    return VersionAndTableId{.version = state->snapshot_version, .table_id = state->table_id};
}

bool TableSnapshot::isAbandonedWithoutWaiters() const
{
    std::lock_guard lock(mutex);
    return !kernel_snapshot_state && inflight_load
        && inflight_load->state.load() == InflightSnapshotLoad::State::Abandoned
        && inflight_load->waiters.load() == 0;
}

bool TableSnapshot::isInitialized() const
{
    return has_kernel_snapshot_state.load();
}

size_t TableSnapshot::getVersionUnlocked() const
{
    return getKernelSnapshotState()->snapshot_version;
}

TableSnapshot::SnapshotStats TableSnapshot::getSnapshotStats() const
{
    for (size_t attempt = 0;; ++attempt)
    {
        initOrUpdateSnapshot();

        std::lock_guard lock(mutex);
        if (snapshot_stats.has_value())
            return snapshot_stats.value();

        const auto pre_fingerprint = kernel_state_credentials_fingerprint;
        try
        {
            snapshot_stats = getSnapshotStatsImpl();
        }
        catch (const DB::Exception & e)
        {
            if (attempt > 0 || !tryRefreshAfterStaleTokenError(e, pre_fingerprint, "stats scan"))
                throw;
            /// Rebuild the engine in the next `initOrUpdateSnapshot` and retry.
            kernel_state_needs_rebuild = true;
            continue;
        }
        LOG_TEST(
            log, "Updated statistics for snapshot version {}",
            getVersionUnlocked());
        return snapshot_stats.value();
    }
}

TableSnapshot::SnapshotStats TableSnapshot::getSnapshotStatsImpl() const
{
    auto state = getKernelSnapshotState();

    KernelScan fallback_scan;
    fallback_scan = KernelUtils::unwrapResult(
        ::scan(
            state->snapshot.get(),
            state->engine.get(),
            /* predicate */nullptr,
            /* schema */nullptr),
        "scan");

    KernelScanMetadataIterator fallback_scan_data_iterator;
    fallback_scan_data_iterator = KernelUtils::unwrapResult(
        ::scan_metadata_iter_init(
            state->engine.get(), fallback_scan.get()),
        "scan_metadata_iter_init");

    struct StatsVisitor
    {
        explicit StatsVisitor(::SharedExternEngine * engine_) : engine(engine_) {}

        ::SharedExternEngine * const engine;
        size_t total_data_files = 0;
        size_t total_bytes = 0;
        /// Not all writers add rows count to metadata
        std::optional<size_t> total_rows = 0;
        /// Set when `visitData` catches an exception; rethrown by the caller after
        /// `scan_metadata_next` returns (the callback runs inside a Rust `extern "C"` frame).
        std::exception_ptr exception;

        static bool visit(
            ::NullableCvoid engine_context,
            struct ::KernelStringSlice /* path */,
            int64_t size,
            int64_t /* mod_time */,
            const ::Stats * stats,
            ::SharedDvInfo * dv_info,
            ::SharedExpression * transform,
            const struct ::CStringMap * /* deprecated */)
        {
            /// Wrap handles in RAII immediately to ensure cleanup on any exit path
            /// TODO: Actually we do not need any transforms/dv_info to exist here,
            /// so it would be better to implement in delta-kernel scanCallback
            /// which will only collect stats.
            KernelDvInfo dv_info_handle(dv_info);
            std::optional<KernelExpression> transform_handle;
            if (transform)
                transform_handle.emplace(transform);

            auto * visitor = static_cast<StatsVisitor *>(engine_context);
            visitor->total_data_files += 1;
            visitor->total_bytes += static_cast<size_t>(size);
            if (stats && !hasDeletionVector(dv_info_handle.get()) && visitor->total_rows.has_value())
                visitor->total_rows.value() += stats->num_records;
            else
                visitor->total_rows = std::nullopt;
            return true;
        }

        static void visitData(void * engine_context, ::SharedScanMetadata * scan_metadata)
        {
            auto * visitor = static_cast<StatsVisitor *>(engine_context);
            /// Release the handle on all exit paths to avoid leaking it.
            SCOPE_EXIT({
                ::free_scan_metadata(scan_metadata);
            });
            /// Runs inside Rust's `scan_metadata_next`: a C++ exception must not cross the
            /// `extern "C"` frame, so store it and let the caller rethrow after the call returns.
            try
            {
                KernelUtils::unwrapResult(
                    ::visit_scan_metadata(
                        scan_metadata,
                        visitor->engine,
                        engine_context,
                        StatsVisitor::visit),
                    "visit_scan_metadata");
            }
            catch (...)
            {
                visitor->exception = std::current_exception();
            }
        }
    };

    StatsVisitor visitor(state->engine.get());

    while (true)
    {
        bool have_scan_data = KernelUtils::unwrapResult(
            ::scan_metadata_next(
                fallback_scan_data_iterator.get(),
                &visitor,
                StatsVisitor::visitData),
            "scan_metadata_next");

        /// Rethrow only now that `scan_metadata_next` has returned to C++ (see `visitData`).
        if (visitor.exception)
            std::rethrow_exception(visitor.exception);

        if (!have_scan_data)
            break;
    }

    LOG_TEST(
        log, "Snapshot at version {} data files: {}, total rows: {}, total bytes: {}",
        state->snapshot_version,
        visitor.total_data_files,
        visitor.total_rows ? DB::toString(*visitor.total_rows) : "Unknown",
        visitor.total_bytes);

    return SnapshotStats{
        .total_bytes = visitor.total_bytes,
        /// total_rows is an optional statistic, but total_bytes is obligatory.
        .total_rows = visitor.total_rows,
    };
}

std::optional<size_t> TableSnapshot::getTotalRows() const
{
    return getSnapshotStats().total_rows;
}

std::optional<size_t> TableSnapshot::getTotalBytes() const
{
    return getSnapshotStats().total_bytes;
}

bool TableSnapshot::tryRefreshAfterStaleTokenError(
    const DB::Exception & e,
    DB::UInt128 pre_fingerprint,
    const char * context_for_log) const
{
    if (e.code() != DB::ErrorCodes::DELTA_KERNEL_ERROR)
        return false;
    const auto & msg = e.message();
    const bool stale_credentials_error =
        msg.contains("ExpiredToken")
        || msg.contains("InvalidToken")
        || msg.contains("TokenRefreshRequired");
    if (!stale_credentials_error)
        return false;

    const bool refreshed_via_callback = helper->refreshCredentials();
    const auto post_fingerprint = helper->getCredentialsFingerprint();
    const bool fingerprint_drifted = post_fingerprint != pre_fingerprint;
    if (!refreshed_via_callback && !fingerprint_drifted)
        return false;

    LOG_INFO(
        log,
        "Delta kernel reported stale credentials during {}; rebuilding "
        "(refreshed via callback: {}, fingerprint drifted: {}). Original error: {}",
        context_for_log, refreshed_via_callback, fingerprint_drifted, msg);
    return true;
}

namespace
{
    /// A shared future rethrows one exception object to every waiter, and callers add to its message
    /// as it propagates: each waiter gets a copy of its own.
    template <typename T>
    T getForThisWaiter(const std::shared_future<T> & future)
    {
        try
        {
            return future.get();
        }
        catch (...)
        {
            std::rethrow_exception(DB::copyMutableException(std::current_exception()));
        }
    }
}

void TableSnapshot::initOrUpdateSnapshot() const
{
    std::unique_lock lock(mutex);

    /// Rebuild when credentials rotate so the engine never outlives its embedded STS token.
    const auto current_credentials_fingerprint = helper->getCredentialsFingerprint();
    if (kernel_snapshot_state && !kernel_state_needs_rebuild
        && current_credentials_fingerprint == kernel_state_credentials_fingerprint)
        return;

    ProfileEvents::increment(ProfileEvents::DeltaLakeSnapshotInitializations);

    LOG_TEST(
        log, "{}",
        kernel_snapshot_state ? "Rebuilding kernel snapshot state (credentials rotated)" : "Initializing snapshot");

    for (size_t attempt = 0;; ++attempt)
    {
        /// A sibling may have installed a state while this waiter handled a failed build.
        if (attempt > 0 && kernel_snapshot_state && !kernel_state_needs_rebuild
            && helper->getCredentialsFingerprint() == kernel_state_credentials_fingerprint)
            break;

        /// Pin rebuilds to the installed version, so an object never changes its version.
        const std::optional<size_t> version_to_build = kernel_snapshot_state
            ? std::optional<size_t>(kernel_snapshot_state->snapshot_version)
            : snapshot_version_to_read;

        /// Queries share one in-flight build. A load nobody waits for any more may be stuck for
        /// good, so it is restarted, but only for a pinned version (the result is the same version);
        /// a latest-version object is replaced by the metadata layer instead.
        auto load = inflight_load;
        const bool given_up = load && load->state.load() == InflightSnapshotLoad::State::Abandoned
            && load->waiters.load() == 0;
        if (!load || (version_to_build.has_value() && given_up))
        {
            load = startKernelSnapshotLoad(helper, version_to_build);
            inflight_load = load;
        }

        /// Registered and unregistered under the mutex, consistently with the `given_up` check.
        load->waiters.fetch_add(1, std::memory_order_relaxed);

        /// Wait outside the mutex, so that every waiter stays killable.
        lock.unlock();
        try
        {
            waitForSnapshotLoad(*load, *helper);
        }
        catch (...)
        {
            lock.lock();
            if (load->waiters.fetch_sub(1, std::memory_order_relaxed) == 1)
                markAbandoned(*load, *helper, log);
            throw;
        }
        lock.lock();
        load->waiters.fetch_sub(1, std::memory_order_relaxed);

        /// A superseded load may install only while nothing is installed; afterwards only the
        /// registered load may replace the state, so an object never changes its version.
        const bool is_current_load = (inflight_load == load);
        if (is_current_load)
            inflight_load = nullptr;

        std::shared_ptr<KernelSnapshotState> built;
        try
        {
            built = getForThisWaiter(load->future);
        }
        catch (const DB::Exception & e)
        {
            /// Against the credentials the build used: the client may have rotated meanwhile.
            if (attempt > 0 || !tryRefreshAfterStaleTokenError(e, load->credentials_fingerprint, "snapshot init"))
                throw;
            continue;
        }
        if (!is_current_load && kernel_snapshot_state)
            break;  /// Already installed by the registered load (or a sibling waiter): keep it.
        kernel_snapshot_state = built;
        has_kernel_snapshot_state.store(true);
        kernel_state_credentials_fingerprint = built->credentials_fingerprint;
        kernel_state_needs_rebuild = false;
        break;
    }

    LOG_TRACE(
        log, "Initialized snapshot. Snapshot version: {}",
        kernel_snapshot_state->snapshot_version);
}

namespace
{
    /// Cap on live snapshot-load workers, stuck ones included: a share of the global thread pool,
    /// at most 128, always leaving two pool threads free (0 for a pool of 2 or fewer).
    Int64 maxSnapshotLoadWorkers()
    {
        const auto pool_size = static_cast<Int64>(GlobalThreadPool::instance().getMaxThreads());
        return std::clamp<Int64>(std::min<Int64>(std::max<Int64>(pool_size / 8, 1), pool_size - 2), 0, 128);
    }
    std::atomic<Int64> snapshot_load_worker_permits{0};
}

std::shared_ptr<TableSnapshot::InflightSnapshotLoad> TableSnapshot::startKernelSnapshotLoad(
    KernelHelperPtr kernel_helper, std::optional<size_t> version_to_build)
{
    /// The kernel FFI has no cancellation hook, so a stuck call could not be killed (#117280).
    /// It runs on a worker thread which never touches `this` and may outlive every waiter.

    /// Owns the worker permit and answers the waiters. It lives in the scheduled job, so it is also
    /// destroyed when the pool drops the job without running it (setting up the pool thread can
    /// throw): the permit is returned and the waiters get an error either way.
    struct Job : private boost::noncopyable
    {
        std::shared_ptr<InflightSnapshotLoad> load = std::make_shared<InflightSnapshotLoad>();
        std::promise<std::shared_ptr<KernelSnapshotState>> result;
        std::string table_location;
        bool answered = false;
        bool holds_permit = false;

        ~Job()
        {
            if (!answered)
            {
                try
                {
                    result.set_exception(std::make_exception_ptr(DB::Exception(
                        DB::ErrorCodes::CANNOT_SCHEDULE_TASK,
                        "The worker thread loading the snapshot of the Delta Lake table at {} did not start",
                        table_location)));
                }
                catch (...)
                {
                    /// The broken promise still answers the waiters.
                    DB::tryLogCurrentException(__PRETTY_FUNCTION__);
                }
            }
            if (!holds_permit)
                return;
            /// If every waiter already gave up, undoing the stuck-load accounting is ours to do.
            if (load->state.exchange(InflightSnapshotLoad::State::Finished) == InflightSnapshotLoad::State::Abandoned)
                CurrentMetrics::sub(CurrentMetrics::DeltaLakeSnapshotLoadsStuck);
            CurrentMetrics::sub(CurrentMetrics::DeltaLakeSnapshotLoadWorkers);
            snapshot_load_worker_permits.fetch_sub(1, std::memory_order_relaxed);
        }
    };
    auto job = std::make_shared<Job>();
    job->table_location = kernel_helper->getTableLocation();
    auto load = job->load;
    load->future = job->result.get_future().share();

    /// Reserve a permit before launching, so the bound holds under concurrency.
    const Int64 max_workers = maxSnapshotLoadWorkers();
    if (max_workers == 0)
        throw DB::Exception(
            DB::ErrorCodes::CANNOT_SCHEDULE_TASK,
            "Refusing to load the snapshot of the Delta Lake table at {}: the global thread pool is too small "
            "(max_thread_pool_size = {}) to run a snapshot-load worker without starving other tasks",
            kernel_helper->getTableLocation(), GlobalThreadPool::instance().getMaxThreads());
    if (snapshot_load_worker_permits.fetch_add(1, std::memory_order_relaxed) >= max_workers)
    {
        snapshot_load_worker_permits.fetch_sub(1, std::memory_order_relaxed);
        throw DB::Exception(
            DB::ErrorCodes::CANNOT_SCHEDULE_TASK,
            "Refusing to load the snapshot of the Delta Lake table at {}: {} snapshot-load workers are "
            "already running or stuck inside delta-kernel ({} of them were given up by their queries, "
            "see the DeltaLakeSnapshotLoadsStuck metric); not starting another one until a worker returns",
            kernel_helper->getTableLocation(), max_workers,
            CurrentMetrics::get(CurrentMetrics::DeltaLakeSnapshotLoadsStuck));
    }
    /// From here on the job returns the permit when it is destroyed, whether it ran or not.
    job->holds_permit = true;
    CurrentMetrics::add(CurrentMetrics::DeltaLakeSnapshotLoadWorkers);

    /// The build is shared, so it gets its own thread group: the starting query's context keeps the
    /// kernel's log lines attributed to it, but its memory limits do not apply to other waiters.
    DB::ThreadGroupPtr thread_group;
    DB::ContextPtr group_context = DB::CurrentThread::tryGetQueryContext();
    if (!group_context)
        group_context = DB::Context::getGlobalContextInstance();
    if (group_context)
    {
        thread_group = std::make_shared<DB::ThreadGroup>(group_context, /* os_threads_nice_value */ 0);
        thread_group->memory_tracker.setDescription("Delta Lake snapshot load");
        thread_group->memory_tracker.setParent(&total_memory_tracker);
    }
    else
        thread_group = DB::CurrentThread::getGroup();

    ThreadFromGlobalPool thread(
        [job, kernel_helper, version_to_build, thread_group]
        {
            /// Simulates the pool dropping the job before it runs (used by tests).
            fiu_do_on(DB::FailPoints::delta_kernel_snapshot_load_worker_dropped, { return; });

            DB::ThreadGroupSwitcher switcher(thread_group, DB::ThreadName::DATALAKE_TABLE_SNAPSHOT);
            try
            {
                /// Simulates a kernel call which never returns (used by tests).
                DB::FailPointInjection::pauseFailPoint(DB::FailPoints::delta_kernel_snapshot_load_pause);
                job->result.set_value(std::make_shared<KernelSnapshotState>(
                    *kernel_helper, version_to_build, job->load->credentials_fingerprint));
            }
            catch (...)
            {
                job->result.set_exception(std::current_exception());
            }
            job->answered = true;
        });
    /// Waiters wait on the future; the job keeps the worker's data alive.
    thread.detach();
    return load;
}

namespace
{
thread_local const SnapshotLoadContextScope * current_snapshot_load_context_scope = nullptr;
}

SnapshotLoadContextScope::SnapshotLoadContextScope(DB::ContextPtr context_)
    : context(std::move(context_))
    , previous(current_snapshot_load_context_scope)
{
    current_snapshot_load_context_scope = this;
}

SnapshotLoadContextScope::~SnapshotLoadContextScope()
{
    current_snapshot_load_context_scope = previous;
}

DB::ContextPtr SnapshotLoadContextScope::current()
{
    for (const auto * scope = current_snapshot_load_context_scope; scope; scope = scope->previous)
        if (scope->context)
            return scope->context;
    return nullptr;
}

void TableSnapshot::waitForSnapshotLoad(InflightSnapshotLoad & load, const IKernelHelper & kernel_helper)
{
    DB::QueryStatusPtr process_list_element;
    UInt64 timeout_ms = 0;
    Int64 max_execution_time_us = 0;
    /// The context of the entrypoint counts only if it belongs to a query. A storage is constructed with the global
    /// context, which has no process list element: using it would make the waiting query unkillable.
    auto context = SnapshotLoadContextScope::current();
    if (!context || !context->getProcessListElementSafe())
        context = DB::CurrentThread::tryGetQueryContext();
    if (!context)
        context = DB::Context::getGlobalContextInstance();
    if (context)
    {
        process_list_element = context->getProcessListElementSafe();
        const auto & settings = context->getSettingsRef();
        timeout_ms = settings[DB::Setting::delta_lake_snapshot_load_timeout_ms].totalMilliseconds();
        /// The limit of `QueryStatus` is copied from the settings of the outermost query; a subquery with its own
        /// `max_execution_time` is bounded here, from the start of the wait.
        if (process_list_element)
            max_execution_time_us = settings[DB::Setting::max_execution_time].totalMicroseconds();
    }

    Stopwatch watch;
    while (load.future.wait_for(std::chrono::milliseconds(100)) != std::future_status::ready)
    {
        /// Throws if the query was killed or `max_execution_time` is exceeded. Under
        /// `timeout_overflow_mode = 'break'` it returns false instead, but there is no partial
        /// snapshot to return, so throw in that case too.
        if ((process_list_element && !process_list_element->checkTimeLimit())
            || (max_execution_time_us > 0 && watch.elapsedMicroseconds() > static_cast<UInt64>(max_execution_time_us)))
            throw DB::Exception(
                DB::ErrorCodes::TIMEOUT_EXCEEDED,
                "Timeout exceeded while loading the snapshot of the Delta Lake table at {}: "
                "max_execution_time is exceeded",
                kernel_helper.getTableLocation());

        if (timeout_ms && watch.elapsedMilliseconds() >= timeout_ms)
            throw DB::Exception(
                DB::ErrorCodes::TIMEOUT_EXCEEDED,
                "Timeout exceeded while loading the snapshot of the Delta Lake table at {}: "
                "waited {} ms, delta_lake_snapshot_load_timeout_ms is {} ms",
                kernel_helper.getTableLocation(), watch.elapsedMilliseconds(), timeout_ms);
    }
}

void TableSnapshot::markAbandoned(InflightSnapshotLoad & load, const IKernelHelper & kernel_helper, const LoggerPtr & log)
{
    /// The worker keeps running and undoes the stuck-load count when the kernel call returns.
    auto expected = InflightSnapshotLoad::State::Running;
    if (load.state.compare_exchange_strong(expected, InflightSnapshotLoad::State::Abandoned))
    {
        CurrentMetrics::add(CurrentMetrics::DeltaLakeSnapshotLoadsStuck);
        LOG_WARNING(
            log,
            "Giving up waiting for the delta-kernel snapshot load of the table at {}: no waiter is left; "
            "the worker thread keeps running until the kernel call returns "
            "(stuck loads: {}, snapshot-load workers are capped at {})",
            kernel_helper.getTableLocation(),
            CurrentMetrics::get(CurrentMetrics::DeltaLakeSnapshotLoadsStuck), maxSnapshotLoadWorkers());
    }
}

std::shared_ptr<TableSnapshot::KernelSnapshotState> TableSnapshot::loadKernelSnapshotState(
    KernelHelperPtr kernel_helper, std::optional<size_t> version_to_build, const LoggerPtr & log)
{
    auto load = startKernelSnapshotLoad(kernel_helper, version_to_build);
    try
    {
        waitForSnapshotLoad(*load, *kernel_helper);
    }
    catch (...)
    {
        /// Not shared, so nobody else waits for it.
        markAbandoned(*load, *kernel_helper, log);
        throw;
    }
    return load->future.get();
}

std::shared_ptr<TableSnapshot::KernelSnapshotState> TableSnapshot::getKernelSnapshotState() const
{
    if (!kernel_snapshot_state)
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Kernel snapshot state is not initialized");
    return kernel_snapshot_state;
}

TableSnapshot::KernelSnapshotState::KernelSnapshotState(
    const IKernelHelper & helper_,
    std::optional<size_t> snapshot_version_,
    DB::UInt128 & used_credentials_fingerprint)
{
    /// Published before the kernel calls below, which may throw.
    auto * engine_builder = helper_.createBuilderWithFingerprint(credentials_fingerprint);
    used_credentials_fingerprint = credentials_fingerprint;

    /// Simulates the kernel rejecting the credentials the engine is built with. It fires after the
    /// fingerprint is published, like a real stale-token error, so the caller compares the refreshed
    /// credentials against the ones actually used and does not mistake an unset fingerprint for a rotation.
    fiu_do_on(DB::FailPoints::delta_kernel_force_stale_token_error,
    {
        ::free_engine_builder(engine_builder);
        throw DB::Exception(
            DB::ErrorCodes::DELTA_KERNEL_ERROR,
            "ExpiredToken: forced by delta_kernel_force_stale_token_error failpoint");
    });
    engine = KernelUtils::unwrapResult(::builder_build(engine_builder), "builder_build");

    using KernelSnapshotBuilder = KernelPointerWrapper<::ExclusiveSnapshotBuilder, ::free_snapshot_builder>;
    KernelSnapshotBuilder snapshot_builder(KernelUtils::unwrapResult(
        ::get_snapshot_builder(
            KernelUtils::toDeltaString(helper_.getTableLocation()),
            engine.get()),
        "get_snapshot_builder"));
    /// `snapshot_builder_with_version` takes the builder and returns it.
    if (snapshot_version_.has_value())
        snapshot_builder = ::snapshot_builder_with_version(snapshot_builder.release(), snapshot_version_.value());
    /// `snapshot_builder_build` consumes the handle, so release() prevents the RAII destructor
    /// from double-freeing on success. The destructor still frees on early exception paths.
    snapshot = KernelUtils::unwrapResult(
        ::snapshot_builder_build(snapshot_builder.release()),
        "snapshot_builder_build");

    snapshot_version = ::version(snapshot.get());

    {
        using KernelMetadata = KernelPointerWrapper<::SharedMetadata, ::free_metadata>;
        KernelMetadata metadata(::snapshot_get_metadata(snapshot.get()));

        struct TableIdVisitor
        {
            std::string table_id;
            /// The callback runs inside a Rust `extern "C"` frame, which a C++ exception must not cross.
            std::exception_ptr exception;

            static void visit(
                ::NullableCvoid context,
                ::KernelStringSlice id,
                const ::KernelStringSlice * /* name */,
                const ::KernelStringSlice * /* description */,
                ::KernelStringSlice /* format_provider */,
                bool /* has_created_time */,
                int64_t /* created_time_ms */)
            {
                auto * visitor = static_cast<TableIdVisitor *>(context);
                try
                {
                    visitor->table_id = KernelUtils::fromDeltaString(id);
                }
                catch (...)
                {
                    visitor->exception = std::current_exception();
                }
            }
        };
        TableIdVisitor visitor;
        ::visit_metadata(metadata.get(), &visitor, TableIdVisitor::visit);
        if (visitor.exception)
            std::rethrow_exception(visitor.exception);
        table_id = std::move(visitor.table_id);
    }

    scan = KernelUtils::unwrapResult(
        ::scan(snapshot.get(), engine.get(), /* predicate */{}, /* engine_schema */nullptr),
        "scan");
}

DB::ObjectIterator TableSnapshot::iterate(
    const DB::ActionsDAG * filter_dag,
    DB::IDataLakeMetadata::FileProgressCallback callback,
    size_t list_batch_size,
    DB::ContextPtr context)
{
    const auto & settings = context->getSettingsRef();
    initOrUpdateSnapshot();
    std::lock_guard lock(mutex);
    initOrUpdateSchemaIfChanged();
    auto state = getKernelSnapshotState();
    auto update_stats_func = [self = shared_from_this(), version = state->snapshot_version, this]
        (SnapshotStats && stats)
        {
            std::unique_lock lk(mutex, std::defer_lock);
            if (lk.try_lock())
            {
                if (!snapshot_stats.has_value())
                {
                    snapshot_stats.emplace(std::move(stats));
                    LOG_TEST(
                        log, "Updated statistics from data files iterator for snapshot version {}",
                        version);
                }
            }
        };
    return std::make_shared<TableSnapshot::Iterator>(
        state,
        helper,
        schema->read_schema,
        schema->table_schema,
        schema->physical_names_map,
        schema->partition_columns,
        filter_dag,
        callback,
        list_batch_size,
        settings[DB::Setting::delta_lake_enable_expression_visitor_logging],
        settings[DB::Setting::delta_lake_throw_on_engine_predicate_error],
        settings[DB::Setting::delta_lake_enable_engine_predicate],
        context,
        std::move(update_stats_func),
        log);
}

void TableSnapshot::initOrUpdateSchemaIfChanged() const
{
    if (!schema.has_value())
    {
        auto state = getKernelSnapshotState();
        auto [table_schema, physical_names_map, timestamp_ntz_paths]
            = getTableSchemaFromSnapshot(state->snapshot.get(), state->engine.get());

        if (table_schema.empty())
            throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "Table schema cannot be empty");

        auto read_schema = getReadSchemaFromSnapshot(state->scan.get(), state->engine.get());
        auto partition_columns = getPartitionColumnsFromSnapshot(state->snapshot.get());

        /// Both names are logical here; the rename to physical names happens later, on copies.
        for (const auto & column_name : partition_columns)
            if (!table_schema.tryGetByName(column_name))
                throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS,
                    "Partition column {} is not present in the table schema", column_name);

        LOG_TRACE(
            log, "Table logical schema: {}, read schema: {}, "
            "partition columns: {}, physical names map size: {}",
            fmt::join(table_schema.getNames(), ", "),
            fmt::join(read_schema.getNames(), ", "),
            fmt::join(partition_columns, ", "),
            physical_names_map.size());

        schema.emplace(SchemaInfo{
            .table_schema = std::move(table_schema),
            .read_schema = std::move(read_schema),
            .physical_names_map = std::move(physical_names_map),
            .partition_columns = std::move(partition_columns),
            .timestamp_ntz_paths = std::move(timestamp_ntz_paths),
        });
    }
}

const DB::NamesAndTypesList & TableSnapshot::getTableSchema() const
{
    initOrUpdateSnapshot();
    std::lock_guard lock(mutex);
    initOrUpdateSchemaIfChanged();
    return schema->table_schema;
}

const DB::NamesAndTypesList & TableSnapshot::getReadSchema() const
{
    initOrUpdateSnapshot();
    std::lock_guard lock(mutex);
    initOrUpdateSchemaIfChanged();
    return schema->read_schema;
}

Poco::JSON::Array::Ptr TableSnapshot::getRawDeltaSchemaFields() const
{
    initOrUpdateSnapshot();
    std::lock_guard lock(mutex);
    auto state = getKernelSnapshotState();
    return getDeltaSchemaFieldsFromSnapshot(state->snapshot.get());
}

DB::NameSet TableSnapshot::getUtcAdjustedTimestampColumns(const DB::Names & columns) const
{
    std::lock_guard lock(mutex);
    auto state = getKernelSnapshotState();
    return DeltaLake::getUtcAdjustedTimestampColumns(state->snapshot.get(), columns);
}

const DB::Names & TableSnapshot::getPartitionColumns() const
{
    initOrUpdateSnapshot();
    std::lock_guard lock(mutex);
    initOrUpdateSchemaIfChanged();
    return schema->partition_columns;
}

const DB::NameToNameMap & TableSnapshot::getPhysicalNamesMap() const
{
    initOrUpdateSnapshot();
    std::lock_guard lock(mutex);
    initOrUpdateSchemaIfChanged();
    return schema->physical_names_map;
}

const std::unordered_set<String> & TableSnapshot::getTimestampNtzPaths() const
{
    initOrUpdateSnapshot();
    std::lock_guard lock(mutex);
    initOrUpdateSchemaIfChanged();
    return schema->timestamp_ntz_paths;
}

}

#endif
