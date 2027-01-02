#include "config.h"

#if USE_LANCE

#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/Context.h>
#include <Storages/ObjectStorage/DataLakes/Lance/LanceScanDescription.h>
#include <Storages/ObjectStorage/DataLakes/Lance/LanceWrapper.h>
#include <Common/Exception.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/Stopwatch.h>
#include <base/scope_guard.h>

#include <ch_lance.h>

#include <fmt/format.h>

#include <algorithm>
#include <limits>
#include <memory>
#include <utility>

namespace ProfileEvents
{
extern const Event LanceDatasetOpen;
extern const Event LanceDatasetOpenMicroseconds;
extern const Event LancePlanScan;
extern const Event LancePlanScanMicroseconds;
extern const Event LanceNextBatch;
extern const Event LanceNextBatchMicroseconds;
extern const Event LanceRuntimeInit;
extern const Event LanceCountRows;
extern const Event LanceCountRowsMicroseconds;
extern const Event LanceListFragmentsCalls;
extern const Event LanceSnapshotIdentityMismatch;
}

namespace DB
{
namespace ErrorCodes
{
extern const int ACCESS_DENIED;
extern const int AUTHENTICATION_FAILED;
extern const int BAD_ARGUMENTS;
extern const int CANNOT_OPEN_FILE;
extern const int FILE_DOESNT_EXIST;
extern const int INCORRECT_DATA;
extern const int LOGICAL_ERROR;
extern const int MEMORY_LIMIT_EXCEEDED;
extern const int QUERY_WAS_CANCELLED;
extern const int S3_ERROR;
extern const int UNKNOWN_EXCEPTION;
}

namespace Setting
{
extern const SettingsUInt64 lance_runtime_threads;
}
}

namespace DB::Lance
{

namespace ErrorMapping
{

int toClickHouseErrorCode(UInt32 kind, UInt32 origin)
{
    switch (kind)
    {
        case CH_LANCE_ERROR_NONE:
            return ErrorCodes::LOGICAL_ERROR;
        case CH_LANCE_ERROR_INVALID_ARGUMENT:
            return ErrorCodes::BAD_ARGUMENTS;
        case CH_LANCE_ERROR_NOT_FOUND:
            return ErrorCodes::FILE_DOESNT_EXIST;
        case CH_LANCE_ERROR_PERMISSION_DENIED:
            return ErrorCodes::ACCESS_DENIED;
        case CH_LANCE_ERROR_UNAUTHENTICATED:
            return ErrorCodes::AUTHENTICATION_FAILED;
        case CH_LANCE_ERROR_CORRUPT_DATA:
            return ErrorCodes::INCORRECT_DATA;
        case CH_LANCE_ERROR_UNSUPPORTED:
            return ErrorCodes::BAD_ARGUMENTS;
        case CH_LANCE_ERROR_VERSION_NOT_FOUND:
            return ErrorCodes::FILE_DOESNT_EXIST;
        case CH_LANCE_ERROR_STORAGE:
            if (origin == CH_LANCE_ERROR_ORIGIN_S3)
                return ErrorCodes::S3_ERROR;
            if (origin == CH_LANCE_ERROR_ORIGIN_LOCAL)
                return ErrorCodes::CANNOT_OPEN_FILE;
            return ErrorCodes::UNKNOWN_EXCEPTION;
        case CH_LANCE_ERROR_INTERNAL:
            return ErrorCodes::UNKNOWN_EXCEPTION;
        case CH_LANCE_ERROR_CANCELLED:
            return ErrorCodes::QUERY_WAS_CANCELLED;
        case CH_LANCE_ERROR_SNAPSHOT_MISMATCH:
            return ErrorCodes::INCORRECT_DATA;
        case CH_LANCE_ERROR_MEMORY_LIMIT: return ErrorCodes::MEMORY_LIMIT_EXCEEDED;
        default:
            return ErrorCodes::UNKNOWN_EXCEPTION;
    }
}

}

namespace
{

struct LanceError
{
    UInt32 kind;
    UInt32 origin;
    String message;
};

LanceError takeError(ch_lance_error & error)
{
    LanceError result
    {
        .kind = error.kind,
        .origin = error.origin,
        .message = error.message ? error.message : "Lance FFI error has no message",
    };
    ch_lance_free_error(&error);
    return result;
}

[[noreturn]] void throwLanceError(ch_lance_error & error, const String & operation = {})
{
    const auto lance_error = takeError(error);
    const auto message = operation.empty() ? lance_error.message : fmt::format("{}: {}", operation, lance_error.message);
    if (lance_error.kind == CH_LANCE_ERROR_NONE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Lance FFI call failed without an error kind: {}", message);

    const auto code = ErrorMapping::toClickHouseErrorCode(lance_error.kind, lance_error.origin);
    if (lance_error.kind == CH_LANCE_ERROR_SNAPSHOT_MISMATCH)
        ProfileEvents::increment(ProfileEvents::LanceSnapshotIdentityMismatch);
    if (lance_error.kind > CH_LANCE_ERROR_MEMORY_LIMIT)
        throw Exception(code, "Unknown Lance FFI error kind {}: {}", lance_error.kind, message);
    throw Exception(code, "{}", message);
}

ch_lance_dataset_options toNativeOptions(const DatasetOptions & options, ch_lance_cancel_handle * cancel = nullptr)
{
    return ch_lance_dataset_options
    {
        .uri = options.uri.c_str(),
        .use_s3 = options.use_s3,
        .s3_region = options.s3_region.c_str(),
        .s3_endpoint = options.s3_endpoint.c_str(),
        .s3_access_key_id = options.s3_access_key_id.c_str(),
        .s3_secret_access_key = options.s3_secret_access_key.c_str(),
        .s3_session_token = options.s3_session_token.c_str(),
        .s3_role_arn = options.s3_role_arn.c_str(),
        .s3_role_session_name = options.s3_role_session_name.c_str(),
        .s3_use_environment_credentials = options.s3_use_environment_credentials,
        .s3_no_sign_request = options.s3_no_sign_request,
        .s3_allow_http = options.s3_allow_http,
        .s3_virtual_hosted_style_request = options.s3_virtual_hosted_style_request,
        .s3_request_timeout_ms = options.s3_request_timeout_ms,
        .s3_connect_timeout_ms = options.s3_connect_timeout_ms,
        .s3_ca_certificates_pem = options.s3_ca_certificates_pem.c_str(),
        .cancel = cancel,
    };
}

ch_lance_snapshot_info toNativeSnapshot(const TableStateSnapshot & snapshot)
{
    snapshot.validate(ErrorCodes::LOGICAL_ERROR);
    ch_lance_snapshot_info native{
        .version = snapshot.version,
        .manifest_id = {},
        .manifest_size = snapshot.manifest_size,
        .manifest_sha256 = {},
        .has_etag = snapshot.has_etag,
        .etag_sha256 = {},
    };
    std::copy(snapshot.manifest_id.begin(), snapshot.manifest_id.end(), native.manifest_id);
    std::copy(snapshot.manifest_sha256.begin(), snapshot.manifest_sha256.end(), native.manifest_sha256);
    std::copy(snapshot.etag_sha256.begin(), snapshot.etag_sha256.end(), native.etag_sha256);
    return native;
}

}

String DatasetOptions::identityKey() const
{
    SipHash hash;
    /// Hash the length before the bytes of every string, so that adjacent fields cannot shift into
    /// each other: `(region = 'ab', endpoint = 'c')` and `(region = 'a', endpoint = 'bc')` differ.
    auto update_string = [&hash](const String & value)
    {
        hash.update(value.size());
        hash.update(value);
    };
    update_string(uri);
    hash.update(static_cast<UInt8>(use_s3));
    update_string(s3_region);
    update_string(s3_endpoint);
    update_string(s3_access_key_id);
    update_string(s3_secret_access_key);
    update_string(s3_session_token);
    update_string(s3_role_arn);
    update_string(s3_role_session_name);
    hash.update(static_cast<UInt8>(s3_use_environment_credentials));
    hash.update(static_cast<UInt8>(s3_no_sign_request));
    hash.update(static_cast<UInt8>(s3_allow_http));
    hash.update(static_cast<UInt8>(s3_virtual_hosted_style_request));
    /// The timeouts configure the object store client of the handle, so handles with different
    /// timeouts cannot be shared.
    hash.update(s3_request_timeout_ms);
    hash.update(s3_connect_timeout_ms);
    /// The trusted CA certificates configure the client too, and change when they are reloaded.
    update_string(s3_ca_certificates_pem);
    return getSipHash128AsHexString(hash);
}

String DatasetOptions::snapshotKey() const
{
    SipHash hash;
    auto update_string = [&hash](const String & value)
    {
        hash.update(value.size());
        hash.update(value);
    };
    update_string(uri);
    hash.update(static_cast<UInt8>(use_s3));
    update_string(s3_region);
    update_string(s3_endpoint);
    hash.update(static_cast<UInt8>(s3_virtual_hosted_style_request));
    return getSipHash128AsHexString(hash);
}

void ensureRuntime(UInt32 worker_threads)
{
    ch_lance_runtime_config config{.worker_threads = worker_threads};
    ch_lance_error error{};
    if (!ch_lance_runtime_ensure(&config, &error))
        throwLanceError(error, "Cannot initialize Lance runtime");
}

UInt32 runtimeThreadsFromSettings(const Settings & settings)
{
    const UInt64 threads = settings[Setting::lance_runtime_threads];
    if (threads > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting lance_runtime_threads is too large: {}", threads);
    return static_cast<UInt32>(threads);
}

void ensureRuntime(const Settings & settings)
{
    ensureRuntime(runtimeThreadsFromSettings(settings));
}

RuntimeStats runtimeStats()
{
    ch_lance_runtime_stats stats{};
    ch_lance_get_runtime_stats(&stats);
    return RuntimeStats
    {
        .open_dataset_calls = stats.open_dataset_calls,
        .plan_scan_calls = stats.plan_scan_calls,
        .next_batch_calls = stats.next_batch_calls,
        .runtime_initialized = stats.runtime_initialized,
    };
}

DatasetHandle::Impl::Impl(ch_lance_dataset * dataset_, DatasetOptions options_)
    : dataset(dataset_)
    , options(std::move(options_))
{
}

DatasetHandle::Impl::~Impl()
{
    if (dataset)
        ch_lance_free_dataset(dataset);
}

CancelHandle::CancelHandle()
    : handle(ch_lance_cancel_handle_create())
{
    if (!handle)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to create Lance cancel handle");
}

CancelHandle::~CancelHandle()
{
    if (handle)
        ch_lance_cancel_handle_free(handle);
}

CancelHandle::CancelHandle(CancelHandle && other) noexcept
    : handle(std::exchange(other.handle, nullptr))
{
}

CancelHandle & CancelHandle::operator=(CancelHandle && other) noexcept
{
    if (this != &other)
    {
        if (handle)
            ch_lance_cancel_handle_free(handle);
        handle = std::exchange(other.handle, nullptr);
    }
    return *this;
}

void CancelHandle::requestCancel() noexcept
{
    if (handle)
        ch_lance_cancel_handle_cancel(handle);
}

DatasetHandle DatasetHandle::open(const DatasetOptions & options, const CancelHandlePtr & cancel)
{
    return openEphemeral(options, cancel);
}

DatasetHandle DatasetHandle::openEphemeral(const DatasetOptions & options, const CancelHandlePtr & cancel)
{
    /// Paths without a query context (`ATTACH`, background metadata reload) may be the first to
    /// initialize the process-wide runtime, so size it by the server default profile rather than
    /// by the automatic default, which would make `lance_runtime_threads` ineffective afterwards.
    /// Query paths already initialized it from the query settings in `QuerySession::get`.
    if (auto global_context = Context::getGlobalContextInstance())
        ensureRuntime(global_context->getSettingsRef());
    else
        ensureRuntime();

    const auto before_init = runtimeStats().runtime_initialized;

    Stopwatch open_watch;
    ch_lance_error error{};
    auto native_options = toNativeOptions(options, cancel ? cancel->raw() : nullptr);
    /// Own the dataset immediately, so it is freed if anything below throws before `Impl` takes it over.
    std::unique_ptr<ch_lance_dataset, decltype(&ch_lance_free_dataset)> dataset(
        ch_lance_open_dataset(&native_options, &error), &ch_lance_free_dataset);
    if (!dataset)
        throwLanceError(error);

    ProfileEvents::increment(ProfileEvents::LanceDatasetOpen);
    ProfileEvents::increment(ProfileEvents::LanceDatasetOpenMicroseconds, open_watch.elapsedMicroseconds());

    const auto after_init = runtimeStats().runtime_initialized;
    if (after_init > before_init)
        ProfileEvents::increment(ProfileEvents::LanceRuntimeInit, after_init - before_init);

    auto impl = std::make_shared<Impl>(dataset.get(), options);
    /// `Impl` owns the dataset now; the returned pointer is the one it already holds.
    [[maybe_unused]] auto * owned_by_impl = dataset.release();
    chassert(owned_by_impl == impl->dataset);
    return DatasetHandle(std::move(impl));
}

const DatasetOptions & DatasetHandle::options() const
{
    if (!impl)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Lance DatasetHandle is empty");
    return impl->options;
}

String DatasetHandle::identityKey() const
{
    return options().identityKey();
}

ch_lance_dataset * DatasetHandle::raw() const
{
    if (!impl)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Lance DatasetHandle is empty");
    return impl->dataset;
}

TableStateSnapshot DatasetHandle::currentSnapshot(const CancelHandlePtr & cancel) const
{
    ch_lance_snapshot_info snapshot{};
    ch_lance_error error{};
    if (!ch_lance_current_snapshot(raw(), &snapshot, cancel ? cancel->raw() : nullptr, &error))
        throwLanceError(error);
    TableStateSnapshot result{
        .version = snapshot.version,
        .manifest_id = {},
        .manifest_size = snapshot.manifest_size,
        .manifest_sha256 = {},
        .has_etag = snapshot.has_etag,
        .etag_sha256 = {},
    };
    std::copy(std::begin(snapshot.manifest_id), std::end(snapshot.manifest_id), result.manifest_id.begin());
    std::copy(std::begin(snapshot.manifest_sha256), std::end(snapshot.manifest_sha256), result.manifest_sha256.begin());
    std::copy(std::begin(snapshot.etag_sha256), std::end(snapshot.etag_sha256), result.etag_sha256.begin());
    result.validate(ErrorCodes::INCORRECT_DATA);
    return result;
}

namespace
{

/// Lance exports its schemas and batches with the Arrow crates of crates.io, whose release callbacks take
/// `FFI_ArrowSchema *` and `FFI_ArrowArray *` without the Clang CFI type ids of the C structs: only the arrow-rs fork
/// that the other crates of the Rust workspace use encodes them (see `contrib/Cargo.toml`).
/// Clang CFI (`cfi-icall`) therefore cannot check the calls of these callbacks, so every release of a schema or
/// a batch exported by Lance goes through these two functions.
__attribute__((no_sanitize("cfi-icall"))) void releaseExportedSchema(::ArrowSchema & schema) noexcept
{
    if (schema.release)
        schema.release(&schema);
}

__attribute__((no_sanitize("cfi-icall"))) void releaseExportedArray(::ArrowArray & array) noexcept
{
    if (array.release)
        array.release(&array);
}

/// Parses a schema exported by Lance and releases it.
ArrowIPC::ArrowSchema importExportedSchema(::ArrowSchema & schema)
{
    SCOPE_EXIT({ releaseExportedSchema(schema); });
    return ArrowIPC::importSchemaFromC(schema);
}

}

NamesAndTypesList DatasetHandle::tableSchema(
    const TableStateSnapshot & snapshot,
    ContextPtr context,
    const CancelHandlePtr & cancel,
    std::unordered_set<String> * utf8_columns) const
{
    ::ArrowSchema schema{};
    ch_lance_error error{};
    const auto native_snapshot = toNativeSnapshot(snapshot);
    if (!ch_lance_export_schema(raw(), &native_snapshot, &schema, cancel ? cancel->raw() : nullptr, &error))
        throwLanceError(error, fmt::format("Cannot export schema for `Lance` dataset version {}", snapshot.version));
    const auto arrow_schema = importExportedSchema(schema);

    if (utf8_columns)
    {
        utf8_columns->clear();
        for (const auto & field : arrow_schema.fields)
        {
            const auto kind = field.type.kind;
            if (kind == ArrowIPC::TypeKind::Utf8 || kind == ArrowIPC::TypeKind::LargeUtf8 || kind == ArrowIPC::TypeKind::Utf8View)
                utf8_columns->insert(field.name);
        }
    }

    const auto format_settings = getFormatSettings(context);
    NamesAndTypesList result;
    for (const auto & field : arrow_schema.fields)
    {
        if (result.contains(field.name))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Column '{}' is duplicated in the schema of the `Lance` dataset", field.name);
        result.emplace_back(
            field.name,
            ArrowIPC::fieldToCHType(field, format_settings, ArrowIPC::isNullableField(field), /* allow_null_type */ false));
    }
    return result;
}

std::optional<size_t> DatasetHandle::totalRows(const TableStateSnapshot & snapshot, const CancelHandlePtr & cancel) const
{
    uint64_t rows = 0;
    bool has_value = false;
    Stopwatch watch;
    ch_lance_error error{};
    const auto native_snapshot = toNativeSnapshot(snapshot);
    if (!ch_lance_total_rows(raw(), &native_snapshot, &rows, &has_value, cancel ? cancel->raw() : nullptr, &error))
        throwLanceError(error, fmt::format("Cannot count rows in `Lance` dataset version {}", snapshot.version));
    ProfileEvents::increment(ProfileEvents::LanceCountRows);
    ProfileEvents::increment(ProfileEvents::LanceCountRowsMicroseconds, watch.elapsedMicroseconds());
    if (!has_value)
        return std::nullopt;
    return rows;
}

std::optional<size_t> DatasetHandle::countRows(
    const TableStateSnapshot & snapshot,
    const std::optional<String> & predicate,
    const std::vector<UInt64> & fragment_ids,
    const CancelHandlePtr & cancel) const
{
    uint64_t rows = 0;
    bool has_value = false;
    Stopwatch watch;
    ch_lance_error error{};
    const auto native_snapshot = toNativeSnapshot(snapshot);
    if (!ch_lance_count_rows(
            raw(),
            &native_snapshot,
            predicate ? predicate->c_str() : nullptr,
            fragment_ids.empty() ? nullptr : fragment_ids.data(),
            fragment_ids.size(),
            &rows,
            &has_value,
            cancel ? cancel->raw() : nullptr,
            &error))
        throwLanceError(error, fmt::format("Cannot count rows in `Lance` dataset version {}", snapshot.version));
    ProfileEvents::increment(ProfileEvents::LanceCountRows);
    ProfileEvents::increment(ProfileEvents::LanceCountRowsMicroseconds, watch.elapsedMicroseconds());
    if (!has_value)
        return std::nullopt;
    return rows;
}

std::optional<size_t> DatasetHandle::totalBytes() const
{
    uint64_t bytes = 0;
    bool has_value = false;
    ch_lance_error error{};
    if (!ch_lance_total_bytes(raw(), &bytes, &has_value, &error))
        throwLanceError(error);
    if (!has_value)
        return std::nullopt;
    return bytes;
}

std::vector<FragmentInfo> DatasetHandle::listFragments(const TableStateSnapshot & snapshot, const CancelHandlePtr & cancel) const
{
    ProfileEvents::increment(ProfileEvents::LanceListFragmentsCalls);
    ch_lance_fragment_info * list = nullptr;
    size_t size = 0;
    ch_lance_error error{};
    const auto native_snapshot = toNativeSnapshot(snapshot);
    if (!ch_lance_list_fragments(raw(), &native_snapshot, &list, &size, cancel ? cancel->raw() : nullptr, &error))
        throwLanceError(error, fmt::format("Cannot list fragments for `Lance` dataset version {}", snapshot.version));

    /// Free the native list on every exit, including when the allocations below throw.
    SCOPE_EXIT(ch_lance_free_fragment_list(list, size));

    std::vector<FragmentInfo> result;
    result.reserve(size);
    for (size_t i = 0; i < size; ++i)
    {
        FragmentInfo info;
        info.id = list[i].id;
        if (list[i].num_rows != std::numeric_limits<UInt64>::max())
            info.num_rows = list[i].num_rows;
        info.size_bytes = list[i].size_bytes;
        result.push_back(std::move(info));
    }
    return result;
}

Scan DatasetHandle::planScan(const ScanDescription & scan_description, const CancelHandlePtr & cancel) const
{
    std::vector<const char *> projection;
    projection.reserve(scan_description.projection.size());
    for (const auto & column : scan_description.projection)
        projection.push_back(column.c_str());

    ch_lance_string_list projection_list
    {
        .values = projection.empty() ? nullptr : projection.data(),
        .size = projection.size(),
    };
    /// Keep fragment id storage alive for the duration of ch_lance_plan_scan.
    const auto & fragment_ids = scan_description.fragment_ids;
    const auto native_snapshot = toNativeSnapshot(scan_description.snapshot);
    ch_lance_scan_options options{
        .snapshot = native_snapshot,
        .projection = projection_list,
        .predicate = scan_description.predicate ? scan_description.predicate->c_str() : nullptr,
        .need_only_count = scan_description.need_only_count,
        .max_block_size = scan_description.max_block_size,
        .limit = scan_description.limit.value_or(0),
        .cancel = cancel ? cancel->raw() : nullptr,
        /// FFI uses scan_unordered so zero-init stays ordered (compatible default).
        .scan_unordered = !scan_description.scan_in_order,
        .fragment_readahead = scan_description.fragment_readahead,
        .batch_readahead = scan_description.batch_readahead,
        .io_buffer_size = scan_description.io_buffer_size,
        .fragment_ids = fragment_ids.empty() ? nullptr : fragment_ids.data(),
        .fragment_ids_size = fragment_ids.size(),
        .queue_capacity = scan_description.queue_capacity,
        .queue_bytes = scan_description.queue_bytes,
    };

    Stopwatch plan_watch;
    ch_lance_error error{};
    auto * scan = ch_lance_plan_scan(raw(), &options, &error);
    if (!scan)
        throwLanceError(error, fmt::format("Cannot plan scan for `Lance` dataset version {}", scan_description.snapshot.version));

    ProfileEvents::increment(ProfileEvents::LancePlanScan);
    ProfileEvents::increment(ProfileEvents::LancePlanScanMicroseconds, plan_watch.elapsedMicroseconds());
    return Scan(*this, scan);
}

Scan::Scan(DatasetHandle dataset_, ch_lance_scan * scan_)
    : dataset(std::move(dataset_))
    , scan(scan_)
{
    /// `ch_lance_plan_scan` has already spawned the producer. If this constructor exits with an exception
    /// (including `MEMORY_LIMIT_EXCEEDED` or `std::bad_alloc` thrown while parsing the schema), the destructor
    /// does not run, so free the scan here: `freeScan` cancels the producer and joins it.
    try
    {
        ::ArrowSchema schema{};
        ch_lance_error error{};
        if (!ch_lance_export_scan_schema(scan, &schema, &error))
            throwLanceError(error, "Cannot export planned `Lance` scan schema");
        projected_schema = std::make_shared<const ArrowIPC::ArrowSchema>(importExportedSchema(schema));
    }
    catch (...)
    {
        freeScan(std::exchange(scan, nullptr));
        throw;
    }
}

Scan::Scan(Scan && other) noexcept
    : dataset(std::move(other.dataset))
    , scan(std::exchange(other.scan, nullptr))
    , projected_schema(std::move(other.projected_schema))
{
}

Scan & Scan::operator=(Scan && other) noexcept
{
    if (this != &other)
    {
        if (scan)
            freeScan(scan);
        dataset = std::move(other.dataset);
        scan = std::exchange(other.scan, nullptr);
        projected_schema = std::move(other.projected_schema);
    }
    return *this;
}

Scan::~Scan()
{
    if (scan)
        freeScan(scan);
}

void Scan::freeScan(ch_lance_scan * scan_to_free) noexcept
{
    /// The queued batches were allocated by the Rust producer outside of any query, so freeing them
    /// must not credit the query and cancel the charge of its live allocations.
    MemoryTrackerBlockerInThread blocker(VariableContext::User);
    ch_lance_free_scan(scan_to_free);
}

void Scan::requestCancel() noexcept
{
    if (scan)
        ch_lance_cancel_scan(scan);
}

std::optional<Scan::Batch> Scan::nextBatch() const
{
    ::ArrowArray array{};
    UInt64 batch_rows = 0;
    UInt64 batch_bytes = 0;
    bool has_batch = false;
    Stopwatch watch;
    ch_lance_error error{};
    if (!ch_lance_next_batch(scan, &array, &batch_rows, &batch_bytes, &has_batch, &error))
        throwLanceError(error);

    ProfileEvents::increment(ProfileEvents::LanceNextBatch);
    ProfileEvents::increment(ProfileEvents::LanceNextBatchMicroseconds, watch.elapsedMicroseconds());

    if (!has_batch)
        return std::nullopt;

    /// From here, the exported batch is owned by `record_batch`, which releases it on any exit. Until the batch is
    /// handed over to `Batch`, an exception also returns it to the in-flight accounting of the scan, so that its
    /// bytes are not leaked.
    ExportedBatch record_batch(array);
    bool transferred = false;
    SCOPE_EXIT(
    {
        if (!transferred)
            ch_lance_release_batch(scan, batch_bytes);
    });

    if (record_batch.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Lance exported a released Arrow record batch");
    if (record_batch.get().length < 0 || record_batch.rows() != batch_rows)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Lance Arrow record batch row count {} differs from FFI row count {}",
            record_batch.get().length,
            batch_rows);

    Batch batch{
        .record_batch = std::move(record_batch),
        .rows = batch_rows,
        .bytes = batch_bytes,
    };
    transferred = true;
    return batch;
}

namespace
{

/// The private data of an exported batch moved to a consumer: the batch as Lance exported it.
struct MovedBatch
{
    ::ArrowArray exported{};
};

void releaseMovedBatch(::ArrowArray * array)
{
    auto * moved = static_cast<MovedBatch *>(array->private_data);
    {
        /// The buffers were allocated by the Rust producer outside of any query, see `ExportedBatch::reset`.
        MemoryTrackerBlockerInThread blocker(VariableContext::User);
        releaseExportedArray(moved->exported);
    }
    delete moved;
    array->release = nullptr;
}

}

ExportedBatch::ExportedBatch(::ArrowArray & exported) noexcept
    : array(exported)
{
    exported.release = nullptr;
}

ExportedBatch::ExportedBatch(ExportedBatch && other) noexcept
    : array(other.array)
{
    other.array.release = nullptr;
}

ExportedBatch & ExportedBatch::operator=(ExportedBatch && other) noexcept
{
    if (this != &other)
    {
        reset();
        array = other.array;
        other.array.release = nullptr;
    }
    return *this;
}

ExportedBatch::~ExportedBatch()
{
    reset();
}

void ExportedBatch::truncate(UInt64 num_rows)
{
    if (empty() || num_rows > rows())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot truncate a `Lance` record batch of {} rows to {} rows", rows(), num_rows);
    /// The columns keep their length: a record batch whose length is less than the length of its columns is a slice.
    array.length = static_cast<int64_t>(num_rows);
}

void ExportedBatch::moveToConsumer(::ArrowArray & out)
{
    if (empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot move a released `Lance` record batch");
    auto moved = std::make_unique<MovedBatch>();
    /// The consumer reads the buffers and the children of the exported batch, which stay owned by it.
    out = array;
    moved->exported = array;
    array.release = nullptr;
    out.private_data = moved.release();
    out.release = releaseMovedBatch;
}

void ExportedBatch::reset() noexcept
{
    if (!array.release)
        return;
    /// The buffers were allocated by the Rust producer outside of any query, so freeing them
    /// must not credit the query and cancel the charge of its live allocations.
    MemoryTrackerBlockerInThread blocker(VariableContext::User);
    releaseExportedArray(array);
    array.release = nullptr;
}

void Scan::releaseBatch(UInt64 bytes) const noexcept
{
    if (scan)
        ch_lance_release_batch(scan, bytes);
}

Scan::Stats Scan::stats() const noexcept
{
    ch_lance_scan_stats native{};
    if (scan)
        ch_lance_get_scan_stats(scan, &native);
    return {
        .producer_tasks = native.producer_tasks,
        .schema_exports = native.schema_exports,
        .queue_push_batches = native.queue_push_batches,
        .queue_pop_batches = native.queue_pop_batches,
        .queue_push_wait_microseconds = native.queue_push_wait_microseconds,
        .consumer_pop_wait_microseconds = native.consumer_pop_wait_microseconds,
        .queue_peak_batches = native.queue_peak_batches,
        .queue_peak_bytes = native.queue_peak_bytes,
        .queued_batches = native.queued_batches,
        .queued_bytes = native.queued_bytes,
        .in_flight_batches = native.in_flight_batches,
        .in_flight_bytes = native.in_flight_bytes,
        .producer_eof = native.producer_eof,
        .producer_error = native.producer_error,
        .producer_cancel = native.producer_cancel,
    };
}
}

#endif
