#pragma once

#include "config.h"

#if USE_LANCE

#include <Core/NamesAndTypes.h>
#include <Core/Types.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/Formats/Impl/ArrowIPC/ArrowCData.h>
#include <Processors/Formats/Impl/ArrowIPC/SchemaConverter.h>
#include <Storages/ObjectStorage/DataLakes/Lance/LanceTableStateSnapshot.h>

#include <memory>
#include <optional>
#include <unordered_set>
#include <vector>

namespace DB
{
struct FormatSettings;
struct Settings;
}

struct ch_lance_dataset;
struct ch_lance_scan;
struct ch_lance_cancel_handle;

namespace DB::Lance
{

namespace ErrorMapping
{
int toClickHouseErrorCode(UInt32 kind, UInt32 origin);
}

struct DatasetOptions
{
    String uri{};
    bool use_s3 = false;
    String s3_region{};
    String s3_endpoint{};
    String s3_access_key_id{};
    String s3_secret_access_key{};
    String s3_session_token{};
    String s3_role_arn{};
    String s3_role_session_name{};
    bool s3_use_environment_credentials = false;
    bool s3_no_sign_request = false;
    bool s3_allow_http = false;
    bool s3_virtual_hosted_style_request = false;
    /// S3 HTTP request timeout (object_store). 0 = library default.
    UInt64 s3_request_timeout_ms = 0;
    /// S3 connect timeout (object_store). 0 = library default.
    UInt64 s3_connect_timeout_ms = 0;
    /// The CA certificates (PEM) that verify an HTTPS endpoint instead of the ones built into the `Lance` object store:
    /// the ones the HTTPS clients of the server trust. Empty: the built-in ones.
    String s3_ca_certificates_pem{};

    /// Stable cache key for query-scoped dataset reuse (includes credentials fingerprint).
    /// Timeouts are intentionally excluded: they do not change dataset identity.
    [[nodiscard]] String identityKey() const;

    /// Key of the dataset location (URI and endpoint) for query-scoped snapshot pinning. Unlike `identityKey`,
    /// it excludes the credentials and the client settings, so a refresh of temporary credentials between query
    /// analysis and execution does not hide the snapshot pinned earlier in the same query.
    [[nodiscard]] String snapshotKey() const;
};

struct FragmentInfo
{
    UInt64 id = 0;
    /// nullopt if Lance did not report a row count for this fragment.
    std::optional<UInt64> num_rows;
    /// 0 if unknown; best-effort sum of data file sizes.
    UInt64 size_bytes = 0;
};

struct ScanDescription;
class Scan;

/// A record batch exported by Lance through the Arrow C data interface: a struct array whose children are the
/// columns of the projected schema of the scan. Owns the exported array and releases it when destroyed.
class ExportedBatch
{
public:
    ExportedBatch() = default;
    /// Takes over `exported` and marks it released, as a consumer of the C data interface does.
    explicit ExportedBatch(::ArrowArray & exported) noexcept;

    ExportedBatch(const ExportedBatch &) = delete;
    ExportedBatch & operator=(const ExportedBatch &) = delete;
    ExportedBatch(ExportedBatch && other) noexcept;
    ExportedBatch & operator=(ExportedBatch && other) noexcept;
    ~ExportedBatch();

    [[nodiscard]] bool empty() const { return array.release == nullptr; }
    [[nodiscard]] UInt64 rows() const { return empty() ? 0 : static_cast<UInt64>(array.length); }
    /// The exported array. Importing it moves the data out and marks it released.
    [[nodiscard]] ::ArrowArray & get() { return array; }
    [[nodiscard]] const ::ArrowArray & get() const { return array; }

    /// Moves the batch to `out` for a consumer that releases it, such as `ArrowIPC::importRecordBatchFromC`. Releasing
    /// `out` frees the buffers without crediting the query, as `reset` does.
    void moveToConsumer(::ArrowArray & out);

    /// Keeps only the first `num_rows` rows, as a slice of the record batch.
    void truncate(UInt64 num_rows);
    void reset() noexcept;

private:
    ::ArrowArray array{};
};

using ArrowSchemaPtr = std::shared_ptr<const ArrowIPC::ArrowSchema>;

/// Query-scoped cooperative cancel token. Shared across open/plan/count/scan for one unit of work.
class CancelHandle
{
public:
    CancelHandle();
    ~CancelHandle();

    CancelHandle(const CancelHandle &) = delete;
    CancelHandle & operator=(const CancelHandle &) = delete;
    CancelHandle(CancelHandle && other) noexcept;
    CancelHandle & operator=(CancelHandle && other) noexcept;

    void requestCancel() noexcept;
    [[nodiscard]] ch_lance_cancel_handle * raw() const { return handle; }

private:
    ch_lance_cancel_handle * handle = nullptr;
};

using CancelHandlePtr = std::shared_ptr<CancelHandle>;

/// Shared, copyable handle around a process-runtime-backed Lance dataset.
class DatasetHandle
{
public:
    DatasetHandle() = default;

    static DatasetHandle open(const DatasetOptions & options, const CancelHandlePtr & cancel = {});

    /// Ephemeral open that does not participate in query-session reuse.
    /// Used only when there is no query context (CREATE validation, unit tests).
    static DatasetHandle openEphemeral(const DatasetOptions & options, const CancelHandlePtr & cancel = {});

    explicit operator bool() const { return static_cast<bool>(impl); }

    [[nodiscard]] const DatasetOptions & options() const;
    [[nodiscard]] String identityKey() const;

    [[nodiscard]] TableStateSnapshot currentSnapshot(const CancelHandlePtr & cancel = {}) const;
    NamesAndTypesList tableSchema(
        const TableStateSnapshot & snapshot,
        ContextPtr context,
        const CancelHandlePtr & cancel = {},
        std::unordered_set<String> * utf8_columns = nullptr) const;
    [[nodiscard]] std::optional<size_t> totalRows(const TableStateSnapshot & snapshot, const CancelHandlePtr & cancel = {}) const;
    [[nodiscard]] std::optional<size_t> countRows(
        const TableStateSnapshot & snapshot,
        const std::optional<String> & predicate,
        const std::vector<UInt64> & fragment_ids = {},
        const CancelHandlePtr & cancel = {}) const;
    [[nodiscard]] std::optional<size_t> totalBytes() const;
    /// Lists fragments for the pinned snapshot version (exact checkout).
    [[nodiscard]] std::vector<FragmentInfo> listFragments(const TableStateSnapshot & snapshot, const CancelHandlePtr & cancel = {}) const;
    [[nodiscard]] Scan planScan(const ScanDescription & scan_description, const CancelHandlePtr & cancel = {}) const;

    [[nodiscard]] ch_lance_dataset * raw() const;

private:
    struct Impl
    {
        explicit Impl(ch_lance_dataset * dataset_, DatasetOptions options_);
        ~Impl();

        Impl(const Impl &) = delete;
        Impl & operator=(const Impl &) = delete;

        ch_lance_dataset * dataset = nullptr;
        DatasetOptions options;
    };

    explicit DatasetHandle(std::shared_ptr<Impl> impl_) : impl(std::move(impl_)) {}

    std::shared_ptr<Impl> impl;
};

class Scan
{
public:
    struct Batch
    {
        ExportedBatch record_batch;
        UInt64 rows = 0;
        UInt64 bytes = 0;
    };

    Scan(const Scan &) = delete;
    Scan & operator=(const Scan &) = delete;
    Scan(Scan && other) noexcept;
    Scan & operator=(Scan && other) noexcept;
    ~Scan();

    /// Thread-safe cooperative cancel. Wakes a pending nextBatch; does not free the scan.
    void requestCancel() noexcept;

    [[nodiscard]] std::optional<Batch> nextBatch() const;
    void releaseBatch(UInt64 bytes) const noexcept;
    [[nodiscard]] const ArrowSchemaPtr & schema() const { return projected_schema; }

    struct Stats
    {
        UInt64 producer_tasks = 0;
        UInt64 schema_exports = 0;
        UInt64 queue_push_batches = 0;
        UInt64 queue_pop_batches = 0;
        UInt64 queue_push_wait_microseconds = 0;
        UInt64 consumer_pop_wait_microseconds = 0;
        UInt64 queue_peak_batches = 0;
        UInt64 queue_peak_bytes = 0;
        UInt64 queued_batches = 0;
        UInt64 queued_bytes = 0;
        UInt64 in_flight_batches = 0;
        UInt64 in_flight_bytes = 0;
        UInt64 producer_eof = 0;
        UInt64 producer_error = 0;
        UInt64 producer_cancel = 0;
    };

    [[nodiscard]] Stats stats() const noexcept;

private:
    /// Holds the dataset alive for the stream lifetime (scan must outlive free of dataset).
    Scan(DatasetHandle dataset_, ch_lance_scan * scan_);
    friend class DatasetHandle;

    static void freeScan(ch_lance_scan * scan_to_free) noexcept;

    DatasetHandle dataset;
    ch_lance_scan * scan = nullptr;
    ArrowSchemaPtr projected_schema;
};

void ensureRuntime(UInt32 worker_threads = 0);

/// Validated value of the `lance_runtime_threads` setting.
UInt32 runtimeThreadsFromSettings(const Settings & settings);

/// Ensure the runtime exists, sized by `lance_runtime_threads` from the given query settings.
void ensureRuntime(const Settings & settings);

struct RuntimeStats
{
    UInt64 open_dataset_calls = 0;
    UInt64 plan_scan_calls = 0;
    UInt64 next_batch_calls = 0;
    UInt64 runtime_initialized = 0;
};

RuntimeStats runtimeStats();

}

#endif
