#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

struct ArrowArray;
struct ArrowSchema;

typedef uint32_t ch_lance_error_kind;

enum
{
    CH_LANCE_ERROR_NONE = 0,
    CH_LANCE_ERROR_INVALID_ARGUMENT = 1,
    CH_LANCE_ERROR_NOT_FOUND = 2,
    CH_LANCE_ERROR_PERMISSION_DENIED = 3,
    CH_LANCE_ERROR_UNAUTHENTICATED = 4,
    CH_LANCE_ERROR_CORRUPT_DATA = 5,
    CH_LANCE_ERROR_UNSUPPORTED = 6,
    CH_LANCE_ERROR_VERSION_NOT_FOUND = 7,
    CH_LANCE_ERROR_STORAGE = 8,
    CH_LANCE_ERROR_INTERNAL = 9,
    /// Cooperative cancellation requested via ch_lance_cancel_scan (or equivalent).
    CH_LANCE_ERROR_CANCELLED = 10,
    CH_LANCE_ERROR_SNAPSHOT_MISMATCH = 11,
    CH_LANCE_ERROR_MEMORY_LIMIT = 12,
};

typedef uint32_t ch_lance_error_origin;

enum
{
    CH_LANCE_ERROR_ORIGIN_UNKNOWN = 0,
    CH_LANCE_ERROR_ORIGIN_LOCAL = 1,
    CH_LANCE_ERROR_ORIGIN_S3 = 2,
};

typedef struct ch_lance_error
{
    ch_lance_error_kind kind;
    ch_lance_error_origin origin;
    char * message;
} ch_lance_error;

typedef struct ch_lance_dataset ch_lance_dataset;
typedef struct ch_lance_scan ch_lance_scan;
/// Query-scoped cooperative cancel token. Thread-safe; may be shared across open/plan/count/scan.
typedef struct ch_lance_cancel_handle ch_lance_cancel_handle;

typedef struct ch_lance_dataset_options
{
    const char * uri;
    bool use_s3;
    const char * s3_region;
    const char * s3_endpoint;
    const char * s3_access_key_id;
    const char * s3_secret_access_key;
    const char * s3_session_token;
    const char * s3_role_arn;
    const char * s3_role_session_name;
    bool s3_use_environment_credentials;
    bool s3_no_sign_request;
    bool s3_allow_http;
    bool s3_virtual_hosted_style_request;
    /// Per-request HTTP timeout for S3 (object_store `timeout`). 0 = library default (30s).
    uint64_t s3_request_timeout_ms;
    /// TCP/connect timeout for S3 (object_store `connect_timeout`). 0 = library default (5s).
    uint64_t s3_connect_timeout_ms;
    /// Optional. The CA certificates (PEM) that verify an HTTPS endpoint, used instead of the built-in ones.
    /// Null or empty: the built-in ones.
    const char * s3_ca_certificates_pem;
    /// Optional. When non-null, open can be interrupted by ch_lance_cancel_handle_cancel.
    ch_lance_cancel_handle * cancel;
} ch_lance_dataset_options;

typedef struct ch_lance_snapshot_info
{
    uint64_t version;
    uint8_t manifest_id[32];
    uint64_t manifest_size;
    uint8_t manifest_sha256[32];
    bool has_etag;
    uint8_t etag_sha256[32];
} ch_lance_snapshot_info;

typedef struct ch_lance_string_list
{
    const char * const * values;
    size_t size;
} ch_lance_string_list;

typedef struct ch_lance_scan_options
{
    ch_lance_snapshot_info snapshot;
    ch_lance_string_list projection;
    const char * predicate;
    bool need_only_count;
    uint64_t max_block_size;
    /// Soft upper bound on rows from the Lance scanner. 0 means unlimited.
    /// Corresponds to Scanner::limit(Some(limit), None).
    uint64_t limit;
    /// Optional. When non-null, planScan is interruptible and the resulting scan shares this token.
    ch_lance_cancel_handle * cancel;
    /// false (zero-init): ordered scan (SDK default, compatible).
    /// true: unordered scan; enables meaningful fragment_readahead.
    bool scan_unordered;
    /// 0 = leave Lance SDK default; >0 → Scanner::fragment_readahead.
    /// Only effective when scan_unordered is true.
    uint32_t fragment_readahead;
    /// 0 = leave Lance SDK default; >0 → Scanner::batch_readahead.
    uint32_t batch_readahead;
    /// 0 = leave Lance SDK default; >0 → Scanner::io_buffer_size.
    /// Do not set very small values (Lance may deadlock if a single batch exceeds the buffer).
    uint64_t io_buffer_size;
    /// Optional fragment id filter. null or size==0 → all fragments.
    /// Otherwise Scanner::with_fragments restricted to these ids (from the pinned version).
    const uint64_t * fragment_ids;
    size_t fragment_ids_size;
    /// Maximum number of batches that are queued or handed to a consumer and not released yet.
    /// 0 selects a bounded automatic default.
    uint64_t queue_capacity;
    /// Maximum estimated Arrow bytes of these batches. 0 selects a bounded automatic default.
    uint64_t queue_bytes;
} ch_lance_scan_options;

typedef struct ch_lance_fragment_info
{
    uint64_t id;
    /// UINT64_MAX if unknown (Lance Option::None).
    uint64_t num_rows;
    /// 0 if unknown; best-effort sum of data file sizes.
    uint64_t size_bytes;
} ch_lance_fragment_info;

typedef struct ch_lance_runtime_config
{
    /// Number of Tokio worker threads. 0 means an automatic bounded default.
    uint32_t worker_threads;
} ch_lance_runtime_config;

typedef struct ch_lance_runtime_stats
{
    uint64_t open_dataset_calls;
    uint64_t plan_scan_calls;
    uint64_t next_batch_calls;
    uint64_t runtime_initialized;
} ch_lance_runtime_stats;

typedef struct ch_lance_scan_stats
{
    uint64_t producer_tasks;
    uint64_t schema_exports;
    uint64_t queue_push_batches;
    uint64_t queue_pop_batches;
    uint64_t queue_push_wait_microseconds;
    uint64_t consumer_pop_wait_microseconds;
    uint64_t queue_peak_batches;
    uint64_t queue_peak_bytes;
    uint64_t queued_batches;
    uint64_t queued_bytes;
    uint64_t in_flight_batches;
    uint64_t in_flight_bytes;
    uint64_t producer_eof;
    uint64_t producer_error;
    uint64_t producer_cancel;
} ch_lance_scan_stats;

/// Ensure the process-wide Lance Tokio runtime exists. First successful call
/// wins for worker_threads; later calls are no-ops if the runtime is already up.
bool ch_lance_runtime_ensure(const ch_lance_runtime_config * config, ch_lance_error * error);
void ch_lance_get_runtime_stats(ch_lance_runtime_stats * out);

/// Query-scoped cancel handle. Create once and share it across metadata and read operations.
ch_lance_cancel_handle * ch_lance_cancel_handle_create(void);
/// Thread-safe: signal cancellation. Concurrent with any in-flight open/plan/count/next_batch
/// that was given this handle (or a scan that inherited it).
void ch_lance_cancel_handle_cancel(ch_lance_cancel_handle * handle);
void ch_lance_cancel_handle_free(ch_lance_cancel_handle * handle);

ch_lance_dataset * ch_lance_open_dataset(const ch_lance_dataset_options * options, ch_lance_error * error);
void ch_lance_free_dataset(ch_lance_dataset * dataset);

/// `cancel` may be null (no cooperative cancel for this call).
bool ch_lance_current_snapshot(
    ch_lance_dataset * dataset,
    ch_lance_snapshot_info * snapshot,
    ch_lance_cancel_handle * cancel,
    ch_lance_error * error);
bool ch_lance_export_schema(
    ch_lance_dataset * dataset,
    const ch_lance_snapshot_info * snapshot,
    struct ArrowSchema * schema,
    ch_lance_cancel_handle * cancel,
    ch_lance_error * error);
/// `cancel` may be null (no cooperative cancel for this call).
bool ch_lance_total_rows(
    ch_lance_dataset * dataset,
    const ch_lance_snapshot_info * snapshot,
    uint64_t * rows,
    bool * has_value,
    ch_lance_cancel_handle * cancel,
    ch_lance_error * error);
bool ch_lance_count_rows(
    ch_lance_dataset * dataset,
    const ch_lance_snapshot_info * snapshot,
    const char * predicate,
    const uint64_t * fragment_ids,
    size_t fragment_ids_size,
    uint64_t * rows,
    bool * has_value,
    ch_lance_cancel_handle * cancel,
    ch_lance_error * error);
bool ch_lance_total_bytes(ch_lance_dataset * dataset, uint64_t * bytes, bool * has_value, ch_lance_error * error);

/// Lists fragments for an exact immutable dataset snapshot.
/// On success with size>0: *out_list is allocated; free with ch_lance_free_fragment_list.
/// Empty datasets: *out_size=0 and *out_list=null.
/// cancel may be null.
bool ch_lance_list_fragments(
    ch_lance_dataset * dataset,
    const ch_lance_snapshot_info * snapshot,
    ch_lance_fragment_info ** out_list,
    size_t * out_size,
    ch_lance_cancel_handle * cancel,
    ch_lance_error * error);
void ch_lance_free_fragment_list(ch_lance_fragment_info * list, size_t size);

ch_lance_scan * ch_lance_plan_scan(ch_lance_dataset * dataset, const ch_lance_scan_options * options, ch_lance_error * error);
/// Export the fixed projected schema once per scan.
bool ch_lance_export_scan_schema(ch_lance_scan * scan, struct ArrowSchema * schema, ch_lance_error * error);
/// Pop one unique batch from the producer queue. The ArrowArray owns its buffers.
/// The batch keeps its share of the queue limits (`queue_capacity`, `queue_bytes`) until `ch_lance_release_batch`.
bool ch_lance_next_batch(
    ch_lance_scan * scan,
    struct ArrowArray * array,
    uint64_t * batch_rows,
    uint64_t * batch_bytes,
    bool * has_batch,
    ch_lance_error * error);
/// Return the share of the queue limits of a batch after C++ conversion finishes and the ArrowArray is released.
/// Must be called exactly once for every batch that `ch_lance_next_batch` returned.
void ch_lance_release_batch(ch_lance_scan * scan, uint64_t batch_bytes);
void ch_lance_get_scan_stats(const ch_lance_scan * scan, ch_lance_scan_stats * out);
/// Thread-safe: request cooperative cancellation of a scan. Does not free the scan.
/// Concurrent with ch_lance_next_batch: wakes a pending next and causes it to return CANCELLED.
/// Safe to call multiple times. Does not race with ch_lance_free_scan if free happens only after
/// next_batch has returned (ClickHouse guarantees this via Scan lifetime).
void ch_lance_cancel_scan(ch_lance_scan * scan);
void ch_lance_free_scan(ch_lance_scan * scan);

void ch_lance_free_error(ch_lance_error * error);

#ifdef __cplusplus
}
#endif
