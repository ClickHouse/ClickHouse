#pragma once

#include "config.h"

#if USE_GOOGLE_CLOUD

#include <base/types.h>
#include <google/cloud/options.h>
#include <google/cloud/status.h>

#include <optional>

namespace DB
{

/// True if the status denotes a missing object (HTTP 404 / gRPC NOT_FOUND).
bool isGCSNotFoundError(const google::cloud::Status & status);

/// True if the service refused a request to these credentials, rather than failed to serve it. `kInvalidArgument` is the
/// answer when a bucket needs something the client does not send, e.g. a project to bill for a "requester pays" bucket.
/// `copyS3File` treats the same errors the same way.
bool isGCSRefusal(const google::cloud::Status & status);

/// Per-call options of a request that retries up to `max_attempts` times with an exponential backoff between
/// `initial_backoff_ms` and `max_backoff_ms`, and stops retrying once the query of the current thread is cancelled
/// (unlike the retry loop of the SDK itself, which does not see cancellation). For the requests of `BACKUP` and `RESTORE`,
/// which must ride out the same transient errors as the S3 client of the backup. Once the query is cancelled, the SDK
/// returns an error status ("Retry policy exhausted"), which is not the cancellation: a caller must call
/// `CurrentThread::checkIfNotCancelled` on a failure before it looks at the status.
google::cloud::Options makeGCSRetryOptions(UInt64 max_attempts, UInt64 initial_backoff_ms, UInt64 max_backoff_ms);

/// Translate a failed google-cloud-cpp Status into a ClickHouse exception (GOOGLE_CLOUD_ERROR).
/// `context` is appended for diagnostics (e.g. "while reading 'key' in bucket 'b'").
[[noreturn]] void throwFromGCSStatus(const google::cloud::Status & status, const String & context);

/// Same for a failed write (an upload or a server-side copy). `expected_generation` is the `IfGenerationMatch`
/// condition of the write, if it has one. A conditional write that lost to another writer is a conflict the caller may
/// expect and handle, like the `PreconditionFailed` of S3 (e.g. Iceberg's `CREATE TABLE IF NOT EXISTS` and its metadata
/// commits), so it keeps the code of the condition: `FILE_ALREADY_EXISTS` for a create-only write (generation 0),
/// `STALE_VERSION` for a write of an expected generation.
[[noreturn]] void throwFromGCSWriteStatus(
    const google::cloud::Status & status, std::optional<Int64> expected_generation, const String & context);

}

#endif
