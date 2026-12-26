#include <Disks/DiskObjectStorage/ObjectStorages/GCS/GCSCommon.h>

#if USE_GOOGLE_CLOUD

#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/ThreadStatus.h>

#include <google/cloud/storage/options.h>
#include <google/cloud/storage/retry_policy.h>

#include <algorithm>
#include <chrono>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int GOOGLE_CLOUD_ERROR;
    extern const int FILE_ALREADY_EXISTS;
    extern const int STALE_VERSION;
}

bool isGCSNotFoundError(const google::cloud::Status & status)
{
    return status.code() == google::cloud::StatusCode::kNotFound;
}

bool isGCSRefusal(const google::cloud::Status & status)
{
    const auto code = status.code();
    return code == google::cloud::StatusCode::kPermissionDenied || code == google::cloud::StatusCode::kUnauthenticated
        || code == google::cloud::StatusCode::kInvalidArgument;
}

namespace
{

bool isCurrentQueryCanceled()
{
    return CurrentThread::isInitialized() && CurrentThread::get().isQueryCanceled();
}

/// `LimitedErrorCountRetryPolicy` that gives up once the query is cancelled. The SDK runs the retry loop of a blocking
/// call in the calling thread, so the check sees the query of that call.
class CancellableErrorCountRetryPolicy final : public google::cloud::storage::RetryPolicy
{
public:
    explicit CancellableErrorCountRetryPolicy(int maximum_failures) : impl(maximum_failures) { }

    bool OnFailure(const google::cloud::Status & status) override { return !isCurrentQueryCanceled() && impl.OnFailure(status); }
    [[nodiscard]] bool IsExhausted() const override { return isCurrentQueryCanceled() || impl.IsExhausted(); }
    [[nodiscard]] bool IsPermanentFailure(const google::cloud::Status & status) const override { return impl.IsPermanentFailure(status); }

    [[nodiscard]] std::unique_ptr<google::cloud::storage::RetryPolicy> clone() const override
    {
        return std::make_unique<CancellableErrorCountRetryPolicy>(impl.maximum_failures());
    }

private:
    google::cloud::storage::LimitedErrorCountRetryPolicy impl;
};

}

google::cloud::Options makeGCSRetryOptions(UInt64 max_attempts, UInt64 initial_backoff_ms, UInt64 max_backoff_ms)
{
    namespace gcs = google::cloud::storage;
    const auto max_failures = static_cast<int>(std::min<UInt64>(max_attempts, std::numeric_limits<int>::max()));
    initial_backoff_ms = std::max<UInt64>(initial_backoff_ms, 1);
    max_backoff_ms = std::max(max_backoff_ms, initial_backoff_ms);
    const auto initial_backoff = std::chrono::milliseconds(initial_backoff_ms);
    const auto max_backoff = std::chrono::milliseconds(max_backoff_ms);
    return google::cloud::Options{}
        .set<gcs::RetryPolicyOption>(CancellableErrorCountRetryPolicy(max_failures).clone())
        .set<gcs::BackoffPolicyOption>(gcs::ExponentialBackoffPolicy(initial_backoff, max_backoff, 2.0).clone());
}

void throwFromGCSStatus(const google::cloud::Status & status, const String & context)
{
    throw Exception(
        ErrorCodes::GOOGLE_CLOUD_ERROR,
        "Google Cloud Storage error (code {}): {}{}",
        static_cast<int>(status.code()),
        status.message(),
        context.empty() ? "" : (", " + context));
}

void throwFromGCSWriteStatus(const google::cloud::Status & status, std::optional<Int64> expected_generation, const String & context)
{
    if (status.code() == google::cloud::StatusCode::kFailedPrecondition && expected_generation.has_value())
        throw Exception(
            *expected_generation == 0 ? ErrorCodes::FILE_ALREADY_EXISTS : ErrorCodes::STALE_VERSION,
            "Conditional write failed: {} (Google Cloud Storage: {}){}",
            *expected_generation == 0 ? "the object already exists" : "the object is not of the expected generation",
            status.message(),
            context.empty() ? "" : (", " + context));
    throwFromGCSStatus(status, context);
}

}

#endif
