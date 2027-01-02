#include <IO/S3/deleteFileFromS3.h>

#if USE_AWS_S3

#include <Common/CurrentThread.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/ServerSettings.h>
#include <IO/S3/Client.h>
#include <IO/S3/Requests.h>
#include <IO/S3RequestSettings.h>
#include <Interpreters/Context.h>
#include <Common/BlobStorageLogWriter.h>
#include <Common/HTTPConnectionInfo.h>
#include <IO/S3/S3Capabilities.h>
#include <IO/S3/getObjectInfo.h>

#include <aws/core/client/CoreErrors.h>
#include <base/EnumReflection.h>
#include <base/sleep.h>

#include <algorithm>
#include <iterator>
#include <mutex>
#include <random>
#include <ranges>
#include <fmt/ranges.h>


namespace ProfileEvents
{
    extern const Event S3DeleteObjects;
    extern const Event S3DeleteObjectsPartialErrors;
    extern const Event S3DeleteObjectsPartialRetries;
    extern const Event S3DeleteObjectsKeysFailed;
}


namespace DB
{

namespace ServerSetting
{
    extern const ServerSettingsUInt64 s3_delete_objects_partial_retry_attempts;
    extern const ServerSettingsUInt64 s3_delete_objects_partial_retry_initial_delay_ms;
    extern const ServerSettingsUInt64 s3_delete_objects_partial_retry_max_delay_ms;
}

namespace S3RequestSetting
{
    extern const S3RequestSettingsUInt64 delete_objects_partial_retry_attempts;
    extern const S3RequestSettingsUInt64 delete_objects_partial_retry_initial_delay_ms;
    extern const S3RequestSettingsUInt64 delete_objects_partial_retry_max_delay_ms;
}

namespace
{

struct PartialDeleteRetryConfig
{
    size_t max_attempts = S3::DEFAULT_DELETE_OBJECTS_PARTIAL_RETRY_ATTEMPTS;
    size_t initial_delay_ms = S3::DEFAULT_DELETE_OBJECTS_PARTIAL_RETRY_INITIAL_DELAY_MS;
    size_t max_delay_ms = S3::DEFAULT_DELETE_OBJECTS_PARTIAL_RETRY_MAX_DELAY_MS;
};

PartialDeleteRetryConfig resolvePartialDeleteRetryConfig(const S3::S3RequestSettings & request_settings)
{
    auto global_context = Context::getGlobalContextInstance();
    const auto * server_settings = global_context ? &global_context->getServerSettings() : nullptr;

    return PartialDeleteRetryConfig{
        .max_attempts = (request_settings[S3RequestSetting::delete_objects_partial_retry_attempts].changed || !server_settings)
            ? request_settings[S3RequestSetting::delete_objects_partial_retry_attempts].value
            : (*server_settings)[ServerSetting::s3_delete_objects_partial_retry_attempts].value,
        .initial_delay_ms = (request_settings[S3RequestSetting::delete_objects_partial_retry_initial_delay_ms].changed || !server_settings)
            ? request_settings[S3RequestSetting::delete_objects_partial_retry_initial_delay_ms].value
            : (*server_settings)[ServerSetting::s3_delete_objects_partial_retry_initial_delay_ms].value,
        .max_delay_ms = (request_settings[S3RequestSetting::delete_objects_partial_retry_max_delay_ms].changed || !server_settings)
            ? request_settings[S3RequestSetting::delete_objects_partial_retry_max_delay_ms].value
            : (*server_settings)[ServerSetting::s3_delete_objects_partial_retry_max_delay_ms].value,
    };
}

Aws::Client::AWSError<Aws::Client::CoreErrors> mapPartialDeleteError(const Aws::String & code)
{
    auto mapped = Aws::S3::S3ErrorMapper::GetErrorForName(code.c_str());
    if (mapped.GetErrorType() == Aws::Client::CoreErrors::UNKNOWN)
        mapped = Aws::Client::CoreErrorsMapper::GetErrorForName(code.c_str());
    return mapped;
}

bool isRetryablePartialDeleteError(
    const Aws::S3::Model::Error & err,
    const Aws::Client::AWSError<Aws::Client::CoreErrors> & mapped_error)
{
    if (mapped_error.ShouldRetry())
        return true;

    const auto & code = err.GetCode();
    return code == "SlowDown"
        || code == "RequestLimitExceeded"
        || code == "TooManyRequests"
        || code == "ServiceUnavailable"
        || code == "InternalError"
        || code == "RequestTimeout"
        || code == "OperationAborted"
        || code == "Throttling"
        || code == "ThrottlingException";
}

bool isQueryCanceled()
{
    return CurrentThread::isInitialized() && CurrentThread::get().isQueryCanceled();
}

UInt64 computeFullJitterDelayMs(size_t attempt, size_t initial_delay_ms, size_t max_delay_ms)
{
    if (initial_delay_ms == 0)
        return 0;

    UInt64 effective_max = std::max<UInt64>(initial_delay_ms, max_delay_ms);
    UInt64 shift = std::min<UInt64>(attempt, 16);
    UInt64 cap = std::min<UInt64>(effective_max, static_cast<UInt64>(initial_delay_ms) << shift);
    return std::uniform_int_distribution<UInt64>(0, cap)(thread_local_rng);
}

}

void deleteFileFromS3(
    const std::shared_ptr<const S3::Client> & s3_client,
    const String & bucket,
    const String & key,
    bool if_exists,
    BlobStorageLogWriterPtr blob_storage_log,
    const String & local_path_for_blob_storage_log,
    size_t file_size_for_blob_storage_log,
    std::optional<ProfileEvents::Event> profile_event)
{
    S3::DeleteObjectRequest request;
    request.SetBucket(bucket);
    request.SetKey(key);

    ProfileEvents::increment(ProfileEvents::S3DeleteObjects);
    if (profile_event && *profile_event != ProfileEvents::S3DeleteObjects)
        ProfileEvents::increment(*profile_event);

    HTTPConnectionInfoScope connection_info_scope(blob_storage_log != nullptr);
    Stopwatch watch;
    auto outcome = s3_client->DeleteObject(request);
    auto elapsed = watch.elapsedMicroseconds();

    auto log = getLogger("deleteFileFromS3");

    if (blob_storage_log)
    {
        LOG_TRACE(log, "Writing Delete operation for blob {}", key);
        blob_storage_log->addEvent(BlobStorageLogElement::EventType::Delete,
                                   bucket, key,
                                   local_path_for_blob_storage_log, file_size_for_blob_storage_log, elapsed,
                                   outcome.IsSuccess() ? 0 : static_cast<Int32>(outcome.GetError().GetErrorType()),
                                   outcome.IsSuccess() ? "" : outcome.GetError().GetMessage());
    }
    else
    {
        LOG_TEST(log, "No blob storage log, not writing blob {}", key);
    }

    if (outcome.IsSuccess())
    {
        LOG_DEBUG(log, "Object with path {} was removed from S3", key);
    }
    else if (if_exists && S3::isNotFoundError(outcome.GetError().GetErrorType()))
    {
        /// In this case even if absence of key may be ok for us, the log will be polluted with error messages from aws sdk.
        /// Looks like there is no way to suppress them.
        LOG_TRACE(log, "Object with path {} was skipped because it didn't exist", key);
    }
    else
    {
        ProfileEvents::increment(ProfileEvents::S3DeleteObjectsKeysFailed);
        const auto & err = outcome.GetError();
        throw S3Exception(err, "{} (Code: {}) while removing object with path {} from S3",
                          err.GetMessage(), static_cast<size_t>(err.GetErrorType()), key);
    }
}


void deleteFilesFromS3(
    const std::shared_ptr<const S3::Client> & s3_client,
    const String & bucket,
    const Strings & keys,
    bool if_exists,
    S3Capabilities & s3_capabilities,
    const S3::S3RequestSettings & request_settings,
    size_t batch_size,
    BlobStorageLogWriterPtr blob_storage_log,
    const Strings & local_paths_for_blob_storage_log,
    const VectorWithMemoryTracking<size_t> & file_sizes_for_blob_storage_log,
    std::optional<ProfileEvents::Event> profile_event,
    Strings * successful_keys)
{
    chassert(local_paths_for_blob_storage_log.empty() || (local_paths_for_blob_storage_log.size() == keys.size()));
    chassert(file_sizes_for_blob_storage_log.empty() || (file_sizes_for_blob_storage_log.size() == keys.size()));

    if (keys.empty())
       return; /// Nothing to delete.

    /// We're trying batch delete (DeleteObjects) first.
    bool try_batch_delete = true;
    {
        if (keys.size() == 1)
            try_batch_delete = false; /// We're deleting one file - there is no need for batch delete.
        else if (batch_size < 2)
            try_batch_delete = false; /// Can't do batch delete with such small batches.
        else if (auto support_batch_delete = s3_capabilities.isBatchDeleteSupported();
                 support_batch_delete.has_value() && !support_batch_delete.value())
            try_batch_delete = false; /// Support for batch delete is disabled.
    }

    auto log = getLogger("deleteFileFromS3");
    const String empty_string;
    const auto partial_retry = resolvePartialDeleteRetryConfig(request_settings);

    if (try_batch_delete)
    {
        /// Historically `GCS` has not supported `DeleteObjects`. Support was added recently, with some limitations on the call.
        /// `GCS` rejects `x-amz-checksum-*`, so it gets no flexible checksum and the request keeps `Content-MD5`
        /// (`DeleteObjectsRequest::ShouldComputeContentMd5`). `delete_checksum_algorithm` does not apply to it.
        const bool use_checksum_header = !s3_client->isClientForGCS();
        const bool explicit_checksum_algorithm = S3::RequestChecksum::hasExplicitDeleteChecksumAlgorithm(request_settings);

        /// Throws for an explicit algorithm that cannot work (`MD5` under FIPS or on `S3Express`): fail closed.
        std::optional<S3::RequestChecksum::Algorithm> checksum_algorithm;
        if (use_checksum_header)
        {
            checksum_algorithm = S3::RequestChecksum::getDeleteChecksumAlgorithm(
                request_settings, s3_client->isS3ExpressBucket(), s3_capabilities.isDeleteMD5Rejected());

            if (*checksum_algorithm == S3::RequestChecksum::Algorithm::SHA256 && !explicit_checksum_algorithm
                && !s3_client->isS3ExpressBucket())
            {
                static std::once_flag log_once;
                std::call_once(log_once, [&]
                {
                    LOG_INFO(log, "Using a SHA256 checksum for DeleteObjects instead of Content-MD5, because MD5 is unavailable "
                             "or was rejected by the server. Set `delete_checksum_algorithm` to choose explicitly");
                });
            }
            LOG_TRACE(log, "DeleteObjects checksum algorithm: {} ({})", magic_enum::enum_name(*checksum_algorithm),
                      explicit_checksum_algorithm ? "explicit setting" : "automatic");
        }

        bool need_retry_with_plain_delete_object = false;
        size_t current_position = 0;

        while (current_position < keys.size())
        {
            const size_t first_position = current_position;
            const size_t chunk_end = std::min(keys.size(), first_position + batch_size);
            current_position = chunk_end;

            VectorWithMemoryTracking<size_t> pending_indices;
            pending_indices.reserve(chunk_end - first_position);
            for (size_t i = first_position; i < chunk_end; ++i)
                pending_indices.push_back(i);

            for (size_t attempt = 0; !pending_indices.empty(); ++attempt)
            {
                Aws::Vector<Aws::S3::Model::ObjectIdentifier> current_chunk;
                current_chunk.reserve(pending_indices.size());
                for (size_t idx : pending_indices)
                {
                    Aws::S3::Model::ObjectIdentifier obj;
                    obj.SetKey(keys[idx]);
                    current_chunk.push_back(std::move(obj));
                }

                auto pending_key_views = [&]()
                {
                    return pending_indices | std::views::transform([&](size_t idx) -> std::string_view { return keys[idx]; });
                };

                Aws::S3::Model::Delete delkeys;
                delkeys.SetObjects(current_chunk);
                delkeys.SetQuiet(true);

                auto send_delete_objects = [&]
                {
                    S3::DeleteObjectsRequest request;
                    request.SetBucket(bucket);
                    request.SetDelete(delkeys);
                    if (checksum_algorithm)
                        request.setUploadChecksumAlgorithm(*checksum_algorithm);

                    ProfileEvents::increment(ProfileEvents::S3DeleteObjects);
                    if (profile_event && *profile_event != ProfileEvents::S3DeleteObjects)
                        ProfileEvents::increment(*profile_event);

                    return s3_client->DeleteObjects(request);
                };

                HTTPConnectionInfoScope connection_info_scope(blob_storage_log != nullptr);
                Stopwatch watch;
                auto outcome = send_delete_objects();

                /// With the automatic default (`MD5`), a server that rejects the digest gets one retry of the same batch
                /// with `SHA256`. The outcome is remembered so later batches start with `SHA256`. An explicit algorithm
                /// is never replaced.
                if (!outcome.IsSuccess() && use_checksum_header && !explicit_checksum_algorithm
                    && checksum_algorithm == S3::RequestChecksum::Algorithm::MD5 && !s3_client->isS3ExpressBucket())
                {
                    const auto error_name = outcome.GetError().GetExceptionName();
                    if (error_name == "MissingContentMD5" || error_name == "InvalidDigest" || error_name == "InvalidRequest"
                        || error_name == "InvalidArgument")
                    {
                        const auto error_message = outcome.GetError().GetMessage();
                        checksum_algorithm = S3::RequestChecksum::Algorithm::SHA256;
                        outcome = send_delete_objects();

                        /// Remember the switch only once the server has accepted `SHA256`. Otherwise the digest may not be the
                        /// cause, and the original error is logged here because the retry's error is the one handled below.
                        if (outcome.IsSuccess())
                        {
                            if (s3_capabilities.setDeleteMD5Rejected())
                                LOG_WARNING(log, "DeleteObjects with Content-MD5 was rejected: {} ({}). Using a SHA256 checksum for "
                                            "later batches. Set `delete_checksum_algorithm` to choose explicitly",
                                            error_message, error_name);
                        }
                        else
                        {
                            LOG_INFO(log, "DeleteObjects failed with Content-MD5: {} ({}), and the retry with a SHA256 checksum "
                                     "failed too: {}. The server may not support DeleteObjects, or may reject both digests",
                                     error_message, error_name, outcome.GetError().GetMessage());
                        }
                    }
                }
                auto elapsed = watch.elapsedMicroseconds();

                auto log_blob_storage_events = [&](const auto & get_error_for_key)
                {
                    if (!blob_storage_log)
                    {
                        LOG_TEST(log, "No blob storage log, not writing blobs [{}]", fmt::join(pending_key_views(), ", "));
                        return;
                    }

                    auto time_now = std::chrono::system_clock::now();
                    LOG_TRACE(log, "Writing Delete operation for blobs [{}]", fmt::join(pending_key_views(), ", "));
                    const auto avg_elapsed = elapsed / pending_indices.size();
                    for (size_t idx : pending_indices)
                    {
                        const String & local_path_for_blob_storage_log = (idx < local_paths_for_blob_storage_log.size()) ? local_paths_for_blob_storage_log[idx] : empty_string;
                        size_t file_size_for_blob_storage_log = (idx < file_sizes_for_blob_storage_log.size()) ? file_sizes_for_blob_storage_log[idx] : 0;
                        auto [err_code, err_msg] = get_error_for_key(keys[idx]);

                        /// For the elapsed time, record the average per file.
                        blob_storage_log->addEvent(BlobStorageLogElement::EventType::Delete,
                                                   bucket, keys[idx],
                                                   local_path_for_blob_storage_log, file_size_for_blob_storage_log,
                                                   avg_elapsed,
                                                   err_code,
                                                   err_msg,
                                                   time_now);
                    }
                };

                if (outcome.IsSuccess())
                {
                    /// DeleteObjects succeeded, that means some objects were removed (but maybe not all the objects).
                    /// Multiple threads can call deleteFilesFromS3() with a reference to the same `s3_capabilities`,
                    /// and the following line doesn't cause a race because `s3_capabilities` is protected with mutex.
                    s3_capabilities.setIsBatchDeleteSupported(true);

                    const auto & errors = outcome.GetResult().GetErrors();
                    if (errors.empty())
                    {
                        log_blob_storage_events([](const String &) -> std::pair<Int32, String> { return {0, ""}; });
                        /// All the objects in this batch were removed.
                        LOG_DEBUG(log, "Objects with paths [{}] were removed from S3", fmt::join(pending_key_views(), ", "));

                        if (successful_keys)
                        {
                            successful_keys->reserve(successful_keys->size() + pending_indices.size());
                            for (size_t idx : pending_indices)
                                successful_keys->emplace_back(keys[idx]);
                        }
                        break;
                    }

                    /// Mixed success/error response - some objects were removed, and some were not.
                    ProfileEvents::increment(ProfileEvents::S3DeleteObjectsPartialErrors);

                    UnorderedSetWithMemoryTracking<std::string_view> pending_key_set;
                    pending_key_set.reserve(pending_indices.size());
                    pending_key_set.insert_range(pending_key_views());

                    /// Keys which either were deleted or already did not exist (when `if_exists = true`).
                    /// Only maintained when the caller requested `successful_keys`.
                    UnorderedSetWithMemoryTracking<std::string_view> non_existing_keys;
                    if (successful_keys)
                        non_existing_keys = pending_key_set;

                    /// Only maintained for DEBUG logging of keys that succeeded in this partial response.
                    UnorderedSetWithMemoryTracking<std::string_view> removed_keys;
                    if (log->is(Poco::Message::PRIO_DEBUG))
                        removed_keys = pending_key_set;

                    /// Per-key errors recorded solely for `blob_storage_log`.
                    UnorderedMapWithMemoryTracking<String, std::pair<Int32, String>> per_key_errors;
                    std::optional<std::pair<Int32, String>> unmatched_error;
                    bool unmatched_error_is_non_retryable = false;
                    if (blob_storage_log)
                        per_key_errors.reserve(errors.size());

                    /// Retryable failed keys collected solely to build `next_pending_indices`.
                    UnorderedSetWithMemoryTracking<String> retryable_key_set;
                    bool has_unmatched_retryable_key = false;
                    bool has_unmatched_error_key = false;
                    VectorWithMemoryTracking<std::string_view> not_found_keys;
                    std::exception_ptr non_retryable_error;
                    std::exception_ptr first_retryable_error;
                    size_t non_retryable_count = 0;

                    for (const auto & err : errors)
                    {
                        const std::string_view err_key_view(err.GetKey().data(), err.GetKey().size());
                        const bool matched_in_chunk = pending_key_set.contains(err_key_view);
                        if (matched_in_chunk && !removed_keys.empty())
                            removed_keys.erase(err_key_view);

                        auto mapped_error = mapPartialDeleteError(err.GetCode());
                        auto error_type = static_cast<Aws::S3::S3Errors>(mapped_error.GetErrorType());
                        const bool is_ignored_not_found = if_exists && S3::isNotFoundError(error_type);
                        const bool is_retryable = !is_ignored_not_found && isRetryablePartialDeleteError(err, mapped_error);
                        const bool is_non_retryable = !is_ignored_not_found && !is_retryable;

                        if (blob_storage_log)
                        {
                            const Int32 err_code = static_cast<Int32>(mapped_error.GetErrorType());
                            String err_msg = err.GetCode().empty()
                                ? String(err.GetMessage())
                                : fmt::format("{}: {}", String(err.GetCode()), String(err.GetMessage()));
                            if (matched_in_chunk)
                            {
                                per_key_errors.emplace(String(err_key_view), std::pair{err_code, std::move(err_msg)});
                            }
                            else if (!is_ignored_not_found && (!unmatched_error || (is_non_retryable && !unmatched_error_is_non_retryable)))
                            {
                                unmatched_error.emplace(err_code, std::move(err_msg));
                                unmatched_error_is_non_retryable = is_non_retryable;
                            }
                        }

                        if (is_ignored_not_found)
                        {
                            not_found_keys.push_back(err_key_view);
                        }
                        else if (is_retryable)
                        {
                            if (!non_existing_keys.empty())
                                non_existing_keys.erase(err_key_view);
                            if (!matched_in_chunk)
                            {
                                has_unmatched_retryable_key = true;
                                has_unmatched_error_key = true;
                            }
                            retryable_key_set.emplace(err_key_view);
                            if (!first_retryable_error)
                            {
                                first_retryable_error = std::make_exception_ptr(
                                    S3Exception{error_type, "{} (Code: {}) while removing object with path {} from S3",
                                                err.GetMessage(), err.GetCode(), err.GetKey()});
                            }
                        }
                        else
                        {
                            if (!non_existing_keys.empty())
                                non_existing_keys.erase(err_key_view);
                            if (!matched_in_chunk)
                                has_unmatched_error_key = true;
                            ++non_retryable_count;
                            if (!non_retryable_error)
                            {
                                non_retryable_error = std::make_exception_ptr(
                                    S3Exception{error_type, "{} (Code: {}) while removing object with path {} from S3",
                                                err.GetMessage(), err.GetCode(), err.GetKey()});
                            }
                        }
                    }

                    log_blob_storage_events([&](const String & key) -> std::pair<Int32, String>
                    {
                        if (auto it = per_key_errors.find(key); it != per_key_errors.end())
                            return it->second;
                        if (unmatched_error)
                            return *unmatched_error;
                        return {0, ""};
                    });

                    if (!has_unmatched_error_key && !non_existing_keys.empty() && successful_keys)
                    {
                        for (const auto & key : non_existing_keys)
                            successful_keys->emplace_back(key);
                    }

                    if (!removed_keys.empty())
                        LOG_DEBUG(log, "Objects with paths [{}] were removed from S3", fmt::join(removed_keys, ", "));

                    if (!not_found_keys.empty())
                    {
                        /// In this case even if absence of key may be ok for us, the log will be polluted with error messages from aws sdk.
                        /// Looks like there is no way to suppress them.
                        LOG_TRACE(log, "Object with paths [{}] were skipped because they didn't exist", fmt::join(not_found_keys, ", "));
                    }

                    if (non_retryable_error)
                    {
                        ProfileEvents::increment(ProfileEvents::S3DeleteObjectsKeysFailed, non_retryable_count + retryable_key_set.size());
                        std::rethrow_exception(non_retryable_error);
                    }

                    if (retryable_key_set.empty())
                        break;

                    /// Build the subset of failed retryable keys only; already-deleted keys are never resent.
                    /// If the server returned an error key that doesn't exact-match any pending key (e.g.
                    /// URL-encoded or empty `<Key>`), conservatively retry the whole current batch so no
                    /// failed object can ever be silently dropped.
                    VectorWithMemoryTracking<size_t> next_pending_indices;
                    if (has_unmatched_retryable_key)
                    {
                        LOG_WARNING(
                            log,
                            "DeleteObjects returned retryable error for unmatched key(s); conservatively treating all {} pending keys as failed",
                            pending_indices.size());
                        next_pending_indices = pending_indices;
                    }
                    else
                    {
                        next_pending_indices.reserve(retryable_key_set.size());
                        std::ranges::copy_if(
                            pending_indices,
                            std::back_inserter(next_pending_indices),
                            [&](size_t idx) { return retryable_key_set.contains(keys[idx]); });
                        if (next_pending_indices.empty())
                            next_pending_indices = pending_indices;
                    }

                    if (attempt < partial_retry.max_attempts && !isQueryCanceled())
                    {
                        ProfileEvents::increment(ProfileEvents::S3DeleteObjectsPartialRetries);
                        UInt64 sleep_ms = computeFullJitterDelayMs(attempt, partial_retry.initial_delay_ms, partial_retry.max_delay_ms);

                        LOG_DEBUG(
                            log,
                            "DeleteObjects had partial retryable errors for {}/{} keys (attempt {}/{}), retrying failed subset after {} ms",
                            next_pending_indices.size(),
                            pending_indices.size(),
                            attempt + 1,
                            partial_retry.max_attempts,
                            sleep_ms);

                        if (sleep_ms > 0)
                            sleepForMilliseconds(sleep_ms);

                        pending_indices = std::move(next_pending_indices);
                        continue;
                    }

                    ProfileEvents::increment(ProfileEvents::S3DeleteObjectsKeysFailed, next_pending_indices.size());
                    std::rethrow_exception(first_retryable_error);
                }
                else
                {
                    /// DeleteObjects didn't succeed, that means either a) this operation isn't supported at all;
                    /// or b) all the objects didn't exist; or c) some failure occurred.
                    const auto & err = outcome.GetError();
                    log_blob_storage_events([&](const String &) -> std::pair<Int32, String>
                    {
                        return {static_cast<Int32>(err.GetErrorType()), String(err.GetMessage())};
                    });

                    /// `MissingContentMD5` and `InvalidDigest` mean the digest header is missing or malformed, which is the same on
                    /// every request, so retrying is pointless. A digest error means `DeleteObjects` is unsupported only if every
                    /// automatic digest was rejected. The request tries `Content-MD5`, then `SHA256`. When `MD5` is unavailable (FIPS),
                    /// the first request already uses `SHA256`, so there is no second digest to try. An explicit checksum algorithm
                    /// setting and `S3Express` buckets are never second-guessed, and `GCS` only has `Content-MD5`.
                    /// This applies unless `DeleteObjects` has already worked: changing that capability would trip the mismatch
                    /// check in `setIsBatchDeleteSupported`. Another thread may have marked it unsupported first, which still allows the
                    /// fallback.
                    /// `setBatchDeleteUnsupportedUnlessSupported` does the check and the update as one atomic step.
                    const bool digest_rejected = err.GetExceptionName() == "MissingContentMD5" || err.GetExceptionName() == "InvalidDigest";
                    const bool automatic_digests_exhausted = !explicit_checksum_algorithm && !s3_client->isS3ExpressBucket()
                        && (!use_checksum_header || checksum_algorithm == S3::RequestChecksum::Algorithm::SHA256);
                    const bool generic_unsupported = (err.GetExceptionName() == "InvalidRequest")
                        || (err.GetExceptionName() == "InvalidArgument") || (err.GetExceptionName() == "NotImplemented");

                    bool fall_back = false;
                    if (generic_unsupported)
                    {
                        /// Multiple threads can call deleteFilesFromS3() with a reference to the same `s3_capabilities`,
                        /// and the following line doesn't cause a race because `s3_capabilities` is protected with mutex.
                        s3_capabilities.setIsBatchDeleteSupported(false);
                        fall_back = true;
                    }
                    else
                    {
                        fall_back = digest_rejected && automatic_digests_exhausted && s3_capabilities.setBatchDeleteUnsupportedUnlessSupported();
                    }

                    if (fall_back)
                    {
                        LOG_TRACE(log, "DeleteObjects is not supported: {} (Code: {}). Retrying with plain DeleteObject.",
                                  err.GetMessage(), static_cast<size_t>(err.GetErrorType()));
                        need_retry_with_plain_delete_object = true;
                        break;
                    }

                    if (if_exists && S3::isNotFoundError(err.GetErrorType()))
                    {
                        LOG_TRACE(log, "Object with paths [{}] were skipped because they didn't exist", fmt::join(pending_key_views(), ", "));

                        /// The bucket is gone, so are its objects. Any other not-found answer says nothing about them.
                        if (successful_keys && err.GetErrorType() == Aws::S3::S3Errors::NO_SUCH_BUCKET)
                        {
                            for (size_t idx : pending_indices)
                                successful_keys->emplace_back(keys[idx]);
                        }
                        break;
                    }

                    ProfileEvents::increment(ProfileEvents::S3DeleteObjectsKeysFailed, pending_indices.size());
                    throw S3Exception(err, "{} (Code: {}) while removing objects with paths [{}] from S3",
                                      err.GetMessage(), static_cast<size_t>(err.GetErrorType()), fmt::join(pending_key_views(), ", "));
                }
            }

            if (need_retry_with_plain_delete_object)
                break;
        }

        if (!need_retry_with_plain_delete_object)
            return;
    }

    /// Batch delete (DeleteObjects) isn't supported so we'll delete all the files sequentially.
    for (size_t i = 0; i != keys.size(); ++i)
    {
        const String & local_path_for_blob_storage_log = (i < local_paths_for_blob_storage_log.size()) ? local_paths_for_blob_storage_log[i] : empty_string;
        size_t file_size_for_blob_storage_log = (i < file_sizes_for_blob_storage_log.size()) ? file_sizes_for_blob_storage_log[i] : 0;

        deleteFileFromS3(s3_client, bucket, keys[i], if_exists,
                         blob_storage_log, local_path_for_blob_storage_log, file_size_for_blob_storage_log,
                         profile_event);

        if (successful_keys)
            successful_keys->emplace_back(keys[i]);
    }
}

}

#endif
