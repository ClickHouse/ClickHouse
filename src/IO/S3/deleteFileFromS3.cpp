#include <IO/S3/deleteFileFromS3.h>

#if USE_AWS_S3

#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <IO/S3/Client.h>
#include <IO/S3/Requests.h>
#include <IO/S3RequestSettings.h>
#include <Common/BlobStorageLogWriter.h>
#include <Common/HTTPConnectionInfo.h>
#include <IO/S3/S3Capabilities.h>
#include <IO/S3/getObjectInfo.h>

#include <base/EnumReflection.h>

#include <mutex>


namespace ProfileEvents
{
    extern const Event S3DeleteObjects;
}


namespace DB
{

namespace ErrorCodes
{
    extern const int FILE_CHANGED_DURING_READ;
}

namespace
{

/// The endpoint refused a pinned delete: `412 Precondition Failed`, or `409 Conflict` after a concurrent
/// write or delete of the key. Neither means the key is absent.
bool isRefusedPrecondition(const Aws::Client::AWSError<Aws::S3::S3Errors> & error)
{
    const auto code = error.GetResponseCode();
    return code == Aws::Http::HttpResponseCode::PRECONDITION_FAILED || code == Aws::Http::HttpResponseCode::CONFLICT;
}

/// The per-object error codes a `DeleteObjects` response uses for the same two refusals.
bool isRefusedPreconditionCode(const Aws::String & code)
{
    return code == "PreconditionFailed" || code == "ConditionalRequestConflict";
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
    std::optional<ProfileEvents::Event> profile_event,
    const String & etag_to_match_,
    const String & version_id)
{
    /// GCS supports no `ETag` condition on a delete (see `deleteFilesFromS3`), so it deletes by key there.
    const String & etag_to_match = s3_client->isClientForGCS() ? String{} : etag_to_match_;

    S3::DeleteObjectRequest request;
    request.SetBucket(bucket);
    request.SetKey(key);
    if (!etag_to_match.empty())
        request.SetIfMatch(etag_to_match);
    /// A named version is already one generation, so it needs no `If-Match` of its own.
    if (!version_id.empty())
        request.SetVersionId(version_id);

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
    else if (!etag_to_match.empty() && isRefusedPrecondition(outcome.GetError()))
    {
        /// The object is a different generation, which is not "does not exist" and must not be swallowed by
        /// `if_exists`. Mapped from the raw response code, because `S3Exception` keeps no HTTP status.
        throw Exception(
            ErrorCodes::FILE_CHANGED_DURING_READ,
            "Object {} was not deleted: it changed after it was selected (its `ETag` is no longer {})",
            key, etag_to_match);
    }
    else if (if_exists && S3::isNotFoundError(outcome.GetError().GetErrorType()))
    {
        /// In this case even if absence of key may be ok for us, the log will be polluted with error messages from aws sdk.
        /// Looks like there is no way to suppress them.
        LOG_TRACE(log, "Object with path {} was skipped because it didn't exist", key);
    }
    else
    {
        const auto & err = outcome.GetError();
        throw S3Exception(err.GetErrorType(), "{} (Code: {}) while removing object with path {} from S3",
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
    Strings * successful_keys,
    const Strings & etags_to_match_)
{
    /// GCS rejects a whole `DeleteObjects` request that names an `ETag` for an object (HTTP 400), and its XML API
    /// accepts `If-Match` only on retrieval: a delete there can be conditioned on `x-goog-if-generation-match`,
    /// which needs the object generation rather than its `ETag`. So on GCS the objects are deleted by key, as
    /// before the deletes were pinned, like on a store that ignores `If-Match` on `DELETE`.
    const Strings no_etags;
    const Strings & etags_to_match = s3_client->isClientForGCS() ? no_etags : etags_to_match_;

    chassert(local_paths_for_blob_storage_log.empty() || (local_paths_for_blob_storage_log.size() == keys.size()));
    chassert(file_sizes_for_blob_storage_log.empty() || (file_sizes_for_blob_storage_log.size() == keys.size()));
    chassert(etags_to_match.empty() || (etags_to_match.size() == keys.size()));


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
    const auto etag_to_match_of = [&](size_t i) -> const String & { return i < etags_to_match.size() ? etags_to_match[i] : empty_string; };

    /// A refused pinned delete is reported only after the other objects are deleted, so one overwritten
    /// object does not leave the rest in place.
    std::exception_ptr changed_generation_error;
    /// With pinned deletes an ordinary error is reported at the end too, so a later changed object is still found.
    const bool pinned = !etags_to_match.empty();
    std::exception_ptr other_error_at_end;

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
            Aws::Vector<Aws::S3::Model::ObjectIdentifier> current_chunk;
            String comma_separated_keys;
            size_t first_position = current_position;
            for (; current_position < keys.size() && current_chunk.size() < batch_size; ++current_position)
            {
                Aws::S3::Model::ObjectIdentifier obj;
                obj.SetKey(keys[current_position]);
                if (const String & etag_to_match = etag_to_match_of(current_position); !etag_to_match.empty())
                    obj.SetETag(etag_to_match);
                current_chunk.push_back(obj);

                if (!comma_separated_keys.empty())
                    comma_separated_keys += ", ";
                comma_separated_keys += keys[current_position];
            }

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

            if (blob_storage_log)
            {
                auto time_now = std::chrono::system_clock::now();
                LOG_TRACE(log, "Writing Delete operation for blobs [{}]", comma_separated_keys);
                for (size_t i = first_position; i < current_position; ++i)
                {
                    const String & local_path_for_blob_storage_log = (i < local_paths_for_blob_storage_log.size()) ? local_paths_for_blob_storage_log[i] : empty_string;
                    size_t file_size_for_blob_storage_log = (i < file_sizes_for_blob_storage_log.size()) ? file_sizes_for_blob_storage_log[i] : 0;

                    /// For the elapsed time, record the average per file.
                    blob_storage_log->addEvent(BlobStorageLogElement::EventType::Delete,
                                               bucket, keys[i],
                                               local_path_for_blob_storage_log, file_size_for_blob_storage_log,
                                               elapsed / (current_position - first_position),
                                               outcome.IsSuccess() ? 0 : static_cast<Int32>(outcome.GetError().GetErrorType()),
                                               outcome.IsSuccess() ? "" : outcome.GetError().GetMessage(),
                                               time_now);
                }
            }
            else
            {
                LOG_TEST(log, "No blob storage log, not writing blobs [{}]", comma_separated_keys);
            }

            if (outcome.IsSuccess())
            {
                /// DeleteObjects succeeded, that means some objects were removed (but maybe not all the objects).
                /// Multiple threads can call deleteFilesFromS3() with a reference to the same `s3_capabilities`,
                /// and the following line doesn't cause a race because `s3_capabilities` is protected with mutex.
                s3_capabilities.setIsBatchDeleteSupported(true);

                const auto & errors = outcome.GetResult().GetErrors();
                if (errors.empty())
                {
                    /// All the objects were removed.
                    LOG_DEBUG(log, "Objects with paths [{}] were removed from S3", comma_separated_keys);

                    if (successful_keys)
                    {
                        successful_keys->reserve(current_chunk.size());
                        for (const auto & chunk : current_chunk)
                        {
                            successful_keys->emplace_back(chunk.GetKey());
                        }
                    }
                }
                else
                {
                    /// Mixed success/error response - some objects were removed, and some were not.
                    /// We need to extract more detailed information from the outcome.

                    /// Keys which already did not exist at the removal point.
                    UnorderedSetWithMemoryTracking<std::string_view> non_existing_keys;
                    /// Keys which were successfully removed by current thread.
                    UnorderedSetWithMemoryTracking<std::string_view> removed_keys;
                    String not_found_keys;
                    std::exception_ptr other_error;

                    for (const auto & chunk : current_chunk)
                    {
                        removed_keys.insert(chunk.GetKey());
                        non_existing_keys.insert(chunk.GetKey());
                    }

                    UnorderedSetWithMemoryTracking<std::string_view> pinned_keys;
                    for (size_t i = first_position; i < current_position; ++i)
                        if (!etag_to_match_of(i).empty())
                            pinned_keys.insert(keys[i]);

                    for (const auto & err : errors)
                    {
                        removed_keys.erase(err.GetKey());

                        auto error_type = static_cast<Aws::S3::S3Errors>(Aws::S3::S3ErrorMapper::GetErrorForName(err.GetCode().c_str()).GetErrorType());
                        if (if_exists && S3::isNotFoundError(error_type))
                        {
                            if (not_found_keys.empty())
                                not_found_keys += ", ";
                            not_found_keys += err.GetKey();
                        }
                        else if (pinned_keys.contains(err.GetKey()) && isRefusedPreconditionCode(err.GetCode()))
                        {
                            /// The object stayed in place (neither removed nor absent); it is reported
                            /// after the other chunks are deleted.
                            non_existing_keys.erase(err.GetKey());

                            if (!changed_generation_error)
                                changed_generation_error = std::make_exception_ptr(Exception(
                                    ErrorCodes::FILE_CHANGED_DURING_READ,
                                    "Object {} was not deleted: it changed after it was selected (its `ETag` is no longer the one named for it)",
                                    err.GetKey()));
                        }
                        else
                        {
                            non_existing_keys.erase(err.GetKey());

                            if (!other_error)
                                other_error = std::make_exception_ptr(
                                    S3Exception{error_type, "{} (Code: {}) while removing object with path {} from S3",
                                                err.GetMessage(), err.GetCode(), err.GetKey()});
                        }
                    }

                    if (!non_existing_keys.empty() && successful_keys)
                    {
                        for (const auto & key : non_existing_keys)
                            successful_keys->emplace_back(key);
                    }

                    if (!removed_keys.empty())
                    {
                        String removed_keys_comma_separated;
                        for (const auto & key : removed_keys)
                        {
                            if (!removed_keys_comma_separated.empty())
                                removed_keys_comma_separated += ", ";
                            removed_keys_comma_separated += key;
                        }
                        LOG_DEBUG(log, "Objects with paths [{}] were removed from S3", removed_keys_comma_separated);
                    }

                    if (!not_found_keys.empty())
                    {
                        /// In this case even if absence of key may be ok for us, the log will be polluted with error messages from aws sdk.
                        /// Looks like there is no way to suppress them.
                        LOG_TRACE(log, "Object with paths [{}] were skipped because they didn't exist", not_found_keys);
                    }

                    if (other_error && pinned)
                    {
                        if (!other_error_at_end)
                            other_error_at_end = other_error;
                    }
                    else if (other_error)
                    {
                        /// A changed object must not look like an ordinary failure, which the caller may skip.
                        if (changed_generation_error)
                            std::rethrow_exception(changed_generation_error);
                        std::rethrow_exception(other_error);
                    }
                }
            }
            else
            {
                /// DeleteObjects didn't succeed, that means either a) this operation isn't supported at all;
                /// or b) all the objects didn't exist; or c) some failure occurred.
                const auto & err = outcome.GetError();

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
                    LOG_TRACE(log, "Object with paths [{}] were skipped because they didn't exist", comma_separated_keys);

                    /// The bucket is gone, so are its objects. Any other not-found answer says nothing about them.
                    if (successful_keys && err.GetErrorType() == Aws::S3::S3Errors::NO_SUCH_BUCKET)
                    {
                        for (const auto & chunk : current_chunk)
                            successful_keys->emplace_back(chunk.GetKey());
                    }
                }
                else
                {
                    auto error = std::make_exception_ptr(S3Exception(
                        err.GetErrorType(), "{} (Code: {}) while removing objects with paths [{}] from S3",
                        err.GetMessage(), static_cast<size_t>(err.GetErrorType()), comma_separated_keys));
                    if (!pinned)
                    {
                        if (changed_generation_error)
                            std::rethrow_exception(changed_generation_error);
                        std::rethrow_exception(error);
                    }
                    if (!other_error_at_end)
                        other_error_at_end = error;
                }
            }
        }

        if (!need_retry_with_plain_delete_object)
        {
            if (changed_generation_error)
                std::rethrow_exception(changed_generation_error);
            if (other_error_at_end)
                std::rethrow_exception(other_error_at_end);
            return;
        }
    }

    /// Batch delete (DeleteObjects) isn't supported so we'll delete all the files sequentially.
    for (size_t i = 0; i != keys.size(); ++i)
    {
        const String & local_path_for_blob_storage_log = (i < local_paths_for_blob_storage_log.size()) ? local_paths_for_blob_storage_log[i] : empty_string;
        size_t file_size_for_blob_storage_log = (i < file_sizes_for_blob_storage_log.size()) ? file_sizes_for_blob_storage_log[i] : 0;

        try
        {
            deleteFileFromS3(s3_client, bucket, keys[i], if_exists,
                             blob_storage_log, local_path_for_blob_storage_log, file_size_for_blob_storage_log,
                             profile_event, etag_to_match_of(i));
        }
        catch (const Exception & e)
        {
            /// The same rule as for a batch: the other objects are deleted first, and the one that
            /// was written over is reported once.
            if (e.code() != ErrorCodes::FILE_CHANGED_DURING_READ)
            {
                if (!pinned)
                {
                    if (changed_generation_error)
                        std::rethrow_exception(changed_generation_error);
                    throw;
                }
                if (!other_error_at_end)
                    other_error_at_end = std::current_exception();
                continue;
            }
            if (!changed_generation_error)
                changed_generation_error = std::current_exception();
            continue;
        }

        if (successful_keys)
            successful_keys->emplace_back(keys[i]);
    }

    if (changed_generation_error)
        std::rethrow_exception(changed_generation_error);
    if (other_error_at_end)
        std::rethrow_exception(other_error_at_end);
}

}

#endif
