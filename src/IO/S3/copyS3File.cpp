#include <Common/DequeWithMemoryTracking.h>
#include <IO/S3/copyS3File.h>

#if USE_AWS_S3

#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadPoolTaskTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/getRandomASCIIString.h>
#include <Common/typeid_cast.h>
#include <IO/S3RequestSettings.h>
#include <Common/BlobStorageLogWriter.h>
#include <Common/HTTPConnectionInfo.h>
#include <Interpreters/Context.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/LimitSeekableReadBuffer.h>
#include <IO/S3/getObjectInfo.h>
#include <IO/S3Common.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/StdStreamFromReadBuffer.h>
#include <IO/ReadBufferFromS3.h>

#include <IO/S3/Requests.h>
#include <aws/core/http/HttpResponse.h>

#include <aws/core/utils/StringUtils.h>

#include <fmt/ranges.h>


namespace ProfileEvents
{
    extern const Event WriteBufferFromS3Bytes;
    extern const Event WriteBufferFromS3Microseconds;
    extern const Event WriteBufferFromS3RequestsErrors;

    extern const Event S3CreateMultipartUpload;
    extern const Event S3CompleteMultipartUpload;
    extern const Event S3PutObject;
    extern const Event S3CopyObject;
    extern const Event S3UploadPart;
    extern const Event S3UploadPartCopy;

    extern const Event DiskS3CreateMultipartUpload;
    extern const Event DiskS3CompleteMultipartUpload;
    extern const Event DiskS3PutObject;
    extern const Event DiskS3CopyObject;
    extern const Event DiskS3UploadPart;
    extern const Event DiskS3UploadPartCopy;
}


namespace DB
{

namespace ErrorCodes
{
    extern const int S3_ERROR;
    extern const int FILE_ALREADY_EXISTS;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int LOGICAL_ERROR;
    extern const int S3_OBJECT_CHANGED_DURING_READ;
}

namespace S3RequestSetting
{
    extern const S3RequestSettingsBool allow_native_copy;
    extern const S3RequestSettingsBool check_objects_after_upload;
    extern const S3RequestSettingsUInt64 max_part_number;
    extern const S3RequestSettingsBool allow_multipart_copy;
    extern const S3RequestSettingsUInt64 max_single_operation_copy_size;
    extern const S3RequestSettingsUInt64 max_single_part_upload_size;
    extern const S3RequestSettingsUInt64 max_unexpected_write_error_retries;
    extern const S3RequestSettingsBool use_idempotency_id;
    extern const S3RequestSettingsUInt64 max_upload_part_size;
    extern const S3RequestSettingsUInt64 min_upload_part_size;
    extern const S3RequestSettingsString storage_class_name;
    extern const S3RequestSettingsUInt64 max_inflight_parts_for_one_file;
}

namespace
{
    /// S3 accepts `x-amz-copy-source-range` only if the source object is greater than 5 MB, and answers
    /// InvalidRequest otherwise -- so a range of a smaller source cannot be server-side copied at all.
    constexpr size_t MIN_SOURCE_SIZE_FOR_RANGE_COPY = 5 * 1024 * 1024;

    /// Classify 412 before `S3Exception` discards the raw response code.
    bool isPreconditionFailed(const Aws::S3::S3Error & error)
    {
        return error.GetResponseCode() == Aws::Http::HttpResponseCode::PRECONDITION_FAILED
            || error.GetExceptionName() == "PreconditionFailed";
    }

    /// Format tags for `PutObject` and `CreateMultipartUpload`.
    String urlEncodeTagSet(const ObjectAttributes & tags)
    {
        String result;
        for (const auto & [tag_key, tag_value] : tags)
        {
            if (!result.empty())
                result += '&';
            result += Aws::Utils::StringUtils::URLEncode(tag_key.c_str());
            result += '=';
            result += Aws::Utils::StringUtils::URLEncode(tag_value.c_str());
        }
        return result;
    }

    class UploadHelper
    {
    public:
        UploadHelper(
            const std::shared_ptr<const S3::Client> & client_ptr_,
            const String & dest_bucket_,
            const String & dest_key_,
            const S3::S3RequestSettings & request_settings_,
            const std::optional<ObjectAttributes> & object_metadata_,
            ThreadPoolCallbackRunnerUnsafe<void> schedule_,
            BlobStorageLogWriterPtr blob_storage_log_,
            const LoggerPtr & log_,
            bool use_upload_checksum_algorithm_,
            const S3CopyFileSettings & copy_settings_ = {})
            : client_ptr(client_ptr_)
            , dest_bucket(dest_bucket_)
            , dest_key(dest_key_)
            , request_settings(request_settings_)
            , object_metadata(object_metadata_)
            , schedule(std::move(schedule_))
            , blob_storage_log(blob_storage_log_)
            , log(log_)
            /// `GCS` does not accept the AWS flexible checksum headers (`x-amz-checksum-*`, `x-amz-sdk-checksum-algorithm`)
            /// and rejects `SigV4`-signed requests that carry them with `SignatureDoesNotMatch`, so never enable them for
            /// `GCS`. `GCS` is never an `S3Express` bucket, so this is independent of the `S3Express` handling.
            , upload_checksum_algorithm(
                use_upload_checksum_algorithm_ && !client_ptr->isClientForGCS()
                    ? std::make_optional(S3::RequestChecksum::getUploadChecksumAlgorithm(request_settings, client_ptr->isS3ExpressBucket()))
                    : std::nullopt)
            , copy_settings(copy_settings_)
            , num_parts(0)
            , normal_part_size(0)
        {
        }

        virtual ~UploadHelper() = default;

    protected:
        std::shared_ptr<const S3::Client> client_ptr;
        const String & dest_bucket;
        const String & dest_key;
        const S3::S3RequestSettings & request_settings;
        const std::optional<ObjectAttributes> & object_metadata;
        ThreadPoolCallbackRunnerUnsafe<void> schedule;
        BlobStorageLogWriterPtr blob_storage_log;
        const LoggerPtr log;
        const std::optional<S3::RequestChecksum::Algorithm> upload_checksum_algorithm;
        /// Identifies this upload among all writers to `dest_key`, stamped by `CreateMultipartUpload`.
        /// Empty if disabled by the `use_idempotency_id` request setting.
        const String idempotency_id
            = request_settings[S3RequestSetting::use_idempotency_id] ? getRandomASCIIString(S3::IDEMPOTENCY_ID_LENGTH) : "";
        const S3CopyFileSettings copy_settings;
        /// What `S3CopyFileSettings::source_tags_reader` returned, once it has been called.
        std::optional<ObjectAttributes> source_tags;

        /// Represents a task uploading a single part.
        /// Keep this struct small because there can be thousands of parts.
        /// For example, `UploadPartTask` must not contain a read buffer or `S3::UploadPartRequest`
        /// because such read buffer can consume about 1MB memory and it could cause memory issues when the number of parts is big enough.
        struct UploadPartTask
        {
            size_t part_number;
            size_t part_offset;
            size_t part_size;
        };

        size_t num_parts;
        size_t normal_part_size;
        String multipart_upload_id;
        DequeWithMemoryTracking<String> multipart_tags;
        DequeWithMemoryTracking<Aws::String> multipart_checksums;
        std::atomic<size_t> num_finished_parts = 0;
        std::atomic<bool> has_failed = false;

        /// Restate headers that `CopyObject` would preserve.
        template <typename RequestType>
        void applySourceHeaders(RequestType & request) const
        {
            if (!copy_settings.source_headers.has_value())
                return;
            const auto & headers = *copy_settings.source_headers;
            if (!headers.content_type.empty())
                request.SetContentType(Aws::String(headers.content_type));
            if (!headers.content_encoding.empty())
                request.SetContentEncoding(Aws::String(headers.content_encoding));
            if (!headers.content_language.empty())
                request.SetContentLanguage(Aws::String(headers.content_language));
            if (!headers.content_disposition.empty())
                request.SetContentDisposition(Aws::String(headers.content_disposition));
            if (!headers.cache_control.empty())
                request.SetCacheControl(Aws::String(headers.cache_control));
            if (headers.expires.Millis() > 0)
                request.SetExpires(headers.expires);
            if (!headers.website_redirect_location.empty())
                request.SetWebsiteRedirectLocation(Aws::String(headers.website_redirect_location));
        }

        /// Restate tags that `CopyObject` would preserve.
        template <typename RequestType>
        void applySourceTags(RequestType & request)
        {
            /// Read here rather than by the caller, because only the requests that create the object anew need the tags.
            /// A `PutObject` that falls back to a multipart upload comes here twice, so the tags are kept.
            if (!source_tags.has_value() && copy_settings.source_tags_reader)
                source_tags = copy_settings.source_tags_reader();
            const auto & tags = source_tags.has_value() ? source_tags : copy_settings.source_tags;
            if (tags.has_value() && !tags->empty())
                request.SetTagging(urlEncodeTagSet(*tags));
        }

        /// The user metadata of an object created anew: what the caller asked for, or else the metadata of the source.
        const std::optional<ObjectAttributes> & metadataOfNewObject() const
        {
            return object_metadata.has_value() ? object_metadata : copy_settings.source_metadata;
        }

        void fillCreateMultipartRequest(S3::CreateMultipartUploadRequest & request)
        {
            request.SetBucket(dest_bucket);
            request.SetKey(dest_key);

            /// If we don't do it, AWS SDK can mistakenly set it to application/xml, see https://github.com/aws/aws-sdk-cpp/issues/1840
            request.SetContentType("binary/octet-stream");
            applySourceHeaders(request);
            applySourceTags(request);

            auto metadata = metadataOfNewObject().value_or(ObjectAttributes{});
            /// S3 caps user metadata at 2 KiB, so the id is left out where it would not fit beside the source's own.
            size_t metadata_size = 0;
            for (const auto & [key, value] : metadata)
                metadata_size += key.size() + value.size();
            if (!idempotency_id.empty()
                && metadata_size + std::string_view(S3::IDEMPOTENCY_ID_METADATA_KEY).size() + idempotency_id.size() <= 2048)
                metadata[S3::IDEMPOTENCY_ID_METADATA_KEY] = idempotency_id;
            request.SetMetadata(S3::objectAttributesToAwsMap(metadata));

            const auto & storage_class_name = request_settings[S3RequestSetting::storage_class_name];
            if (!storage_class_name.value.empty())
                request.SetStorageClass(S3::getStorageClassForName(storage_class_name));

            if (usesFlexibleUploadChecksumHeader())
                request.setUploadChecksumAlgorithm(*upload_checksum_algorithm);

            client_ptr->setKMSHeaders(request);
        }

        void createMultipartUpload()
        {
            S3::CreateMultipartUploadRequest request;
            fillCreateMultipartRequest(request);

            ProfileEvents::increment(ProfileEvents::S3CreateMultipartUpload);
            if (client_ptr->isClientForDisk())
                ProfileEvents::increment(ProfileEvents::DiskS3CreateMultipartUpload);

            HTTPConnectionInfoScope connection_info_scope(blob_storage_log != nullptr);
            Stopwatch watch;
            auto outcome = client_ptr->CreateMultipartUpload(request);
            auto elapsed = watch.elapsedMicroseconds();

            if (blob_storage_log)
                blob_storage_log->addEvent(BlobStorageLogElement::EventType::MultiPartUploadCreate,
                                           dest_bucket, dest_key, /* local_path_ */ {}, /* data_size */ 0, elapsed,
                                           outcome.IsSuccess() ? 0 : static_cast<Int32>(outcome.GetError().GetErrorType()),
                                           outcome.IsSuccess() ? "" : outcome.GetError().GetMessage());

            if (!outcome.IsSuccess())
            {
                ProfileEvents::increment(ProfileEvents::WriteBufferFromS3RequestsErrors, 1);
                throw S3Exception(outcome.GetError().GetMessage(), outcome.GetError().GetErrorType());
            }
            multipart_upload_id = outcome.GetResult().GetUploadId();
            if (multipart_upload_id.empty())
            {
                ProfileEvents::increment(ProfileEvents::WriteBufferFromS3RequestsErrors, 1);
                throw Exception(ErrorCodes::S3_ERROR, "Invalid CreateMultipartUpload result: missing UploadId.");
            }
            LOG_TRACE(log, "Multipart upload was created. Bucket: {}, Key: {}, Upload id: {}", dest_bucket, dest_key, multipart_upload_id);
        }

        void completeMultipartUpload()
        {
            LOG_TRACE(log, "Completing multipart upload. Bucket: {}, Key: {}, Upload_id: {}, Parts: {}", dest_bucket, dest_key, multipart_upload_id, multipart_tags.size());

            if (multipart_tags.empty())
                throw Exception(ErrorCodes::S3_ERROR, "Failed to complete multipart upload. No parts have uploaded");

            S3::CompleteMultipartUploadRequest request;
            request.SetBucket(dest_bucket);
            request.SetKey(dest_key);
            request.SetUploadId(multipart_upload_id);
            request.setIdempotencyId(idempotency_id);

            if (!copy_settings.if_none_match.empty())
                request.SetIfNoneMatch(copy_settings.if_none_match);

            Aws::S3::Model::CompletedMultipartUpload multipart_upload;
            for (size_t i = 0; i < multipart_tags.size(); ++i)
            {
                Aws::S3::Model::CompletedPart part;
                part.WithETag(multipart_tags[i]).WithPartNumber(static_cast<int>(i + 1));
                if (usesFlexibleUploadChecksumHeader())
                    S3::RequestChecksum::setChecksum(part, *upload_checksum_algorithm, multipart_checksums.at(i));
                multipart_upload.AddParts(part);
            }

            request.SetMultipartUpload(multipart_upload);

            size_t max_retries = std::max<UInt64>(request_settings[S3RequestSetting::max_unexpected_write_error_retries].value, 1UL);
            for (size_t retries = 1;; ++retries)
            {
                ProfileEvents::increment(ProfileEvents::S3CompleteMultipartUpload);
                if (client_ptr->isClientForDisk())
                    ProfileEvents::increment(ProfileEvents::DiskS3CompleteMultipartUpload);

                HTTPConnectionInfoScope connection_info_scope(blob_storage_log != nullptr);
                Stopwatch watch;
                auto outcome = client_ptr->CompleteMultipartUpload(request);
                auto elapsed = watch.elapsedMicroseconds();

                if (blob_storage_log)
                    blob_storage_log->addEvent(BlobStorageLogElement::EventType::MultiPartUploadComplete,
                                               dest_bucket, dest_key, /* local_path_ */ {}, /* data_size */ 0, elapsed,
                                               outcome.IsSuccess() ? 0 : static_cast<Int32>(outcome.GetError().GetErrorType()),
                                               outcome.IsSuccess() ? "" : outcome.GetError().GetMessage());

                if (outcome.IsSuccess())
                {
                    LOG_TRACE(log, "Multipart upload has completed. Bucket: {}, Key: {}, Upload_id: {}, Parts: {}", dest_bucket, dest_key, multipart_upload_id, multipart_tags.size());
                    break;
                }

                const auto & error = outcome.GetError();

                if (isTransientCompleteMultipartUploadError(error) && (retries < max_retries))
                {
                    const auto details = error.GetExceptionName().empty() ? error.GetMessage() : error.GetExceptionName();
                    LOG_INFO(log, "Multipart upload failed with a transient error ({}) for Bucket: {}, Key: {}, Upload_id: {}, Parts: {}, will retry", details, dest_bucket, dest_key, multipart_upload_id, multipart_tags.size());
                    continue; /// will retry
                }
                ProfileEvents::increment(ProfileEvents::WriteBufferFromS3RequestsErrors, 1);
                if (!copy_settings.if_none_match.empty() && isPreconditionFailed(outcome.GetError()))
                    throw Exception(
                        ErrorCodes::FILE_ALREADY_EXISTS,
                        "Object already exists, If-None-Match precondition failed. Key: {}, Bucket: {}",
                        dest_key, dest_bucket);
                throw S3Exception(
                    outcome.GetError().GetErrorType(),
                    "Message: {}, Key: {}, Bucket: {}, Tags: {}",
                    outcome.GetError().GetMessage(), dest_key, dest_bucket, fmt::join(multipart_tags.begin(), multipart_tags.end(), " "));
            }
        }

        void abortMultipartUpload()
        {
            /// Keep the retries of this cleanup when the query or merge is cancelled. The in-flight parts are already waited for.
            ThreadStatus::QueryCancellationBlocker cancellation_blocker;
            /// The upload may be aborted because a part did not fit in the memory limit, and the memory can still be at
            /// that limit: do not let it interrupt the cleanup, which would leave the uploaded parts in the bucket.
            LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

            LOG_TRACE(log, "Aborting multipart upload. Bucket: {}, Key: {}, Upload_id: {}", dest_bucket, dest_key, multipart_upload_id);
            S3::AbortMultipartUploadRequest abort_request;
            abort_request.SetBucket(dest_bucket);
            abort_request.SetKey(dest_key);
            abort_request.SetUploadId(multipart_upload_id);

            HTTPConnectionInfoScope connection_info_scope(blob_storage_log != nullptr);
            Stopwatch watch;
            auto outcome = client_ptr->AbortMultipartUpload(abort_request);
            auto elapsed = watch.elapsedMicroseconds();

            if (blob_storage_log)
                blob_storage_log->addEvent(BlobStorageLogElement::EventType::MultiPartUploadAbort,
                                           dest_bucket, dest_key, /* local_path_ */ {}, /* data_size */ 0, elapsed,
                                           outcome.IsSuccess() ? 0 : static_cast<Int32>(outcome.GetError().GetErrorType()),
                                           outcome.IsSuccess() ? "" : outcome.GetError().GetMessage());
        }

        void checkObjectAfterUpload(const S3::Client & client)
        {
            LOG_TRACE(log, "Checking object {} exists after upload", dest_key);
            S3::checkObjectExists(client, dest_bucket, dest_key, {}, "Immediately after upload");
            LOG_TRACE(log, "Object {} exists after upload", dest_key);
        }

        void performMultipartUpload(size_t start_offset, size_t size)
        {
            calculatePartSize(size);
            createMultipartUpload();

            size_t position = start_offset;
            size_t end_position = start_offset + size;

            LogSeriesLimiterPtr limited_log = std::make_shared<LogSeriesLimiter>(log, 1, 5);
            TaskTracker task_tracker(schedule, request_settings[S3RequestSetting::max_inflight_parts_for_one_file], limited_log);

            try
            {
                multipart_tags.resize(num_parts);
                multipart_checksums.resize(num_parts);
                for (size_t part_number = 1; position < end_position; ++part_number)
                {
                    if (has_failed)
                        break;

                    size_t next_position = std::min(position + normal_part_size, end_position);
                    size_t part_size = next_position - position; /// `part_size` is either `normal_part_size` or smaller if it's the final part.

                    LOG_TRACE(log, "Writing part #{} of {}. Bucket: {}, Key: {}, Upload_id: {}, Size: {}", part_number, num_parts, dest_bucket, dest_key, multipart_upload_id, part_size);

                    chassert(part_size);

                    auto & part_tag = multipart_tags[part_number - 1];
                    auto & part_checksum = multipart_checksums[part_number - 1];

                    task_tracker.add([this, part_number, position, part_size, &part_tag, &part_checksum]()
                    {
                        UploadPartTask task = {part_number, position, part_size};
                        this->processUploadTask(task, part_tag, part_checksum);
                    });

                    position = next_position;
                }

                task_tracker.waitAll();
                completeMultipartUpload();
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("While performing multipart upload of object {} in bucket {}", dest_key, dest_bucket));

                task_tracker.safeWaitAll();

                try
                {
                    abortMultipartUpload();
                }
                catch (...)
                {
                    tryLogCurrentException(log, fmt::format("While aborting multipart upload of {}", dest_key));
                }

                throw;
            }
        }

        void calculatePartSize(size_t total_size)
        {
            if (!total_size)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Chosen multipart upload for an empty file. This must not happen");

            UInt64 max_part_number = request_settings[S3RequestSetting::max_part_number];
            UInt64 min_upload_part_size = request_settings[S3RequestSetting::min_upload_part_size];
            UInt64 max_upload_part_size = request_settings[S3RequestSetting::max_upload_part_size];

            if (!max_part_number)
                throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "max_part_number must not be 0");
            if (!min_upload_part_size)
                throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "min_upload_part_size must not be 0");
            if (max_upload_part_size < min_upload_part_size)
                throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "max_upload_part_size must not be less than min_upload_part_size");

            size_t part_size = min_upload_part_size;
            num_parts = (total_size + part_size - 1) / part_size;

            if (num_parts > max_part_number)
            {
                part_size = (total_size + max_part_number - 1) / max_part_number;
                num_parts = (total_size + part_size - 1) / part_size;
            }

            if (part_size > max_upload_part_size)
            {
                part_size = max_upload_part_size;
                num_parts = (total_size + part_size - 1) / part_size;
            }

            String error;
            if (num_parts < 1)
                error = "Number of parts is zero";
            else if (num_parts > max_part_number)
                error = fmt::format("Number of parts exceeds {}/{}", num_parts, max_part_number);
            else if (part_size < min_upload_part_size)
                error = fmt::format("Size of a part is less than {}/{}", part_size, min_upload_part_size);
            else if (part_size > max_upload_part_size)
                error = fmt::format("Size of a part exceeds {}/{}", part_size, max_upload_part_size);

            if (!error.empty())
            {
                throw Exception(
                    ErrorCodes::INVALID_CONFIG_PARAMETER,
                    "{} while writing {} bytes to S3. Check max_part_number = {}, "
                    "min_upload_part_size = {}, max_upload_part_size = {}",
                    error, total_size, max_part_number, min_upload_part_size, max_upload_part_size);
            }

            /// We've calculated the size of a normal part (the final part can be smaller).
            normal_part_size = part_size;
        }

        Aws::String prepareChecksums(Aws::AmazonWebServiceRequest & request) const
        {
            if (!usesFlexibleUploadChecksumHeader())
                return {};

            auto & upload_part_request = typeid_cast<S3::UploadPartRequest &>(request);

            upload_part_request.setUploadChecksumAlgorithm(*upload_checksum_algorithm);

            auto checksum = S3::RequestChecksum::calculateFlexibleChecksum(upload_part_request, *upload_checksum_algorithm);
            S3::RequestChecksum::setChecksum(upload_part_request, *upload_checksum_algorithm, checksum);
            return checksum;
        }

        bool usesFlexibleUploadChecksumHeader() const
        {
            return upload_checksum_algorithm && S3::RequestChecksum::usesFlexibleChecksumHeader(*upload_checksum_algorithm);
        }

        void processUploadTask(UploadPartTask & task, String & part_tag, Aws::String & part_checksum)
        {
            if (has_failed)
                return;

            try
            {
                Stopwatch watch;

                auto request = makeUploadPartRequest(task.part_number, task.part_offset, task.part_size);
                auto checksum = prepareChecksums(*request);
                auto tag = processUploadPartRequest(*request, task.part_size);

                watch.stop();
                ProfileEvents::increment(ProfileEvents::WriteBufferFromS3Bytes, task.part_size);
                ProfileEvents::increment(ProfileEvents::WriteBufferFromS3Microseconds, watch.elapsedMicroseconds());

                part_tag = std::move(tag);
                /// Empty unless a flexible checksum was requested; `prepareChecksums` guarantees a
                /// non-empty value in that case (it throws otherwise), so there is nothing to re-check here.
                part_checksum = std::move(checksum);
                auto finished_count = ++num_finished_parts;

                LOG_TRACE(log, "Finished writing part #{}. Bucket: {}, Key: {}, Upload_id: {}, Etag: {}, Finished parts: {} of {}",
                        task.part_number, dest_bucket, dest_key, multipart_upload_id, part_tag, finished_count, num_parts);
            }
            catch (Exception & e)
            {
                e.addMessage(fmt::format("while uploading part #{}", task.part_number, dest_key, dest_bucket));
                /// stop other tasks
                has_failed = true;
                throw;
            }

        }

        /// These functions can be called from multiple threads, so derived class needs to take care about synchronization.
        virtual std::unique_ptr<Aws::AmazonWebServiceRequest> makeUploadPartRequest(size_t part_number, size_t part_offset, size_t part_size) const = 0;
        virtual String processUploadPartRequest(Aws::AmazonWebServiceRequest & request, size_t part_size) = 0;
    };

    /// Helper class to help implementing copyDataToS3File().
    class CopyDataToFileHelper : public UploadHelper
    {
    public:
        CopyDataToFileHelper(
            const CreateReadBuffer & create_read_buffer_,
            size_t offset_,
            size_t size_,
            const std::shared_ptr<const S3::Client> & client_ptr_,
            const String & dest_bucket_,
            const String & dest_key_,
            const S3::S3RequestSettings & request_settings_,
            const std::optional<ObjectAttributes> & object_metadata_,
            ThreadPoolCallbackRunnerUnsafe<void> schedule_,
            BlobStorageLogWriterPtr blob_storage_log_,
            const S3CopyFileSettings & copy_settings_)
            : UploadHelper(
                  client_ptr_,
                  dest_bucket_,
                  dest_key_,
                  request_settings_,
                  object_metadata_,
                  std::move(schedule_),
                  blob_storage_log_,
                  getLogger("copyDataToS3File"),
                  /* use_upload_checksum_algorithm =*/ true,
                  copy_settings_)
            , create_read_buffer(create_read_buffer_)
            , offset(offset_)
            , size(size_)
        {
        }

        void performCopy()
        {
            if (size <= request_settings[S3RequestSetting::max_single_part_upload_size])
                performSinglepartUpload();
            else
                performMultipartUpload();

            if (request_settings[S3RequestSetting::check_objects_after_upload])
                checkObjectAfterUpload(*client_ptr);
        }

    private:
        std::function<std::unique_ptr<SeekableReadBuffer>()> create_read_buffer;
        size_t offset;
        size_t size;

        void performSinglepartUpload()
        {
            bool fallback_to_multipart = false;
            {
                S3::PutObjectRequest request;
                fillPutRequest(request);
                fallback_to_multipart = processPutRequest(request);
            }
            /// request (and its in-memory body) is destroyed before the multipart fallback starts,
            /// so the single-part body and the multipart per-part bodies are never resident together.
            if (fallback_to_multipart)
                performMultipartUpload();
        }

        void fillPutRequest(S3::PutObjectRequest & request)
        {
            request.SetBucket(dest_bucket);
            request.SetKey(dest_key);
            request.SetContentLength(size);
            request.SetBody(createS3UploadBody(create_read_buffer, offset, size));

            if (const auto & metadata = metadataOfNewObject(); metadata.has_value())
                request.SetMetadata(S3::objectAttributesToAwsMap(metadata.value()));

            const auto & storage_class_name = request_settings[S3RequestSetting::storage_class_name];
            if (!storage_class_name.value.empty())
                request.SetStorageClass(S3::getStorageClassForName(storage_class_name));

            if (usesFlexibleUploadChecksumHeader())
                request.setUploadChecksumAlgorithm(*upload_checksum_algorithm);

            /// If we don't do it, AWS SDK can mistakenly set it to application/xml, see https://github.com/aws/aws-sdk-cpp/issues/1840
            request.SetContentType("binary/octet-stream");
            applySourceHeaders(request);
            applySourceTags(request);

            if (!copy_settings.if_none_match.empty())
                request.SetIfNoneMatch(copy_settings.if_none_match);

            client_ptr->setKMSHeaders(request);
        }

        /// Returns true if the single-part upload of a non-empty object failed with EntityTooLarge / InvalidRequest and the
        /// caller should fall back to a multipart upload. The fallback is done by the caller (not here)
        /// so the PutObject request and its in-memory body can be released first.
        bool processPutRequest(S3::PutObjectRequest & request)
        {
            size_t max_retries = std::max<UInt64>(request_settings[S3RequestSetting::max_unexpected_write_error_retries].value, 1UL);
            for (size_t retries = 1;; ++retries)
            {
                ProfileEvents::increment(ProfileEvents::S3PutObject);
                if (client_ptr->isClientForDisk())
                    ProfileEvents::increment(ProfileEvents::DiskS3PutObject);

                HTTPConnectionInfoScope connection_info_scope(blob_storage_log != nullptr);
                Stopwatch watch;
                auto outcome = client_ptr->PutObject(request);
                auto elapsed = watch.elapsedMicroseconds();

                if (blob_storage_log)
                    blob_storage_log->addEvent(BlobStorageLogElement::EventType::Upload,
                                               dest_bucket, dest_key, /* local_path_ */ {}, size, elapsed,
                                               outcome.IsSuccess() ? 0 : static_cast<Int32>(outcome.GetError().GetErrorType()),
                                               outcome.IsSuccess() ? "" : outcome.GetError().GetMessage());

                if (outcome.IsSuccess())
                {
                    Int64 object_size = request.GetContentLength();
                    ProfileEvents::increment(ProfileEvents::WriteBufferFromS3Bytes, object_size);
                    ProfileEvents::increment(ProfileEvents::WriteBufferFromS3Microseconds, elapsed);
                    LOG_TRACE(
                        log,
                        "Single part upload has completed. Bucket: {}, Key: {}, Object size: {}",
                        dest_bucket,
                        dest_key,
                        object_size);
                    return false;
                }

                if (size && (outcome.GetError().GetExceptionName() == "EntityTooLarge" ||
                             outcome.GetError().GetExceptionName() == "InvalidRequest"))
                {
                    // Can't come here with MinIO, MinIO allows single part upload for large objects.
                    LOG_INFO(
                        log,
                        "Single part upload failed with error {} for Bucket: {}, Key: {}, Object size: {}, will retry with multipart upload",
                        outcome.GetError().GetExceptionName(),
                        dest_bucket,
                        dest_key,
                        size);
                    return true;
                }

                if ((outcome.GetError().GetErrorType() == Aws::S3::S3Errors::NO_SUCH_KEY) && (retries < max_retries))
                {
                    /// For unknown reason, at least MinIO can respond with NO_SUCH_KEY for put requests
                    LOG_INFO(
                        log,
                        "Single part upload failed with NO_SUCH_KEY error for Bucket: {}, Key: {}, Object size: {}, will retry",
                        dest_bucket,
                        dest_key,
                        request.GetContentLength());
                    continue; /// will retry
                }
                ProfileEvents::increment(ProfileEvents::WriteBufferFromS3RequestsErrors, 1);
                if (!copy_settings.if_none_match.empty() && isPreconditionFailed(outcome.GetError()))
                    throw Exception(
                        ErrorCodes::FILE_ALREADY_EXISTS,
                        "Object already exists, If-None-Match precondition failed. Key: {}, Bucket: {}",
                        dest_key, dest_bucket);
                throw S3Exception(
                    outcome.GetError().GetErrorType(),
                    "Message: {}, Key: {}, Bucket: {}, Object size: {}",
                    outcome.GetError().GetMessage(),
                    dest_key,
                    dest_bucket,
                    request.GetContentLength());
            }
        }

        void performMultipartUpload() { UploadHelper::performMultipartUpload(offset, size); }

        std::unique_ptr<Aws::AmazonWebServiceRequest> makeUploadPartRequest(size_t part_number, size_t part_offset, size_t part_size) const override
        {
            /// Setup request.
            auto request = std::make_unique<S3::UploadPartRequest>();
            request->SetBucket(dest_bucket);
            request->SetKey(dest_key);
            request->SetPartNumber(static_cast<int>(part_number));
            request->SetUploadId(multipart_upload_id);
            request->SetContentLength(part_size);
            request->SetBody(createS3UploadBody(create_read_buffer, part_offset, part_size));

            /// If we don't do it, AWS SDK can mistakenly set it to application/xml, see https://github.com/aws/aws-sdk-cpp/issues/1840
            request->SetContentType("binary/octet-stream");

            return request;
        }

        String processUploadPartRequest(Aws::AmazonWebServiceRequest & request, size_t part_size) override
        {
            auto & req = typeid_cast<S3::UploadPartRequest &>(request);

            ProfileEvents::increment(ProfileEvents::S3UploadPart);
            if (client_ptr->isClientForDisk())
                ProfileEvents::increment(ProfileEvents::DiskS3UploadPart);

            HTTPConnectionInfoScope connection_info_scope(blob_storage_log != nullptr);
            Stopwatch watch;
            auto outcome = client_ptr->UploadPart(req);
            auto elapsed = watch.elapsedMicroseconds();

            if (blob_storage_log)
                blob_storage_log->addEvent(BlobStorageLogElement::EventType::MultiPartUploadWrite,
                                           dest_bucket, dest_key, /* local_path_ */ {}, part_size, elapsed,
                                           outcome.IsSuccess() ? 0 : static_cast<Int32>(outcome.GetError().GetErrorType()),
                                           outcome.IsSuccess() ? "" : outcome.GetError().GetMessage());

            if (!outcome.IsSuccess())
            {
                ProfileEvents::increment(ProfileEvents::WriteBufferFromS3RequestsErrors, 1);
                throw S3Exception(outcome.GetError().GetMessage(), outcome.GetError().GetErrorType());
            }

            return String(outcome.GetResult().GetETag());
        }
    };

    /// Helper class to help implementing copyS3File().
    class CopyFileHelper : public UploadHelper
    {
    public:
        CopyFileHelper(
            const std::shared_ptr<const S3::Client> & client_ptr_,
            const String & src_bucket_,
            const String & src_key_,
            size_t src_offset_,
            size_t src_size_,
            size_t src_object_size_,
            const std::shared_ptr<const S3::Client> & dest_client_ptr_,
            const String & dest_bucket_,
            const String & dest_key_,
            const S3::S3RequestSettings & request_settings_,
            const ReadSettings & read_settings_,
            const std::optional<ObjectAttributes> & object_metadata_,
            ThreadPoolCallbackRunnerUnsafe<void> schedule_,
            BlobStorageLogWriterPtr blob_storage_log_,
            std::function<bool()> fallback_method_,
            bool is_ranged_copy_,
            const S3CopyFileSettings & copy_settings_)
            : UploadHelper(
                  client_ptr_,
                  dest_bucket_,
                  dest_key_,
                  request_settings_,
                  object_metadata_,
                  std::move(schedule_),
                  blob_storage_log_,
                  getLogger("copyS3File"),
                  /* use_upload_checksum_algorithm =*/ false,
                  copy_settings_)
            , src_bucket(src_bucket_)
            , src_key(src_key_)
            , offset(src_offset_)
            , size(src_size_)
            , src_object_size(src_object_size_)
            , dest_client_ptr(dest_client_ptr_)
            /// Native multipart copy is disabled for `S3Express` buckets: there `Client::doRequest` forces
            /// `CreateMultipartUpload` to use a flexible checksum, but the copy path does not propagate the per-part
            /// checksums returned by `UploadPartCopy` into `CompleteMultipartUpload`, which then fails. Large objects
            /// fall back to read-and-reupload via `fallback_method`, which checksums each part correctly.
            , supports_multipart_copy(client_ptr_->supportsMultiPartCopy() && !client_ptr_->isS3ExpressBucket())
            , is_ranged_copy(is_ranged_copy_)
            , read_settings(read_settings_)
            , fallback_method(std::move(fallback_method_))
        {
        }

        bool performCopy()
        {
            LOG_TEST(log, "Copy object {} to {} using native copy{}{}", src_key, dest_key,
                copy_settings.source_version_id.empty() ? "" : fmt::format(" of version {}", copy_settings.source_version_id),
                copy_settings.source_if_match.empty() ? "" : fmt::format(", pinned to the generation with `ETag` {}", copy_settings.source_if_match));

            /// A ranged copy carries a byte range that whole-object CopyObject ignores, so it must not take
            /// the single-operation path -- doing so would copy the entire source object. It can only use
            /// UploadPartCopy (which sets a CopySourceRange per part), and only when both multipart copy is
            /// available and the source is large enough for S3 to accept a byte-range copy source; otherwise
            /// it falls back to the buffered ranged read, which reads exactly [offset, offset + size).
            bool multipart_copy_available = supports_multipart_copy && request_settings[S3RequestSetting::allow_multipart_copy];
            bool source_allows_range_copy = src_object_size > MIN_SOURCE_SIZE_FOR_RANGE_COPY;
            if (is_ranged_copy && (!multipart_copy_available || !source_allows_range_copy))
            {
                LOG_TRACE(
                    log,
                    "Not copying the range of {} natively, falling back to a buffered ranged read: {}",
                    src_key,
                    !multipart_copy_available
                        ? String("multipart copy is unavailable")
                        : fmt::format(
                              "the source is {} bytes, not above the {} bytes S3 requires of a ranged copy source",
                              src_object_size,
                              MIN_SOURCE_SIZE_FOR_RANGE_COPY));
                return fallback_method();
            }

            bool use_single_operation_copy = !is_ranged_copy
                && (!multipart_copy_available || (size <= request_settings[S3RequestSetting::max_single_operation_copy_size]));

            /// A ranged copy must never reach whole-object CopyObject (it would copy the entire source).
            chassert(!(is_ranged_copy && use_single_operation_copy));

            /// `CopyObject` ignores destination preconditions, so guarded copies must re-upload.
            if (use_single_operation_copy && !copy_settings.if_none_match.empty())
                return fallback_method();

            bool copied = use_single_operation_copy ? performSingleOperationCopy() : performMultipartUploadCopy();

            /// The source client may be refused by the destination, e.g. for lacking its `x-amz-request-payer`.
            if (copied && request_settings[S3RequestSetting::check_objects_after_upload])
                checkObjectAfterUpload(*dest_client_ptr);
            return copied;
        }

    private:
        const String & src_bucket;
        const String & src_key;
        size_t offset;
        size_t size;
        size_t src_object_size;
        std::shared_ptr<const S3::Client> dest_client_ptr;
        bool supports_multipart_copy;
        bool is_ranged_copy;
        const ReadSettings read_settings;
        std::function<bool()> fallback_method;

        /// Whether the endpoint refused the copy because the source is not the pinned generation; the SDK has
        /// no typed error for `PreconditionFailed`, so the raw code and the HTTP status are both checked.
        bool sourceIsNotThePinnedGeneration(const Aws::S3::S3Error & error) const
        {
            return !copy_settings.source_if_match.empty() && isPreconditionFailed(error);
        }

        [[noreturn]] void throwSourceChanged() const
        {
            throw Exception(
                ErrorCodes::S3_OBJECT_CHANGED_DURING_READ,
                "S3 object {}/{} was not copied to {}/{}: it was replaced after it was selected for the copy "
                "(`x-amz-copy-source-if-match` on `ETag` {} failed)",
                src_bucket, src_key, dest_bucket, dest_key, copy_settings.source_if_match);
        }

        bool performSingleOperationCopy()
        {
            S3::CopyObjectRequest request;
            fillCopyRequest(request);
            return processCopyRequest(request);
        }

        void fillCopyRequest(S3::CopyObjectRequest & request)
        {
            request.SetCopySource(src_bucket + "/" + src_key);
            request.setCopySourceVersionId(copy_settings.source_version_id);
            if (!copy_settings.source_if_match.empty())
                request.SetCopySourceIfMatch(copy_settings.source_if_match);
            request.SetBucket(dest_bucket);
            request.SetKey(dest_key);

            if (object_metadata.has_value())
            {
                request.SetMetadata(S3::objectAttributesToAwsMap(object_metadata.value()));
                request.SetMetadataDirective(Aws::S3::Model::MetadataDirective::REPLACE);
            }

            const auto & storage_class_name = request_settings[S3RequestSetting::storage_class_name];
            if (!storage_class_name.value.empty())
                request.SetStorageClass(S3::getStorageClassForName(storage_class_name));

            /// If we don't do it, AWS SDK can mistakenly set it to application/xml, see https://github.com/aws/aws-sdk-cpp/issues/1840
            request.SetContentType("binary/octet-stream");

            client_ptr->setKMSHeaders(request);
        }

        bool processCopyRequest(S3::CopyObjectRequest & request)
        {
            size_t max_retries = std::max<UInt64>(request_settings[S3RequestSetting::max_unexpected_write_error_retries].value, 1UL);
            for (size_t retries = 1;; ++retries)
            {
                ProfileEvents::increment(ProfileEvents::S3CopyObject);
                if (client_ptr->isClientForDisk())
                    ProfileEvents::increment(ProfileEvents::DiskS3CopyObject);

                HTTPConnectionInfoScope connection_info_scope(blob_storage_log != nullptr);
                Stopwatch watch;
                auto outcome = client_ptr->CopyObject(request);
                auto elapsed = watch.elapsedMicroseconds();

                if (blob_storage_log)
                    blob_storage_log->addCopyEvent(src_bucket, src_key, dest_bucket, dest_key, size, elapsed,
                                                   outcome.IsSuccess() ? 0 : static_cast<Int32>(outcome.GetError().GetErrorType()),
                                                   outcome.IsSuccess() ? "" : outcome.GetError().GetMessage());

                if (outcome.IsSuccess())
                {
                    LOG_TRACE(
                        log,
                        "Single operation copy has completed. Bucket: {}, Key: {}, Object size: {}",
                        dest_bucket,
                        dest_key,
                        size);
                    return true;
                }

                /// Decided before every other route: a `412` means the source is another generation
                /// now, and neither a multipart copy nor the read-and-write fallback may copy that one.
                if (sourceIsNotThePinnedGeneration(outcome.GetError()))
                    throwSourceChanged();

                if (outcome.GetError().GetExceptionName() == "EntityTooLarge" ||
                    outcome.GetError().GetExceptionName() == "InvalidRequest" ||
                    outcome.GetError().GetExceptionName() == "InvalidArgument" ||
                    outcome.GetError().GetExceptionName() == "AccessDenied" ||
                    S3::Client::RetryStrategy::useGCSRewrite(outcome.GetError()))
                {
                    /// The multipart retry sends byte-range `UploadPartCopy` requests (see MIN_SOURCE_SIZE_FOR_RANGE_COPY).
                    if (!supports_multipart_copy || !request_settings[S3RequestSetting::allow_multipart_copy]
                        || src_object_size <= MIN_SOURCE_SIZE_FOR_RANGE_COPY || outcome.GetError().GetExceptionName() == "AccessDenied")
                    {
                        LOG_INFO(
                            log,
                            "Multipart upload using copy is not supported for Bucket: {}, Key: {}, Object size: {}; using fallback path",
                            dest_bucket,
                            dest_key,
                            size);
                        return fallback_method();
                    }

                    // Can't come here with MinIO, MinIO allows single part upload for large objects.
                    LOG_INFO(
                        log,
                        "Single operation copy failed with error {} for Bucket: {}, Key: {}, Object size: {}, will retry with multipart "
                        "upload copy",
                        outcome.GetError().GetExceptionName(),
                        dest_bucket,
                        dest_key,
                        size);

                    return performMultipartUploadCopy();
                }

                if ((outcome.GetError().GetErrorType() == Aws::S3::S3Errors::NO_SUCH_KEY) && (retries < max_retries))
                {
                    /// TODO: Is it true for copy requests?
                    /// For unknown reason, at least MinIO can respond with NO_SUCH_KEY for put requests
                    LOG_INFO(
                        log,
                        "Single operation copy failed with NO_SUCH_KEY error for Bucket: {}, Key: {}, Object size: {}, will retry",
                        dest_bucket,
                        dest_key,
                        size);
                    continue; /// will retry
                }

                throw S3Exception(
                    outcome.GetError().GetErrorType(),
                    "Message: {}, Key: {}, Bucket: {}, Object size: {}",
                    outcome.GetError().GetMessage(),
                    dest_key,
                    dest_bucket,
                    size);
            }
        }

        bool performMultipartUploadCopy()
        {
            try
            {
                UploadHelper::performMultipartUpload(offset, size);
                return true;
            }
            catch (const S3Exception & e)
            {
                if (e.getS3ErrorCode() != Aws::S3::S3Errors::ACCESS_DENIED)
                    throw;

                tryLogCurrentException(log, "Multi part copy failed, using fallback path");
                return fallback_method();
            }
        }

        std::unique_ptr<Aws::AmazonWebServiceRequest> makeUploadPartRequest(size_t part_number, size_t part_offset, size_t part_size) const override
        {
            auto request = std::make_unique<S3::UploadPartCopyRequest>();

            /// Make a copy request to copy a part.
            request->SetCopySource(src_bucket + "/" + src_key);
            request->setCopySourceVersionId(copy_settings.source_version_id);
            /// Every part is pinned to the same generation, so a source replaced in place between two
            /// parts cannot make the destination a splice of two generations.
            if (!copy_settings.source_if_match.empty())
                request->SetCopySourceIfMatch(copy_settings.source_if_match);
            request->SetBucket(dest_bucket);
            request->SetKey(dest_key);
            request->SetUploadId(multipart_upload_id);
            request->SetPartNumber(static_cast<int>(part_number));
            request->SetCopySourceRange(fmt::format("bytes={}-{}", part_offset, part_offset + part_size - 1));

            return request;
        }

        String processUploadPartRequest(Aws::AmazonWebServiceRequest & request, size_t part_size) override
        {
            auto & req = typeid_cast<S3::UploadPartCopyRequest &>(request);

            ProfileEvents::increment(ProfileEvents::S3UploadPartCopy);
            if (client_ptr->isClientForDisk())
                ProfileEvents::increment(ProfileEvents::DiskS3UploadPartCopy);

            HTTPConnectionInfoScope connection_info_scope(blob_storage_log != nullptr);
            Stopwatch watch;
            auto outcome = client_ptr->UploadPartCopy(req);
            auto elapsed = watch.elapsedMicroseconds();

            if (blob_storage_log)
                blob_storage_log->addCopyEvent(src_bucket, src_key, dest_bucket, dest_key, part_size, elapsed,
                                               outcome.IsSuccess() ? 0 : static_cast<Int32>(outcome.GetError().GetErrorType()),
                                               outcome.IsSuccess() ? "" : outcome.GetError().GetMessage());

            if (!outcome.IsSuccess())
            {
                if (sourceIsNotThePinnedGeneration(outcome.GetError()))
                    throwSourceChanged();
                throw S3Exception(outcome.GetError().GetMessage(), outcome.GetError().GetErrorType());
            }

            return String(outcome.GetResult().GetCopyPartResult().GetETag());
        }
    };
}


namespace
{
    /// Reads from the memory it owns. Like `ReadBufferFromOwnString`, but the data is in a `Memory`, which is allocated
    /// with a check of the memory limit, while a `String` is allocated with `operator new`, which by default is not.
    class ReadBufferFromOwnMemory : private Memory<>, public ReadBufferFromMemory
    {
    public:
        explicit ReadBufferFromOwnMemory(Memory<> && memory_)
            : Memory<>(std::move(memory_)), ReadBufferFromMemory(Memory<>::data(), Memory<>::size())
        {
        }
    };
}


std::unique_ptr<StdStreamFromReadBuffer> createS3UploadBody(
    const CreateReadBuffer & create_read_buffer, size_t offset, size_t size)
{
    /// Read the part fully into memory and build the body from that owned copy. This decouples
    /// the read from the write: a source read failure happens here and is contained, while the
    /// upload body has no failable inner source buffer, so the SDK can rewind and resend it on a
    /// retry without re-reading the (possibly broken) source.
    ///
    /// Many bodies are in memory at once: up to `max_inflight_parts_for_one_file` for every file that is being copied,
    /// and a backup copies many files in parallel. So the memory of a body is allocated with a check of the memory
    /// limit: at the limit the upload fails with `MEMORY_LIMIT_EXCEEDED` instead of the server growing past it.
    /// It is allocated before the source is opened, so a refused allocation leaves nothing to undo.
    Memory<> part_data(size);

    LimitSeekableReadBuffer read_buffer(create_read_buffer(), offset, size);
    read_buffer.readStrict(part_data.data(), size);

    return std::make_unique<StdStreamFromReadBuffer>(
        std::make_unique<ReadBufferFromOwnMemory>(std::move(part_data)), size);
}


void copyDataToS3File(
    const std::function<std::unique_ptr<SeekableReadBuffer>()> & create_read_buffer,
    size_t offset,
    size_t size,
    const std::shared_ptr<const S3::Client> & dest_s3_client,
    const String & dest_bucket,
    const String & dest_key,
    const S3::S3RequestSettings & settings,
    BlobStorageLogWriterPtr blob_storage_log,
    ThreadPoolCallbackRunnerUnsafe<void> schedule,
    const std::optional<ObjectAttributes> & object_metadata,
    const S3CopyFileSettings & copy_settings)
{
    CopyDataToFileHelper helper{
        create_read_buffer,
        offset,
        size,
        dest_s3_client,
        dest_bucket,
        dest_key,
        settings,
        object_metadata,
        std::move(schedule),
        blob_storage_log,
        copy_settings};
    helper.performCopy();
}


namespace
{
    /// Shared by both public entry points. `is_ranged_copy` says whether only [src_offset, src_offset +
    /// src_size) of a larger source is wanted; it is internal, so no caller can leave it at a wrong default.
    bool copyS3FileImpl(
        std::shared_ptr<const S3::Client> src_s3_client,
        const String & src_bucket,
        const String & src_key,
        size_t src_offset,
        size_t src_size,
        size_t src_object_size,
        std::shared_ptr<const S3::Client> dest_s3_client,
        const String & dest_bucket,
        const String & dest_key,
        const S3::S3RequestSettings & settings,
        const ReadSettings & read_settings,
        BlobStorageLogWriterPtr blob_storage_log,
        ThreadPoolCallbackRunnerUnsafe<void> schedule,
        const CreateReadBuffer & fallback_file_reader,
        const std::optional<ObjectAttributes> & object_metadata,
        bool is_ranged_copy,
        const S3CopyFileSettings & copy_settings)
    {
        if (!dest_s3_client)
            dest_s3_client = src_s3_client;

        std::function<bool()> fallback_method = [&] mutable
        {
            if (!fallback_file_reader)
                return false;
            copyDataToS3File(
                fallback_file_reader,
                src_offset,
                src_size,
                dest_s3_client,
                dest_bucket,
                dest_key,
                settings,
                blob_storage_log,
                schedule,
                object_metadata,
                copy_settings);
            return true;
        };

        if (!settings[S3RequestSetting::allow_native_copy])
        {
            LOG_TRACE(getLogger("copyS3File"), "Native copy is disable for {}", src_key);
            return fallback_method();
        }

        CopyFileHelper helper{
            src_s3_client,
            src_bucket,
            src_key,
            src_offset,
            src_size,
            src_object_size,
            dest_s3_client,
            dest_bucket,
            dest_key,
            settings,
            read_settings,
            object_metadata,
            schedule,
            blob_storage_log,
            std::move(fallback_method),
            is_ranged_copy,
            copy_settings};
        return helper.performCopy();
    }
}

bool copyS3File(
    std::shared_ptr<const S3::Client> src_s3_client,
    const String & src_bucket,
    const String & src_key,
    size_t src_size,
    std::shared_ptr<const S3::Client> dest_s3_client,
    const String & dest_bucket,
    const String & dest_key,
    const S3::S3RequestSettings & settings,
    const ReadSettings & read_settings,
    BlobStorageLogWriterPtr blob_storage_log,
    ThreadPoolCallbackRunnerUnsafe<void> schedule,
    const CreateReadBuffer & fallback_file_reader,
    const std::optional<ObjectAttributes> & object_metadata,
    const S3CopyFileSettings & copy_settings)
{
    return copyS3FileImpl(
        std::move(src_s3_client),
        src_bucket,
        src_key,
        /* src_offset= */ 0,
        src_size,
        /* src_object_size= */ src_size,
        std::move(dest_s3_client),
        dest_bucket,
        dest_key,
        settings,
        read_settings,
        std::move(blob_storage_log),
        std::move(schedule),
        fallback_file_reader,
        object_metadata,
        /* is_ranged_copy= */ false,
        copy_settings);
}

bool copyS3FileRange(
    std::shared_ptr<const S3::Client> src_s3_client,
    const String & src_bucket,
    const String & src_key,
    size_t src_offset,
    size_t src_size,
    size_t src_object_size,
    std::shared_ptr<const S3::Client> dest_s3_client,
    const String & dest_bucket,
    const String & dest_key,
    const S3::S3RequestSettings & settings,
    const ReadSettings & read_settings,
    BlobStorageLogWriterPtr blob_storage_log,
    ThreadPoolCallbackRunnerUnsafe<void> schedule,
    const CreateReadBuffer & fallback_file_reader,
    const std::optional<ObjectAttributes> & object_metadata)
{
    return copyS3FileImpl(
        std::move(src_s3_client),
        src_bucket,
        src_key,
        src_offset,
        src_size,
        src_object_size,
        std::move(dest_s3_client),
        dest_bucket,
        dest_key,
        settings,
        read_settings,
        std::move(blob_storage_log),
        std::move(schedule),
        fallback_file_reader,
        object_metadata,
        /* is_ranged_copy= */ true,
        /* copy_settings= */ {});
}

}

#endif
