#include "config.h"
#include <Common/CurrentThread.h>

#if USE_AWS_S3

#include <IO/StdIStreamFromMemory.h>
#include <IO/WriteBufferFromS3.h>

#include <Common/OpenTelemetryTraceContext.h>
#include <Common/ThreadPoolTaskTracker.h>
#include <Common/ThreadStatus.h>
#include <Common/logger_useful.h>
#include <Common/ProfileEvents.h>
#include <Common/Throttler.h>
#include <Interpreters/FileCache/FileCache.h>

#include <IO/WriteHelpers.h>
#include <IO/S3Common.h>
#include <IO/S3/copyS3File.h>
#include <IO/S3/Requests.h>
#include <IO/S3/getObjectInfo.h>
#include <Common/BlobStorageLogWriter.h>
#include <Common/getRandomASCIIString.h>
#include <Common/HTTPConnectionInfo.h>

#include <algorithm>
#include <utility>


namespace ProfileEvents
{
    extern const Event WriteBufferFromS3Bytes;
    extern const Event WriteBufferFromS3Microseconds;
    extern const Event WriteBufferFromS3RequestsErrors;

    extern const Event S3CreateMultipartUpload;
    extern const Event S3CompleteMultipartUpload;
    extern const Event S3AbortMultipartUpload;
    extern const Event S3UploadPart;
    extern const Event S3PutObject;

    extern const Event DiskS3CreateMultipartUpload;
    extern const Event DiskS3CompleteMultipartUpload;
    extern const Event DiskS3AbortMultipartUpload;
    extern const Event DiskS3UploadPart;
    extern const Event DiskS3PutObject;
}

namespace DB
{

namespace S3RequestSetting
{
    extern const S3RequestSettingsBool check_objects_after_upload;
    extern const S3RequestSettingsUInt64 max_inflight_parts_for_one_file;
    extern const S3RequestSettingsUInt64 max_part_number;
    extern const S3RequestSettingsUInt64 max_single_part_upload_size;
    extern const S3RequestSettingsUInt64 max_unexpected_write_error_retries;
    extern const S3RequestSettingsBool use_idempotency_id;
    extern const S3RequestSettingsUInt64 max_upload_part_size;
    extern const S3RequestSettingsUInt64 min_upload_part_size;
    extern const S3RequestSettingsString storage_class_name;
    extern const S3RequestSettingsUInt64 strict_upload_part_size;
    extern const S3RequestSettingsString upload_checksum_algorithm;
    extern const S3RequestSettingsUInt64 upload_part_size_multiply_factor;
    extern const S3RequestSettingsUInt64 upload_part_size_multiply_parts_count_threshold;
}

namespace ErrorCodes
{
    extern const int S3_ERROR;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int LOGICAL_ERROR;
}

struct WriteBufferFromS3::PartData
{
    Memory<> memory;
    size_t data_size = 0;

    std::shared_ptr<std::iostream> createAwsBuffer()
    {
        auto buffer = std::make_shared<StdIStreamFromMemory>(memory.data(), data_size);
        buffer->exceptions(std::ios::badbit);
        return buffer;
    }

    [[nodiscard]] bool isEmpty() const
    {
        return data_size == 0;
    }
};

static BufferAllocationPolicyPtr createBufferAllocationPolicy(const S3::S3RequestSettings & settings)
{
    /// The exponential policy needs these even when the request settings validation is disabled.
    if (!settings[S3RequestSetting::strict_upload_part_size])
        settings.validateUploadPartSizes();

    BufferAllocationPolicy::Settings allocation_settings;
    allocation_settings.strict_size = settings[S3RequestSetting::strict_upload_part_size];
    allocation_settings.min_size = settings[S3RequestSetting::min_upload_part_size];
    allocation_settings.max_size = settings[S3RequestSetting::max_upload_part_size];
    allocation_settings.multiply_factor = settings[S3RequestSetting::upload_part_size_multiply_factor];
    allocation_settings.multiply_parts_count_threshold = settings[S3RequestSetting::upload_part_size_multiply_parts_count_threshold];
    allocation_settings.max_single_size = settings[S3RequestSetting::max_single_part_upload_size];

    return BufferAllocationPolicy::create(allocation_settings);
}

namespace
{

/// Hashes an already staged part out of the buffer that holds it and attaches the resulting checksum
/// to the request, so the SDK sends the header instead of deriving it from the body (`Content-MD5`
/// through the additional custom headers for MD5, `x-amz-checksum-*` plus the matching
/// `ChecksumAlgorithm` for CRC32/SHA256). Returns the attached payload, or an empty string when no
/// checksum applies (GCS fallback, FIPS).
///
/// Called from the upload worker, never from the staging loop: the staging loop runs on the single
/// producer thread, so hashing there would put every part's checksum on that one thread and cap its
/// throughput. Reading the staged buffer instead of the request body stream also avoids the SDK's
/// 8 KiB stream reads through a stack buffer: the whole part goes into one `Update`.
///
/// An empty part has no bytes to feed and still yields the checksum of an empty payload, which is what
/// a zero-byte object must carry.
template <typename Request>
String attachPrecalculatedChecksum(
    Request & request, std::optional<S3::RequestChecksum::Algorithm> algorithm, const char * data, size_t size)
{
    if (!algorithm)
        return {};

    if (S3::RequestChecksum::usesFlexibleChecksumHeader(*algorithm))
        request.setUploadChecksumAlgorithm(*algorithm);

    String checksum = S3::RequestChecksum::calculateChecksum(*algorithm, data, size);
    applyPrecalculatedUploadChecksum(request, *algorithm, {checksum});
    return checksum;
}

}


WriteBufferFromS3::WriteBufferFromS3(
    std::shared_ptr<const S3::Client> client_ptr_,
    const String & bucket_,
    const String & key_,
    size_t buf_size_,
    const S3::S3RequestSettings & request_settings_,
    BlobStorageLogWriterPtr blob_log_,
    std::optional<ObjectAttributes> object_metadata_,
    ThreadPoolCallbackRunnerUnsafe<void> schedule_,
    const WriteSettings & write_settings_)
    : WriteBufferFromFileBase(std::min(buf_size_, static_cast<size_t>(DBMS_DEFAULT_BUFFER_SIZE)), nullptr, 0)
    , bucket(bucket_)
    , key(key_)
    , request_settings(request_settings_)
    , write_settings(write_settings_)
    , client_ptr(std::move(client_ptr_))
    , object_metadata(std::move(object_metadata_))
    , idempotency_id(request_settings[S3RequestSetting::use_idempotency_id] ? getRandomASCIIString(S3::IDEMPOTENCY_ID_LENGTH) : "")
    , buffer_allocation_policy(createBufferAllocationPolicy(request_settings))
    , task_tracker(
          std::make_unique<TaskTracker>(
              std::move(schedule_),
              request_settings[S3RequestSetting::max_inflight_parts_for_one_file],
              limited_log))
    , blob_log(std::move(blob_log_))
{
    LOG_TRACE(limited_log, "Create WriteBufferFromS3, {}", getShortLogDetails());

    allocateBuffer();
}

void WriteBufferFromS3::nextImpl()
{
    if (is_prefinalized)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot write to prefinalized buffer for S3, the file could have been created with PutObjectRequest");

    /// Make sense to call waitIfAny before adding new async task to check if there is an exception
    /// The faster the exception is propagated the lesser time is spent for cancellation
    /// Despite the fact that `task_tracker->add()` collects tasks statuses and propagates their exceptions
    /// that call is necessary for the case when the is no in-flight limitation and therefore `task_tracker->add()` doesn't wait anything
    task_tracker->waitIfAny();

    hidePartialData();

    reallocateFirstBuffer();

    if (available() > 0)
        return;

    detachBuffer();

    if (!multipart_upload_id.empty() || detached_part_data.size() > 1)
        writeMultipartUpload();

    allocateBuffer();
}

void WriteBufferFromS3::preFinalize()
{
    if (is_prefinalized)
        return;

    LOG_TEST(limited_log, "preFinalize WriteBufferFromS3. {}", getShortLogDetails());

    /// This function should not be run again if an exception has occurred
    is_prefinalized = true;

    hidePartialData();

    if (hidden_size > 0)
        detachBuffer();
    setFakeBufferWhenPreFinalized();

    bool do_single_part_upload = false;

    if (multipart_upload_id.empty() && detached_part_data.size() <= 1)
    {
        if (detached_part_data.empty() || detached_part_data.front().data_size <= request_settings[S3RequestSetting::max_single_part_upload_size])
            do_single_part_upload = true;
    }

    if (!do_single_part_upload && client_ptr->isClientForGCS() && write_settings.object_storage_write_if_none_match == "*")
    {
        if (!write_settings.object_storage_write_if_none_match_best_effort)
            throw S3Exception(
                Aws::S3::S3Errors::UNKNOWN,
                "GCS conditional create of {} must be a single PUT. CompleteMultipartUpload ignores preconditions.",
                key);
        LOG_DEBUG(log, "GCS cannot condition a multipart upload, so {} is written unconditionally", key);
    }

    if (do_single_part_upload)
    {
        if (detached_part_data.empty())
            makeSinglepartUpload({});
        else
        {
            makeSinglepartUpload(std::move(detached_part_data.front()));
            detached_part_data.pop_front();
        }
    }
    else
    {
        writeMultipartUpload();
        task_tracker->addFinal([this]()
        {
            if (completeMultipartUpload())
                multipart_upload_finished = true;
        });
    }
}

void WriteBufferFromS3::finalizeImpl()
{
    OpenTelemetry::SpanHolder span("WriteBufferFromS3::finalizeImpl");
    span.addAttribute("clickhouse.s3_bucket", bucket);
    span.addAttribute("clickhouse.s3_key", key);
    span.addAttribute("clickhouse.total_size", total_size);

    LOG_TRACE(limited_log, "finalizeImpl WriteBufferFromS3. {}.", getShortLogDetails());

    WriteBufferFromFileBase::finalizeImpl();

    if (!is_prefinalized)
        preFinalize();

    chassert(offset() == 0);
    chassert(hidden_size == 0);

    task_tracker->waitAll();

    span.addAttributeIfNotZero("clickhouse.multipart_upload_parts", multipart_tags.size());

    if (request_settings[S3RequestSetting::check_objects_after_upload])
    {
        S3::checkObjectExists(*client_ptr, bucket, key, {}, "Immediately after upload");

        size_t actual_size = S3::getObjectSize(*client_ptr, bucket, key, {});
        if (actual_size != total_size)
            throw Exception(
                    ErrorCodes::S3_ERROR,
                    "Object {} from bucket {} has unexpected size {} after upload, expected size {}, it's a bug in S3 or S3 API.",
                    key, bucket, actual_size, total_size);
    }
}

void WriteBufferFromS3::cancelImpl() noexcept
{
    WriteBufferFromFileBase::cancelImpl();
    tryToAbortMultipartUpload();
}

String WriteBufferFromS3::getVerboseLogDetails() const
{
    String multipart_upload_details;
    if (!multipart_upload_id.empty())
        multipart_upload_details = fmt::format(", upload id {}, upload has finished {}"
                                       , multipart_upload_id, multipart_upload_finished);

    return fmt::format("Details: bucket {}, key {}, total size {}, count {}, hidden_size {}, offset {}, with pool: {}, prefinalized: {}, finalized: {}{}",
                       bucket, key, total_size, count(), hidden_size, offset(), task_tracker->isAsync(), is_prefinalized, finalized, multipart_upload_details);
}

String WriteBufferFromS3::getShortLogDetails() const
{
    String multipart_upload_details;
    if (!multipart_upload_id.empty())
        multipart_upload_details = fmt::format(", upload id {}"
                                               , multipart_upload_id);

    return fmt::format("Details: bucket {}, key {}{}",
                       bucket, key, multipart_upload_details);
}

void WriteBufferFromS3::tryToAbortMultipartUpload() noexcept
{
    try
    {
        task_tracker->safeWaitAll();
        abortMultipartUpload();
    }
    catch (...)
    {
        LOG_ERROR(log, "Multipart upload hasn't been aborted. {}", getVerboseLogDetails());
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

WriteBufferFromS3::~WriteBufferFromS3()
{
    LOG_TRACE(limited_log, "Close WriteBufferFromS3. {}.", getShortLogDetails());

    if (canceled)
    {
        if (!isEmpty())
        {
            LOG_INFO(
                log,
                "WriteBufferFromS3 was canceled. "
                "The file might not be written to S3. "
                "{}.",
                getVerboseLogDetails());
        }
    }
    else if (!finalized)
    {
        /// That destructor could be call with finalized=false in case of exceptions
        LOG_INFO(
            log,
            "WriteBufferFromS3 is not finalized in destructor. "
            "The file might not be written to S3. "
            "{}.",
            getVerboseLogDetails());
    }

    /// Wait for all tasks, because they contain reference to this write buffer.
    task_tracker->safeWaitAll();

    if (!canceled && !multipart_upload_id.empty() && !multipart_upload_finished)
    {
        LOG_WARNING(log, "WriteBufferFromS3 was neither finished nor aborted, try to abort upload in destructor. {}.", getVerboseLogDetails());
        tryToAbortMultipartUpload();
    }
}

void WriteBufferFromS3::hidePartialData()
{
    chassert(memory.size() >= hidden_size + offset());

    hidden_size += offset();
    chassert(memory.data() + hidden_size == working_buffer.begin() + offset());
    chassert(memory.data() + hidden_size == position());

    WriteBuffer::set(memory.data() + hidden_size, memory.size() - hidden_size);
    chassert(offset() == 0);
}

void WriteBufferFromS3::reallocateFirstBuffer()
{
    chassert(offset() == 0);

    if (buffer_allocation_policy->getBufferNumber() > 1 || available() > 0)
        return;

    const size_t max_first_buffer = buffer_allocation_policy->getBufferSize();
    if (memory.size() == max_first_buffer)
        return;

    size_t size = std::min(memory.size() * 2, max_first_buffer);
    memory.resize(size);

    WriteBuffer::set(memory.data() + hidden_size, memory.size() - hidden_size);

    chassert(offset() == 0);
}

void WriteBufferFromS3::detachBuffer()
{
    size_t data_size = size_t(position() - memory.data());
    chassert(data_size == hidden_size);

    auto buf = std::move(memory);

    WriteBuffer::set(nullptr, 0);
    total_size += hidden_size;
    hidden_size = 0;

    detached_part_data.push_back({std::move(buf), data_size});
}

void WriteBufferFromS3::allocateBuffer()
{
    buffer_allocation_policy->nextBuffer();
    chassert(0 == hidden_size);

    /// First buffer was already allocated in BufferWithOwnMemory constructor with provided in constructor buffer size.
    /// It will be reallocated in subsequent nextImpl calls up to the desired buffer size from buffer_allocation_policy.
    if (buffer_allocation_policy->getBufferNumber() == 1)
    {
        /// Reduce memory size if initial size was larger then desired size from buffer_allocation_policy.
        /// Usually it doesn't happen but we have it in unit tests.
        if (memory.size() > buffer_allocation_policy->getBufferSize())
        {
            memory.resize(buffer_allocation_policy->getBufferSize());
            WriteBuffer::set(memory.data(), memory.size());
        }
        return;
    }

    memory = Memory<>(buffer_allocation_policy->getBufferSize());
    WriteBuffer::set(memory.data(), memory.size());
}

void WriteBufferFromS3::setFakeBufferWhenPreFinalized()
{
    WriteBuffer::set(fake_buffer_when_prefinalized, sizeof(fake_buffer_when_prefinalized));
}

void WriteBufferFromS3::writeMultipartUpload()
{
    if (multipart_upload_id.empty())
    {
        createMultipartUpload();
    }

    while (!detached_part_data.empty())
    {
        writePart(std::move(detached_part_data.front()));
        detached_part_data.pop_front();
    }
}

void WriteBufferFromS3::createMultipartUpload()
{
    LOG_TEST(limited_log, "Create multipart upload. {}", getShortLogDetails());

    S3::CreateMultipartUploadRequest req;

    req.SetBucket(bucket);
    req.SetKey(key);

    /// If we don't do it, AWS SDK can mistakenly set it to application/xml, see https://github.com/aws/aws-sdk-cpp/issues/1840
    req.SetContentType("binary/octet-stream");

    req.SetMetadata(S3::objectAttributesToAwsMap(metadataWithIdempotencyId()));

    /// The storage class of a multipart-uploaded object is determined by the CreateMultipartUpload
    /// request; it cannot be set on UploadPart or CompleteMultipartUpload. See issue #68551.
    if (!request_settings[S3RequestSetting::storage_class_name].value.empty())
        req.SetStorageClass(S3::getStorageClassForName(request_settings[S3RequestSetting::storage_class_name]));

    if (auto checksum_algorithm = getUploadChecksumAlgorithm(); checksum_algorithm && S3::RequestChecksum::usesFlexibleChecksumHeader(*checksum_algorithm))
        req.setUploadChecksumAlgorithm(*checksum_algorithm);

    client_ptr->setKMSHeaders(req);

    ProfileEvents::increment(ProfileEvents::S3CreateMultipartUpload);
    if (client_ptr->isClientForDisk())
        ProfileEvents::increment(ProfileEvents::DiskS3CreateMultipartUpload);

    HTTPConnectionInfoScope connection_info_scope(blob_log != nullptr);
    Stopwatch watch;
    auto outcome = client_ptr->CreateMultipartUpload(req);
    auto elapsed = watch.elapsedMicroseconds();

    ProfileEvents::increment(ProfileEvents::WriteBufferFromS3Microseconds, elapsed);
    if (blob_log)
        blob_log->addEvent(BlobStorageLogElement::EventType::MultiPartUploadCreate, bucket, key, {}, 0, elapsed,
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

    LOG_TRACE(limited_log, "Multipart upload was created. {}", getShortLogDetails());
}

void WriteBufferFromS3::abortMultipartUpload()
{
    if (multipart_upload_id.empty())
    {
        if (!isEmpty())
        {
            LOG_INFO(log, "Nothing to abort. {}", getVerboseLogDetails());
        }
        return;
    }

    /// Keep the retries of this cleanup when the query or merge is cancelled. The in-flight parts are already waited for.
    ThreadStatus::QueryCancellationBlocker cancellation_blocker;

    LOG_INFO(log, "Abort multipart upload. {}", getVerboseLogDetails());

    S3::AbortMultipartUploadRequest req;
    req.SetBucket(bucket);
    req.SetKey(key);
    req.SetUploadId(multipart_upload_id);

    ProfileEvents::increment(ProfileEvents::S3AbortMultipartUpload);
    if (client_ptr->isClientForDisk())
        ProfileEvents::increment(ProfileEvents::DiskS3AbortMultipartUpload);

    HTTPConnectionInfoScope connection_info_scope(blob_log != nullptr);
    Stopwatch watch;
    auto outcome = client_ptr->AbortMultipartUpload(req);
    auto elapsed = watch.elapsedMicroseconds();

    ProfileEvents::increment(ProfileEvents::WriteBufferFromS3Microseconds, elapsed);

    if (blob_log)
        blob_log->addEvent(BlobStorageLogElement::EventType::MultiPartUploadAbort, bucket, key, {}, 0, elapsed,
                           outcome.IsSuccess() ? 0 : static_cast<Int32>(outcome.GetError().GetErrorType()),
                           outcome.IsSuccess() ? "" : outcome.GetError().GetMessage());

    if (!outcome.IsSuccess())
    {
        ProfileEvents::increment(ProfileEvents::WriteBufferFromS3RequestsErrors, 1);
        throw S3Exception(outcome.GetError().GetMessage(), outcome.GetError().GetErrorType());
    }

    LOG_INFO(log, "Multipart upload has been aborted successfully. {}", getVerboseLogDetails());
}

std::optional<S3::RequestChecksum::Algorithm> WriteBufferFromS3::getUploadChecksumAlgorithm() const
{
    /// `GCS` does not accept the AWS flexible checksum headers (`x-amz-checksum-*`, `x-amz-sdk-checksum-algorithm`):
    /// with `HMAC`/`SigV4` they are folded into the signed canonical request and `GCS` rejects the request with
    /// `SignatureDoesNotMatch`. Fall back to the SDK's `Content-MD5` path, which `GCS` accepts (and which is silently
    /// dropped under FIPS, leaving the upload with no checksum header - the safe pre-flexible-checksum behavior).
    /// `GCS` is never an `S3Express` bucket, so this check can short-circuit before the `S3Express` handling.
    if (client_ptr->isClientForGCS())
        return std::nullopt;

    return S3::RequestChecksum::getUploadChecksumAlgorithm(request_settings, client_ptr->isS3ExpressBucket());
}

S3::UploadPartRequest WriteBufferFromS3::getUploadRequest(size_t part_number, PartData & data)
{
    ProfileEvents::increment(ProfileEvents::WriteBufferFromS3Bytes, data.data_size);

    S3::UploadPartRequest req;

    /// Setup request.
    req.SetBucket(bucket);
    req.SetKey(key);
    req.SetPartNumber(static_cast<int>(part_number));
    req.SetUploadId(multipart_upload_id);
    req.SetContentLength(data.data_size);
    req.SetBody(data.createAwsBuffer());
    /// If we don't do it, AWS SDK can mistakenly set it to application/xml, see https://github.com/aws/aws-sdk-cpp/issues/1840
    req.SetContentType("binary/octet-stream");

    return req;
}

void WriteBufferFromS3::writePart(WriteBufferFromS3::PartData && data)
{
    if (data.data_size == 0)
    {
        LOG_TEST(limited_log, "Skipping writing part as empty {}", getShortLogDetails());
        return;
    }

    /// all iterators are invalidated after push_back,
    /// so we create part_tag reference after push_back as the reference will not be invalidated
    multipart_tags.push_back({});
    auto & part_tag = multipart_tags.back();

    /// `CompleteMultipartUpload` has to list every part's checksum, so reserve the slot here and let
    /// the worker fill it in together with the tag. A deque never invalidates references to existing
    /// elements on push_back, so the reference stays valid.
    const auto precalculated_checksum_algorithm = S3::RequestChecksum::getPrecalculatedChecksumAlgorithm(getUploadChecksumAlgorithm());
    const bool uses_flexible_checksum = precalculated_checksum_algorithm
        && S3::RequestChecksum::usesFlexibleChecksumHeader(*precalculated_checksum_algorithm);
    if (uses_flexible_checksum)
        multipart_checksums.push_back({});
    auto * part_checksum = uses_flexible_checksum ? &multipart_checksums.back() : nullptr;

    size_t part_number = multipart_tags.size();
    LOG_TEST(limited_log, "writePart {}, part size {}, part number {}", getShortLogDetails(), data.data_size, part_number);

    if (multipart_upload_id.empty())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Unable to write a part without multipart_upload_id, details: WriteBufferFromS3 created for bucket {}, key {}",
            bucket, key);

    if (part_number > request_settings[S3RequestSetting::max_part_number])
    {
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER,
            "Part number exceeded {} while writing {} bytes to S3. Check min_upload_part_size = {}, max_upload_part_size = {}, "
            "upload_part_size_multiply_factor = {}, upload_part_size_multiply_parts_count_threshold = {}, max_single_part_upload_size = {}",
            request_settings[S3RequestSetting::max_part_number].value, count(), request_settings[S3RequestSetting::min_upload_part_size].value, request_settings[S3RequestSetting::max_upload_part_size].value,
            request_settings[S3RequestSetting::upload_part_size_multiply_factor].value, request_settings[S3RequestSetting::upload_part_size_multiply_parts_count_threshold].value,
            request_settings[S3RequestSetting::max_single_part_upload_size].value);
    }

    if (data.data_size > request_settings[S3RequestSetting::max_upload_part_size])
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Part size exceeded max_upload_part_size. {}, part number {}, part size {}, max_upload_part_size {}",
            getShortLogDetails(),
            part_number,
            data.data_size,
            request_settings[S3RequestSetting::max_upload_part_size].value
            );
    }

    auto req = getUploadRequest(part_number, data);
    auto worker_data = std::make_shared<std::tuple<S3::UploadPartRequest, WriteBufferFromS3::PartData>>(std::move(req), std::move(data));

    auto upload_worker = [&, worker_data, part_number, part_checksum, precalculated_checksum_algorithm] ()
    {
        auto & part = std::get<1>(*worker_data);
        auto & data_size = part.data_size;

        LOG_TEST(limited_log, "Write part started {}, part size {}, part number {}",
                 getShortLogDetails(), data_size, part_number);

        ProfileEvents::increment(ProfileEvents::S3UploadPart);
        if (client_ptr->isClientForDisk())
            ProfileEvents::increment(ProfileEvents::DiskS3UploadPart);

        auto & request = std::get<0>(*worker_data);

        /// Hash the staged part here, on this worker: the producer thread only copies bytes, so its
        /// throughput does not depend on the selected checksum algorithm.
        String checksum = attachPrecalculatedChecksum(
            request, precalculated_checksum_algorithm, part.memory.data(), data_size);
        if (part_checksum)
            *part_checksum = std::move(checksum);

        CurrentThread::IOSchedulingScope io_scope(write_settings.io_scheduling);
        CurrentThread::WriteThrottlingScope write_throttling_scope(write_settings.remote_throttler);

        HTTPConnectionInfoScope connection_info_scope(blob_log != nullptr);
        Stopwatch watch;
        auto outcome = client_ptr->UploadPart(request);
        auto elapsed = watch.elapsedMicroseconds();

        ProfileEvents::increment(ProfileEvents::WriteBufferFromS3Microseconds, elapsed);

        if (blob_log)
        {
            blob_log->addEvent(BlobStorageLogElement::EventType::MultiPartUploadWrite,
                /* bucket = */ bucket, /* remote_path = */ key, /* local_path = */ {}, /* data_size */ data_size, elapsed,
                               outcome.IsSuccess() ? 0 : static_cast<Int32>(outcome.GetError().GetErrorType()),
                               outcome.IsSuccess() ? "" : outcome.GetError().GetMessage());
        }

        if (!outcome.IsSuccess())
        {
            ProfileEvents::increment(ProfileEvents::WriteBufferFromS3RequestsErrors, 1);
            throw S3Exception(outcome.GetError().GetMessage(), outcome.GetError().GetErrorType());
        }

        part_tag = outcome.GetResult().GetETag();

        LOG_TEST(limited_log, "Write part succeeded {}, part size {}, part number {}, etag {}",
                 getShortLogDetails(), data_size, part_number, part_tag);
    };

    task_tracker->add(std::move(upload_worker));
}

bool WriteBufferFromS3::completeMultipartUpload()
{
    LOG_TEST(limited_log, "Completing multipart upload. {}, Parts: {}", getShortLogDetails(), multipart_tags.size());

    if (multipart_tags.empty())
        throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Failed to complete multipart upload. No parts have uploaded");

    for (const auto & tag : multipart_tags)
    {
        if (tag.empty())
        {
            // One of the earlier uploads failed.
            return false;
        }
    }

    S3::CompleteMultipartUploadRequest req;
    req.SetBucket(bucket);
    req.SetKey(key);
    req.SetUploadId(multipart_upload_id);
    req.setIdempotencyId(idempotency_id);

    /// GCS evaluates no precondition on a multipart upload: it ignores `If-None-Match`
    /// and rejects its `x-goog-if-generation-match` translation.
    if (!write_settings.object_storage_write_if_none_match.empty() && !client_ptr->isClientForGCS())
        req.SetIfNoneMatch(write_settings.object_storage_write_if_none_match);

    if (!write_settings.object_storage_write_if_match.empty())
        req.SetIfMatch(write_settings.object_storage_write_if_match);

    Aws::S3::Model::CompletedMultipartUpload multipart_upload;
    const auto checksum_algorithm = getUploadChecksumAlgorithm();
    for (size_t i = 0; i < multipart_tags.size(); ++i)
    {
        Aws::S3::Model::CompletedPart part;
        part.WithETag(multipart_tags[i]).WithPartNumber(static_cast<int>(i + 1));
        if (checksum_algorithm && S3::RequestChecksum::usesFlexibleChecksumHeader(*checksum_algorithm))
            S3::RequestChecksum::setChecksum(part, *checksum_algorithm, multipart_checksums.at(i));
        multipart_upload.AddParts(part);
    }

    req.SetMultipartUpload(multipart_upload);

    size_t max_retry = std::max<UInt64>(request_settings[S3RequestSetting::max_unexpected_write_error_retries].value, 1UL);
    Aws::S3::S3Errors last_error_type = Aws::S3::S3Errors::NO_SUCH_KEY;
    String last_error_details;
    for (size_t i = 0; i < max_retry; ++i)
    {
        ProfileEvents::increment(ProfileEvents::S3CompleteMultipartUpload);
        if (client_ptr->isClientForDisk())
            ProfileEvents::increment(ProfileEvents::DiskS3CompleteMultipartUpload);

        HTTPConnectionInfoScope connection_info_scope(blob_log != nullptr);
        Stopwatch watch;
        auto outcome = client_ptr->CompleteMultipartUpload(req);
        auto elapsed = watch.elapsedMicroseconds();

        ProfileEvents::increment(ProfileEvents::WriteBufferFromS3Microseconds, elapsed);

        if (blob_log)
            blob_log->addEvent(BlobStorageLogElement::EventType::MultiPartUploadComplete, bucket, key, {}, 0, elapsed,
                               outcome.IsSuccess() ? 0 : static_cast<Int32>(outcome.GetError().GetErrorType()),
                               outcome.IsSuccess() ? "" : outcome.GetError().GetMessage());

        if (outcome.IsSuccess())
        {
            LOG_TRACE(limited_log, "Multipart upload has completed. {}, Parts: {}", getShortLogDetails(), multipart_tags.size());
            return true;
        }

        ProfileEvents::increment(ProfileEvents::WriteBufferFromS3RequestsErrors, 1);

        const auto & error = outcome.GetError();

        if (isTransientCompleteMultipartUploadError(error))
        {
            last_error_type = error.GetErrorType();
            last_error_details = error.GetExceptionName().empty() ? error.GetMessage() : error.GetExceptionName();
            LOG_INFO(log, "Multipart upload failed with a transient error ({}), will retry. {}, Parts: {}",
                     last_error_details, getVerboseLogDetails(), multipart_tags.size());
        }
        else
        {
            throw S3Exception(
                error.GetErrorType(),
                "Message: {}, Key: {}, Bucket: {}, Tags: {}",
                error.GetMessage(), key, bucket, fmt::join(multipart_tags.begin(), multipart_tags.end(), " "));
        }
    }

    throw S3Exception(
        last_error_type,
        "Message: Multipart upload failed with a transient error ({}), retries {}, Key: {}, Bucket: {}",
        last_error_details, max_retry, key, bucket);
}

S3::PutObjectRequest WriteBufferFromS3::getPutRequest(PartData & data)
{
    ProfileEvents::increment(ProfileEvents::WriteBufferFromS3Bytes, data.data_size);

    S3::PutObjectRequest req;

    req.SetBucket(bucket);
    req.SetKey(key);
    req.SetContentLength(data.data_size);
    req.SetBody(data.createAwsBuffer());
    req.SetMetadata(S3::objectAttributesToAwsMap(metadataWithIdempotencyId()));
    req.setIdempotencyId(idempotency_id);
    if (!request_settings[S3RequestSetting::storage_class_name].value.empty())
        req.SetStorageClass(S3::getStorageClassForName(request_settings[S3RequestSetting::storage_class_name]));

    if (!write_settings.object_storage_write_if_none_match.empty())
        req.SetIfNoneMatch(write_settings.object_storage_write_if_none_match);

    if (!write_settings.object_storage_write_if_match.empty())
        req.SetIfMatch(write_settings.object_storage_write_if_match);

    /// If we don't do it, AWS SDK can mistakenly set it to application/xml, see https://github.com/aws/aws-sdk-cpp/issues/1840
    req.SetContentType("binary/octet-stream");

    client_ptr->setKMSHeaders(req);

    return req;
}

ObjectAttributes WriteBufferFromS3::metadataWithIdempotencyId() const
{
    auto metadata = object_metadata.value_or(ObjectAttributes{});
    if (!idempotency_id.empty())
        metadata[S3::IDEMPOTENCY_ID_METADATA_KEY] = idempotency_id;
    return metadata;
}

void WriteBufferFromS3::makeSinglepartUpload(WriteBufferFromS3::PartData && data)
{
    LOG_TEST(limited_log, "Making single part upload. {}, size {}", getShortLogDetails(), data.data_size);

    auto req = getPutRequest(data);
    auto worker_data = std::make_shared<std::tuple<S3::PutObjectRequest, WriteBufferFromS3::PartData>>(std::move(req), std::move(data));
    const auto precalculated_checksum_algorithm = S3::RequestChecksum::getPrecalculatedChecksumAlgorithm(getUploadChecksumAlgorithm());

    auto upload_worker = [&, worker_data, precalculated_checksum_algorithm] ()
    {
        LOG_TEST(limited_log, "writing single part upload started. {}", getShortLogDetails());

        auto & request = std::get<0>(*worker_data);
        auto & part = std::get<1>(*worker_data);
        size_t content_length = request.GetContentLength();

        /// Hash the staged part here, on this worker, rather than while it was staged on the producer
        /// thread (see `attachPrecalculatedChecksum`). A zero-byte object reaches here through
        /// `preFinalize` with an empty part, and still gets the checksum of an empty payload.
        attachPrecalculatedChecksum(request, precalculated_checksum_algorithm, part.memory.data(), part.data_size);

        size_t max_retry = std::max<UInt64>(request_settings[S3RequestSetting::max_unexpected_write_error_retries].value, 1UL);
        for (size_t i = 0; i < max_retry; ++i)
        {
            ProfileEvents::increment(ProfileEvents::S3PutObject);
            if (client_ptr->isClientForDisk())
                ProfileEvents::increment(ProfileEvents::DiskS3PutObject);

            CurrentThread::IOSchedulingScope io_scope(write_settings.io_scheduling);
            CurrentThread::WriteThrottlingScope write_throttling_scope(write_settings.remote_throttler);

            HTTPConnectionInfoScope connection_info_scope(blob_log != nullptr);
            Stopwatch watch;
            auto outcome = client_ptr->PutObject(request);
            auto elapsed = watch.elapsedMicroseconds();

            ProfileEvents::increment(ProfileEvents::WriteBufferFromS3Microseconds, elapsed);
            if (blob_log)
                blob_log->addEvent(BlobStorageLogElement::EventType::Upload, bucket, key, {}, request.GetContentLength(), elapsed,
                                   outcome.IsSuccess() ? 0 : static_cast<Int32>(outcome.GetError().GetErrorType()),
                                   outcome.IsSuccess() ? "" : outcome.GetError().GetMessage());

            if (outcome.IsSuccess())
            {
                LOG_TRACE(limited_log, "Single part upload has completed. {}, size {}", getShortLogDetails(), content_length);
                return;
            }

            ProfileEvents::increment(ProfileEvents::WriteBufferFromS3RequestsErrors, 1);

            if (outcome.GetError().GetErrorType() == Aws::S3::S3Errors::NO_SUCH_KEY)
            {

                /// For unknown reason, at least MinIO can respond with NO_SUCH_KEY for put requests
                LOG_INFO(log, "Single part upload failed with NO_SUCH_KEY error. {}, size {}, will retry", getShortLogDetails(), content_length);
            }
            else
            {
                /// PreconditionFailed is an expected response for conditional writes (e.g. If-None-Match: *),
                /// not a genuine error — the caller handles it. A replay of our own write never reaches here.
                if (outcome.GetError().GetExceptionName() == "PreconditionFailed")
                    LOG_INFO(log, "S3Exception name {}, Message: {}, bucket {}, key {}, object size {}",
                              outcome.GetError().GetExceptionName(), outcome.GetError().GetMessage(), bucket, key, content_length);
                else
                    LOG_ERROR(log, "S3Exception name {}, Message: {}, bucket {}, key {}, object size {}",
                              outcome.GetError().GetExceptionName(), outcome.GetError().GetMessage(), bucket, key, content_length);
                throw S3Exception(
                    outcome.GetError().GetErrorType(),
                    "Message: {}, bucket {}, key {}, object size {}",
                    outcome.GetError().GetMessage(), bucket, key, content_length);
            }
        }

        throw S3Exception(
            Aws::S3::S3Errors::NO_SUCH_KEY,
            "Message: Single part upload failed with NO_SUCH_KEY error, retries {}, Key: {}, Bucket: {}",
            max_retry, key, bucket);
    };

    task_tracker->add(std::move(upload_worker));
}

}

#endif
