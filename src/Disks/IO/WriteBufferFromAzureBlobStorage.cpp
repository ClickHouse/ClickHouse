#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <Disks/IO/WriteBufferFromAzureBlobStorage.h>
#include <IO/AzureBlobStorage/isRetryableAzureException.h>
#include <IO/AzureBlobStorage/PocoHTTPClient.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
#include <Common/Throttler.h>
#include <Common/Stopwatch.h>
#include <Common/Scheduler/ResourceGuard.h>
#include <Common/HTTPConnectionInfo.h>
#include <base/sleep.h>
#include <limits>


namespace ProfileEvents
{
    extern const Event AzureUpload;
    extern const Event AzureStageBlock;
    extern const Event AzureCommitBlockList;
    extern const Event WriteBufferFromAzureBytes;

    extern const Event DiskAzureUpload;
    extern const Event DiskAzureStageBlock;
    extern const Event DiskAzureCommitBlockList;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int AZURE_BLOB_STORAGE_ERROR;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_ALLOCATE_MEMORY;
}

struct WriteBufferFromAzureBlobStorage::PartData
{
    Memory<> memory;
    size_t data_size = 0;
};

static BufferAllocationPolicyPtr createBufferAllocationPolicy(const AzureBlobStorage::RequestSettings & settings)
{
    /// Validate the multipart upload settings here rather than in `getRequestSettings`: this is the
    /// single point where the settings are actually consumed, and it is only reached for the blob
    /// multipart writer. Endpoints that route to `WriteBufferFromAzureDataLakeStorage` (ADLS Gen2 /
    /// OneLake) never construct this buffer, so an otherwise-invalid setting such as
    /// `azure_min_upload_part_size = 0` is not rejected for a backend that does not use it.
    settings.validateUploadSettings();

    BufferAllocationPolicy::Settings allocation_settings;
    allocation_settings.strict_size = settings.strict_upload_part_size;
    allocation_settings.min_size = settings.min_upload_part_size;
    allocation_settings.max_size = settings.max_upload_part_size;
    allocation_settings.multiply_factor = settings.upload_part_size_multiply_factor;
    allocation_settings.multiply_parts_count_threshold = settings.upload_part_size_multiply_parts_count_threshold;
    allocation_settings.max_single_size = settings.max_single_part_upload_size;

    return BufferAllocationPolicy::create(allocation_settings);
}

WriteBufferFromAzureBlobStorage::WriteBufferFromAzureBlobStorage(
    AzureClientPtr blob_container_client_,
    const String & blob_path_,
    size_t buf_size_,
    const WriteSettings & write_settings_,
    std::shared_ptr<const AzureBlobStorage::RequestSettings> settings_,
    const String & container_for_logging_,
    BlobStorageLogWriterPtr blob_log_,
    ThreadPoolCallbackRunnerUnsafe<void> schedule_,
    Azure::Storage::Metadata metadata_,
    AzureBlobStorage::ContainerClientRefreshCallback credentials_refresh_callback_)
    : WriteBufferFromFileBase(std::min(buf_size_, static_cast<size_t>(DBMS_DEFAULT_BUFFER_SIZE)), nullptr, 0)
    , log(getLogger("WriteBufferFromAzureBlobStorage"))
    , buffer_allocation_policy(createBufferAllocationPolicy(*settings_))
    , settings(settings_)
    , max_single_part_upload_size(settings_->max_single_part_upload_size)
    , max_unexpected_write_error_retries(
          write_settings_.is_initial_access_check
              ? std::min(settings_->max_unexpected_write_error_retries, std::numeric_limits<size_t>::max() / 3) * 3
              : settings_->max_unexpected_write_error_retries)
    , blob_path(blob_path_)
    , write_settings(write_settings_)
    , blob_container_client(blob_container_client_)
    , credentials_refresh_callback(std::move(credentials_refresh_callback_))
    , task_tracker(
          std::make_unique<TaskTracker>(
              std::move(schedule_),
              settings_->max_inflight_parts_for_one_file,
              limited_log))
    , check_objects_after_upload(settings_->check_objects_after_upload)
    , container_for_logging(container_for_logging_)
    , blob_log(std::move(blob_log_))
    , metadata(std::move(metadata_))
{
    allocateBuffer();
}


WriteBufferFromAzureBlobStorage::~WriteBufferFromAzureBlobStorage()
{
    LOG_TRACE(limited_log, "Close WriteBufferFromAzureBlobStorage. {}.", blob_path);

    if (canceled)
    {
        if (!isEmpty())
        {
            LOG_INFO(
                log,
                "WriteBufferFromAzureBlobStorage was canceled. "
                "The file might not be written to AzureBlobStorage. "
                "{}.",
                blob_path);
        }
    }
    else if (!finalized)
    {
        /// That destructor could be call with finalized=false in case of exceptions
        LOG_INFO(
            log,
            "WriteBufferFromAzureBlobStorage is not finalized in destructor. "
            "The file might not be written to AzureBlobStorage. "
            "{}.",
            blob_path);
    }

    task_tracker->safeWaitAll();
}

WriteBufferFromAzureBlobStorage::AzureClientPtr WriteBufferFromAzureBlobStorage::getClient() const
{
    std::lock_guard lock(client_mutex);
    return blob_container_client;
}

bool WriteBufferFromAzureBlobStorage::tryRefreshCredentials(
    const Azure::Core::RequestFailedException & e, const AzureClientPtr & used_client, bool & refreshed_in_request)
{
    if (!credentials_refresh_callback || !isAzureAccessTokenExpiredError(e))
        return false;

    std::lock_guard lock(client_mutex);

    /// Another part upload already refreshed the credentials while this attempt was in flight.
    if (blob_container_client != used_client)
        return true;

    if (refreshed_in_request)
        return false;

    auto new_client = credentials_refresh_callback();
    if (!new_client)
        return false;

    blob_container_client = std::move(new_client);
    refreshed_in_request = true;
    LOG_DEBUG(log, "Refreshed Azure credentials for blob `{}` after an authentication failure", blob_path);
    return true;
}

void WriteBufferFromAzureBlobStorage::execWithRetry(std::function<void(size_t, const AzureClientPtr &)> func, size_t num_tries, size_t cost)
{
    num_tries = std::max<size_t>(num_tries, 1);
    size_t sleep_time_with_backoff_milliseconds = 100;
    bool credentials_refreshed = false;
    /// Grows by one when the credentials are refreshed, so that the retry after the refresh costs no attempt.
    size_t max_attempts = num_tries;
    for (size_t i = 0; i < max_attempts; ++i)
    {
        auto client_ptr = getClient();
        try
        {
            ResourceGuard rlock(ResourceGuard::Metrics::getIOWrite(), write_settings.io_scheduling.write_resource_link, cost); // Note that zero-cost requests are ignored
            func(i, client_ptr);
            rlock.unlock(cost);
            break;
        }
        catch (const Azure::Core::RequestFailedException & e)
        {
            /// Credentials are refreshed at most once per request, so the retry after it costs no attempt.
            if (tryRefreshCredentials(e, client_ptr, credentials_refreshed))
            {
                ++max_attempts;
                continue;
            }

            if (i + 1 == max_attempts || !isRetryableAzureException(e))
                throw;

            LOG_DEBUG(log, "Write at attempt {} for blob `{}` failed: {} {}", i + 1, blob_path, e.what(), e.Message);
            sleepForMilliseconds(sleep_time_with_backoff_milliseconds);
            sleep_time_with_backoff_milliseconds *= 2;
        }
        catch (...)
        {
            if (getCurrentExceptionCode() == ErrorCodes::CANNOT_ALLOCATE_MEMORY)
                throw;

            if (i + 1 == max_attempts)
                throw;

            LOG_DEBUG(log, "Write at attempt {} for blob `{}` failed: {}", i + 1, blob_path, getCurrentExceptionMessage(false));
            sleepForMilliseconds(sleep_time_with_backoff_milliseconds);
            sleep_time_with_backoff_milliseconds *= 2;
        }
    }
}

void WriteBufferFromAzureBlobStorage::preFinalize()
{
    if (is_prefinalized)
        return;

    // This function should not be run again
    is_prefinalized = true;

    hidePartialData();

    if (hidden_size > 0)
        detachBuffer();

    setFakeBufferWhenPreFinalized();

    if (block_ids.empty())
    {
        ProfileEvents::increment(ProfileEvents::AzureUpload);
        if (getClient()->IsClientForDisk())
            ProfileEvents::increment(ProfileEvents::DiskAzureUpload);

        /// If there is only one block and size is less than or equal to max_single_part_upload_size
        /// then we use single part upload instead of multi part upload
        if (detached_part_data.size() == 1 && detached_part_data.front().data_size <= max_single_part_upload_size)
        {
            auto part_data = std::move(detached_part_data.front());
            ProfileEvents::increment(ProfileEvents::WriteBufferFromAzureBytes, part_data.data_size);
            Azure::Core::IO::MemoryBodyStream memory_stream(
                reinterpret_cast<const uint8_t *>(part_data.memory.data()), part_data.data_size);

            /// One row is written for the whole `execWithRetry` sequence, so when a write is
            /// retried the connection columns of that row report zeroes: its elapsed time covers
            /// every attempt, and no single socket describes it.
            HTTPConnectionInfoScope connection_info_scope(blob_log != nullptr);
            Stopwatch watch;
            Int32 error_code = 0;
            String error_message;
            try
            {
                execWithRetry(
                    [&](size_t retry_attempt, const AzureClientPtr & client_ptr)
                    {
                        Azure::Storage::Blobs::UploadBlockBlobOptions options;
                        options.Metadata = metadata;

                        if (!write_settings.object_storage_write_if_none_match.empty())
                            options.AccessConditions.IfNoneMatch = Azure::ETag(write_settings.object_storage_write_if_none_match);

                        if (!write_settings.object_storage_write_if_match.empty())
                            options.AccessConditions.IfMatch = Azure::ETag(write_settings.object_storage_write_if_match);

                        client_ptr->GetBlockBlobClient(blob_path).Upload(
                            memory_stream,
                            options,
                            azure_context.WithValue(PocoAzureHTTPClient::getSDKContextKeyForBufferRetry(), retry_attempt));
                    },
                    max_unexpected_write_error_retries,
                    part_data.data_size);
            }
            catch (const Azure::Core::RequestFailedException & e)
            {
                error_code = getAzureErrorCodeForLog(e);
                error_message = e.Message;
                if (blob_log)
                    blob_log->addEvent(
                        BlobStorageLogElement::EventType::Upload,
                        /* bucket */ container_for_logging,
                        /* remote_path */ blob_path,
                        /* local_path */ {},
                        /* data_size */ part_data.data_size,
                        watch.elapsedMicroseconds(),
                        error_code,
                        error_message);
                throw;
            }
            auto elapsed = watch.elapsedMicroseconds();

            if (blob_log)
                blob_log->addEvent(
                    BlobStorageLogElement::EventType::Upload,
                    /* bucket */ container_for_logging,
                    /* remote_path */ blob_path,
                    /* local_path */ {},
                    /* data_size */ part_data.data_size,
                    elapsed,
                    error_code,
                    error_message);

            LOG_TRACE(limited_log, "Committed single block for blob `{}`", blob_path);

            detached_part_data.pop_front();
            return;
        }
        /// Upload a single empty block
        else if (detached_part_data.empty())
        {
            Azure::Core::IO::MemoryBodyStream memory_stream(nullptr, 0);

            /// One row is written for the whole `execWithRetry` sequence, so when a write is
            /// retried the connection columns of that row report zeroes: its elapsed time covers
            /// every attempt, and no single socket describes it.
            HTTPConnectionInfoScope connection_info_scope(blob_log != nullptr);
            Stopwatch watch;
            Int32 error_code = 0;
            String error_message;
            try
            {
                execWithRetry(
                    [&](size_t retry_attempt, const AzureClientPtr & client_ptr)
                    {
                        Azure::Storage::Blobs::UploadBlockBlobOptions options;
                        options.Metadata = metadata;

                        if (!write_settings.object_storage_write_if_none_match.empty())
                            options.AccessConditions.IfNoneMatch = Azure::ETag(write_settings.object_storage_write_if_none_match);

                        if (!write_settings.object_storage_write_if_match.empty())
                            options.AccessConditions.IfMatch = Azure::ETag(write_settings.object_storage_write_if_match);

                        client_ptr->GetBlockBlobClient(blob_path).Upload(
                            memory_stream,
                            options,
                            azure_context.WithValue(PocoAzureHTTPClient::getSDKContextKeyForBufferRetry(), retry_attempt));
                    },
                    max_unexpected_write_error_retries,
                    /* cost */0);
            }
            catch (const Azure::Core::RequestFailedException & e)
            {
                error_code = getAzureErrorCodeForLog(e);
                error_message = e.Message;
                if (blob_log)
                    blob_log->addEvent(
                        BlobStorageLogElement::EventType::Upload,
                        /* bucket */ container_for_logging,
                        /* remote_path */ blob_path,
                        /* local_path */ {},
                        /* data_size */ 0,
                        watch.elapsedMicroseconds(),
                        error_code,
                        error_message);
                throw;
            }
            auto elapsed = watch.elapsedMicroseconds();

            if (blob_log)
                blob_log->addEvent(
                    BlobStorageLogElement::EventType::Upload,
                    /* bucket */ container_for_logging,
                    /* remote_path */ blob_path,
                    /* local_path */ {},
                    /* data_size */ 0,
                    elapsed,
                    error_code,
                    error_message);

            LOG_TRACE(log, "Committed single empty block for blob `{}`", blob_path);
            return;
        }
    }

    writeMultipartUpload();
}

void WriteBufferFromAzureBlobStorage::finalizeImpl()
{
    LOG_TRACE(limited_log, "finalizeImpl WriteBufferFromAzureBlobStorage {}", blob_path);

    WriteBufferFromFileBase::finalizeImpl();

    if (!is_prefinalized)
        preFinalize();

    chassert(offset() == 0);
    chassert(hidden_size == 0);

    task_tracker->waitAll();

    if (!block_ids.empty())
    {
        ProfileEvents::increment(ProfileEvents::AzureCommitBlockList);
        if (getClient()->IsClientForDisk())
            ProfileEvents::increment(ProfileEvents::DiskAzureCommitBlockList);

        /// One row is written for the whole `execWithRetry` sequence, so when a write is retried
        /// the connection columns of that row report zeroes: its elapsed time covers every
        /// attempt, and no single socket describes it.
        HTTPConnectionInfoScope connection_info_scope(blob_log != nullptr);
        Stopwatch watch;
        Int32 error_code = 0;
        String error_message;
        try
        {
            execWithRetry(
                [&](size_t retry_attetmpt, const AzureClientPtr & client_ptr)
                {
                    Azure::Storage::Blobs::CommitBlockListOptions options;
                    options.Metadata = metadata;

                    if (!write_settings.object_storage_write_if_none_match.empty())
                        options.AccessConditions.IfNoneMatch = Azure::ETag(write_settings.object_storage_write_if_none_match);

                    if (!write_settings.object_storage_write_if_match.empty())
                        options.AccessConditions.IfMatch = Azure::ETag(write_settings.object_storage_write_if_match);


                    client_ptr->GetBlockBlobClient(blob_path).CommitBlockList(
                        block_ids,
                        options,
                        azure_context.WithValue(PocoAzureHTTPClient::getSDKContextKeyForBufferRetry(), retry_attetmpt));
                },
                max_unexpected_write_error_retries);
        }
        catch (const Azure::Core::RequestFailedException & e)
        {
            error_code = getAzureErrorCodeForLog(e);
            error_message = e.Message;
            if (blob_log)
                blob_log->addEvent(
                    BlobStorageLogElement::EventType::MultiPartUploadComplete,
                    /* bucket */ container_for_logging,
                    /* remote_path */ blob_path,
                    /* local_path */ {},
                    /* data_size */ 0,
                    watch.elapsedMicroseconds(),
                    error_code,
                    error_message);
            throw;
        }
        auto elapsed = watch.elapsedMicroseconds();

        if (blob_log)
            blob_log->addEvent(
                BlobStorageLogElement::EventType::MultiPartUploadComplete,
                /* bucket */ container_for_logging,
                /* remote_path */ blob_path,
                /* local_path */ {},
                /* data_size */ 0,
                elapsed,
                error_code,
                error_message);

        LOG_TRACE(limited_log, "Committed {} blocks for blob `{}`", block_ids.size(), blob_path);
    }

    if (check_objects_after_upload)
    {
        try
        {
            execWithRetry(
                [&](size_t, const AzureClientPtr & client_ptr)
                {
                    client_ptr->GetBlobClient(blob_path).GetProperties();
                },
                max_unexpected_write_error_retries);
        }
        catch (const Azure::Storage::StorageException & e)
        {
            if (e.StatusCode == Azure::Core::Http::HttpStatusCode::NotFound)
                throw Exception(
                        ErrorCodes::AZURE_BLOB_STORAGE_ERROR,
                        "Object {} not uploaded to azure blob storage, it's a bug in Azure Blob Storage or its API.",
                        blob_path);
            throw;
        }
    }
}

void WriteBufferFromAzureBlobStorage::nextImpl()
{
    if (is_prefinalized)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Cannot write to prefinalized buffer for Azure Blob Storage, the file could have been created");

    task_tracker->waitIfAny();

    hidePartialData();

    reallocateFirstBuffer();

    if (available() > 0)
        return;

    detachBuffer();

    if (detached_part_data.size() > 1)
        writeMultipartUpload();

    allocateBuffer();
}

void WriteBufferFromAzureBlobStorage::hidePartialData()
{
    if (write_settings.remote_throttler)
        write_settings.remote_throttler->throttle(offset());

    chassert(memory.size() >= hidden_size + offset());

    hidden_size += offset();
    chassert(memory.data() + hidden_size == working_buffer.begin() + offset());
    chassert(memory.data() + hidden_size == position());

    WriteBuffer::set(memory.data() + hidden_size, memory.size() - hidden_size);
    chassert(offset() == 0);
}

void WriteBufferFromAzureBlobStorage::reallocateFirstBuffer()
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

void WriteBufferFromAzureBlobStorage::allocateBuffer()
{
    buffer_allocation_policy->nextBuffer();
    chassert(0 == hidden_size);

    /// First buffer was already allocated in BufferWithOwnMemory constructor with buffer size provided in constructor.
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

    auto size = buffer_allocation_policy->getBufferSize();
    memory = Memory<>(size);
    WriteBuffer::set(memory.data(), memory.size());
}

void WriteBufferFromAzureBlobStorage::detachBuffer()
{
    size_t data_size = size_t(position() - memory.data());
    if (data_size == 0)
        return;

    chassert(data_size == hidden_size);

    auto buf = std::move(memory);

    WriteBuffer::set(nullptr, 0);
    total_size += hidden_size;
    hidden_size = 0;

    detached_part_data.push_back({std::move(buf), data_size});
    WriteBuffer::set(nullptr, 0);
}

void WriteBufferFromAzureBlobStorage::writePart(WriteBufferFromAzureBlobStorage::PartData && part_data)
{
    if (block_ids.size() >= settings->max_blocks_in_multipart_upload)
    {
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER,
            "The number of blocks exceeded max_blocks_in_multipart_upload = {} while writing {} bytes to Azure Blob Storage. "
            "Check min_upload_part_size = {}, max_upload_part_size = {}, upload_part_size_multiply_factor = {}, "
            "upload_part_size_multiply_parts_count_threshold = {}, max_single_part_upload_size = {}",
            settings->max_blocks_in_multipart_upload, count(), settings->min_upload_part_size, settings->max_upload_part_size,
            settings->upload_part_size_multiply_factor, settings->upload_part_size_multiply_parts_count_threshold,
            settings->max_single_part_upload_size);
    }

    const std::string & block_id = block_ids.emplace_back(getRandomASCIIString(64));
    auto worker_data = std::make_shared<std::tuple<std::string, WriteBufferFromAzureBlobStorage::PartData>>(block_id, std::move(part_data));

    auto upload_worker = [this, worker_data] ()
    {
        auto & data_size = std::get<1>(*worker_data).data_size;
        auto & data_block_id = std::get<0>(*worker_data);

        ProfileEvents::increment(ProfileEvents::AzureStageBlock);
        if (getClient()->IsClientForDisk())
            ProfileEvents::increment(ProfileEvents::DiskAzureStageBlock);
        ProfileEvents::increment(ProfileEvents::WriteBufferFromAzureBytes, data_size);

        Azure::Core::IO::MemoryBodyStream memory_stream(reinterpret_cast<const uint8_t *>(std::get<1>(*worker_data).memory.data()), data_size);

        /// One row is written for the whole `execWithRetry` sequence, so when a write is retried
        /// the connection columns of that row report zeroes: its elapsed time covers every
        /// attempt, and no single socket describes it.
        HTTPConnectionInfoScope connection_info_scope(blob_log != nullptr);
        Stopwatch watch;
        Int32 error_code = 0;
        String error_message;
        try
        {
            execWithRetry(
                [&](size_t retry_attempt, const AzureClientPtr & client_ptr)
                {
                    client_ptr->GetBlockBlobClient(blob_path).StageBlock(
                        data_block_id,
                        memory_stream,
                        Azure::Storage::Blobs::StageBlockOptions{},
                        azure_context.WithValue(PocoAzureHTTPClient::getSDKContextKeyForBufferRetry(), retry_attempt));
                },
                max_unexpected_write_error_retries,
                data_size);
        }
        catch (const Azure::Core::RequestFailedException & e)
        {
            error_code = getAzureErrorCodeForLog(e);
            error_message = e.Message;
            if (blob_log)
                blob_log->addEvent(
                    BlobStorageLogElement::EventType::MultiPartUploadWrite,
                    /* bucket */ container_for_logging,
                    /* remote_path */ blob_path,
                    /* local_path */ {},
                    /* data_size */ data_size,
                    watch.elapsedMicroseconds(),
                    error_code,
                    error_message);
            throw;
        }
        auto elapsed = watch.elapsedMicroseconds();

        if (blob_log)
            blob_log->addEvent(
                BlobStorageLogElement::EventType::MultiPartUploadWrite,
                /* bucket */ container_for_logging,
                /* remote_path */ blob_path,
                /* local_path */ {},
                /* data_size */ data_size,
                elapsed,
                error_code,
                error_message);
    };

    task_tracker->add(std::move(upload_worker));
}

void WriteBufferFromAzureBlobStorage::setFakeBufferWhenPreFinalized()
{
    WriteBuffer::set(fake_buffer_when_prefinalized, sizeof(fake_buffer_when_prefinalized));
}

void WriteBufferFromAzureBlobStorage::writeMultipartUpload()
{
    while (!detached_part_data.empty())
    {
        writePart(std::move(detached_part_data.front()));
        detached_part_data.pop_front();
    }
}

}

#endif
