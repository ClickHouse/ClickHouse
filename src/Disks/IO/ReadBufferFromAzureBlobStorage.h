#pragma once

#include <functional>
#include <memory>
#include <mutex>
#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <base/defines.h>
#include <Common/MultiVersion.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/HTTPCommon.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadSettings.h>
#include <IO/WithFileName.h>
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureBlobStorageCommon.h>

namespace DB
{

class BlobStorageLogWriter;
using BlobStorageLogWriterPtr = std::shared_ptr<BlobStorageLogWriter>;

class ReadBufferFromAzureBlobStorage : public ReadBufferFromFileBase
{
public:
    using ContainerClientPtr = std::shared_ptr<const AzureBlobStorage::ContainerClient>;
    using BlobClientPtr = std::unique_ptr<const AzureBlobStorage::BlobClient>;

    ReadBufferFromAzureBlobStorage(
        ContainerClientPtr blob_container_client_,
        const String & path_,
        const ReadSettings & read_settings_,
        size_t max_single_read_retries_,
        size_t max_single_download_retries_,
        bool use_external_buffer_ = false,
        bool restricted_seek_ = false,
        std::optional<size_t> read_until_position_ = {},
        BlobStorageLogWriterPtr blob_storage_log_ = {},
        String container_for_logging_ = {},
        String expected_etag_ = {},
        /// The size of the blob as the caller knows it, when the caller knows it. It is reported by
        /// `tryGetFileSize` instead of the size a live `GetProperties` request would return, so that
        /// a wrapper that sizes itself by `getFileSize` (the page cache, for one) sees the very size
        /// the read is bounded by, rather than that of a generation the caller has never seen.
        std::optional<size_t> file_size_ = {},
        /// The version of the blob to read, or an empty string for the current version.
        String version_id_ = {},
        AzureBlobStorage::ContainerClientRefreshCallback credentials_refresh_callback_ = {});

    /// The `ETag` of one generation of a blob arrives in two spellings: quoted in HTTP headers
    /// (`ETag: "0x8DA..."`), as RFC 9110 requires, and unquoted in the XML body of a blob listing
    /// (`<Etag>0x8DA...</Etag>`). Returns the quoted spelling, so that the two compare equal and
    /// so that `If-Match` carries the spelling the HTTP specification prescribes. An empty `ETag`
    /// stays empty.
    static String quotedETag(String etag);

    off_t seek(off_t off, int whence) override;

    off_t getPosition() override;

    bool nextImpl() override;

    size_t getFileOffsetOfBufferEnd() const override { return offset; }

    String getFileName() const override { return path; }

    void setReadUntilPosition(size_t position) override;
    void setReadUntilEnd() override;

    bool supportsRightBoundedReads() const override { return true; }

    std::optional<size_t> tryGetFileSize() override;

    std::optional<RemoteFileMetadata> getRemoteFileMetadata() const override;

    void setIOSchedulingSettings(const IOSchedulingSettings & io_scheduling) override { read_settings.io_scheduling = io_scheduling; }

    size_t readBigAt(char * to, size_t n, size_t range_begin, const std::function<bool(size_t)> & progress_callback) const override;

    bool supportsReadAt() override { return true; }

    /// nextImpl fills the caller's set() buffer only when built for external-buffer use.
    bool supportsExternalBufferMode() const override { return use_external_buffer; }

    /// Buffer may issue several requests, so theoretically metadata may be different for different requests.
    /// This method returns metadata from the last request. If there were no requests, it will throw exception.
    ObjectMetadata getObjectMetadataFromTheLastRequest() const;

private:
    void initialize(size_t attempt);
    void setMetadataFromResponse(const Azure::Storage::Blobs::Models::DownloadBlobDetails & details, size_t blob_size) const;

    /// The offset just past the last byte that the current download is allowed to deliver.
    /// `reported_length` is the length of the response body as reported by the remote endpoint,
    /// and is not trusted: it is bounded by `read_until_position_`, which is set locally.
    static size_t getTotalSizeOfCurrentDownload(int64_t reported_length, off_t offset_, std::optional<size_t> read_until_position_);

    /// Pins the download to the generation of the blob named by `expected_etag`, if there is one,
    /// so that the endpoint rejects the request with `412 Precondition Failed` once the blob has
    /// been replaced.
    void setAccessConditions(Azure::Storage::Blobs::DownloadBlobOptions & download_options) const;

    /// Rejects a response whose `ETag` differs from `expected_etag`: an endpoint that ignored the
    /// `If-Match` condition must not be able to hand out the bytes of another generation.
    void checkReturnedGeneration(const Azure::Storage::Blobs::Models::DownloadBlobDetails & details) const;

    /// Turns the `412 Precondition Failed` that the `If-Match` condition produces into
    /// `AZURE_OBJECT_CHANGED_DURING_READ`, which is never retried.
    void rethrowIfGenerationChanged(const Azure::Core::RequestFailedException & e) const;

    /// Creates the client on first use. Thread-safe.
    const AzureBlobStorage::BlobClient & getBlobClient() const;

    std::pair<ContainerClientPtr, BlobClientPtr> tryGetRefreshedClient(const Azure::Core::RequestFailedException & e) const;

    /// A client that `readBigAt` or `getRemoteFileMetadata` built after the credentials were refreshed.
    /// The container client is kept with the blob client, which it outlives.
    struct PositionalClient
    {
        ContainerClientPtr container_client;
        BlobClientPtr blob_client;
    };
    using PositionalClientPtr = std::shared_ptr<const PositionalClient>;

    /// The positional reads (`readBigAt`, `getRemoteFileMetadata`) may run concurrently and do not touch the sequential
    /// cursor (`blob_client`), so they share the refreshed client through this snapshot. Each call holds its own
    /// reference, so a replacement never invalidates a client used by an in-flight request.
    PositionalClientPtr getPositionalClient() const;
    /// Returns the client to use after an authentication failure of `failed_client` (null for the initial client):
    /// a client already refreshed by a concurrent call, or a freshly refreshed one. Returns null if the credentials
    /// cannot be refreshed.
    PositionalClientPtr tryRefreshPositionalClient(const Azure::Core::RequestFailedException & e, const PositionalClientPtr & failed_client) const;

    /// Sequential reads only; `refreshed_in_request` bounds refreshes to one per request retry loop.
    bool tryRefreshCredentials(const Azure::Core::RequestFailedException & e, bool & refreshed_in_request);

    std::unique_ptr<Azure::Core::IO::BodyStream> data_stream;
    ContainerClientPtr blob_container_client;
    mutable BlobClientPtr blob_client;
    mutable std::once_flag blob_client_created;
    const AzureBlobStorage::ContainerClientRefreshCallback credentials_refresh_callback;
    mutable std::mutex positional_client_mutex;
    mutable PositionalClientPtr positional_client TSA_GUARDED_BY(positional_client_mutex);

    const String path;
    const String version_id;
    size_t max_single_read_retries;
    size_t max_single_download_retries;
    ReadSettings read_settings;
    /// `Memory` keeps the padding that the inherited `isPadded()` promises.
    Memory<> tmp_buffer;
    size_t tmp_buffer_size;
    bool use_external_buffer;

    /// There is different seek policy for disk seek and for non-disk seek
    /// (non-disk seek is applied for seekable input formats: orc, arrow, parquet).
    bool restricted_seek;

    /// The offset just past the last byte the caller is allowed to read, when the caller has set
    /// a bound. An empty optional means "no bound", so that a bound of zero - the empty range
    /// `[0, 0)` - is honoured as a bound and reports EOF right away, as `supportsRightBoundedReads`
    /// promises, instead of being taken for an unbounded read.
    std::optional<size_t> read_until_position;

    /// The `ETag` of the generation of the blob that the caller has seen (from a listing or from
    /// the properties), or empty when the caller has not seen one. A locally known size is only a
    /// correct bound for that generation: a blob that was replaced with a longer one after the
    /// listing would otherwise be silently truncated to the stale size instead of rejected.
    /// So, as `ReadBufferFromS3` does, each download is pinned to it with `If-Match` and the `ETag`
    /// of the response is checked against it. Kept in the spelling of `quotedETag`.
    const String expected_etag;

    off_t offset = 0;
    size_t total_size{};
    /// The size of the whole blob from the `Content-Range` of the last download response.
    size_t blob_size_from_response = 0;
    bool initialized = false;
    char * data_ptr;
    size_t data_capacity;

    LoggerPtr log = getLogger("ReadBufferFromAzureBlobStorage");
    /// No-way to make metadata non-mutable, because readBig method is const.
    mutable MultiVersion<std::optional<ObjectMetadata>> last_object_metadata;

    mutable BlobStorageLogWriterPtr blob_storage_log;
    String container_for_logging;
};

}

#endif
