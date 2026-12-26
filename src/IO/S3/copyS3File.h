#pragma once

#include "config.h"

#if USE_AWS_S3

#include <IO/S3Settings.h>
#include <IO/S3/getObjectInfo.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/BlobStorageLogWriter.h>
#include <base/types.h>
#include <functional>
#include <memory>


namespace DB
{
struct ReadSettings;
class SeekableReadBuffer;
class StdStreamFromReadBuffer;

using CreateReadBuffer = std::function<std::unique_ptr<SeekableReadBuffer>()>;

/// What a guarded copy asks of the DESTINATION, and which generation of the SOURCE it may read.
struct S3CopyFileSettings
{
    /// Refuses the write when the destination already exists, as `If-None-Match: *`.
    String if_none_match;
    /// The properties of the source, which `CopyObject` carries for free. They are restated on every request that
    /// creates the destination anew (`PutObject` and `CreateMultipartUpload`, whether its parts are uploaded or copied
    /// with `UploadPartCopy`) and never on `CopyObject`, so the caller does not have to predict which route the copy takes:
    /// a guarded copy, a disabled native copy, a file above `max_single_operation_copy_size` and a runtime fallback
    /// from `CopyObject` all end up on one of those requests.
    std::optional<S3::ObjectHeaders> source_headers;
    /// The user metadata of the source. Unlike `object_metadata` it does not turn `CopyObject` to
    /// `MetadataDirective::REPLACE`; `object_metadata` wins if both are given.
    std::optional<ObjectAttributes> source_metadata;
    std::optional<ObjectAttributes> source_tags;
    /// Reads the tags of the source when `source_tags` is not given. Called at most once, and only if the copy
    /// reaches a request that has to restate them, so a plain `CopyObject` costs no `GetObjectTagging`.
    std::function<ObjectAttributes()> source_tags_reader;
    /// The source `ETag` to pin the copy to (sent as `x-amz-copy-source-if-match` on `CopyObject` and every
    /// `UploadPartCopy`), or empty; the caller must pin `fallback_file_reader` to the same generation.
    String source_if_match;
    /// The source version to copy on a versioned bucket, or empty for the current one; the read-and-write
    /// fallback must be opened at the same version by the caller.
    String source_version_id;
};

/// Builds the S3 upload request body for the part [offset, offset + size) of the source.
/// The part is read fully into memory up front, so the returned body has no failable inner
/// source buffer: the AWS SDK can rewind (clear(); seekg(0)) and resend the body on a retry
/// without re-reading the source. Used for both PutObject and UploadPart request bodies.
/// The memory of the part is allocated with a check of the memory limit: throws `MEMORY_LIMIT_EXCEEDED`
/// if the part does not fit in it.
/// Declared here so unit tests can drive the real request-body construction.
std::unique_ptr<StdStreamFromReadBuffer> createS3UploadBody(
    const CreateReadBuffer & create_read_buffer, size_t offset, size_t size);

/// Copies a whole file from S3 to S3. `src_size` is the size of the source object.
/// The same functionality can be done by using the function copyData() and the classes ReadBufferFromS3 and WriteBufferFromS3
/// however copyS3File() is faster and spends less network traffic and memory.
///
/// Note, that it tries to copy file using native copy (CopyObject), but if it
/// has been disabled (with settings.allow_native_copy) or request failed
/// because it is a known issue, it falls back to read-write copy
/// (copyDataToS3File()). If `fallback_file_reader` is empty, returns false instead.
///
/// read_settings - is used for throttling in case of native copy is not possible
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
    const std::optional<ObjectAttributes> & object_metadata = std::nullopt,
    const S3CopyFileSettings & copy_settings = {});

/// Copies exactly `[src_offset, src_offset + src_size)` of a LARGER source object of size `src_object_size`.
///
/// Separate from copyS3File() rather than an extra offset argument, because the two cannot share a route:
/// `CopyObject` carries no byte range and would copy the entire source. A ranged copy uses multipart
/// `UploadPartCopy` (a `CopySourceRange` per part), but S3 accepts a byte-range copy source only if the source
/// object is greater than 5 MB, so a smaller source (or no multipart copy) reads the range through buffers.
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
    const std::optional<ObjectAttributes> & object_metadata = std::nullopt);

/// Copies data from any seekable source to S3.
/// The same functionality can be done by using the function copyData() and the class WriteBufferFromS3
/// however copyDataToS3File() is faster and spends less memory.
/// The callback `create_read_buffer` can be called from multiple threads in parallel, so that should be thread-safe.
/// The parameters `offset` and `size` specify a part in the source to copy.
void copyDataToS3File(
    const CreateReadBuffer & create_read_buffer,
    size_t offset,
    size_t size,
    const std::shared_ptr<const S3::Client> & dest_s3_client,
    const String & dest_bucket,
    const String & dest_key,
    const S3::S3RequestSettings & settings,
    BlobStorageLogWriterPtr blob_storage_log,
    ThreadPoolCallbackRunnerUnsafe<void> schedule,
    const std::optional<ObjectAttributes> & object_metadata = std::nullopt,
    const S3CopyFileSettings & copy_settings = {});
}

#endif
