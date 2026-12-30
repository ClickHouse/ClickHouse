#include <optional>
#include <IO/S3/getObjectInfo.h>
#include <IO/Expect404ResponseScope.h>
#include <Common/StringUtils.h>

#if USE_AWS_S3

#include <aws/core/http/HttpResponse.h>
#include <charconv>

namespace ProfileEvents
{
    extern const Event S3GetObjectTagging;
    extern const Event S3HeadObject;
    extern const Event DiskS3GetObjectTagging;
    extern const Event DiskS3HeadObject;
}


namespace DB::S3
{

namespace
{
    Aws::S3::Model::HeadObjectOutcome headObject(
        const S3::Client & client,
        const String & bucket,
        const String & key,
        const String & version_id,
        Aws::Http::HeadersReceivedEventHandler on_headers = {})
    {
        ProfileEvents::increment(ProfileEvents::S3HeadObject);
        if (client.isClientForDisk())
            ProfileEvents::increment(ProfileEvents::DiskS3HeadObject);

        S3::HeadObjectRequest req;
        req.SetBucket(bucket);
        req.SetKey(key);
        if (on_headers)
            req.SetHeadersReceivedEventHandler(std::move(on_headers));

        if (!version_id.empty())
            req.SetVersionId(version_id);

        return client.HeadObject(req);
    }

    Aws::S3::Model::GetObjectTaggingOutcome getObjectTagging(
        const S3::Client & client,
        std::string_view bucket,
        std::string_view key,
        const String & version_id)
    {
        ProfileEvents::increment(ProfileEvents::S3GetObjectTagging);
        if (client.isClientForDisk())
            ProfileEvents::increment(ProfileEvents::DiskS3GetObjectTagging);

        S3::GetObjectTaggingRequest req;
        req.SetBucket(bucket);
        req.SetKey(key);
        if (!version_id.empty())
            req.SetVersionId(version_id);

        return client.GetObjectTagging(req);
    }

    /// Performs a request to get the size and last modification time of an object.
    std::pair<std::optional<ObjectInfo>, Aws::S3::S3Error> tryGetObjectInfo(
        const S3::Client & client,
        const String & bucket,
        const String & key,
        const String & version_id,
        bool with_metadata,
        bool with_tags)
    {
        auto outcome = headObject(client, bucket, key, version_id);
        if (!outcome.IsSuccess())
            return {std::nullopt, outcome.GetError()};

        const auto & result = outcome.GetResult();
        ObjectInfo object_info;
        object_info.size = static_cast<size_t>(result.GetContentLength());
        object_info.is_size_known = result.ContentLengthHasBeenSet();
        /// GCS decompressive transcoding, see `isDecompressiveTranscodingResponse`. `PocoHTTPClient` detects it
        /// from the response headers and marks the response in its user-defined metadata (dropping the same key
        /// if it comes from the server). A transcoded response never has `Content-Length`.
        const Aws::String transcoding_key(DECOMPRESSIVE_TRANSCODING_METADATA_KEY);
        object_info.is_server_side_decompressed = !object_info.is_size_known && result.GetMetadata().contains(transcoding_key);
        object_info.last_modification_time = result.GetLastModified().Seconds();
        object_info.etag = result.GetETag();

        if (with_metadata)
        {
            object_info.metadata = objectAttributesFromAwsMap(result.GetMetadata());
            /// The marker is not a part of the metadata of the object.
            object_info.metadata.erase(String(DECOMPRESSIVE_TRANSCODING_METADATA_KEY));
        }

        if (with_tags && result.GetTagCount() > 0)
            object_info.tags = getObjectTags(client, bucket, key, version_id);

        return {object_info, {}};
    }
}

bool isNotFoundError(Aws::S3::S3Errors error)
{
    return error == Aws::S3::S3Errors::RESOURCE_NOT_FOUND || error == Aws::S3::S3Errors::NO_SUCH_KEY
        || error == Aws::S3::S3Errors::NO_SUCH_BUCKET;
}

bool isAuthenticationError(Aws::S3::S3Errors error)
{
    return error == Aws::S3::S3Errors::ACCESS_DENIED
        || error == Aws::S3::S3Errors::INVALID_ACCESS_KEY_ID
        || error == Aws::S3::S3Errors::INVALID_SIGNATURE;
}

static std::string_view getMessageWithoutTrailingPeriod(const Aws::S3::S3Error & error)
{
    std::string_view message = error.GetMessage();
    trimRight(message, '.');
    return message;
}

static String getAuthenticationErrorHint(const Aws::S3::S3Error & error)
{
    if (!isAuthenticationError(error.GetErrorType()))
        return "";
    /// The SDK leaves the exception name empty when it guessed the error from the status code alone (no response body).
    if (error.GetExceptionName().empty())
        return " S3 did not say why. The credentials or permissions may be wrong, or, for a requester-pays bucket,"
               " the `x-amz-request-payer: requester` header may be missing.";
    return " Please check your AWS credentials and permissions.";
}

ObjectAttributes getObjectTags(
    const S3::Client & client,
    std::string_view bucket,
    std::string_view key,
    const String & version_id)
{
    ObjectAttributes tags;
    auto tag_outcome = getObjectTagging(client, bucket, key, version_id);
    if (!tag_outcome.IsSuccess())
    {
        const auto & error = tag_outcome.GetError();
        throw S3Exception(
            error.GetErrorType(),
            "Failed to get object tags of key {} in bucket {}: {}. HTTP response code: {}, error type: {}.{}",
            key,
            bucket,
            getMessageWithoutTrailingPeriod(error),
            error.GetResponseCode(),
            error.GetErrorType(),
            getAuthenticationErrorHint(error));
    }

    for (const auto & tag : tag_outcome.GetResult().GetTagSet())
        tags[String(tag.GetKey())] = tag.GetValue();

    return tags;
}

[[noreturn]] static void throwGetObjectInfoError(const Aws::S3::S3Error & error, const String & bucket, const String & key)
{
    throw S3Exception(
        error.GetErrorType(),
        "Failed to get object info for key {} in bucket {}: {}. HTTP response code: {}, error type: {}.{}",
        key,
        bucket,
        getMessageWithoutTrailingPeriod(error),
        error.GetResponseCode(),
        error.GetErrorType(),
        getAuthenticationErrorHint(error));
}

ObjectInfo getObjectInfoIfExists(
    const S3::Client & client,
    const String & bucket,
    const String & key,
    const String & version_id,
    bool with_metadata,
    bool with_tags)
{
    Expect404ResponseScope scope; // 404 is not an error

    auto [object_info, error] = tryGetObjectInfo(client, bucket, key, version_id, with_metadata, with_tags);
    if (object_info)
        return *object_info;

    if (isNotFoundError(error.GetErrorType()))
        return {};

    throwGetObjectInfoError(error, bucket, key);
}

ObjectInfo getObjectInfo(
    const S3::Client & client,
    const String & bucket,
    const String & key,
    const String & version_id,
    bool with_metadata,
    bool with_tags)
{
    Expect404ResponseScope scope; // 404 is not an error

    auto [object_info, error] = tryGetObjectInfo(client, bucket, key, version_id, with_metadata, with_tags);

    if (object_info)
        return *object_info;

    throwGetObjectInfoError(error, bucket, key);
}

std::optional<Int64> getGCSObjectGeneration(
    const S3::Client & client, const String & bucket, const String & key, size_t expected_size)
{
    /// `HeadObjectResult` discards `x-goog-generation`. Read the actual response header, never
    /// user-defined object metadata, and discard any value from an earlier attempt on retry.
    std::optional<Int64> generation;
    auto outcome = headObject(client, bucket, key, {}, [&](const Aws::Http::HttpRequest *, Aws::Http::HttpResponse * response)
    {
        generation.reset();
        if (!response->HasHeader("x-goog-generation"))
            return;

        const auto & value = response->GetHeader("x-goog-generation");
        const auto * end = value.data() + value.size();
        Int64 parsed = 0;
        const auto [ptr, ec] = std::from_chars(value.data(), end, parsed);
        if (ec == std::errc{} && ptr == end && parsed > 0)
            generation = parsed;
    });
    if (!outcome.IsSuccess())
        throwGetObjectInfoError(outcome.GetError(), bucket, key);

    const auto & result = outcome.GetResult();
    if (!result.ContentLengthHasBeenSet() || static_cast<size_t>(result.GetContentLength()) != expected_size)
        return std::nullopt;
    return generation;
}

size_t getObjectSize(
    const S3::Client & client,
    const String & bucket,
    const String & key,
    const String & version_id)
{
    return getObjectInfo(client, bucket, key, version_id, /*with_metadata=*/ false, /*with_tags=*/ false).size;
}

bool objectExists(
    const S3::Client & client,
    const String & bucket,
    const String & key,
    const String & version_id)
{
    Expect404ResponseScope scope; // 404 is not an error

    auto [object_info, error] = tryGetObjectInfo(client, bucket, key, version_id, {}, {});

    if (object_info)
        return true;

    if (isNotFoundError(error.GetErrorType()))
        return false;

    throw S3Exception(error.GetErrorType(),
        "Failed to check existence of key {} in bucket {}: {}. HTTP response code: {}, error type: {}.{}",
        key, bucket, getMessageWithoutTrailingPeriod(error), error.GetResponseCode(),
        error.GetErrorType(), getAuthenticationErrorHint(error));
}

void checkObjectExists(
    const S3::Client & client,
    const String & bucket,
    const String & key,
    const String & version_id,
    std::string_view description)
{
    auto [object_info, error] = tryGetObjectInfo(client, bucket, key, version_id, {}, {});
    if (object_info)
        return;
    throw S3Exception(error.GetErrorType(), "{}Object {} in bucket {} suddenly disappeared: {}",
                        (description.empty() ? "" : (String(description) + ": ")), key, bucket, error.GetMessage());
}
}

#endif
