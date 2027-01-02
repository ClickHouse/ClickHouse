#include <optional>
#include <IO/S3/getObjectInfo.h>
#include <IO/Expect404ResponseScope.h>
#include <Common/StringUtils.h>

#if USE_AWS_S3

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
    Outcome<HeadObjectResult> headObject(
        const S3::Client & client,
        const String & bucket,
        const String & key,
        const String & version_id)
    {
        ProfileEvents::increment(ProfileEvents::S3HeadObject);
        if (client.isClientForDisk())
            ProfileEvents::increment(ProfileEvents::DiskS3HeadObject);

        S3::HeadObjectRequest req;
        req.bucket = bucket;
        req.key = key;
        req.version_id = version_id;

        return client.headObject(req);
    }

    Outcome<GetObjectTaggingResult> getObjectTagging(
        const S3::Client & client,
        std::string_view bucket,
        std::string_view key,
        const String & version_id)
    {
        ProfileEvents::increment(ProfileEvents::S3GetObjectTagging);
        if (client.isClientForDisk())
            ProfileEvents::increment(ProfileEvents::DiskS3GetObjectTagging);

        S3::GetObjectTaggingRequest req;
        req.bucket = bucket;
        req.key = key;
        req.version_id = version_id;

        return client.getObjectTagging(req);
    }

    /// Performs a request to get the size and last modification time of an object.
    std::pair<std::optional<ObjectInfo>, S3::Error> tryGetObjectInfo(
        const S3::Client & client,
        const String & bucket,
        const String & key,
        const String & version_id,
        bool with_metadata,
        bool with_tags)
    {
        auto outcome = headObject(client, bucket, key, version_id);
        if (!outcome)
            return {std::nullopt, std::move(outcome.error())};

        const auto & result = *outcome;
        ObjectInfo object_info;
        object_info.size = result.content_length;
        object_info.is_size_known = result.has_content_length;
        object_info.is_server_side_decompressed = result.is_server_side_decompressed;
        object_info.last_modification_time = std::chrono::system_clock::to_time_t(result.last_modified);
        object_info.etag = result.etag;

        if (with_metadata)
            object_info.metadata = result.metadata;

        if (with_tags && result.tag_count > 0)
            object_info.tags = getObjectTags(client, bucket, key, version_id);

        return {object_info, {}};
    }
}

bool isNotFoundError(S3::ErrorType error)
{
    return error == S3::ErrorType::RESOURCE_NOT_FOUND || error == S3::ErrorType::NO_SUCH_KEY
        || error == S3::ErrorType::NO_SUCH_BUCKET;
}

bool isAuthenticationError(S3::ErrorType error)
{
    return error == S3::ErrorType::ACCESS_DENIED
        || error == S3::ErrorType::INVALID_ACCESS_KEY_ID
        || error == S3::ErrorType::INVALID_SIGNATURE;
}

static std::string_view getMessageWithoutTrailingPeriod(const S3::Error & error)
{
    std::string_view message = error.message;
    trimRight(message, '.');
    return message;
}

static String getAuthenticationErrorHint(const S3::Error & error)
{
    if (!isAuthenticationError(error.type))
        return "";
    /// The error code is empty when the error was guessed from the status code alone (no response body).
    if (error.code.empty())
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
    if (!tag_outcome)
    {
        const auto & error = tag_outcome.error();
        throw S3Exception(
            error.type,
            "Failed to get object tags of key {} in bucket {}: {}. HTTP response code: {}, error type: {}.{}",
            key,
            bucket,
            getMessageWithoutTrailingPeriod(error),
            httpResponseCodeToString(error.http_status),
            error.type,
            getAuthenticationErrorHint(error));
    }

    for (const auto & tag : tag_outcome->tag_set)
        tags[tag.key] = tag.value;

    return tags;
}

[[noreturn]] static void throwGetObjectInfoError(const S3::Error & error, const String & bucket, const String & key)
{
    throw S3Exception(
        error.type,
        "Failed to get object info for key {} in bucket {}: {}. HTTP response code: {}, error type: {}.{}",
        key,
        bucket,
        getMessageWithoutTrailingPeriod(error),
        httpResponseCodeToString(error.http_status),
        error.type,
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

    if (isNotFoundError(error.type))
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
    /// Read the generation from the actual `x-goog-generation` response header, never from
    /// user-defined object metadata.
    auto outcome = headObject(client, bucket, key, {});
    if (!outcome)
        throwGetObjectInfoError(outcome.error(), bucket, key);

    if (!outcome->has_content_length || outcome->content_length != expected_size)
        return std::nullopt;
    return outcome->gcs_generation;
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

    if (isNotFoundError(error.type))
        return false;

    throw S3Exception(error.type,
        "Failed to check existence of key {} in bucket {}: {}. HTTP response code: {}, error type: {}.{}",
        key, bucket, getMessageWithoutTrailingPeriod(error), httpResponseCodeToString(error.http_status),
        error.type, getAuthenticationErrorHint(error));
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
    throw S3Exception(error.type, "{}Object {} in bucket {} suddenly disappeared: {}",
                        (description.empty() ? "" : (String(description) + ": ")), key, bucket, error.message);
}
}

#endif
