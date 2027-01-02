#include <IO/S3/Requests.h>

#if USE_AWS_S3

#include <IO/AWS/XML.h>
#include <IO/Deflate/Checksums.h>
#include <IO/ReadHelpers.h>
#include <IO/S3RequestSettings.h>
#include <IO/SeekableReadBuffer.h>

#include <Common/Base64.h>
#include <Common/Crypto/OpenSSLInitializer.h>
#include <Common/Exception.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Poco/String.h>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <string_view>

#include <fmt/format.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int INVALID_SETTING_VALUE;
    extern const int LOGICAL_ERROR;
}
}

namespace DB::S3RequestSetting
{
    extern const S3RequestSettingsString upload_checksum_algorithm;
    extern const S3RequestSettingsString delete_checksum_algorithm;
}

namespace DB::S3
{

String getStorageClassForName(const std::string & name)
{
    /// The name is sent as is, so it must not break the header line.
    if (name.find_first_of("\r\n") != std::string::npos)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting storage_class has invalid value: it contains CR or LF");
    return name;
}

std::string_view RequestChecksum::getFlexibleChecksumName(Algorithm algorithm)
{
    switch (algorithm)
    {
        case Algorithm::CRC32:
            return "CRC32";
        case Algorithm::SHA256:
            return "SHA256";
        case Algorithm::MD5:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "MD5 cannot be used as an AWS flexible checksum algorithm");
    }
    UNREACHABLE();
}

namespace
{

/// Calls `f` for every piece of the body, and leaves the body at its beginning.
template <typename F>
void forEachChunkOfBody(SeekableReadBuffer * body, F && f)
{
    if (!body)
        return;

    body->seek(0, SEEK_SET);
    while (!body->eof())
    {
        f(body->position(), body->available());
        body->position() = body->buffer().end();
    }
    body->seek(0, SEEK_SET);
}

}

String RequestChecksum::calculateFlexibleChecksum(SeekableReadBuffer * body, Algorithm algorithm)
{
    switch (algorithm)
    {
        case Algorithm::CRC32:
        {
            UInt32 crc = 0;
            forEachChunkOfBody(body, [&](const char * data, size_t size) { crc = Deflate::crc32(crc, data, size); });
            /// The checksum is sent in the network byte order.
            String bytes(4, '\0');
            bytes[0] = static_cast<char>(crc >> 24);
            bytes[1] = static_cast<char>(crc >> 16);
            bytes[2] = static_cast<char>(crc >> 8);
            bytes[3] = static_cast<char>(crc);
            return base64Encode(bytes);
        }
        case Algorithm::SHA256:
        {
            MessageDigest digest(EVP_sha256());
            forEachChunkOfBody(body, [&](const char * data, size_t size) { digest.update(data, size); });
            return base64Encode(digest.finalize());
        }
        case Algorithm::MD5:
            break;
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "MD5 cannot be used as an AWS flexible checksum algorithm");
}

String RequestChecksum::calculateContentMD5(SeekableReadBuffer * body)
{
    /// OpenSSL's MD5 is much faster than the portable `MD5Hasher`, and it is hashing every uploaded byte.
    /// The caller sends `Content-MD5` only when `OpenSSLInitializer::isMD5Available`, so it is not used under FIPS.
    MessageDigest digest(EVP_md5());
    forEachChunkOfBody(body, [&](const char * data, size_t size) { digest.update(data, size); });
    return base64Encode(digest.finalize());
}

RequestChecksum::Algorithm RequestChecksum::getUploadChecksumAlgorithm(const S3RequestSettings & request_settings, bool is_s3express_bucket)
{
    /// An explicit setting always wins.
    const auto & name = request_settings[DB::S3RequestSetting::upload_checksum_algorithm].value;
    if (!name.empty())
    {
        const auto algorithm = tryParse(name);
        if (!algorithm)
            throw Exception(
                ErrorCodes::INVALID_SETTING_VALUE,
                "Setting upload_checksum_algorithm has invalid value {} which only supports {}",
                name, supportedAlgorithms());

        /// `MD5` selects the `Content-MD5` header, which `S3Express` and FIPS reject.
        if (*algorithm == RequestChecksum::Algorithm::MD5)
        {
            if (is_s3express_bucket)
                throw Exception(
                    ErrorCodes::INVALID_SETTING_VALUE,
                    "Setting upload_checksum_algorithm cannot be MD5 for S3Express buckets, "
                    "which require a flexible checksum; use CRC32 or SHA256");
            if (!OpenSSLInitializer::instance().isMD5Available())
                throw Exception(
                    ErrorCodes::INVALID_SETTING_VALUE,
                    "Setting upload_checksum_algorithm cannot be MD5 because the MD5 digest is not available (FIPS mode?); "
                    "use CRC32 or SHA256");
        }
        return *algorithm;
    }

    /// No explicit choice: pick a default for the environment.
    if (is_s3express_bucket)
        return RequestChecksum::Algorithm::CRC32; /// flexible checksum is mandatory, `Content-MD5` not accepted

    /// Default to the `Content-MD5` header. Under FIPS it is not sent, leaving the upload with no
    /// checksum header - the pre-flexible-checksum behavior, which is kept as the default because support for
    /// `x-amz-checksum-*` outside AWS is inconsistent. Set the setting explicitly to attach one.
    return RequestChecksum::Algorithm::MD5;
}

bool RequestChecksum::hasExplicitDeleteChecksumAlgorithm(const S3RequestSettings & request_settings)
{
    return !request_settings[DB::S3RequestSetting::delete_checksum_algorithm].value.empty();
}

RequestChecksum::Algorithm RequestChecksum::getDeleteChecksumAlgorithm(
    const S3RequestSettings & request_settings, bool is_s3express_bucket, bool md5_rejected_by_server)
{
    const auto md5_available = OpenSSLInitializer::instance().isMD5Available();

    const auto & name = request_settings[DB::S3RequestSetting::delete_checksum_algorithm].value;
    if (!name.empty())
    {
        const auto algorithm = tryParse(name);
        if (!algorithm)
            throw Exception(
                ErrorCodes::INVALID_SETTING_VALUE,
                "Setting delete_checksum_algorithm has invalid value {} which only supports {}",
                name, supportedAlgorithms());

        if (*algorithm == Algorithm::MD5)
        {
            if (is_s3express_bucket)
                throw Exception(
                    ErrorCodes::INVALID_SETTING_VALUE,
                    "Setting delete_checksum_algorithm cannot be MD5 for S3Express buckets, "
                    "which require a flexible checksum; use CRC32 or SHA256");
            if (!md5_available)
                throw Exception(
                    ErrorCodes::INVALID_SETTING_VALUE,
                    "Setting delete_checksum_algorithm cannot be MD5 because the MD5 digest is not available (FIPS mode?); "
                    "use CRC32 or SHA256");
        }
        return *algorithm;
    }

    if (is_s3express_bucket)
        return Algorithm::CRC32; /// flexible checksum is mandatory, `Content-MD5` not accepted

    /// Most servers reject `DeleteObjects` without a digest. If the `MD5` digest is unavailable in the crypto library
    /// (e.g. FIPS mode), the `Content-MD5` header is not sent, so use a flexible checksum instead.
    if (!md5_available || md5_rejected_by_server)
        return Algorithm::SHA256;

    return Algorithm::MD5;
}

namespace
{

/// Translated in both directions; a name added here is renamed going out and recognised coming back.
constexpr std::pair<std::string_view, std::string_view> GCS_TRANSLATED_HEADERS[] = {
    {"x-amz-copy-source", "x-goog-copy-source"},
    {"x-amz-metadata-directive", "x-goog-metadata-directive"},
    {"x-amz-acl", "x-goog-acl"},
    /// Only the name is translated: S3 and GCS share no class name but STANDARD, so an S3 class
    /// reaches GCS as 400 InvalidStorageClass.
    {"x-amz-storage-class", "x-goog-storage-class"},
};

/// Object metadata is a family rather than one name, so it is matched by prefix.
constexpr std::string_view AMZ_META_PREFIX = "x-amz-meta-";
constexpr std::string_view GCS_META_PREFIX = "x-goog-meta-";

/// No GCS counterpart, and some GCS requests reject them. `amz-sdk-invocation-id` and
/// `amz-sdk-request` carry no `x-amz-` prefix, so they survive.
constexpr std::string_view GCS_DROPPED_HEADERS[] = {
    "x-amz-api-version",
};

}

std::optional<std::string> translateHeaderNameFromGCS(const std::string & name)
{
    for (const auto & [amz_header, gcs_header] : GCS_TRANSLATED_HEADERS)
        if (equalsCaseInsensitive(name, gcs_header))
            return std::string(amz_header);

    /// Lower-case the whole name: the part after the prefix becomes a key in a case-sensitive map.
    if (name.size() > GCS_META_PREFIX.size()
        && equalsCaseInsensitive(std::string_view(name).substr(0, GCS_META_PREFIX.size()), GCS_META_PREFIX))
    {
        auto suffix = name.substr(GCS_META_PREFIX.size());
        std::transform(suffix.begin(), suffix.end(), suffix.begin(), [](unsigned char c) { return std::tolower(c); });
        return std::string(AMZ_META_PREFIX) + suffix;
    }

    return {};
}

bool isDecompressiveTranscodingResponse(
    const std::optional<std::string> & stored_content_encoding, bool has_content_encoding, bool has_content_length)
{
    return stored_content_encoding
        && !stored_content_encoding->empty()
        && !equalsCaseInsensitive(*stored_content_encoding, "identity")
        && !has_content_encoding
        && !has_content_length;
}

void translateHeadersToGCS(AWS::HTTPRequest & request)
{
    request.headers = translateHeadersToGCS(std::move(request.headers));
}

AWS::HTTPHeaders translateHeadersToGCS(AWS::HTTPHeaders headers)
{
    /// GCS supports same headers as S3 but with a prefix x-goog instead of x-amz
    /// we have to replace all the prefixes client set internally
    const auto replace_with_gcs_header = [&](std::string_view amz_header, std::string_view gcs_header)
    {
        if (const auto it = headers.find(amz_header); it != headers.end())
        {
            auto header_value = std::move(it->second);
            headers.erase(it);
            headers.emplace(std::string(gcs_header), std::move(header_value));
        }
    };

    for (const auto & [amz_header, gcs_header] : GCS_TRANSLATED_HEADERS)
        replace_with_gcs_header(amz_header, gcs_header);

    for (const auto & dropped_header : GCS_DROPPED_HEADERS)
        if (const auto it = headers.find(dropped_header); it != headers.end())
            headers.erase(it);

    if (const auto it = headers.find("if-none-match"); it != headers.end() && it->second == "*")
        headers.emplace("x-goog-if-generation-match", "0");

    /// replace all x-amz-meta- headers
    VectorWithMemoryTracking<std::pair<String, String>> new_meta_headers;
    for (auto it = headers.begin(); it != headers.end();)
    {
        if (it->first.starts_with(AMZ_META_PREFIX))
        {
            auto value = std::move(it->second);
            auto header = String(GCS_META_PREFIX) + it->first.substr(AMZ_META_PREFIX.size());
            new_meta_headers.emplace_back(std::pair{std::move(header), std::move(value)});
            it = headers.erase(it);
        }
        else
            ++it;
    }

    for (auto & [header, value] : new_meta_headers)
        headers.emplace(std::move(header), std::move(value));

    return headers;
}

namespace
{

constexpr std::string_view XML_NAMESPACE = "http://s3.amazonaws.com/doc/2006-03-01/";

void addQuery(AWS::HTTPRequest & http_request, const char * name, const String & value)
{
    if (!value.empty())
        http_request.query[name] = value;
}

/// The source of a copy, `bucket/key`, is the path of a URL, so it is percent-encoded, with its slashes kept.
/// The empty segments are dropped, as in the path of a request (see `Client::prepareHTTPRequest`): the object `a//b`
/// is written as `a/b`, so it is copied from there. This is what the AWS SDK did. A slash at the beginning and at the end is kept.
String encodeCopySource(std::string_view copy_source)
{
    String res;
    if (copy_source.starts_with('/'))
        res += '/';
    bool first = true;
    for (std::string_view rest = copy_source; !rest.empty();)
    {
        size_t slash = rest.find('/');
        std::string_view segment = rest.substr(0, slash);
        if (!segment.empty())
        {
            if (!first)
                res += '/';
            res += AWS::encodeURIComponent(segment);
            first = false;
        }
        if (slash == std::string_view::npos)
            break;
        rest.remove_prefix(slash + 1);
    }
    if (copy_source.ends_with('/') && !res.ends_with('/'))
        res += '/';
    return res;
}

void addHeader(AWS::HTTPRequest & http_request, const char * name, const String & value)
{
    if (!value.empty())
        http_request.headers[name] = value;
}

void addMetadata(AWS::HTTPRequest & http_request, const Metadata & metadata)
{
    for (const auto & [name, value] : metadata)
        http_request.headers[String(AMZ_META_PREFIX) + Poco::toLower(name)] = value;
}

void setXMLBody(AWS::HTTPRequest & http_request, String body)
{
    http_request.setBody(std::move(body));
    http_request.headers["content-type"] = "application/xml";
}

String openRootElement(std::string_view name)
{
    String res = "<?xml version=\"1.0\"?>\n<";
    res += name;
    res += " xmlns=\"";
    res += XML_NAMESPACE;
    res += "\">";
    return res;
}

/// The error of a response that has a successful status but not the document that is expected of it.
Error makeUnexpectedDocumentError(const AWS::HTTPResponse & response, String message)
{
    Error error(ErrorType::UNKNOWN, "Unexpected Document", std::move(message), false);
    error.http_status = response.status;
    error.headers = response.headers;
    error.remote_address = response.remote_address;
    return error;
}

/// The error of a response with a successful status whose document is `<Error>`, as S3 can answer to some requests.
Error makeErrorFromErrorDocument(const AWS::HTTPResponse & response, const AWS::XML::Node * root)
{
    Error error = AWS::makeErrorFromName(
        String(trimWhitespace(AWS::XML::getChildText(root, "Code"))), String(trimWhitespace(AWS::XML::getChildText(root, "Message"))));
    error.http_status = response.status;
    error.headers = response.headers;
    error.remote_address = response.remote_address;
    error.request_id = AWS::XML::getChildText(root, "RequestId");
    return error;
}

/// The document of the body of a successful response. `document` stays nullptr if the body is empty:
/// a request whose result is a document can still be answered without one.
/// S3 can answer with a successful status and a top-level `<Error>` (for example, `CompleteMultipartUpload` and `CopyObject`
/// that fail after the status is sent): it is an error, not a result without the expected fields.
/// For `CompleteMultipartUpload`, `CopyObject` and `UploadPartCopy` `PocoHTTPClient` already turns such a response into a 500
/// inside the loop of the attempts, so they are retried. For the other operations it is caught only here, and the request fails
/// without a retry. The ClickHouse fork of the AWS SDK did not check them at all and returned a result with empty fields.
std::optional<Error> readXMLBody(AWS::HTTPResponse & response, AWS::XML::DocumentPtr & document)
{
    String body = response.readBody();
    if (body.empty())
        return {};

    document = AWS::XML::tryParse(body);
    if (!document)
    {
        Error error(ErrorType::UNKNOWN, "Xml Parse Error", "Cannot parse the response as an XML document", false);
        error.http_status = response.status;
        error.headers = response.headers;
        error.remote_address = response.remote_address;
        return error;
    }

    const auto * root = AWS::XML::getRoot(document);
    if (root && AWS::XML::getName(root) == "Error")
        return makeErrorFromErrorDocument(response, root);
    return {};
}

/// The root of a document that must be there and must have this name: a response without it is not a valid result.
/// For example, an empty listing is still a `ListBucketResult`, and a listing without one must not look like the end of the list.
std::optional<Error> checkRoot(const AWS::HTTPResponse & response, const AWS::XML::DocumentPtr & document, std::string_view name)
{
    const auto * root = AWS::XML::getRoot(document);
    if (!root)
        return makeUnexpectedDocumentError(response, fmt::format("The response has no document, but `{}` is expected", name));

    /// A top-level `<Error>` is already rejected by `readXMLBody`.
    const String root_name = AWS::XML::getName(root);
    if (root_name != name)
        return makeUnexpectedDocumentError(response, fmt::format("The response has the document `{}`, but `{}` is expected", root_name, name));
    return {};
}

size_t parseSize(const String & text)
{
    /// XML text may be surrounded by whitespace, which the AWS SDK used to ignore.
    const std::string_view trimmed = trimWhitespace(text);
    UInt64 res = 0;
    if (!trimmed.empty() && !tryParse(res, trimmed))
        return 0;
    return res;
}

/// The XML Schema `boolean` type: `true` or `1` (the AWS SDK also ignored the case and surrounding whitespace).
bool parseBool(const String & text)
{
    const std::string_view trimmed = trimWhitespace(text);
    return trimmed == "1" || Poco::icompare(String(trimmed), "true") == 0;
}

AWS::TimePoint parseTime(const String & text)
{
    /// The AWS SDK trimmed the text of a timestamp too, e.g. a `LastModified` of a listing on separate lines.
    return AWS::tryParseDateTime(trimWhitespace(text)).value_or(AWS::TimePoint{});
}

Object parseObject(const AWS::XML::Node * node)
{
    Object object;
    object.key = AWS::XML::getChildText(node, "Key");
    object.size = parseSize(AWS::XML::getChildText(node, "Size"));
    object.last_modified = parseTime(AWS::XML::getChildText(node, "LastModified"));
    object.etag = AWS::XML::getChildText(node, "ETag");
    object.storage_class = AWS::XML::getChildText(node, "StorageClass");
    return object;
}

template <typename Result>
void parseListing(const AWS::XML::Node * root, Result & result)
{
    result.is_truncated = parseBool(AWS::XML::getChildText(root, "IsTruncated"));

    auto contents = AWS::XML::getChildren(root, "Contents");
    result.contents.reserve(contents.size());
    for (const auto * node : contents)
        result.contents.push_back(parseObject(node));

    for (const auto * node : AWS::XML::getChildren(root, "CommonPrefixes"))
        result.common_prefixes.push_back(AWS::XML::getChildText(node, "Prefix"));
}

size_t getAttemptFromInfo(const String & request_info)
{
    static constexpr std::string_view key = "attempt=";

    auto key_begin = request_info.find(key, 0);
    if (key_begin == String::npos)
        return 1;

    auto val_begin = key_begin + key.size();
    auto val_end = request_info.find(';', val_begin);
    if (val_end == String::npos)
        val_end = request_info.size();

    if (val_begin == val_end)
        return 1;

    UInt64 value = 0;
    if (!tryParse(value, request_info.substr(val_begin, val_end - val_begin)))
        return 1;
    return value;
}

const String & getOrEmpty(const AWS::HTTPHeaders & map, std::string_view key)
{
    static const String empty;
    auto it = map.find(key);
    if (it == map.end())
        return empty;
    return it->second;
}

/// The headers that tell S3 the flexible checksum of the body. The value is calculated later,
/// when the request is sent, unless the request has it already.
void addFlexibleChecksumHeaders(AWS::HTTPRequest & http_request, const Request & request, const String & checksum_crc32, const String & checksum_sha256)
{
    if (!request.hasFlexibleChecksum())
        return;

    http_request.headers["x-amz-sdk-checksum-algorithm"] = String(RequestChecksum::getFlexibleChecksumName(request.getUploadChecksumAlgorithm()));
    addHeader(http_request, "x-amz-checksum-crc32", checksum_crc32);
    addHeader(http_request, "x-amz-checksum-sha256", checksum_sha256);
}

}

void Request::setClickHouseAttemptNumber(size_t attempt)
{
    additional_headers["clickhouse-request"] = fmt::format("attempt={}", attempt);
}

size_t Request::getClickHouseAttemptNumber() const
{
    return getAttemptFromInfo(getOrEmpty(additional_headers, "clickhouse-request"));
}

size_t getClickHouseAttemptNumber(const AWS::HTTPRequest & request)
{
    return getAttemptFromInfo(getOrEmpty(request.headers, "clickhouse-request"));
}

size_t getSDKAttemptNumber(const AWS::HTTPRequest & request)
{
    return getAttemptFromInfo(getOrEmpty(request.headers, "amz-sdk-request"));
}

void ObjectHeaders::parse(const AWS::HTTPHeaders & headers)
{
    content_length = parseSize(getOrEmpty(headers, "content-length"));
    has_content_length = headers.contains("content-length");
    tag_count = parseSize(getOrEmpty(headers, "x-amz-tagging-count"));
    etag = getOrEmpty(headers, "etag");
    last_modified = parseTime(getOrEmpty(headers, "last-modified"));
    version_id = getOrEmpty(headers, "x-amz-version-id");
    content_type = getOrEmpty(headers, "content-type");
    storage_class = getOrEmpty(headers, "x-amz-storage-class");

    for (auto it = headers.lower_bound(AMZ_META_PREFIX); it != headers.end() && it->first.starts_with(AMZ_META_PREFIX); ++it)
        metadata[it->first.substr(AMZ_META_PREFIX.size())] = it->second;
}

void ServerSideEncryptionFields::addHeaders(AWS::HTTPHeaders & headers) const
{
    if (!server_side_encryption.empty())
        headers["x-amz-server-side-encryption"] = server_side_encryption;
    if (!sse_kms_key_id.empty())
        headers["x-amz-server-side-encryption-aws-kms-key-id"] = sse_kms_key_id;
    if (!sse_kms_encryption_context.empty())
        headers["x-amz-server-side-encryption-context"] = sse_kms_encryption_context;
    if (bucket_key_enabled)
        headers["x-amz-server-side-encryption-bucket-key-enabled"] = *bucket_key_enabled ? "true" : "false";
}

void HeadObjectRequest::setAdditionalHeader(const String & header_name, const String & value)
{
    // S3's HeadObject doesn't support `x-amz-server-side-encryption` headers so we skip adding them
    // Docs: https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html
    if (header_name != "x-amz-server-side-encryption")
        Request::setAdditionalHeader(header_name, value);
}

void HeadObjectRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Head;
    addQuery(http_request, "versionId", version_id);
    addHeader(http_request, "if-match", if_match);
    addHeader(http_request, "if-none-match", if_none_match);
    addHeader(http_request, "range", range);
}

Outcome<HeadObjectResult> HeadObjectResult::parse(AWS::HTTPResponse & response)
{
    HeadObjectResult result;
    result.ObjectHeaders::parse(response.headers);
    const auto stored_content_encoding = response.headers.find("x-goog-stored-content-encoding");
    result.is_server_side_decompressed = isDecompressiveTranscodingResponse(
        stored_content_encoding != response.headers.end() ? std::make_optional(stored_content_encoding->second) : std::nullopt,
        response.headers.contains("content-encoding"),
        result.has_content_length);
    if (const auto generation = response.headers.find("x-goog-generation"); generation != response.headers.end())
    {
        const auto & value = generation->second;
        const auto * end = value.data() + value.size();
        Int64 parsed = 0;
        const auto [ptr, ec] = std::from_chars(value.data(), end, parsed);
        if (ec == std::errc{} && ptr == end && parsed > 0)
            result.gcs_generation = parsed;
    }
    return result;
}

void GetObjectRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Get;
    addQuery(http_request, "versionId", version_id);
    addHeader(http_request, "if-match", if_match);
    addHeader(http_request, "if-none-match", if_none_match);
    addHeader(http_request, "range", range);
}

Outcome<GetObjectResult> GetObjectResult::parse(AWS::HTTPResponse & response)
{
    GetObjectResult result;
    result.ObjectHeaders::parse(response.headers);
    result.content_range = response.getHeader("content-range");
    result.body = std::move(response.body);
    return result;
}

void ListObjectsV2Request::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Get;
    http_request.query["list-type"] = "2";
    addQuery(http_request, "prefix", prefix);
    addQuery(http_request, "delimiter", delimiter);
    addQuery(http_request, "start-after", start_after);
    addQuery(http_request, "continuation-token", continuation_token);
    if (max_keys > 0)
        http_request.query["max-keys"] = std::to_string(max_keys);
}

Outcome<ListObjectsV2Result> ListObjectsV2Result::parse(AWS::HTTPResponse & response)
{
    AWS::XML::DocumentPtr document;
    if (auto error = readXMLBody(response, document))
        return std::unexpected(std::move(*error));
    if (auto error = checkRoot(response, document, "ListBucketResult"))
        return std::unexpected(std::move(*error));

    ListObjectsV2Result result;
    const auto * root = AWS::XML::getRoot(document);
    parseListing(root, result);
    result.next_continuation_token = AWS::XML::getChildText(root, "NextContinuationToken");
    result.key_count = static_cast<int>(parseSize(AWS::XML::getChildText(root, "KeyCount")));
    return result;
}

void ListObjectsRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Get;
    addQuery(http_request, "prefix", prefix);
    addQuery(http_request, "delimiter", delimiter);
    addQuery(http_request, "marker", marker);
    if (max_keys > 0)
        http_request.query["max-keys"] = std::to_string(max_keys);
}

Outcome<ListObjectsResult> ListObjectsResult::parse(AWS::HTTPResponse & response)
{
    AWS::XML::DocumentPtr document;
    if (auto error = readXMLBody(response, document))
        return std::unexpected(std::move(*error));
    if (auto error = checkRoot(response, document, "ListBucketResult"))
        return std::unexpected(std::move(*error));

    ListObjectsResult result;
    const auto * root = AWS::XML::getRoot(document);
    parseListing(root, result);
    result.next_marker = AWS::XML::getChildText(root, "NextMarker");
    return result;
}

void GetObjectTaggingRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Get;
    http_request.query["tagging"] = std::nullopt;
    addQuery(http_request, "versionId", version_id);
}

Outcome<GetObjectTaggingResult> GetObjectTaggingResult::parse(AWS::HTTPResponse & response)
{
    AWS::XML::DocumentPtr document;
    if (auto error = readXMLBody(response, document))
        return std::unexpected(std::move(*error));

    GetObjectTaggingResult result;
    const auto * tag_set = AWS::XML::getChild(AWS::XML::getRoot(document), "TagSet");
    for (const auto * node : AWS::XML::getChildren(tag_set, "Tag"))
        result.tag_set.push_back(Tag{AWS::XML::getChildText(node, "Key"), AWS::XML::getChildText(node, "Value")});
    return result;
}

void PutObjectTaggingRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Put;
    http_request.query["tagging"] = std::nullopt;
    addQuery(http_request, "versionId", version_id);

    String body = openRootElement("Tagging");
    body += "<TagSet>";
    for (const auto & tag : tag_set)
    {
        body += "<Tag>";
        AWS::XML::appendElement(body, "Key", tag.key);
        AWS::XML::appendElement(body, "Value", tag.value);
        body += "</Tag>";
    }
    body += "</TagSet></Tagging>";
    setXMLBody(http_request, std::move(body));
    addFlexibleChecksumHeaders(http_request, *this, {}, {});
}

void PutObjectRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Put;
    http_request.body = body;
    http_request.body_size = content_length;
    http_request.headers["content-type"] = content_type.empty() ? DEFAULT_CONTENT_TYPE_OF_DATA : content_type;
    addMetadata(http_request, metadata);
    addHeader(http_request, "x-amz-storage-class", storage_class);
    addHeader(http_request, "if-match", if_match);
    addHeader(http_request, "if-none-match", if_none_match);
    ServerSideEncryptionFields::addHeaders(http_request.headers);
    addFlexibleChecksumHeaders(http_request, *this, checksum_crc32, checksum_sha256);
}

Outcome<PutObjectResult> PutObjectResult::parse(AWS::HTTPResponse & response)
{
    PutObjectResult result;
    result.etag = response.getHeader("etag");
    result.version_id = response.getHeader("x-amz-version-id");
    return result;
}

void CreateMultipartUploadRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Post;
    http_request.query["uploads"] = std::nullopt;
    addHeader(http_request, "content-type", content_type);
    addMetadata(http_request, metadata);
    addHeader(http_request, "x-amz-storage-class", storage_class);
    ServerSideEncryptionFields::addHeaders(http_request.headers);
    /// Tells S3 the checksum that the parts of the upload are going to have.
    if (hasFlexibleChecksum())
        http_request.headers["x-amz-checksum-algorithm"] = String(RequestChecksum::getFlexibleChecksumName(upload_checksum_algorithm));
}

Outcome<CreateMultipartUploadResult> CreateMultipartUploadResult::parse(AWS::HTTPResponse & response)
{
    AWS::XML::DocumentPtr document;
    if (auto error = readXMLBody(response, document))
        return std::unexpected(std::move(*error));

    CreateMultipartUploadResult result;
    result.upload_id = AWS::XML::getChildText(AWS::XML::getRoot(document), "UploadId");
    return result;
}

void UploadPartRequest::setAdditionalHeader(const String & header_name, const String & value)
{
    // S3's UploadPart doesn't support metadata headers so we skip adding them
    if (!header_name.starts_with("x-amz-meta-") && (header_name != "x-amz-server-side-encryption"))
        Request::setAdditionalHeader(header_name, value);
}

void UploadPartRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Put;
    http_request.query["partNumber"] = std::to_string(part_number);
    http_request.query["uploadId"] = upload_id;
    http_request.body = body;
    http_request.body_size = content_length;
    http_request.headers["content-type"] = content_type.empty() ? DEFAULT_CONTENT_TYPE_OF_DATA : content_type;
    addFlexibleChecksumHeaders(http_request, *this, checksum_crc32, checksum_sha256);
}

Outcome<UploadPartResult> UploadPartResult::parse(AWS::HTTPResponse & response)
{
    UploadPartResult result;
    result.etag = response.getHeader("etag");
    return result;
}

void UploadPartCopyRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Put;
    http_request.query["partNumber"] = std::to_string(part_number);
    http_request.query["uploadId"] = upload_id;
    addHeader(http_request, "x-amz-copy-source", encodeCopySource(copy_source));
    addHeader(http_request, "x-amz-copy-source-range", copy_source_range);
}

Outcome<UploadPartCopyResult> UploadPartCopyResult::parse(AWS::HTTPResponse & response)
{
    AWS::XML::DocumentPtr document;
    if (auto error = readXMLBody(response, document))
        return std::unexpected(std::move(*error));

    UploadPartCopyResult result;
    result.etag = AWS::XML::getChildText(AWS::XML::getRoot(document), "ETag");
    return result;
}

void CompleteMultipartUploadRequest::setAdditionalHeader(const String & header_name, const String & value)
{
    // S3's CompleteMultipartUpload doesn't support metadata headers so we skip adding them
    if (!header_name.starts_with("x-amz-meta-") && (header_name != "x-amz-server-side-encryption"))
        Request::setAdditionalHeader(header_name, value);
}

void CompleteMultipartUploadRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Post;
    http_request.query["uploadId"] = upload_id;
    addHeader(http_request, "if-match", if_match);
    addHeader(http_request, "if-none-match", if_none_match);

    String body = openRootElement("CompleteMultipartUpload");
    for (const auto & part : parts)
    {
        body += "<Part>";
        AWS::XML::appendElement(body, "ETag", part.etag);
        if (!part.checksum_crc32.empty())
            AWS::XML::appendElement(body, "ChecksumCRC32", part.checksum_crc32);
        if (!part.checksum_sha256.empty())
            AWS::XML::appendElement(body, "ChecksumSHA256", part.checksum_sha256);
        AWS::XML::appendElement(body, "PartNumber", std::to_string(part.part_number));
        body += "</Part>";
    }
    body += "</CompleteMultipartUpload>";
    setXMLBody(http_request, std::move(body));
}

Outcome<CompleteMultipartUploadResult> CompleteMultipartUploadResult::parse(AWS::HTTPResponse & response)
{
    AWS::XML::DocumentPtr document;
    if (auto error = readXMLBody(response, document))
        return std::unexpected(std::move(*error));

    CompleteMultipartUploadResult result;
    result.etag = AWS::XML::getChildText(AWS::XML::getRoot(document), "ETag");
    result.version_id = response.getHeader("x-amz-version-id");
    return result;
}

void AbortMultipartUploadRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Delete;
    http_request.query["uploadId"] = upload_id;
}

void CopyObjectRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Put;
    addHeader(http_request, "x-amz-copy-source", encodeCopySource(copy_source));
    addHeader(http_request, "x-amz-metadata-directive", metadata_directive);
    addHeader(http_request, "content-type", content_type);
    addMetadata(http_request, metadata);
    addHeader(http_request, "x-amz-storage-class", storage_class);
    ServerSideEncryptionFields::addHeaders(http_request.headers);
    /// Tells S3 the checksum to calculate for the copy.
    if (hasFlexibleChecksum())
        http_request.headers["x-amz-checksum-algorithm"] = String(RequestChecksum::getFlexibleChecksumName(upload_checksum_algorithm));
}

Outcome<CopyObjectResult> CopyObjectResult::parse(AWS::HTTPResponse & response)
{
    AWS::XML::DocumentPtr document;
    if (auto error = readXMLBody(response, document))
        return std::unexpected(std::move(*error));

    CopyObjectResult result;
    result.etag = AWS::XML::getChildText(AWS::XML::getRoot(document), "ETag");
    return result;
}

void DeleteObjectRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Delete;
    addQuery(http_request, "versionId", version_id);
}

void DeleteObjectsRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Post;
    http_request.query["delete"] = std::nullopt;

    String body = openRootElement("Delete");
    for (const auto & object : objects)
    {
        body += "<Object>";
        AWS::XML::appendElement(body, "Key", object.key);
        if (!object.version_id.empty())
            AWS::XML::appendElement(body, "VersionId", object.version_id);
        body += "</Object>";
    }
    if (quiet)
        body += "<Quiet>true</Quiet>";
    body += "</Delete>";
    setXMLBody(http_request, std::move(body));
    addFlexibleChecksumHeaders(http_request, *this, {}, {});
}

Outcome<DeleteObjectsResult> DeleteObjectsResult::parse(AWS::HTTPResponse & response)
{
    AWS::XML::DocumentPtr document;
    if (auto error = readXMLBody(response, document))
        return std::unexpected(std::move(*error));

    /// A top-level `<Error>` (for example, `MalformedXML`), when nothing is deleted, is rejected by `readXMLBody`.
    /// The errors of the objects are `<Error>` elements inside of `<DeleteResult>`.
    const auto * root = AWS::XML::getRoot(document);

    DeleteObjectsResult result;
    for (const auto * node : AWS::XML::getChildren(root, "Error"))
    {
        result.errors.push_back(DeleteError{
            .key = AWS::XML::getChildText(node, "Key"),
            .version_id = AWS::XML::getChildText(node, "VersionId"),
            .code = AWS::XML::getChildText(node, "Code"),
            .message = AWS::XML::getChildText(node, "Message")});
    }
    return result;
}

void HeadBucketRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Head;
}

Outcome<HeadBucketResult> HeadBucketResult::parse(AWS::HTTPResponse & response)
{
    HeadBucketResult result;
    result.bucket_region = response.getHeader("x-amz-bucket-region");
    return result;
}

void ComposeObjectRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Put;
    http_request.query["compose"] = std::nullopt;

    if (!component_names.empty())
    {
        String body = "<?xml version=\"1.0\"?>\n<ComposeRequest>";
        for (const auto & component_name : component_names)
        {
            body += "<Component>";
            AWS::XML::appendElement(body, "Name", component_name);
            body += "</Component>";
        }
        body += "</ComposeRequest>";
        setXMLBody(http_request, std::move(body));
    }

    addHeader(http_request, "content-type", content_type);
}

void CreateSessionRequest::toHTTPRequest(AWS::HTTPRequest & http_request) const
{
    http_request.method = AWS::HTTPMethod::Get;
    http_request.query["session"] = std::nullopt;
    /// `x-amz-create-session-mode` is not sent, as the AWS SDK did not send it: without it, S3 creates a `ReadWrite`
    /// session, and a `ReadOnly` one for an identity that is not allowed to create a `ReadWrite` session.
    /// An explicit `ReadWrite` would fail the reads of such an identity.
}

Outcome<CreateSessionResult> CreateSessionResult::parse(AWS::HTTPResponse & response)
{
    AWS::XML::DocumentPtr document;
    if (auto error = readXMLBody(response, document))
        return std::unexpected(std::move(*error));

    CreateSessionResult result;
    const auto * credentials = AWS::XML::getChild(AWS::XML::getRoot(document), "Credentials");
    result.credentials.access_key_id = AWS::XML::getChildText(credentials, "AccessKeyId");
    result.credentials.secret_access_key = AWS::XML::getChildText(credentials, "SecretAccessKey");
    result.credentials.session_token = AWS::XML::getChildText(credentials, "SessionToken");
    result.credentials.expiration = AWS::tryParseDateTime(trimWhitespace(AWS::XML::getChildText(credentials, "Expiration")));

    /// The credentials of a session are temporary: without the time when they expire they would be used after it.
    if (!result.credentials.isComplete() || result.credentials.session_token.empty() || !result.credentials.expiration)
        return std::unexpected(makeUnexpectedDocumentError(
            response, "The response to `CreateSession` has no complete credentials of a session with a valid expiration time"));
    return result;
}

}

#endif
