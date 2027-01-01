#pragma once

#include "config.h"

#if USE_AWS_S3

#include <Common/VectorWithMemoryTracking.h>
#include <IO/AWS/Credentials.h>
#include <IO/AWS/DateTime.h>
#include <IO/AWS/Error.h>
#include <IO/AWS/HTTPClient.h>
#include <IO/HTTPHeaderEntries.h>
#include <IO/S3/ChecksumAlgorithm.h>
#include <IO/S3/ProviderType.h>
#include <IO/S3/URI.h>

#include <base/defines.h>
#include <base/types.h>

#include <map>
#include <optional>
#include <optional>
#include <string>
#include <vector>


namespace DB
{
class ReadBuffer;
class SeekableReadBuffer;
}

/** The requests of the REST API of S3 that ClickHouse makes, and their results.
  *
  * A request is a plain structure. `toHTTPRequest` turns it into the method, the query string, the headers and
  * the body of an HTTP request; the client adds the endpoint, the bucket and the key, and signs the request.
  * A result is parsed from the response with its `parse` function.
  */
namespace DB::S3
{

struct S3RequestSettings;

using Error = AWS::Error;
using ErrorType = AWS::ErrorType;

template <typename Result>
using Outcome = AWS::Outcome<Result>;

/// The metadata of an object that a user defines: the `x-amz-meta-` headers without the prefix.
using Metadata = std::map<String, String>; /// STYLE_CHECK_ALLOW_STD_CONTAINERS: the same type as `ObjectAttributes`, no conversion

/// Used for `S3Express` and user-requested upload checksums.
/// `Algorithm` and the helpers that do not depend on the requests live in `IO/S3/ChecksumAlgorithm.h`.
namespace RequestChecksum
{

/// The name of the algorithm as S3 knows it, e.g. in `x-amz-sdk-checksum-algorithm`.
std::string_view getFlexibleChecksumName(Algorithm algorithm);

/// Set the flexible checksum on a request or a completed part; both have `checksum_crc32` and `checksum_sha256`.
template <typename T>
inline void setChecksum(T & target, Algorithm algorithm, std::string_view checksum)
{
    switch (algorithm)
    {
        case Algorithm::CRC32:
            target.checksum_crc32 = checksum;
            return;
        case Algorithm::SHA256:
            target.checksum_sha256 = checksum;
            return;
        case Algorithm::MD5:
            return;
    }
    UNREACHABLE();
}

/// The base64-encoded checksum of the body, as it goes to `x-amz-checksum-crc32` or `x-amz-checksum-sha256`.
/// Leaves the body at its beginning. An empty body is the one of a request without a body.
String calculateFlexibleChecksum(SeekableReadBuffer * body, Algorithm algorithm);

/// The base64-encoded MD5 of the body: the value of `Content-MD5`.
String calculateContentMD5(SeekableReadBuffer * body);

Algorithm getUploadChecksumAlgorithm(const S3RequestSettings & request_settings, bool is_s3express_bucket);

/// Whether `delete_checksum_algorithm` was set explicitly. An explicit value is never changed behind the user's back.
bool hasExplicitDeleteChecksumAlgorithm(const S3RequestSettings & request_settings);

/// The checksum for `DeleteObjects`, which cannot go without a digest. An explicit `delete_checksum_algorithm` wins;
/// an explicit `MD5` is rejected when `S3Express` or when the `MD5` digest is unavailable (FIPS). Otherwise `MD5`,
/// or `SHA256` when `MD5` is unavailable or the server already rejected it (`md5_rejected_by_server`).
Algorithm getDeleteChecksumAlgorithm(const S3RequestSettings & request_settings, bool is_s3express_bucket, bool md5_rejected_by_server);

}

/// The `x-amz-storage-class` value for a storage class name; throws if the name contains CR or LF.
String getStorageClassForName(const std::string & name);

/// Replace the significant `x-amz-` headers with their `x-goog-` analogue; GCS ignores the
/// `x-amz-` spelling silently. `If-None-Match: *` also gets `x-goog-if-generation-match: 0`.
AWS::HTTPHeaders translateHeadersToGCS(AWS::HTTPHeaders headers);

void translateHeadersToGCS(AWS::HTTPRequest & request);

/// The `x-amz-` spelling of a header GCS answered with, or nullopt if we do not translate it. Mirror
/// of `translateHeadersToGCS`; `PocoHTTPClient` applies it so that the results are parsed from one spelling.
std::optional<std::string> translateHeaderNameFromGCS(const std::string & name);

/// Whether the headers of a response to `HEAD` say that the object is decompressed by the server while serving
/// (GCS decompressive transcoding): it is stored with an encoding (`x-goog-stored-content-encoding` is not
/// `identity`), but the response has neither `Content-Encoding` nor `Content-Length`.
/// https://docs.cloud.google.com/storage/docs/transcoding#decompressive_transcoding
bool isDecompressiveTranscodingResponse(
    const std::optional<std::string> & stored_content_encoding, bool has_content_encoding, bool has_content_length);

/// Which digest of the body a request is sent with.
enum class BodyChecksum : uint8_t
{
    None,
    /// The `Content-MD5` header.
    ContentMD5,
    /// The `x-amz-checksum-crc32` or `x-amz-checksum-sha256` header, by `upload_checksum_algorithm`.
    Flexible,
};

/// What all requests have in common.
struct Request
{
    String bucket;

    Request() = default;
    Request(const Request &) = default;
    Request(Request &&) noexcept = default;
    Request & operator=(const Request &) = default;
    Request & operator=(Request &&) noexcept = default;
    virtual ~Request() = default;

    /// A header that is sent, and signed, in addition to the ones that the request makes of its fields.
    /// The name is in lower case. Some requests do not accept some headers and skip them here.
    virtual void setAdditionalHeader(const String & name, const String & value) { additional_headers[name] = value; }
    const AWS::HTTPHeaders & getAdditionalHeaders() const { return additional_headers; }

    /// The client sets the following when it sends the request.

    const String & getRegionOverride() const { return region_override; }
    void overrideRegion(std::string_view region) const { region_override = region; }

    void overrideURI(S3::URI uri) { uri_override = std::move(uri); }
    const std::optional<S3::URI> & getURIOverride() const { return uri_override; }

    void setApiMode(ApiMode api_mode_) const { api_mode = api_mode_; }
    ApiMode getApiMode() const { return api_mode; }

    void setIsS3ExpressBucket()
    {
        is_s3express_bucket = true;
        /// `S3Express` requires a flexible checksum. Keep an explicit `CRC32`/`SHA256` if one was already set
        /// via `setUploadChecksumAlgorithm`; otherwise default to `CRC32`. This runs when the request is sent,
        /// after the upload algorithm has been chosen, so it must not clobber that choice.
        if (!RequestChecksum::usesFlexibleChecksumHeader(upload_checksum_algorithm))
            setUploadChecksumAlgorithm(RequestChecksum::Algorithm::CRC32);
    }

    void setUploadChecksumAlgorithm(RequestChecksum::Algorithm algorithm)
    {
        if (!RequestChecksum::usesFlexibleChecksumHeader(algorithm))
            return;
        upload_checksum_algorithm = algorithm;
    }

    RequestChecksum::Algorithm getUploadChecksumAlgorithm() const { return upload_checksum_algorithm; }

    bool hasFlexibleChecksum() const { return RequestChecksum::usesFlexibleChecksumHeader(upload_checksum_algorithm); }

    virtual BodyChecksum getBodyChecksum() const { return BodyChecksum::None; }

    /// The attempt of the request as ClickHouse counts it: the retries of network errors on top of the retries
    /// of the errors of the service. It is sent in the `clickhouse-request` header.
    void setClickHouseAttemptNumber(size_t attempt);
    size_t getClickHouseAttemptNumber() const;

protected:
    AWS::HTTPHeaders additional_headers;
    mutable String region_override;
    std::optional<S3::URI> uri_override;
    mutable ApiMode api_mode{ApiMode::AWS};
    bool is_s3express_bucket = false;
    RequestChecksum::Algorithm upload_checksum_algorithm = RequestChecksum::Algorithm::MD5;
};

/// The headers of a response that describe an object.
struct ObjectHeaders
{
    size_t content_length = 0;
    /// Whether the response had the `Content-Length` header: without it the size of the object is not known.
    bool has_content_length = false;
    /// The number of the tags of the object, from `x-amz-tagging-count`.
    size_t tag_count = 0;
    String etag;
    AWS::TimePoint last_modified;
    String version_id;
    String content_type;
    String storage_class;
    Metadata metadata;

    void parse(const AWS::HTTPHeaders & headers);
};

/// A request that has no result besides its success.
struct NoResult
{
    static Outcome<NoResult> parse(AWS::HTTPResponse &) { return {}; }
};

struct HeadObjectRequest : Request
{
    static constexpr std::string_view name = "HeadObject";

    String key;
    String version_id;
    String if_match;
    String if_none_match;
    String range;

    void setAdditionalHeader(const String & header_name, const String & value) override;
    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

struct HeadObjectResult : ObjectHeaders
{
    /// GCS decompressive transcoding, see `isDecompressiveTranscodingResponse`.
    bool is_server_side_decompressed = false;
    /// The positive generation from the `x-goog-generation` header of GCS, if it is present and valid.
    std::optional<Int64> gcs_generation;

    static Outcome<HeadObjectResult> parse(AWS::HTTPResponse & response);
};

struct GetObjectRequest : Request
{
    static constexpr std::string_view name = "GetObject";

    String key;
    String version_id;
    String if_match;
    String if_none_match;
    /// Such as `bytes=0-1023`.
    String range;

    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

struct GetObjectResult : ObjectHeaders
{
    String content_range;
    /// The data of the object, read straight from the connection.
    std::unique_ptr<ReadBuffer> body;

    static Outcome<GetObjectResult> parse(AWS::HTTPResponse & response);
};

/// An object in the result of a listing.
struct Object
{
    String key;
    size_t size = 0;
    AWS::TimePoint last_modified;
    String etag;
    String storage_class;
};

struct ListObjectsV2Request : Request
{
    static constexpr std::string_view name = "ListObjectsV2";

    String prefix;
    String delimiter;
    String start_after;
    String continuation_token;
    /// Zero means the default of the service.
    int max_keys = 0;

    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

struct ListObjectsV2Result
{
    bool is_truncated = false;
    VectorWithMemoryTracking<Object> contents;
    VectorWithMemoryTracking<String> common_prefixes;
    String next_continuation_token;
    int key_count = 0;

    static Outcome<ListObjectsV2Result> parse(AWS::HTTPResponse & response);
};

struct ListObjectsRequest : Request
{
    static constexpr std::string_view name = "ListObjects";

    String prefix;
    String delimiter;
    String marker;
    int max_keys = 0;

    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

struct ListObjectsResult
{
    bool is_truncated = false;
    VectorWithMemoryTracking<Object> contents;
    VectorWithMemoryTracking<String> common_prefixes;
    String next_marker;

    static Outcome<ListObjectsResult> parse(AWS::HTTPResponse & response);
};

struct Tag
{
    String key;
    String value;
};

struct GetObjectTaggingRequest : Request
{
    static constexpr std::string_view name = "GetObjectTagging";

    String key;
    String version_id;

    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

struct GetObjectTaggingResult
{
    VectorWithMemoryTracking<Tag> tag_set;

    static Outcome<GetObjectTaggingResult> parse(AWS::HTTPResponse & response);
};

struct PutObjectTaggingRequest : Request
{
    static constexpr std::string_view name = "PutObjectTagging";

    String key;
    String version_id;
    VectorWithMemoryTracking<Tag> tag_set;

    /// S3 does not take this request without a digest of its body.
    BodyChecksum getBodyChecksum() const override { return hasFlexibleChecksum() ? BodyChecksum::Flexible : BodyChecksum::ContentMD5; }
    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

using PutObjectTaggingResult = NoResult;

/// The settings of the encryption with a key of AWS KMS, of the requests that create an object.
struct ServerSideEncryptionFields
{
    /// Such as `aws:kms`.
    String server_side_encryption;
    String sse_kms_key_id;
    String sse_kms_encryption_context;
    std::optional<bool> bucket_key_enabled;

    void addHeaders(AWS::HTTPHeaders & headers) const;
};

/// The content type of the data of an object when the request does not tell it. It is what the AWS SDK sent,
/// so the objects keep the content type that they have always been written with.
static constexpr std::string_view DEFAULT_CONTENT_TYPE_OF_DATA = "binary/octet-stream";

/// Custom object metadata key under which a writer stamps the id identifying itself.
static constexpr auto IDEMPOTENCY_ID_METADATA_KEY = "clickhouse-idempotency-id";

/// 22 characters drawn from `a`-`z`, about 103 bits. It only has to be unique among the writers
/// racing for one key.
static constexpr size_t IDEMPOTENCY_ID_LENGTH = 22;

/// The id the writer stamped in the object's metadata. Set it and the client accepts a failure whose
/// object carries it. Left empty, the client asks nothing.
class RequestWithIdempotencyId
{
public:
    void setIdempotencyId(std::string_view value) { idempotency_id = value; }
    [[nodiscard]] const String & getIdempotencyId() const { return idempotency_id; }

private:
    String idempotency_id;
};

struct PutObjectRequest : Request, ServerSideEncryptionFields, RequestWithIdempotencyId
{
    static constexpr std::string_view name = "PutObject";

    String key;
    /// The data of the object. It is read from its beginning every time the request is sent.
    std::shared_ptr<SeekableReadBuffer> body;
    size_t content_length = 0;
    String content_type;
    Metadata metadata;
    String storage_class;
    String if_match;
    String if_none_match;
    /// The base64-encoded checksums of the body. They are calculated when the request is sent if they are not set.
    String checksum_crc32;
    String checksum_sha256;

    BodyChecksum getBodyChecksum() const override { return hasFlexibleChecksum() ? BodyChecksum::Flexible : BodyChecksum::ContentMD5; }
    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

struct PutObjectResult
{
    String etag;
    String version_id;

    static Outcome<PutObjectResult> parse(AWS::HTTPResponse & response);
};

struct CreateMultipartUploadRequest : Request, ServerSideEncryptionFields
{
    static constexpr std::string_view name = "CreateMultipartUpload";

    String key;
    String content_type;
    Metadata metadata;
    String storage_class;

    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

struct CreateMultipartUploadResult
{
    String upload_id;

    static Outcome<CreateMultipartUploadResult> parse(AWS::HTTPResponse & response);
};

struct UploadPartRequest : Request
{
    static constexpr std::string_view name = "UploadPart";

    String key;
    String upload_id;
    int part_number = 0;
    std::shared_ptr<SeekableReadBuffer> body;
    size_t content_length = 0;
    String content_type;
    String checksum_crc32;
    String checksum_sha256;

    void setAdditionalHeader(const String & header_name, const String & value) override;
    BodyChecksum getBodyChecksum() const override { return hasFlexibleChecksum() ? BodyChecksum::Flexible : BodyChecksum::ContentMD5; }
    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

struct UploadPartResult
{
    String etag;

    static Outcome<UploadPartResult> parse(AWS::HTTPResponse & response);
};

struct UploadPartCopyRequest : Request
{
    static constexpr std::string_view name = "UploadPartCopy";

    String key;
    String upload_id;
    int part_number = 0;
    /// The bucket and the key of the source: `bucket/key`.
    String copy_source;
    /// Such as `bytes=0-1023`.
    String copy_source_range;

    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

struct UploadPartCopyResult
{
    String etag;

    static Outcome<UploadPartCopyResult> parse(AWS::HTTPResponse & response);
};

struct CompletedPart
{
    String etag;
    int part_number = 0;
    String checksum_crc32;
    String checksum_sha256;
};

struct CompleteMultipartUploadRequest : Request, RequestWithIdempotencyId
{
    static constexpr std::string_view name = "CompleteMultipartUpload";

    String key;
    String upload_id;
    VectorWithMemoryTracking<CompletedPart> parts;
    String if_match;
    String if_none_match;

    void setAdditionalHeader(const String & header_name, const String & value) override;
    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

struct CompleteMultipartUploadResult
{
    String etag;
    String version_id;

    static Outcome<CompleteMultipartUploadResult> parse(AWS::HTTPResponse & response);
};

struct AbortMultipartUploadRequest : Request
{
    static constexpr std::string_view name = "AbortMultipartUpload";

    String key;
    String upload_id;

    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

using AbortMultipartUploadResult = NoResult;

struct CopyObjectRequest : Request, ServerSideEncryptionFields
{
    static constexpr std::string_view name = "CopyObject";

    String key;
    /// The bucket and the key of the source: `bucket/key`.
    String copy_source;
    String content_type;
    Metadata metadata;
    /// `COPY` or `REPLACE`: whether the metadata is taken from the source or from this request.
    String metadata_directive;
    String storage_class;

    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

struct CopyObjectResult
{
    String etag;

    static Outcome<CopyObjectResult> parse(AWS::HTTPResponse & response);
};

struct DeleteObjectRequest : Request
{
    static constexpr std::string_view name = "DeleteObject";

    String key;
    String version_id;

    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

using DeleteObjectResult = NoResult;

struct ObjectIdentifier
{
    String key;
    String version_id;
};

struct DeleteObjectsRequest : Request
{
    static constexpr std::string_view name = "DeleteObjects";

    VectorWithMemoryTracking<ObjectIdentifier> objects;
    /// Report only the objects that could not be deleted.
    bool quiet = false;

    /// S3 does not take this request without a digest of its body.
    BodyChecksum getBodyChecksum() const override { return hasFlexibleChecksum() ? BodyChecksum::Flexible : BodyChecksum::ContentMD5; }
    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

struct DeleteObjectsResult
{
    struct DeleteError
    {
        String key;
        String version_id;
        String code;
        String message;
    };

    VectorWithMemoryTracking<DeleteError> errors;

    static Outcome<DeleteObjectsResult> parse(AWS::HTTPResponse & response);
};

struct HeadBucketRequest : Request
{
    static constexpr std::string_view name = "HeadBucket";

    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

struct HeadBucketResult
{
    String bucket_region;

    static Outcome<HeadBucketResult> parse(AWS::HTTPResponse & response);
};

/// The request of Google Cloud Storage that concatenates objects into one.
struct ComposeObjectRequest : Request
{
    static constexpr std::string_view name = "ComposeObject";

    String key;
    VectorWithMemoryTracking<String> component_names;
    String content_type;

    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

using ComposeObjectResult = NoResult;

/// Obtains the temporary credentials for the requests to a directory bucket of S3 Express One Zone.
struct CreateSessionRequest : Request
{
    static constexpr std::string_view name = "CreateSession";

    void toHTTPRequest(AWS::HTTPRequest & http_request) const;
};

struct CreateSessionResult
{
    AWS::Credentials credentials;

    static Outcome<CreateSessionResult> parse(AWS::HTTPResponse & response);
};

/// The number of the attempt from the `amz-sdk-request` header: the retries of the errors of the service.
size_t getSDKAttemptNumber(const AWS::HTTPRequest & request);

/// The number of the attempt from the `clickhouse-request` header: the retries of the network errors.
size_t getClickHouseAttemptNumber(const AWS::HTTPRequest & request);

}

#endif
