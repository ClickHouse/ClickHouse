#pragma once

#include "config.h"

#if USE_AWS_S3

#include <IO/HTTPHeaderEntries.h>
#include <IO/S3/URI.h>
#include <IO/S3/ProviderType.h>
#include <IO/S3/ChecksumAlgorithm.h>

#include <aws/core/endpoint/EndpointParameter.h>
#include <aws/core/http/HttpRequest.h>
#include <aws/s3/model/HeadObjectRequest.h>
#include <aws/s3/model/ListObjectsV2Request.h>
#include <aws/s3/model/ListObjectsRequest.h>
#include <aws/s3/model/GetObjectRequest.h>
#include <aws/s3/model/GetObjectTaggingRequest.h>
#include <aws/s3/model/AbortMultipartUploadRequest.h>
#include <aws/s3/model/CreateMultipartUploadRequest.h>
#include <aws/s3/model/CompleteMultipartUploadRequest.h>
#include <aws/s3/model/CopyObjectRequest.h>
#include <aws/s3/model/PutObjectRequest.h>
#include <aws/s3/model/PutObjectTaggingRequest.h>
#include <aws/s3/model/UploadPartRequest.h>
#include <aws/s3/model/UploadPartCopyRequest.h>
#include <aws/s3/model/DeleteObjectRequest.h>
#include <aws/s3/model/DeleteObjectsRequest.h>
#include <aws/s3/model/ChecksumAlgorithm.h>
#include <aws/s3/model/CompletedPart.h>
#include <aws/core/utils/HashingUtils.h>
#include <aws/core/utils/StringUtils.h>

#include <base/defines.h>
#include <Common/Exception.h>

#include <optional>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}
}

#include <string>

namespace DB::S3
{

namespace Model = Aws::S3::Model;
struct S3RequestSettings;

/// Used for `S3Express` and user-requested upload checksums.
/// `Algorithm` and the SDK-free helpers live in `IO/S3/ChecksumAlgorithm.h`.
namespace RequestChecksum
{
inline Aws::S3::Model::ChecksumAlgorithm toSDKFlexibleChecksumAlgorithm(Algorithm algorithm)
{
    switch (algorithm)
    {
        case Algorithm::CRC32:
            return Model::ChecksumAlgorithm::CRC32;
        case Algorithm::SHA256:
            return Model::ChecksumAlgorithm::SHA256;
        case Algorithm::MD5:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "MD5 cannot be used as an AWS flexible checksum algorithm");
    }
    UNREACHABLE();
}

/// Set the flexible checksum on a request or a completed part; both expose `SetChecksumCRC32`/`SetChecksumSHA256`.
template <typename T>
inline void setChecksum(T & target, Algorithm algorithm, std::string_view checksum)
{
    switch (algorithm)
    {
        case Algorithm::CRC32:
            target.SetChecksumCRC32(checksum);
            return;
        case Algorithm::SHA256:
            target.SetChecksumSHA256(checksum);
            return;
        case Algorithm::MD5:
            return;
    }
    UNREACHABLE();
}

inline Aws::String calculateFlexibleChecksum(Model::UploadPartRequest & req, Algorithm algorithm)
{
    const auto sdk_algorithm = toSDKFlexibleChecksumAlgorithm(algorithm);

    chassert(req.GetChecksumAlgorithm() == sdk_algorithm);
    switch (algorithm)
    {
        case Algorithm::CRC32:
            return Aws::Utils::HashingUtils::Base64Encode(Aws::Utils::HashingUtils::CalculateCRC32(*(req.GetBody())));
        case Algorithm::SHA256:
            return Aws::Utils::HashingUtils::Base64Encode(Aws::Utils::HashingUtils::CalculateSHA256(*(req.GetBody())));
        case Algorithm::MD5:
            break;
    }
    UNREACHABLE();
}

Algorithm getUploadChecksumAlgorithm(const S3RequestSettings & request_settings, bool is_s3express_bucket);

/// Whether `delete_checksum_algorithm` was set explicitly. An explicit value is never changed behind the user's back.
bool hasExplicitDeleteChecksumAlgorithm(const S3RequestSettings & request_settings);

/// The checksum for `DeleteObjects`, which cannot go without a digest. An explicit `delete_checksum_algorithm` wins;
/// an explicit `MD5` is rejected when `S3Express` or when the `MD5` digest is unavailable (FIPS). Otherwise `MD5`,
/// or `SHA256` when `MD5` is unavailable or the server already rejected it (`md5_rejected_by_server`).
Algorithm getDeleteChecksumAlgorithm(const S3RequestSettings & request_settings, bool is_s3express_bucket, bool md5_rejected_by_server);

template <typename R>
inline void setChecksumAlgorithm(R & request, Algorithm algorithm)
{
    if constexpr (requires { request.SetChecksumAlgorithm(Model::ChecksumAlgorithm::CRC32); })
    {
        request.SetChecksumAlgorithm(toSDKFlexibleChecksumAlgorithm(algorithm));
    }
}
};

/// The `x-amz-storage-class` value for a storage class name; throws if the name contains CR or LF.
Model::StorageClass getStorageClassForName(const std::string & name);

/// Replace the significant `x-amz-` headers with their `x-goog-` analogue; GCS ignores the
/// `x-amz-` spelling silently. `If-None-Match: *` also gets `x-goog-if-generation-match: 0`.
Aws::Http::HeaderValueCollection translateHeadersToGCS(Aws::Http::HeaderValueCollection headers);

void translateHeadersToGCS(Aws::Http::HttpRequest & request);

/// The `x-amz-` spelling of a header GCS answered with, or nullopt if we do not translate it. Mirror
/// of `translateHeadersToGCS`; `PocoHTTPClient` applies it so the SDK can parse the response.
std::optional<std::string> translateHeaderNameFromGCS(const std::string & name);

/// GCS serves an object stored with `Content-Encoding: gzip` decompressed (decompressive transcoding), and tells
/// about it in headers the SDK does not parse. `PocoHTTPClient` puts this key into the user-defined metadata of
/// the response of such a `HEAD` request (the only free-form part of `HeadObjectResult`), and `getObjectInfo`
/// takes it out again.
inline constexpr std::string_view DECOMPRESSIVE_TRANSCODING_METADATA_KEY = "clickhouse-decompressive-transcoding";

/// Whether the headers of a response to `HEAD` say that the object is decompressed by the server while serving:
/// it is stored with an encoding (`x-goog-stored-content-encoding` is not `identity`), but the response has
/// neither `Content-Encoding` nor `Content-Length`.
/// https://docs.cloud.google.com/storage/docs/transcoding#decompressive_transcoding
bool isDecompressiveTranscodingResponse(
    const std::optional<std::string> & stored_content_encoding, bool has_content_encoding, bool has_content_length);

template <typename BaseRequest>
class ExtendedRequest : public BaseRequest
{
public:
    Aws::Endpoint::EndpointParameters GetEndpointContextParams() const override
    {
        auto params = BaseRequest::GetEndpointContextParams();
        if (!region_override.empty())
            params.emplace_back("Region", region_override);

        if (uri_override.has_value())
        {
            static const Aws::String AWS_S3_FORCE_PATH_STYLE = "ForcePathStyle";
            params.emplace_back(AWS_S3_FORCE_PATH_STYLE, !uri_override->is_virtual_hosted_style);
            params.emplace_back("Endpoint", uri_override->endpoint.c_str());
        }

        return params;
    }

    /// TODO Understand what is it. Maybe we need it...
    bool IsStreaming() const override
    {
        return false;
    }

    const Aws::String & getRegionOverride() const
    {
        return region_override;
    }

    void overrideRegion(std::string_view region) const
    {
        region_override = region;
    }

    void overrideURI(S3::URI uri) const
    {
        uri_override = std::move(uri);
    }

    const auto & getURIOverride() const
    {
        return uri_override;
    }

    void setApiMode(ApiMode api_mode_) const
    {
        api_mode = api_mode_;
    }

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
        RequestChecksum::setChecksumAlgorithm(*this, algorithm);
    }

    bool hasFlexibleChecksum() const
    {
        return RequestChecksum::usesFlexibleChecksumHeader(upload_checksum_algorithm);
    }

protected:
    mutable Aws::String region_override;
    mutable std::optional<S3::URI> uri_override;
    mutable ApiMode api_mode{ApiMode::AWS};
    bool is_s3express_bucket = false;
    RequestChecksum::Algorithm upload_checksum_algorithm = RequestChecksum::Algorithm::MD5;
};

/// A copy of one version of the source. The SDK URL-encodes the whole copy source, `?` included,
/// so the version is added to the header after that.
template <typename BaseRequest>
class CopyRequest : public ExtendedRequest<BaseRequest>
{
public:
    void setCopySourceVersionId(std::string_view version_id) { copy_source_version_id = Aws::String(version_id); }

    [[nodiscard]] Aws::Http::HeaderValueCollection GetRequestSpecificHeaders() const override
    {
        auto headers = BaseRequest::GetRequestSpecificHeaders();
        auto it = headers.find("x-amz-copy-source");
        if (it != headers.end() && !copy_source_version_id.empty())
            it->second += "?versionId=" + Aws::Utils::StringUtils::URLEncode(copy_source_version_id.c_str());
        return headers;
    }

private:
    Aws::String copy_source_version_id;
};

using CopyObjectRequest = CopyRequest<Model::CopyObjectRequest>;

class HeadObjectRequest: public ExtendedRequest<Model::HeadObjectRequest>
{
public:
    void SetAdditionalCustomHeaderValue(const Aws::String& headerName, const Aws::String& headerValue) override;
};

using ListObjectsV2Request = ExtendedRequest<Model::ListObjectsV2Request>;
using ListObjectsRequest = ExtendedRequest<Model::ListObjectsRequest>;
using GetObjectRequest = ExtendedRequest<Model::GetObjectRequest>;
using GetObjectTaggingRequest = ExtendedRequest<Model::GetObjectTaggingRequest>;

class UploadPartRequest : public ExtendedRequest<Model::UploadPartRequest>
{
public:
    void SetAdditionalCustomHeaderValue(const Aws::String& headerName, const Aws::String& headerValue) override;
    bool RequestChecksumRequired() const override { return hasFlexibleChecksum(); }
    bool ShouldComputeContentMd5() const override { return !hasFlexibleChecksum(); }
};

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
    [[nodiscard]] const Aws::String & getIdempotencyId() const { return idempotency_id; }

private:
    Aws::String idempotency_id;
};

class PutObjectRequest : public ExtendedRequest<Model::PutObjectRequest>, public RequestWithIdempotencyId
{
public:
    bool RequestChecksumRequired() const override { return hasFlexibleChecksum(); }
    bool ShouldComputeContentMd5() const override { return !hasFlexibleChecksum(); }
};

class CompleteMultipartUploadRequest : public ExtendedRequest<Model::CompleteMultipartUploadRequest>, public RequestWithIdempotencyId
{
public:
    void SetAdditionalCustomHeaderValue(const Aws::String& headerName, const Aws::String& headerValue) override;
};

using CreateMultipartUploadRequest = ExtendedRequest<Model::CreateMultipartUploadRequest>;
using AbortMultipartUploadRequest = ExtendedRequest<Model::AbortMultipartUploadRequest>;
using UploadPartCopyRequest = CopyRequest<Model::UploadPartCopyRequest>;
using PutObjectTaggingRequest = ExtendedRequest<Model::PutObjectTaggingRequest>;

class DeleteObjectRequest : public ExtendedRequest<Model::DeleteObjectRequest>
{
public:
    bool RequestChecksumRequired() const override { return is_s3express_bucket; }
    bool ShouldComputeContentMd5() const override { return !is_s3express_bucket; }
};

class DeleteObjectsRequest : public ExtendedRequest<Model::DeleteObjectsRequest>
{
public:
    bool RequestChecksumRequired() const override { return hasFlexibleChecksum(); }
    bool ShouldComputeContentMd5() const override { return !hasFlexibleChecksum(); }
};

class ComposeObjectRequest : public ExtendedRequest<Aws::S3::S3Request>
{
public:
    const char * GetServiceRequestName() const override { return "ComposeObject"; }

    AWS_S3_API Aws::String SerializePayload() const override;

    AWS_S3_API void AddQueryStringParameters(Aws::Http::URI & uri) const override;

    AWS_S3_API Aws::Http::HeaderValueCollection GetRequestSpecificHeaders() const override;

    AWS_S3_API EndpointParameters GetEndpointContextParams() const override;

    const Aws::String & GetBucket() const;
    bool BucketHasBeenSet() const;
    void SetBucket(const Aws::String & value);
    void SetBucket(Aws::String && value);
    void SetBucket(const char* value);

    const Aws::String & GetKey() const;
    bool KeyHasBeenSet() const;
    void SetKey(const Aws::String & value);
    void SetKey(Aws::String && value);
    void SetKey(const char * value);

    void SetComponentNames(Aws::Vector<Aws::String> component_names_);

    void SetContentType(Aws::String value);
private:
    Aws::String bucket;
    Aws::String key;
    Aws::Vector<Aws::String> component_names;
    Aws::String content_type;
};

size_t getSDKAttemptNumber(const Aws::Http::HttpRequest & request);

size_t getClickHouseAttemptNumber(const Aws::AmazonWebServiceRequest & request);
size_t getClickHouseAttemptNumber(const Aws::Http::HttpRequest & request);
void setClickHouseAttemptNumber(Aws::AmazonWebServiceRequest & request, size_t attempt);

}

#endif
