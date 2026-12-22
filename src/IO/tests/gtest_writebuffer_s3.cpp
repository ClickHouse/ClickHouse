#include <gtest/gtest.h>

#include "config.h"

#if USE_AWS_S3

#include <gmock/gmock.h>

#include <aws/core/Aws.h>
#include <aws/core/auth/AWSCredentials.h>
#include <aws/core/auth/AWSCredentialsProvider.h>
#include <aws/core/config/AWSProfileConfigLoader.h>
#include <aws/core/utils/HashingUtils.h>
#include <aws/core/utils/crypto/Factories.h>

#include <aws/s3/model/CreateMultipartUploadRequest.h>
#include <aws/s3/model/CompleteMultipartUploadRequest.h>
#include <aws/s3/model/AbortMultipartUploadRequest.h>
#include <aws/s3/model/PutObjectRequest.h>
#include <aws/s3/model/UploadPartRequest.h>
#include <aws/s3/model/HeadObjectRequest.h>
#include <aws/s3/model/GetObjectRequest.h>
#include <aws/s3/model/CopyObjectRequest.h>
#include <aws/s3/model/UploadPartCopyRequest.h>
#include <aws/s3/S3Client.h>
#include <aws/s3/S3Errors.h>

#include <array>

#include <IO/WriteBufferFromS3.h>
#include <IO/S3Common.h>
#include <IO/S3/Requests.h>
#include <IO/FileEncryptionCommon.h>
#include <IO/ReadBufferFromEncryptedFile.h>
#include <IO/AsyncReadCounters.h>
#include <IO/ReadBufferFromS3.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadSettings.h>
#include <IO/S3/Client.h>
#include <IO/S3/copyS3File.h>

#include <Disks/IO/ThreadPoolRemoteFSReader.h>
#include <Disks/IO/ReadBufferFromRemoteFSGather.h>
#include <Disks/IO/AsynchronousBoundedReadBuffer.h>

#include <Common/filesystemHelpers.h>
#include <Common/Crypto/OpenSSLInitializer.h>
#include <Common/Hex.h>
#include <Common/MD5.h>
#include <Core/Settings.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool s3_allow_multipart_copy;
    extern const SettingsBool s3_check_objects_after_upload;
    extern const SettingsUInt64 s3_max_inflight_parts_for_one_file;
    extern const SettingsUInt64 s3_max_single_part_upload_size;
    extern const SettingsUInt64 s3_max_upload_part_size;
    extern const SettingsUInt64 s3_min_upload_part_size;
    extern const SettingsUInt64 s3_strict_upload_part_size;
    extern const SettingsString s3_upload_checksum_algorithm;
    extern const SettingsUInt64 s3_upload_part_size_multiply_factor;
    extern const SettingsUInt64 s3_upload_part_size_multiply_parts_count_threshold;
}

namespace S3RequestSetting
{
    extern const S3RequestSettingsString upload_checksum_algorithm;
}

namespace ErrorCodes
{
    extern const int INVALID_SETTING_VALUE;
    extern const int LOGICAL_ERROR;
    extern const int S3_ERROR;
}

}

namespace MockS3
{

class Sequencer
{
public:
    size_t next() { return counter++; }
    std::string next_id()
    {
        std::stringstream ss;
        ss << "id-" << next();
        return ss.str();
    }

private:
    size_t counter = 0;
};

class BucketMemStore
{
public:
    using Key = Aws::String;
    using Data = std::string;
    using ETag = std::string;
    using MPU_ID = Aws::String;
    using MPUPartsInProgress = std::map<ETag, Data>;
    using MPUParts = std::vector<Data>;
    using Metadata = std::map<Aws::String, Aws::String>;


    std::map<Key, Data> objects;
    /// Custom object metadata (`x-amz-meta-*`), stored alongside the object and served by HeadObject.
    std::map<Key, Metadata> object_metadata;
    /// The ETag S3 serves for an object written by one PUT: the quoted hex MD5 of its bytes. Multipart objects get none here.
    std::map<Key, ETag> object_etags;
    std::map<Key, Aws::String> object_content_types;
    std::map<MPU_ID, MPUPartsInProgress> multiPartUploads;
    /// Metadata of an in-flight upload, carried from CreateMultipartUpload onto the completed object
    /// the way real S3 does -- that is what makes a HEAD after completion see it.
    std::map<MPU_ID, Metadata> multiPartUploadMetadata;
    std::vector<std::pair<MPU_ID, MPUParts>> CompletedPartUploads;

    Sequencer sequencer;

    std::string CreateMPU(const Metadata & metadata = {})
    {
        auto id = sequencer.next_id();
        multiPartUploads.emplace(id, MPUPartsInProgress{});
        multiPartUploadMetadata.emplace(id, metadata);
        return id;
    }

    std::string UploadPart(const MPU_ID & upload_id, const std::string & part)
    {
        auto etag = sequencer.next_id();
        auto & parts = multiPartUploads.at(upload_id);
        parts.emplace(etag, part);
        return etag;
    }

    void PutObject(
        const Key & key, const std::string & data, const Metadata & metadata = {}, const Aws::String & content_type = "binary/octet-stream")
    {
        objects[key] = data;
        object_metadata[key] = metadata;
        const String digest = DB::encodeMD5(data);
        object_etags[key] = "\"" + hexString(digest.data(), digest.size()) + "\"";
        object_content_types[key] = content_type;
    }

    void CompleteMPU(const Key & key, const MPU_ID & upload_id, const std::vector<std::string> & etags)
    {
        MPUParts completedParts;
        completedParts.reserve(etags.size());

        auto & parts = multiPartUploads.at(upload_id);
        for (const auto & tag: etags) {
            completedParts.push_back(parts.at(tag));
        }

        std::stringstream file_data;
        for (const auto & part_data: completedParts) {
            file_data << part_data;
        }

        CompletedPartUploads.emplace_back(upload_id, std::move(completedParts));
        objects[key] = file_data.str();
        object_etags.erase(key);
        if (auto it = multiPartUploadMetadata.find(upload_id); it != multiPartUploadMetadata.end())
            object_metadata[key] = it->second;
        multiPartUploads.erase(upload_id);
        multiPartUploadMetadata.erase(upload_id);
    }

    void AbortMPU(const MPU_ID & upload_id)
    {
        multiPartUploads.erase(upload_id);
        multiPartUploadMetadata.erase(upload_id);
    }


    [[nodiscard]] const std::vector<std::pair<MPU_ID, MPUParts>> & GetCompletedPartUploads() const
    {
        return CompletedPartUploads;
    }

    static std::vector<size_t> GetPartSizes(const MPUParts & parts)
    {
        std::vector<size_t> result;
        result.reserve(parts.size());
        for (const auto & part_data : parts)
            result.push_back(part_data.size());

        return result;
    }

};

class S3MemStrore
{
public:
    void CreateBucket(const std::string & bucket)
    {
        chassert(!buckets.contains(bucket));
        buckets.emplace(bucket, BucketMemStore{});
    }

    BucketMemStore& GetBucketStore(std::string_view bucket) {
        return buckets.at(String(bucket));
    }

private:
    std::map<std::string, BucketMemStore> buckets;
};

struct EventCounts
{
    size_t headObject = 0;
    size_t getObject = 0;
    size_t putObject = 0;
    size_t multiUploadCreate = 0;
    size_t multiUploadComplete = 0;
    size_t multiUploadAbort = 0;
    size_t uploadParts = 0;
    size_t copyObject = 0;
    size_t uploadPartCopy = 0;
    size_t writtenSize = 0;

    [[nodiscard]] size_t totalRequestsCount() const
    {
        return headObject + getObject + putObject + multiUploadCreate + multiUploadComplete + uploadParts;
    }
};

struct Client;

/// Read a request body the way the AWS SDK does: block reads of `content_length` bytes via
/// istream::read (which routes to streambuf::xsgetn). `data << body->rdbuf()` instead reads
/// char-by-char through sbumpc/uflow, which needs a streambuf get area -- StdStreamBufFromReadBuffer
/// (used by the copyS3File body path) implements only xsgetn/underflow and leaves the get area empty,
/// so the rdbuf() form segfaults on it. Reading by content length works for every body stream.
inline std::string readRequestBody(const std::shared_ptr<Aws::IOStream> & body, size_t content_length)
{
    std::string data;
    data.resize(content_length);
    body->read(data.data(), static_cast<std::streamsize>(content_length));
    data.resize(static_cast<size_t>(body->gcount()));
    return data;
}

/// A CopyObject / UploadPartCopy `CopySource` has the form "bucket/key".
inline std::pair<Aws::String, Aws::String> splitCopySource(const Aws::String & copy_source)
{
    auto slash = copy_source.find('/');
    chassert(slash != std::string::npos);
    return {copy_source.substr(0, slash), copy_source.substr(slash + 1)};
}

struct InjectionModel
{
    virtual ~InjectionModel() = default;

#define DeclareInjectCall(ObjectTypePart) \
    virtual std::optional<Aws::S3::Model::ObjectTypePart##Outcome> call(const Aws::S3::Model::ObjectTypePart##Request & /*request*/) \
    { \
        return std::nullopt; \
    }
    DeclareInjectCall(PutObject)
    DeclareInjectCall(HeadObject)
    DeclareInjectCall(CreateMultipartUpload)
    DeclareInjectCall(CompleteMultipartUpload)
    DeclareInjectCall(AbortMultipartUpload)
    DeclareInjectCall(UploadPart)
    DeclareInjectCall(CopyObject)
#undef DeclareInjectCall
};

struct Client : DB::S3::Client
{
    /// `DB::S3::Client` derives the provider from the endpoint, so a test that depends on the provider
    /// selects it by passing an endpoint here. The default is empty, which deduces `ProviderType::UNKNOWN`.
    static constexpr std::string_view gcs_endpoint = "https://storage.googleapis.com";

    explicit Client(
        std::shared_ptr<S3MemStrore> mock_s3_store,
        bool is_s3express_bucket = false,
        std::string_view endpoint = {},
        const DB::HTTPHeaderEntries & extra_headers = {})
        : DB::S3::Client(
            100,
            DB::S3::ServerSideEncryptionKMSConfig(),
            std::make_shared<Aws::Auth::SimpleAWSCredentialsProvider>("", ""),
            GetClientConfiguration(endpoint, extra_headers),
            Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Never,
            DB::S3::ClientSettings{
                .use_virtual_addressing = true,
                .gcs_issue_compose_request = false,
                .is_s3express_bucket = is_s3express_bucket,
            })
        , store(mock_s3_store)
    {}

    static std::shared_ptr<Client> CreateClient(
        String bucket = "mock-s3-bucket",
        bool is_s3express_bucket = false,
        std::string_view endpoint = {},
        const DB::HTTPHeaderEntries & extra_headers = {})
    {
        auto s3store = std::make_shared<S3MemStrore>();
        s3store->CreateBucket(bucket);
        return std::make_shared<Client>(s3store, is_s3express_bucket, endpoint, extra_headers);
    }

    static DB::S3::PocoHTTPClientConfiguration GetClientConfiguration(
        std::string_view endpoint = {}, const DB::HTTPHeaderEntries & extra_headers = {})
    {
        static const DB::RemoteHostFilter remote_host_filter;
        auto configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
            "some-region",
            remote_host_filter,
            /* s3_max_redirects = */ 100,
            DB::S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = 0},
            /* s3_slow_all_threads_after_network_error = */ true,
            /* s3_slow_all_threads_after_retryable_error = */ true,
            /* enable_s3_requests_logging = */ true,
            /* group = */ DB::HTTPConnectionGroupType::STORAGE,
            /* opt_disk_name = */ {},
            /* request_throttler = */ {});
        /// createClientConfiguration leaves retryStrategy unset; ClientFactory::create() normally
        /// fills it in. This mock builds DB::S3::Client directly, bypassing the factory, so replicate
        /// that here -- otherwise chassert(client_configuration.retryStrategy) in Client::doRequest
        /// aborts every request in debug/sanitizer builds.
        configuration.retryStrategy = std::make_shared<DB::S3::Client::RetryStrategy>(configuration.retry_strategy);
        if (!endpoint.empty())
            configuration.endpointOverride = String(endpoint);
        configuration.extra_headers = DB::NormalizedHTTPHeaderEntries(extra_headers);
        return configuration;
    }

    void setInjectionModel(std::shared_ptr<MockS3::InjectionModel> injections_)
    {
        injections = injections_;
    }

    Aws::S3::Model::PutObjectOutcome PutObject(const Aws::S3::Model::PutObjectRequest & request) const override
    {
        ++counters.putObject;

        if (injections)
        {
            if (auto opt_val = injections->call(request))
            {
                return *opt_val;
            }
        }

        auto & bStore = store->GetBucketStore(request.GetBucket());
        const std::string data = readRequestBody(request.GetBody(), request.GetContentLength());
        BucketMemStore::Metadata metadata;
        for (const auto & [name, value] : request.GetMetadata())
            metadata[name] = value;
        bStore.PutObject(request.GetKey(), data, metadata, request.GetContentType());
        counters.writtenSize += data.length();

        Aws::S3::Model::PutObjectOutcome outcome;
        Aws::S3::Model::PutObjectResult result(outcome.GetResultWithOwnership());
        return result;
    }

    Aws::S3::Model::GetObjectOutcome GetObject(const Aws::S3::Model::GetObjectRequest & request) const override
    {
        ++counters.getObject;

        auto & bStore = store->GetBucketStore(request.GetBucket());
        const String data = bStore.objects[request.GetKey()];

        size_t begin = 0;
        size_t end = data.size() - 1;

        const auto & range = request.GetRange();
        const String prefix = "bytes=";
        if (range.starts_with(prefix))
        {
            int ret = sscanf(range.c_str(), "bytes=%zu-%zu", &begin, &end); /// NOLINT
            chassert(ret == 2);
        }

        auto factory = request.GetResponseStreamFactory();
        Aws::Utils::Stream::ResponseStream responseStream(factory);
        responseStream.GetUnderlyingStream() << std::stringstream(data.substr(begin, end - begin + 1)).rdbuf();

        Aws::AmazonWebServiceResult<Aws::Utils::Stream::ResponseStream> awsStream(std::move(responseStream), Aws::Http::HeaderValueCollection());
        Aws::S3::Model::GetObjectResult getObjectResult(std::move(awsStream));
        return Aws::S3::Model::GetObjectOutcome(std::move(getObjectResult));
    }

    Aws::S3::Model::HeadObjectOutcome HeadObject(const Aws::S3::Model::HeadObjectRequest & request) const override
    {
        ++counters.headObject;

        if (injections)
        {
            if (auto opt_val = injections->call(request))
            {
                return std::move(*opt_val);
            }
        }

        auto & bStore = store->GetBucketStore(request.GetBucket());
        auto obj = bStore.objects[request.GetKey()];
        Aws::S3::Model::HeadObjectOutcome outcome;
        Aws::S3::Model::HeadObjectResult result(outcome.GetResultWithOwnership());
        result.SetContentLength(obj.length());
        if (auto it = bStore.object_etags.find(request.GetKey()); it != bStore.object_etags.end())
            result.SetETag(it->second);
        if (auto it = bStore.object_content_types.find(request.GetKey()); it != bStore.object_content_types.end())
            result.SetContentType(it->second);
        if (auto it = bStore.object_metadata.find(request.GetKey()); it != bStore.object_metadata.end())
        {
            Aws::Map<Aws::String, Aws::String> metadata;
            for (const auto & [name, value] : it->second)
                metadata[name] = value;
            result.SetMetadata(std::move(metadata));
        }
        return result;
    }

    Aws::S3::Model::CreateMultipartUploadOutcome CreateMultipartUpload(const Aws::S3::Model::CreateMultipartUploadRequest & request) const override
    {
        ++counters.multiUploadCreate;

        if (injections)
        {
            if (auto opt_val = injections->call(request))
            {
                return std::move(*opt_val);
            }
        }

        auto & bStore = store->GetBucketStore(request.GetBucket());
        BucketMemStore::Metadata metadata;
        for (const auto & [name, value] : request.GetMetadata())
            metadata[name] = value;
        auto mpu_id = bStore.CreateMPU(metadata);

        Aws::S3::Model::CreateMultipartUploadResult result;
        result.SetUploadId(mpu_id.c_str());
        return Aws::S3::Model::CreateMultipartUploadOutcome(result);
    }

    Aws::S3::Model::UploadPartOutcome UploadPart(const Aws::S3::Model::UploadPartRequest & request) const override
    {
        ++counters.uploadParts;

        if (injections)
        {
            if (auto opt_val = injections->call(request))
            {
                return std::move(*opt_val);
            }
        }

        const std::string data = readRequestBody(request.GetBody(), request.GetContentLength());
        counters.writtenSize += data.length();

        auto & bStore = store->GetBucketStore(request.GetBucket());
        auto etag = bStore.UploadPart(request.GetUploadId(), data);

        Aws::S3::Model::UploadPartResult result;
        result.SetETag(etag);
        return Aws::S3::Model::UploadPartOutcome(result);
    }

    Aws::S3::Model::CompleteMultipartUploadOutcome CompleteMultipartUpload(const Aws::S3::Model::CompleteMultipartUploadRequest & request) const override
    {
        ++counters.multiUploadComplete;

        if (injections)
        {
            if (auto opt_val = injections->call(request))
            {
                return std::move(*opt_val);
            }
        }

        auto & bStore = store->GetBucketStore(request.GetBucket());

        std::vector<std::string> etags;
        for (const auto & x: request.GetMultipartUpload().GetParts()) {
            etags.emplace_back(x.GetETag());
        }
        bStore.CompleteMPU(request.GetKey(), request.GetUploadId(), etags);

        Aws::S3::Model::CompleteMultipartUploadResult result;
        return Aws::S3::Model::CompleteMultipartUploadOutcome(result);
    }

    Aws::S3::Model::AbortMultipartUploadOutcome AbortMultipartUpload(const Aws::S3::Model::AbortMultipartUploadRequest & request) const override
    {
        ++counters.multiUploadAbort;

        if (injections)
        {
            if (auto opt_val = injections->call(request))
            {
                return std::move(*opt_val);
            }
        }

        auto & bStore = store->GetBucketStore(request.GetBucket());
        bStore.AbortMPU(request.GetUploadId());

        Aws::S3::Model::AbortMultipartUploadResult result;
        return Aws::S3::Model::AbortMultipartUploadOutcome(result);
    }

    /// Whole-object server-side copy. A CopyObject request carries no byte range, so it always copies the
    /// entire source object -- modelling the real S3 behaviour that makes it unsafe for a partial range.
    Aws::S3::Model::CopyObjectOutcome CopyObject(const Aws::S3::Model::CopyObjectRequest & request) const override
    {
        ++counters.copyObject;

        if (injections)
        {
            if (auto opt_val = injections->call(request))
            {
                return *opt_val;
            }
        }

        const auto [src_bucket, src_key] = splitCopySource(request.GetCopySource());
        const String & src_data = store->GetBucketStore(src_bucket).objects[src_key];
        store->GetBucketStore(request.GetBucket()).PutObject(request.GetKey(), src_data);

        Aws::S3::Model::CopyObjectResult result;
        return Aws::S3::Model::CopyObjectOutcome(result);
    }

    /// Ranged server-side copy of one multipart part. Honours the `CopySourceRange` so only the requested
    /// bytes are copied -- this is the path a partial-range copy must take.
    Aws::S3::Model::UploadPartCopyOutcome UploadPartCopy(const Aws::S3::Model::UploadPartCopyRequest & request) const override
    {
        ++counters.uploadPartCopy;

        const auto [src_bucket, src_key] = splitCopySource(request.GetCopySource());
        const String & src_data = store->GetBucketStore(src_bucket).objects[src_key];

        size_t begin = 0;
        size_t end = src_data.size() - 1;
        const auto & range = request.GetCopySourceRange();
        if (const String prefix = "bytes="; range.starts_with(prefix))
        {
            int ret = sscanf(range.c_str(), "bytes=%zu-%zu", &begin, &end); /// NOLINT
            chassert(ret == 2);
        }

        auto & dstStore = store->GetBucketStore(request.GetBucket());
        auto etag = dstStore.UploadPart(request.GetUploadId(), src_data.substr(begin, end - begin + 1));

        Aws::S3::Model::CopyPartResult copy_part_result;
        copy_part_result.SetETag(etag);
        Aws::S3::Model::UploadPartCopyResult result;
        result.SetCopyPartResult(copy_part_result);
        return Aws::S3::Model::UploadPartCopyOutcome(result);
    }

    std::shared_ptr<S3MemStrore> store;
    mutable EventCounts counters;
    mutable std::shared_ptr<InjectionModel> injections;
    void resetCounters() const { counters = {}; }
};

struct PutObjectFailIngection: InjectionModel
{
    std::optional<Aws::S3::Model::PutObjectOutcome> call(const Aws::S3::Model::PutObjectRequest & /*request*/) override
    {
        return Aws::Client::AWSError<Aws::Client::CoreErrors>(Aws::Client::CoreErrors::VALIDATION, "FailInjection", "PutObjectFailIngection", false);
    }
};

struct HeadObjectFailIngection: InjectionModel
{
    std::optional<Aws::S3::Model::HeadObjectOutcome> call(const Aws::S3::Model::HeadObjectRequest & /*request*/) override
    {
        return Aws::Client::AWSError<Aws::Client::CoreErrors>(Aws::Client::CoreErrors::VALIDATION, "FailInjection", "HeadObjectFailIngection", false);
    }
};

struct CreateMPUFailIngection: InjectionModel
{
    std::optional<Aws::S3::Model::CreateMultipartUploadOutcome> call(const Aws::S3::Model::CreateMultipartUploadRequest & /*request*/) override
    {
        return Aws::Client::AWSError<Aws::Client::CoreErrors>(Aws::Client::CoreErrors::VALIDATION, "FailInjection", "CreateMPUFailIngection", false);
    }
};

struct CompleteMPUFailIngection: InjectionModel
{
    std::optional<Aws::S3::Model::CompleteMultipartUploadOutcome> call(const Aws::S3::Model::CompleteMultipartUploadRequest & /*request*/) override
    {
        return Aws::Client::AWSError<Aws::Client::CoreErrors>(Aws::Client::CoreErrors::VALIDATION, "FailInjection", "CompleteMPUFailIngection", false);
    }
};

struct UploadPartFailIngection: InjectionModel
{
    std::optional<Aws::S3::Model::UploadPartOutcome> call(const Aws::S3::Model::UploadPartRequest & /*request*/) override
    {
        return Aws::Client::AWSError<Aws::Client::CoreErrors>(Aws::Client::CoreErrors::VALIDATION, "FailInjection", "UploadPartFailIngection", false);
    }
};

/// Rejects every CopyObject with `copy_error` and, if `put_error` is set, every PutObject with it.
struct RejectCopyAndPutInjection : InjectionModel
{
    explicit RejectCopyAndPutInjection(String copy_error_, std::optional<String> put_error_ = std::nullopt)
        : copy_error(std::move(copy_error_)), put_error(std::move(put_error_)) {}

    std::optional<Aws::S3::Model::CopyObjectOutcome> call(const Aws::S3::Model::CopyObjectRequest & /*request*/) override
    {
        return Aws::Client::AWSError<Aws::Client::CoreErrors>(Aws::Client::CoreErrors::VALIDATION, Aws::String(copy_error), "RejectCopyInjection", false);
    }

    std::optional<Aws::S3::Model::PutObjectOutcome> call(const Aws::S3::Model::PutObjectRequest & /*request*/) override
    {
        if (!put_error)
            return std::nullopt;
        return Aws::Client::AWSError<Aws::Client::CoreErrors>(Aws::Client::CoreErrors::VALIDATION, Aws::String(*put_error), "RejectPutInjection", false);
    }

    String copy_error;
    std::optional<String> put_error;
};

struct ChecksumRecordingInjection : InjectionModel
{
    std::optional<Aws::S3::Model::PutObjectOutcome> call(const Aws::S3::Model::PutObjectRequest & request) override
    {
        put_object_algorithm = request.GetChecksumAlgorithm();
        put_object_request_checksum_required = request.RequestChecksumRequired();
        put_object_should_compute_content_md5 = request.ShouldComputeContentMd5();
        put_object_content_md5 = getAdditionalCustomHeader(request, "content-md5");
        put_object_crc32_checksum = request.GetChecksumCRC32();
        put_object_sha256_checksum = request.GetChecksumSHA256();
        return std::nullopt;
    }

    std::optional<Aws::S3::Model::CreateMultipartUploadOutcome> call(const Aws::S3::Model::CreateMultipartUploadRequest & request) override
    {
        create_multipart_upload_algorithm = request.GetChecksumAlgorithm();
        return std::nullopt;
    }

    std::optional<Aws::S3::Model::UploadPartOutcome> call(const Aws::S3::Model::UploadPartRequest & request) override
    {
        upload_part_algorithms.push_back(request.GetChecksumAlgorithm());
        upload_part_crc32_checksums.emplace_back(request.GetChecksumCRC32());
        upload_part_sha256_checksums.emplace_back(request.GetChecksumSHA256());
        upload_part_content_md5s.emplace_back(getAdditionalCustomHeader(request, "content-md5"));
        return std::nullopt;
    }

    std::optional<Aws::S3::Model::CompleteMultipartUploadOutcome> call(const Aws::S3::Model::CompleteMultipartUploadRequest & request) override
    {
        for (const auto & part : request.GetMultipartUpload().GetParts())
        {
            complete_part_crc32_checksums.emplace_back(part.GetChecksumCRC32());
            complete_part_sha256_checksums.emplace_back(part.GetChecksumSHA256());
        }
        return std::nullopt;
    }

    /// The value carried by an additional custom header (empty when absent). `SetAdditionalCustomHeaderValue`
    /// lowercases the name on the way in, so the lookup must use the lower-case spelling.
    static String getAdditionalCustomHeader(const Aws::AmazonWebServiceRequest & request, const std::string & name)
    {
        const auto & headers = request.GetAdditionalCustomHeaders();
        const auto it = headers.find(Aws::String{name});
        return it == headers.end() ? String{} : it->second;
    }

    Aws::S3::Model::ChecksumAlgorithm put_object_algorithm = Aws::S3::Model::ChecksumAlgorithm::NOT_SET;
    bool put_object_request_checksum_required = false;
    bool put_object_should_compute_content_md5 = true;
    String put_object_content_md5;
    String put_object_crc32_checksum;
    String put_object_sha256_checksum;
    Aws::S3::Model::ChecksumAlgorithm create_multipart_upload_algorithm = Aws::S3::Model::ChecksumAlgorithm::NOT_SET;
    std::vector<Aws::S3::Model::ChecksumAlgorithm> upload_part_algorithms;
    std::vector<String> upload_part_crc32_checksums;
    std::vector<String> upload_part_sha256_checksums;
    std::vector<String> upload_part_content_md5s;
    std::vector<String> complete_part_crc32_checksums;
    std::vector<String> complete_part_sha256_checksums;
};

struct CompleteMPURecordingInjection : InjectionModel
{
    std::optional<Aws::S3::Model::CompleteMultipartUploadOutcome> call(const Aws::S3::Model::CompleteMultipartUploadRequest & request) override
    {
        seen_if_none_match.emplace_back(request.GetIfNoneMatch());
        return std::nullopt;
    }

    std::vector<std::string> seen_if_none_match;
};

/// Fails the first `fail_times` CompleteMultipartUpload calls with the un-typed MinIO `InvalidPart`
/// eventual-consistency error, then lets the real mock store handle the rest. The AWS SDK cannot map
/// <Code>InvalidPart</Code> to a typed model error, so it produces UNKNOWN as the error type and keeps
/// the raw code only in the exception name -- exactly the shape WriteBufferFromS3 must recognise to
/// retry (see AWSErrorMarshaller::Marshall).
struct CompleteMPUInvalidPartOnceIngection : InjectionModel
{
    explicit CompleteMPUInvalidPartOnceIngection(size_t fail_times_) : fail_times(fail_times_) {}

    std::optional<Aws::S3::Model::CompleteMultipartUploadOutcome> call(const Aws::S3::Model::CompleteMultipartUploadRequest & /*request*/) override
    {
        if (calls++ >= fail_times)
            return std::nullopt;
        return Aws::Client::AWSError<Aws::Client::CoreErrors>(
            Aws::Client::CoreErrors::UNKNOWN,
            "InvalidPart",
            "One or more of the specified parts could not be found. The part may not have been uploaded, "
            "or the specified entity tag may not match the part's entity tag.",
            false);
    }

    size_t fail_times;
    size_t calls = 0;
};

/// `PreconditionFailed` as the SDK actually produces it: 412 carries an <Code>PreconditionFailed</Code>
/// that has no typed S3 model error, so AWSErrorMarshaller yields UNKNOWN and keeps the raw code in the
/// exception name only -- the shape WriteBufferFromS3 must recognise.
inline Aws::Client::AWSError<Aws::Client::CoreErrors> makePreconditionFailedError()
{
    return Aws::Client::AWSError<Aws::Client::CoreErrors>(
        Aws::Client::CoreErrors::UNKNOWN,
        "PreconditionFailed",
        "At least one of the pre-conditions you specified did not hold",
        false);
}

/// Replays the lost-response scenario for a conditional (`If-None-Match: *`) PutObject: the first
/// attempt lands the object server-side but its response is lost, reported as the bogus MinIO
/// NO_SUCH_KEY that WriteBufferFromS3 retries; the replay then sees the object it just wrote and gets
/// 412. Records the metadata and both conditional headers of every request, so a test can assert what
/// was stamped and which condition its own mode is supposed to send.
struct PutObjectLostResponseThenPreconditionFailed : InjectionModel
{
    PutObjectLostResponseThenPreconditionFailed(std::shared_ptr<S3MemStrore> store_, bool store_first_attempt_)
        : store(std::move(store_)), store_first_attempt(store_first_attempt_) {}

    std::optional<Aws::S3::Model::PutObjectOutcome> call(const Aws::S3::Model::PutObjectRequest & request) override
    {
        /// Serves both conditional single-part modes: `If-None-Match: *` and `If-Match: <etag>`.
        EXPECT_FALSE(request.GetIfNoneMatch().empty() && request.GetIfMatch().empty());

        BucketMemStore::Metadata metadata;
        for (const auto & [name, value] : request.GetMetadata())
            metadata[name] = value;
        seen_metadata.push_back(metadata);
        seen_if_none_match.emplace_back(request.GetIfNoneMatch());
        seen_if_match.emplace_back(request.GetIfMatch());

        if (calls++ > 0)
            return makePreconditionFailedError();

        if (store_first_attempt)
        {
            const std::string data = readRequestBody(request.GetBody(), request.GetContentLength());
            store->GetBucketStore(request.GetBucket()).PutObject(request.GetKey(), data, metadata);
        }

        return Aws::Client::AWSError<Aws::S3::S3Errors>(
            Aws::S3::S3Errors::NO_SUCH_KEY, "NoSuchKey", "The specified key does not exist.", false);
    }

    std::shared_ptr<S3MemStrore> store;
    bool store_first_attempt;
    size_t calls = 0;
    std::vector<BucketMemStore::Metadata> seen_metadata;
    std::vector<std::string> seen_if_none_match;
    std::vector<std::string> seen_if_match;
};

/// A store that does not overwrite objects (Amazon S3 Tables): an unconditional PutObject over an existing key gets
/// 412. The first attempt lands but its response is lost (the NO_SUCH_KEY that WriteBufferFromS3 retries). Each
/// attempt reads the body past its end, as the HTTP client does, which leaves the stream failed.
struct PutObjectLostResponseThenOverwriteRefused : InjectionModel
{
    explicit PutObjectLostResponseThenOverwriteRefused(std::shared_ptr<S3MemStrore> store_) : store(std::move(store_)) {}

    std::optional<Aws::S3::Model::PutObjectOutcome> call(const Aws::S3::Model::PutObjectRequest & request) override
    {
        BucketMemStore::Metadata metadata;
        for (const auto & [name, value] : request.GetMetadata())
            metadata[name] = value;
        seen_metadata.push_back(metadata);
        seen_if_none_match.emplace_back(request.GetIfNoneMatch());
        seen_if_match.emplace_back(request.GetIfMatch());

        const std::string data = readRequestBody(request.GetBody(), request.GetContentLength() + 1);
        EXPECT_TRUE(request.GetBody()->fail());

        if (calls++ > 0)
            return makePreconditionFailedError();

        store->GetBucketStore(request.GetBucket()).PutObject(request.GetKey(), data, metadata, request.GetContentType());
        return Aws::Client::AWSError<Aws::S3::S3Errors>(
            Aws::S3::S3Errors::NO_SUCH_KEY, "NoSuchKey", "The specified key does not exist.", false);
    }

    std::shared_ptr<S3MemStrore> store;
    size_t calls = 0;
    std::vector<BucketMemStore::Metadata> seen_metadata;
    std::vector<std::string> seen_if_none_match;
    std::vector<std::string> seen_if_match;
};

/// Every PutObject attempt fails with 412 -- a genuinely pre-existing object, written by somebody
/// else. Records the metadata and both conditional headers of every request; this injection serves
/// the `If-None-Match`, the `If-Match` and the unconditional arms, so each asserts the exact pair of
/// headers its own mode is supposed to send.
struct PutObjectPreconditionFailedInjection : InjectionModel
{
    std::optional<Aws::S3::Model::PutObjectOutcome> call(const Aws::S3::Model::PutObjectRequest & request) override
    {
        BucketMemStore::Metadata metadata;
        for (const auto & [name, value] : request.GetMetadata())
            metadata[name] = value;
        seen_metadata.push_back(metadata);
        seen_if_none_match.emplace_back(request.GetIfNoneMatch());
        seen_if_match.emplace_back(request.GetIfMatch());
        return makePreconditionFailedError();
    }

    std::vector<BucketMemStore::Metadata> seen_metadata;
    std::vector<std::string> seen_if_none_match;
    std::vector<std::string> seen_if_match;
};

/// A conditional PutObject that gets 412 while the HEAD used to verify the write token also fails.
/// The write must report the original 412, never succeed on an unverifiable object.
struct PutObjectPreconditionFailedAndHeadFailsInjection : InjectionModel
{
    std::optional<Aws::S3::Model::PutObjectOutcome> call(const Aws::S3::Model::PutObjectRequest & request) override
    {
        EXPECT_FALSE(request.GetIfNoneMatch().empty());
        return makePreconditionFailedError();
    }

    std::optional<Aws::S3::Model::HeadObjectOutcome> call(const Aws::S3::Model::HeadObjectRequest & /*request*/) override
    {
        return Aws::Client::AWSError<Aws::Client::CoreErrors>(
            Aws::Client::CoreErrors::VALIDATION, "FailInjection", "HeadObjectFailIngection", false);
    }
};

/// Replays the lost-response scenario for a conditional CompleteMultipartUpload: the first attempt
/// completes the upload server-side but its response is lost (reported as the MinIO NO_SUCH_KEY that
/// WriteBufferFromS3 retries), so the replay sees the object it just wrote and gets 412.
struct CompleteMPULostResponseThenPreconditionFailed : InjectionModel
{
    explicit CompleteMPULostResponseThenPreconditionFailed(std::shared_ptr<S3MemStrore> store_)
        : store(std::move(store_)) {}

    std::optional<Aws::S3::Model::CompleteMultipartUploadOutcome> call(
        const Aws::S3::Model::CompleteMultipartUploadRequest & request) override
    {
        /// Serves both conditional multipart modes: `If-None-Match: *` and `If-Match: <etag>`.
        EXPECT_FALSE(request.GetIfNoneMatch().empty() && request.GetIfMatch().empty());
        seen_if_none_match.emplace_back(request.GetIfNoneMatch());
        seen_if_match.emplace_back(request.GetIfMatch());

        if (calls++ > 0)
            return makePreconditionFailedError();

        std::vector<std::string> etags;
        for (const auto & part : request.GetMultipartUpload().GetParts())
            etags.emplace_back(part.GetETag());
        store->GetBucketStore(request.GetBucket()).CompleteMPU(request.GetKey(), request.GetUploadId(), etags);

        return Aws::Client::AWSError<Aws::S3::S3Errors>(
            Aws::S3::S3Errors::NO_SUCH_KEY, "NoSuchKey", "The specified key does not exist.", false);
    }

    std::shared_ptr<S3MemStrore> store;
    size_t calls = 0;
    std::vector<std::string> seen_if_none_match;
    std::vector<std::string> seen_if_match;
};

/// Every conditional CompleteMultipartUpload attempt fails with 412 -- a genuinely pre-existing
/// object. Records the metadata CreateMultipartUpload stamped so a test can assert the token, and
/// both conditional headers of the completion so each mode can assert the pair it sends.
struct CompleteMPUPreconditionFailedInjection : InjectionModel
{
    std::optional<Aws::S3::Model::CreateMultipartUploadOutcome> call(
        const Aws::S3::Model::CreateMultipartUploadRequest & request) override
    {
        BucketMemStore::Metadata metadata;
        for (const auto & [name, value] : request.GetMetadata())
            metadata[name] = value;
        seen_create_metadata.push_back(metadata);
        return std::nullopt;
    }

    std::optional<Aws::S3::Model::CompleteMultipartUploadOutcome> call(
        const Aws::S3::Model::CompleteMultipartUploadRequest & request) override
    {
        EXPECT_FALSE(request.GetIfNoneMatch().empty() && request.GetIfMatch().empty());
        seen_if_none_match.emplace_back(request.GetIfNoneMatch());
        seen_if_match.emplace_back(request.GetIfMatch());
        return makePreconditionFailedError();
    }

    std::vector<BucketMemStore::Metadata> seen_create_metadata;
    std::vector<std::string> seen_if_none_match;
    std::vector<std::string> seen_if_match;
};

/// Reports `NO_SUCH_UPLOAD` on every CompleteMultipartUpload, optionally completing the upload
/// server-side first -- the shape of an upload id the server has already consumed. Records both
/// conditional headers of every attempt because this injection serves the conditional and the
/// unconditional arms, so each asserts the pair its own mode sends.
struct CompleteMPUNoSuchUploadInjection : InjectionModel
{
    CompleteMPUNoSuchUploadInjection(std::shared_ptr<S3MemStrore> store_, bool complete_first_attempt_)
        : store(std::move(store_)), complete_first_attempt(complete_first_attempt_) {}

    std::optional<Aws::S3::Model::CompleteMultipartUploadOutcome> call(
        const Aws::S3::Model::CompleteMultipartUploadRequest & request) override
    {
        seen_if_none_match.emplace_back(request.GetIfNoneMatch());
        seen_if_match.emplace_back(request.GetIfMatch());

        if (complete_first_attempt && calls == 0)
        {
            std::vector<std::string> etags;
            for (const auto & part : request.GetMultipartUpload().GetParts())
                etags.emplace_back(part.GetETag());
            store->GetBucketStore(request.GetBucket()).CompleteMPU(request.GetKey(), request.GetUploadId(), etags);
        }
        ++calls;

        return Aws::Client::AWSError<Aws::S3::S3Errors>(
            Aws::S3::S3Errors::NO_SUCH_UPLOAD,
            "NoSuchUpload",
            "The specified upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed.",
            false);
    }

    std::shared_ptr<S3MemStrore> store;
    bool complete_first_attempt;
    size_t calls = 0;
    std::vector<std::string> seen_if_none_match;
    std::vector<std::string> seen_if_match;
};

struct BaseSyncPolicy
{
    virtual ~BaseSyncPolicy() = default;
    virtual DB::ThreadPoolCallbackRunnerUnsafe<void> getScheduler() { return {}; }
    virtual void execute(size_t) {}
    virtual void setAutoExecute(bool) {}

    [[nodiscard]] virtual size_t size() const { return 0; }
    [[nodiscard]] virtual bool empty() const { return size() == 0; }
};

struct SimpleAsyncTasks : BaseSyncPolicy
{
    bool auto_execute = false;
    std::deque<std::packaged_task<void()>> queue;

    DB::ThreadPoolCallbackRunnerUnsafe<void> getScheduler() override
    {
        return [this] (std::function<void()> && operation, size_t /*priority*/)
        {
            if (auto_execute)
            {
                auto task = std::packaged_task<void()>(std::move(operation));
                task();
                return task.get_future();
            }

            queue.emplace_back(std::move(operation));
            return queue.back().get_future();
        };
    }

    void execute(size_t limit) override
    {
        if (limit == 0)
            limit = queue.size();

        while (!queue.empty() && limit)
        {
            auto & request = queue.front();
            request();

            queue.pop_front();
            --limit;
        }
    }

    void setAutoExecute(bool value) override
    {
        auto_execute = value;
        if (auto_execute)
            execute(0);
    }

    [[nodiscard]] size_t size() const override { return queue.size(); }
};

/// Counts the two ways an MD5 can be produced: `Update` is the hash the upload path feeds from the
/// staged part buffer, `Calculate` is the whole-body derivation the SDK performs on its own when the
/// `Content-MD5` header is absent. Watching the counts tells a test *when* the part is hashed
/// (which is what decides whether it happens on the writer thread or on an upload worker), not just
/// what value came out.
class CountingMD5Hash : public Aws::Utils::Crypto::Hash
{
public:
    CountingMD5Hash(std::shared_ptr<Aws::Utils::Crypto::Hash> inner_, size_t * updates_, size_t * whole_body_)
        : inner(std::move(inner_)), updates(updates_), whole_body(whole_body_) {}

    Aws::Utils::Crypto::HashResult Calculate(const Aws::String & str) override
    {
        ++*whole_body;
        return inner->Calculate(str);
    }

    Aws::Utils::Crypto::HashResult Calculate(Aws::IStream & stream) override
    {
        ++*whole_body;
        return inner->Calculate(stream);
    }

    void Update(unsigned char * buffer, size_t buffer_size) override
    {
        ++*updates;
        inner->Update(buffer, buffer_size);
    }

    Aws::Utils::Crypto::HashResult GetHash() override { return inner->GetHash(); }

private:
    std::shared_ptr<Aws::Utils::Crypto::Hash> inner;
    size_t * updates;
    size_t * whole_body;
};

/// Installs `CountingMD5Hash` as the SDK's MD5 implementation for the scope of a test. The SDK reads
/// its factory through a bare pointer from a global slot, so `CreateImplementation` must step aside
/// (a null factory is turned back into the default one by `InitCrypto`) to obtain the real
/// implementation, then reinstall itself.
class CountingMD5Factory : public Aws::Utils::Crypto::HashFactory
{
public:
    CountingMD5Factory(size_t * updates_, size_t * whole_body_) : updates(updates_), whole_body(whole_body_) {}

    /// Two-phase wiring: the factory can only be installed once its own shared_ptr exists. Weak on
    /// purpose -- a strong self-reference would outlive the `ScopedMD5UpdateCounter` clearing the SDK
    /// slot and leak, which LeakSanitizer reports as a failure of the whole test binary.
    void holdSelfReference(const std::shared_ptr<Aws::Utils::Crypto::HashFactory> & self) { self_reference = self; }

    std::shared_ptr<Aws::Utils::Crypto::Hash> CreateImplementation() const override
    {
        auto self = self_reference.lock();

        Aws::Utils::Crypto::SetMD5Factory(nullptr);
        Aws::Utils::Crypto::InitCrypto();
        auto real = Aws::Utils::Crypto::CreateMD5Implementation();
        Aws::Utils::Crypto::SetMD5Factory(self);

        return std::make_shared<CountingMD5Hash>(std::move(real), updates, whole_body);
    }

private:
    size_t * updates;
    size_t * whole_body;
    std::weak_ptr<Aws::Utils::Crypto::HashFactory> self_reference;
};

class ScopedMD5UpdateCounter
{
public:
    ScopedMD5UpdateCounter()
    {
        auto factory = std::make_shared<CountingMD5Factory>(&updates, &whole_body);
        factory->holdSelfReference(factory);
        Aws::Utils::Crypto::SetMD5Factory(std::move(factory));
    }

    ~ScopedMD5UpdateCounter()
    {
        Aws::Utils::Crypto::SetMD5Factory(nullptr);
        Aws::Utils::Crypto::InitCrypto();
    }

    ScopedMD5UpdateCounter(const ScopedMD5UpdateCounter &) = delete;
    ScopedMD5UpdateCounter & operator=(const ScopedMD5UpdateCounter &) = delete;

    size_t updateCalls() const { return updates; }
    size_t wholeBodyComputations() const { return whole_body; }

private:
    size_t updates = 0;
    size_t whole_body = 0;
};

}

using namespace DB;

static void writeAsOneBlock(WriteBuffer& buf, size_t size)
{
    std::vector<char> data(size, 'a');
    buf.write(data.data(), data.size());
}

static void writeAsPieces(WriteBuffer& buf, size_t size)
{
    size_t ceil = 15ull*1024*1024*1024;
    size_t piece = 1;
    size_t written = 0;
    while (written < size) {
        size_t len = std::min({piece, size-written, ceil});
        writeAsOneBlock(buf, len);
        written += len;
        piece *= 2;
    }
}

class WBS3Test : public ::testing::Test
{
public:
    const String bucket = "WBS3Test-bucket";

    Settings & getSettings()
    {
        return settings;
    }

    MockS3::BaseSyncPolicy & getAsyncPolicy()
    {
        return *async_policy;
    }

    std::unique_ptr<WriteBufferFromS3> getWriteBuffer(
        String file_name = "file",
        const WriteSettings & write_settings = {},
        std::optional<ObjectAttributes> object_metadata = std::nullopt)
    {
        S3::S3RequestSettings request_settings;
        request_settings.updateFromSettings(settings, /* if_changed */true, /* validate_settings */false);

        client->resetCounters();

        getAsyncPolicy().setAutoExecute(false);

        return std::make_unique<WriteBufferFromS3>(
                    client,
                    bucket,
                    file_name,
                    DBMS_DEFAULT_BUFFER_SIZE,
                    request_settings,
                    nullptr,
                    std::move(object_metadata),
                    getAsyncPolicy().getScheduler(),
                    write_settings);
    }

    /// The Iceberg conditional create-if-absent write: `If-None-Match: *`.
    static WriteSettings conditionalCreateWriteSettings()
    {
        WriteSettings write_settings;
        write_settings.object_storage_write_if_none_match = "*";
        return write_settings;
    }

    /// The Iceberg conditional replace-this-version write: `If-Match: <etag>`.
    static WriteSettings conditionalReplaceWriteSettings()
    {
        WriteSettings write_settings;
        write_settings.object_storage_write_if_match = "some-etag";
        return write_settings;
    }

    /// Writes `payload` to `key` and expects the 412 of the refused write to reach the caller.
    void writeExpectingPreconditionFailed(
        const String & key, char payload, const WriteSettings & write_settings = {},
        std::optional<ObjectAttributes> object_metadata = std::nullopt)
    {
        EXPECT_THROW({
            try {
                auto buffer = getWriteBuffer(key, write_settings, std::move(object_metadata));
                buffer->write(payload);

                getAsyncPolicy().setAutoExecute(true);
                buffer->finalize();
            }
            catch (const DB::Exception & e)
            {
                ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
                EXPECT_THAT(e.what(), testing::HasSubstr("pre-conditions you specified did not hold"));
                throw;
            }
          }, DB::S3Exception);
    }

    void setInjectionModel(std::shared_ptr<MockS3::InjectionModel> injections_)
    {
        client->setInjectionModel(injections_);
    }

    void runSimpleScenario(MockS3::EventCounts expected_counters, size_t size)
    {
        auto scenario = [&] (std::function<void(WriteBuffer& buf, size_t size)> writeMethod) {
            auto buffer = getWriteBuffer("file");
            writeMethod(*buffer, size);

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();

            expected_counters.writtenSize = size;
            assertCountersEQ(expected_counters);

            auto & bStore = client->store->GetBucketStore(bucket);
            auto & data = bStore.objects["file"];
            ASSERT_EQ(size, data.size());
            for (char c : data)
               ASSERT_EQ('a', c);
        };

        scenario(writeAsOneBlock);
        scenario(writeAsPieces);
    }

    void assertCountersEQ(const MockS3::EventCounts & canonical) {
        const auto & actual = client->counters;
        ASSERT_EQ(canonical.headObject, actual.headObject);
        ASSERT_EQ(canonical.getObject, actual.getObject);
        ASSERT_EQ(canonical.putObject, actual.putObject);
        ASSERT_EQ(canonical.multiUploadCreate, actual.multiUploadCreate);
        ASSERT_EQ(canonical.multiUploadComplete, actual.multiUploadComplete);
        ASSERT_EQ(canonical.multiUploadAbort, actual.multiUploadAbort);
        ASSERT_EQ(canonical.uploadParts, actual.uploadParts);
        ASSERT_EQ(canonical.writtenSize, actual.writtenSize);
    }

    auto getCompletedPartUploads ()
    {
         return client->store->GetBucketStore(bucket).GetCompletedPartUploads();
    }

protected:
    Settings settings;

    std::shared_ptr<MockS3::Client> client;
    std::unique_ptr<MockS3::BaseSyncPolicy> async_policy;

    void SetUp() override
    {
        client = MockS3::Client::CreateClient(bucket);
        async_policy = std::make_unique<MockS3::BaseSyncPolicy>();
    }

    void TearDown() override
    {
        client.reset();
        async_policy.reset();
    }
};

class SyncAsync : public WBS3Test, public ::testing::WithParamInterface<bool>
{
protected:
    bool test_with_pool = false;

    void SetUp() override
    {
        test_with_pool = GetParam();
        client = MockS3::Client::CreateClient(bucket);
        if (test_with_pool)
        {
            /// Do not block the main thread awaiting the others task.
            /// This test use the only one thread at all
            getSettings()[Setting::s3_max_inflight_parts_for_one_file] = 0;
            async_policy = std::make_unique<MockS3::SimpleAsyncTasks>();
        }
        else
        {
            async_policy = std::make_unique<MockS3::BaseSyncPolicy>();
        }
    }
};

INSTANTIATE_TEST_SUITE_P(WBS3
    , SyncAsync
    , ::testing::Values(true, false)
    , [] (const ::testing::TestParamInfo<SyncAsync::ParamType>& info_param) {
        std::string name = info_param.param ? "async" : "sync";
        return name;
  });

TEST_P(SyncAsync, ExceptionOnHead) {
    setInjectionModel(std::make_shared<MockS3::HeadObjectFailIngection>());

    getSettings()[Setting::s3_check_objects_after_upload] = true;

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("exception_on_head_1");
            buffer->write('A');
            buffer->next();

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch( const DB::Exception& e )
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("Immediately after upload:"));
            throw;
        }
    }, DB::S3Exception);
}

TEST_P(SyncAsync, ExceptionOnPut) {
    setInjectionModel(std::make_shared<MockS3::PutObjectFailIngection>());

    EXPECT_THROW({
        try
        {
            auto buffer = getWriteBuffer("exception_on_put_1");
            buffer->write('A');
            buffer->next();

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch( const DB::Exception& e )
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("PutObjectFailIngection"));
            throw;
        }
      }, DB::S3Exception);

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("exception_on_put_2");
            buffer->write('A');

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch( const DB::Exception& e )
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("PutObjectFailIngection"));
            throw;
        }
      }, DB::S3Exception);

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("exception_on_put_3");
            buffer->write('A');
            getAsyncPolicy().setAutoExecute(true);
            buffer->preFinalize();

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch( const DB::Exception& e )
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("PutObjectFailIngection"));
            throw;
        }
      }, DB::S3Exception);

}

TEST_P(SyncAsync, ExceptionOnCreateMPU) {
    setInjectionModel(std::make_shared<MockS3::CreateMPUFailIngection>());

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // no single part
    getSettings()[Setting::s3_min_upload_part_size] = 1; // small parts ara ok

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("exception_on_create_mpu_1");
            buffer->write('A');
            buffer->next();
            buffer->write('A');
            buffer->next();

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch( const DB::Exception& e )
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("CreateMPUFailIngection"));
            throw;
        }
      }, DB::S3Exception);

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("exception_on_create_mpu_2");
            buffer->write('A');
            buffer->preFinalize();

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch( const DB::Exception& e )
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("CreateMPUFailIngection"));
            throw;
        }
      }, DB::S3Exception);

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("exception_on_create_mpu_2");
            buffer->write('A');

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch( const DB::Exception& e )
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("CreateMPUFailIngection"));
            throw;
        }
      }, DB::S3Exception);
}

TEST_P(SyncAsync, UploadChecksumAlgorithmSHA256Multipart)
{
    auto injection = std::make_shared<MockS3::ChecksumRecordingInjection>();
    setInjectionModel(injection);

    getSettings()[Setting::s3_upload_checksum_algorithm] = "SHA256";
    getSettings()[Setting::s3_max_single_part_upload_size] = 0;
    getSettings()[Setting::s3_min_upload_part_size] = 1;

    auto buffer = getWriteBuffer("checksum_sha256_multipart");
    writeAsOneBlock(*buffer, 10);

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    ASSERT_EQ(Aws::S3::Model::ChecksumAlgorithm::SHA256, injection->create_multipart_upload_algorithm);
    ASSERT_THAT(injection->upload_part_algorithms, testing::Not(testing::IsEmpty()));
    ASSERT_THAT(injection->upload_part_algorithms, testing::Each(Aws::S3::Model::ChecksumAlgorithm::SHA256));
    ASSERT_EQ(injection->upload_part_sha256_checksums, injection->complete_part_sha256_checksums);
    ASSERT_THAT(injection->complete_part_sha256_checksums, testing::Each(testing::Not(testing::IsEmpty())));
}

TEST_P(SyncAsync, UploadChecksumAlgorithmCRC32Singlepart)
{
    auto injection = std::make_shared<MockS3::ChecksumRecordingInjection>();
    setInjectionModel(injection);

    getSettings()[Setting::s3_upload_checksum_algorithm] = "CRC32";

    auto buffer = getWriteBuffer("checksum_crc32_singlepart");
    writeAsOneBlock(*buffer, 10);

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    ASSERT_EQ(Aws::S3::Model::ChecksumAlgorithm::CRC32, injection->put_object_algorithm);
}

TEST_F(WBS3Test, CopyDataUploadChecksumAlgorithmCRC32Multipart)
{
    auto injection = std::make_shared<MockS3::ChecksumRecordingInjection>();
    setInjectionModel(injection);

    getSettings()[Setting::s3_upload_checksum_algorithm] = "CRC32";
    getSettings()[Setting::s3_max_single_part_upload_size] = 0;
    getSettings()[Setting::s3_min_upload_part_size] = 1;

    const String data(10, 'a');
    CreateReadBuffer create_read_buffer = [data]() -> std::unique_ptr<SeekableReadBuffer>
    {
        return std::make_unique<ReadBufferFromString>(data);
    };

    S3::S3RequestSettings request_settings;
    request_settings.updateFromSettings(getSettings(), /* if_changed */ true, /* validate_settings */ false);

    copyDataToS3File(
        create_read_buffer,
        0,
        data.size(),
        client,
        bucket,
        "copy_checksum_crc32_multipart",
        request_settings,
        nullptr,
        getAsyncPolicy().getScheduler(),
        std::nullopt);

    ASSERT_EQ(Aws::S3::Model::ChecksumAlgorithm::CRC32, injection->create_multipart_upload_algorithm);
    ASSERT_THAT(injection->upload_part_algorithms, testing::Not(testing::IsEmpty()));
    ASSERT_THAT(injection->upload_part_algorithms, testing::Each(Aws::S3::Model::ChecksumAlgorithm::CRC32));
    ASSERT_EQ(injection->upload_part_crc32_checksums, injection->complete_part_crc32_checksums);
    ASSERT_THAT(injection->complete_part_crc32_checksums, testing::Each(testing::Not(testing::IsEmpty())));
    ASSERT_EQ(data, client->store->GetBucketStore(bucket).objects["copy_checksum_crc32_multipart"]);
}

TEST_F(WBS3Test, UploadChecksumAlgorithmValidationAndNormalization)
{
    getSettings()[Setting::s3_upload_checksum_algorithm] = "crc32";

    S3::S3RequestSettings request_settings;
    request_settings.updateFromSettings(getSettings(), /* if_changed */ true, /* validate_settings */ true);

    ASSERT_EQ("CRC32", request_settings[S3RequestSetting::upload_checksum_algorithm].value);

    /// `MD5` normalizes to upper case. The FIPS rejection is a runtime check, not a validation one.
    getSettings()[Setting::s3_upload_checksum_algorithm] = "md5";
    request_settings.updateFromSettings(getSettings(), /* if_changed */ true, /* validate_settings */ true);
    ASSERT_EQ("MD5", request_settings[S3RequestSetting::upload_checksum_algorithm].value);

    getSettings()[Setting::s3_upload_checksum_algorithm] = "MD4";

    EXPECT_THROW({
        try
        {
            request_settings.updateFromSettings(getSettings(), /* if_changed */ true, /* validate_settings */ true);
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(ErrorCodes::INVALID_SETTING_VALUE, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("only supports MD5, CRC32, SHA256"));
            throw;
        }
    }, DB::Exception);
}

TEST_F(WBS3Test, UploadChecksumAlgorithmDefaults)
{
    using Algorithm = S3::RequestChecksum::Algorithm;

    /// Default-constructed settings leave upload_checksum_algorithm empty.
    S3::S3RequestSettings request_settings;
    const bool fips = DB::OpenSSLInitializer::instance().isFIPSEnabled();

    /// Empty setting: always defer to the SDK's `Content-MD5`, including under FIPS where the SDK drops it.
    /// Attaching a flexible checksum is opt-in, because support for `x-amz-checksum-*` outside AWS is inconsistent.
    ASSERT_EQ(Algorithm::MD5,
        S3::RequestChecksum::getUploadChecksumAlgorithm(request_settings, /* is_s3express_bucket */ false));

    /// S3Express does not support `Content-MD5`, so the default upload checksum is `CRC32`.
    ASSERT_EQ(Algorithm::CRC32,
        S3::RequestChecksum::getUploadChecksumAlgorithm(request_settings, /* is_s3express_bucket */ true));

    /// S3Express honors an explicit flexible algorithm instead of forcing CRC32.
    getSettings()[Setting::s3_upload_checksum_algorithm] = "SHA256";
    request_settings.updateFromSettings(getSettings(), /* if_changed */ true, /* validate_settings */ true);
    ASSERT_EQ(Algorithm::SHA256,
        S3::RequestChecksum::getUploadChecksumAlgorithm(request_settings, /* is_s3express_bucket */ true));

    /// S3Express cannot use MD5 (no Content-MD5), so an explicit MD5 is rejected rather than silently upgraded.
    if (!fips)
    {
        getSettings()[Setting::s3_upload_checksum_algorithm] = "MD5";
        request_settings.updateFromSettings(getSettings(), /* if_changed */ true, /* validate_settings */ true);
        EXPECT_THROW({
            try
            {
                S3::RequestChecksum::getUploadChecksumAlgorithm(request_settings, /* is_s3express_bucket */ true);
            }
            catch (const DB::Exception & e)
            {
                ASSERT_EQ(ErrorCodes::INVALID_SETTING_VALUE, e.code());
                EXPECT_THAT(e.what(), testing::HasSubstr("cannot be MD5 for S3Express buckets"));
                throw;
            }
        }, DB::Exception);
    }
}

TEST_F(WBS3Test, UploadChecksumAlgorithmRuntimeValidation)
{
    S3::S3RequestSettings request_settings;

    getSettings()[Setting::s3_upload_checksum_algorithm] = "MD4";
    request_settings.updateFromSettings(getSettings(), /* if_changed */ true, /* validate_settings */ false);

    EXPECT_THROW({
        try
        {
            S3::RequestChecksum::getUploadChecksumAlgorithm(request_settings, /* is_s3express_bucket */ false);
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(ErrorCodes::INVALID_SETTING_VALUE, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("only supports MD5, CRC32, SHA256"));
            throw;
        }
    }, DB::Exception);

    if (DB::OpenSSLInitializer::instance().isFIPSEnabled())
    {
        getSettings()[Setting::s3_upload_checksum_algorithm] = "MD5";
        request_settings.updateFromSettings(getSettings(), /* if_changed */ true, /* validate_settings */ false);

        EXPECT_THROW({
            try
            {
                S3::RequestChecksum::getUploadChecksumAlgorithm(request_settings, /* is_s3express_bucket */ false);
            }
            catch (const DB::Exception & e)
            {
                ASSERT_EQ(ErrorCodes::INVALID_SETTING_VALUE, e.code());
                EXPECT_THAT(e.what(), testing::HasSubstr("cannot be MD5 because the MD5 digest is not available"));
                throw;
            }
        }, DB::Exception);
    }
}

TEST_F(WBS3Test, UploadChecksumAlgorithmEmptyDefaultSinglepart)
{
    /// The empty setting keeps the SDK's `Content-MD5` path, including under FIPS where the SDK silently
    /// omits the header. Attaching a flexible checksum is opt-in.
    auto injection = std::make_shared<MockS3::ChecksumRecordingInjection>();
    setInjectionModel(injection);

    auto buffer = getWriteBuffer("checksum_empty_default_singlepart");
    writeAsOneBlock(*buffer, 10);

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    ASSERT_EQ(Aws::S3::Model::ChecksumAlgorithm::NOT_SET, injection->put_object_algorithm);
    ASSERT_FALSE(injection->put_object_request_checksum_required);
    ASSERT_TRUE(injection->put_object_should_compute_content_md5);

    /// The default upload checksum (`Content-MD5`) is computed by the upload worker out of the staged
    /// part and attached to the request before it is sent, so the SDK does not scan the body a second
    /// time to derive the header. The value must be exactly the MD5 of what was written.
    if (!DB::OpenSSLInitializer::instance().isFIPSEnabled())
        ASSERT_EQ(injection->put_object_content_md5, Aws::Utils::HashingUtils::Base64Encode(Aws::Utils::HashingUtils::CalculateMD5(Aws::String(10, 'a'))));
    else
        ASSERT_TRUE(injection->put_object_content_md5.empty());
}

/// The multipart twin of the default-checksum test: every UploadPart request carries the MD5 the
/// upload worker computed out of its own staged part buffer, each part's value covering exactly
/// that part's bytes.
TEST_F(WBS3Test, UploadChecksumAlgorithmEmptyDefaultMultipart)
{
    auto injection = std::make_shared<MockS3::ChecksumRecordingInjection>();
    setInjectionModel(injection);

    getSettings()[Setting::s3_max_single_part_upload_size] = 0;
    getSettings()[Setting::s3_min_upload_part_size] = 1;

    auto buffer = getWriteBuffer("checksum_empty_default_multipart");
    writeAsOneBlock(*buffer, 10);

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    ASSERT_THAT(injection->upload_part_content_md5s, testing::Not(testing::IsEmpty()));

    if (DB::OpenSSLInitializer::instance().isFIPSEnabled())
    {
        ASSERT_THAT(injection->upload_part_content_md5s, testing::Each(testing::IsEmpty()));
        return;
    }

    /// The written 10 bytes of 'a' were staged as parts (single bytes here, per `min_upload_part_size = 1`);
    /// recompute each part's MD5 from the mock store's record of what each part actually contained, so
    /// both the value and the per-part split are verified.
    const auto & uploads = getCompletedPartUploads();
    ASSERT_FALSE(uploads.empty());
    for (const auto & [upload_id, parts] : uploads)
    {
        ASSERT_EQ(parts.size(), injection->upload_part_content_md5s.size());
        for (size_t i = 0; i < parts.size(); ++i)
        {
            const auto part_md5 = Aws::Utils::HashingUtils::Base64Encode(Aws::Utils::HashingUtils::CalculateMD5(Aws::String(parts[i].data(), parts[i].size())));
            ASSERT_EQ(injection->upload_part_content_md5s[i], part_md5) << "part " << i;
        }
    }
    ASSERT_EQ(injection->upload_part_content_md5s.size(), 10u);
}

TEST_F(WBS3Test, UploadChecksumAlgorithmGCSIgnoresSetting)
{
    /// `GCS` requires `x-goog-*` and rejects `SigV4`-signed requests carrying `x-amz-checksum-*`, so even
    /// an explicit algorithm must not reach the request.
    client = MockS3::Client::CreateClient(bucket, /* is_s3express_bucket */ false, MockS3::Client::gcs_endpoint);
    ASSERT_TRUE(client->isClientForGCS());

    auto injection = std::make_shared<MockS3::ChecksumRecordingInjection>();
    setInjectionModel(injection);

    getSettings()[Setting::s3_upload_checksum_algorithm] = "SHA256";

    auto buffer = getWriteBuffer("checksum_gcs_ignores_setting");
    writeAsOneBlock(*buffer, 10);

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    ASSERT_EQ(Aws::S3::Model::ChecksumAlgorithm::NOT_SET, injection->put_object_algorithm);
    ASSERT_FALSE(injection->put_object_request_checksum_required);
    ASSERT_TRUE(injection->put_object_should_compute_content_md5);

    /// `GCS` keeps the plain `Content-MD5` path with no precalculated header injection: the flexible
    /// checksums are rejected by GCS and the precalculation is skipped for it entirely.
    ASSERT_TRUE(injection->put_object_content_md5.empty());
}

TEST_F(WBS3Test, GCSMultipartConditionalCreateIsRefused)
{
    client = MockS3::Client::CreateClient(bucket, /* is_s3express_bucket */ false, MockS3::Client::gcs_endpoint);
    ASSERT_TRUE(client->isClientForGCS());

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // force the multipart path
    getSettings()[Setting::s3_min_upload_part_size] = 1;

    EXPECT_THROW({
        try
        {
            auto buffer = getWriteBuffer("gcs_mpu_conditional_create", conditionalCreateWriteSettings());
            buffer->write('A');

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch (const DB::Exception & e)
        {
            EXPECT_THAT(e.what(), testing::HasSubstr("must be a single PUT"));
            throw;
        }
    }, DB::S3Exception);

    EXPECT_EQ(client->counters.multiUploadComplete, 0u);
}

TEST_F(WBS3Test, GCSMultipartBestEffortCreateIsUnconditional)
{
    client = MockS3::Client::CreateClient(bucket, /* is_s3express_bucket */ false, MockS3::Client::gcs_endpoint);
    ASSERT_TRUE(client->isClientForGCS());

    auto injection = std::make_shared<MockS3::CompleteMPURecordingInjection>();
    setInjectionModel(injection);

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // force the multipart path
    getSettings()[Setting::s3_min_upload_part_size] = 1;

    auto write_settings = conditionalCreateWriteSettings();
    write_settings.object_storage_write_if_none_match_best_effort = true;

    auto buffer = getWriteBuffer("gcs_mpu_best_effort_create", write_settings);
    buffer->write('A');

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    EXPECT_EQ(client->counters.multiUploadComplete, 1u);
    EXPECT_EQ(client->store->GetBucketStore(bucket).objects["gcs_mpu_best_effort_create"], "A");
    ASSERT_EQ(injection->seen_if_none_match.size(), 1u);
    EXPECT_TRUE(injection->seen_if_none_match[0].empty());
}

TEST_F(WBS3Test, UploadChecksumAlgorithmMD5Singlepart)
{
    if (DB::OpenSSLInitializer::instance().isFIPSEnabled())
        return;

    auto injection = std::make_shared<MockS3::ChecksumRecordingInjection>();
    setInjectionModel(injection);

    getSettings()[Setting::s3_upload_checksum_algorithm] = "MD5";

    auto buffer = getWriteBuffer("checksum_md5_singlepart");
    writeAsOneBlock(*buffer, 10);

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    ASSERT_EQ(Aws::S3::Model::ChecksumAlgorithm::NOT_SET, injection->put_object_algorithm);
    ASSERT_FALSE(injection->put_object_request_checksum_required);
    ASSERT_TRUE(injection->put_object_should_compute_content_md5);

    /// An explicit MD5 precalculates and attaches the same `Content-MD5` as the default does.
    ASSERT_EQ(injection->put_object_content_md5, Aws::Utils::HashingUtils::Base64Encode(Aws::Utils::HashingUtils::CalculateMD5(Aws::String(10, 'a'))));
}

/// A zero-byte object never passes through `detachBuffer`, so it reaches the upload with an empty
/// part. The worker still hashes that (empty) part before sending, so the request carries the
/// checksum of an empty payload -- a well-defined constant for every algorithm. Without it the
/// request would go out with an empty `Content-MD5`, or an empty `x-amz-checksum-*` that the SDK
/// takes as "already provided" and sends as is.
TEST_F(WBS3Test, EmptyObjectCarriesTheChecksumOfAnEmptyPayload)
{
    auto injection = std::make_shared<MockS3::ChecksumRecordingInjection>();
    setInjectionModel(injection);

    auto buffer = getWriteBuffer("checksum_empty_object");
    /// Nothing is written: the buffer is finalized with zero bytes.
    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    /// `operator[]` inserts a default-constructed entry, so check presence first: the upload must
    /// really have stored an object, and that object must be empty.
    const auto & stored_objects = client->store->GetBucketStore(bucket).objects;
    ASSERT_TRUE(stored_objects.contains("checksum_empty_object"));
    ASSERT_TRUE(stored_objects.at("checksum_empty_object").empty());

    if (DB::OpenSSLInitializer::instance().isFIPSEnabled())
    {
        /// MD5 is unavailable under FIPS, so no checksum is computed or attached -- the historical behavior.
        ASSERT_TRUE(injection->put_object_content_md5.empty());
        return;
    }

    ASSERT_EQ(
        injection->put_object_content_md5,
        Aws::Utils::HashingUtils::Base64Encode(Aws::Utils::HashingUtils::CalculateMD5(Aws::String())));
}

/// The flexible-checksum twin of the test above: with an explicit algorithm the empty payload must
/// carry `x-amz-checksum-*` of the empty string rather than an empty header value.
TEST_F(WBS3Test, EmptyObjectCarriesTheFlexibleChecksumOfAnEmptyPayload)
{
    auto injection = std::make_shared<MockS3::ChecksumRecordingInjection>();
    setInjectionModel(injection);

    getSettings()[Setting::s3_upload_checksum_algorithm] = "CRC32";

    auto buffer = getWriteBuffer("checksum_empty_object_crc32");
    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    const auto & stored_objects = client->store->GetBucketStore(bucket).objects;
    ASSERT_TRUE(stored_objects.contains("checksum_empty_object_crc32"));
    ASSERT_TRUE(stored_objects.at("checksum_empty_object_crc32").empty());

    ASSERT_EQ(Aws::S3::Model::ChecksumAlgorithm::CRC32, injection->put_object_algorithm);
    ASSERT_FALSE(injection->put_object_crc32_checksum.empty());
    ASSERT_EQ(
        injection->put_object_crc32_checksum,
        Aws::Utils::HashingUtils::Base64Encode(Aws::Utils::HashingUtils::CalculateCRC32(Aws::String())));
}

/// The MD5 of a part is derived from the staged buffer right before the part is sent, so a multipart
/// upload produces exactly one hash per part and the SDK never falls back to scanning the body
/// itself. Counting `Update`/`Calculate` on the SDK's MD5 implementation pins both halves: the
/// value is produced from the staged buffer, and the SDK adopts the attached header.
TEST_F(WBS3Test, MultipartChecksumIsHashedOncePerPart)
{
    if (DB::OpenSSLInitializer::instance().isFIPSEnabled())
        return;

    getSettings()[Setting::s3_max_single_part_upload_size] = 0;
    getSettings()[Setting::s3_min_upload_part_size] = 10;

    /// Constructed before the counter: `HashingUtils::CalculateMD5` in the expectations below would
    /// otherwise be counted as an SDK-side whole-body computation.
    auto expected_md5 = Aws::Utils::HashingUtils::Base64Encode(Aws::Utils::HashingUtils::CalculateMD5(Aws::String(10, 'a')));

    MockS3::ScopedMD5UpdateCounter md5_counter;

    auto injection = std::make_shared<MockS3::ChecksumRecordingInjection>();
    setInjectionModel(injection);

    auto buffer = getWriteBuffer("checksum_incremental_multipart");
    /// Three parts of ten 'a's each, so every part's MD5 is the same known value.
    writeAsOneBlock(*buffer, 30);

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    /// Each part's value is the MD5 of exactly its own bytes, and all of them came from `Update`.
    ASSERT_EQ(injection->upload_part_content_md5s.size(), 3u);
    ASSERT_THAT(injection->upload_part_content_md5s, testing::Each(expected_md5));
    EXPECT_EQ(md5_counter.updateCalls(), injection->upload_part_content_md5s.size());

    /// The SDK performed no whole-body MD5 of its own: it adopted the attached `Content-MD5`.
    EXPECT_EQ(md5_counter.wholeBodyComputations(), 0u);
}

/// A part's checksum must be produced by the thread that sends it, not by the writer. The writer is a
/// single thread shared by every part, so hashing there would make its throughput depend on the
/// selected algorithm and cap the whole upload when parts are in flight in parallel.
///
/// The writer is exercised with the real async path (`SimpleAsyncTasks`, which queues the upload
/// workers) and the check is that nothing was hashed while the parts were being written: after
/// `preFinalize` the parts are staged but none has been sent, so the MD5 updates must still be zero.
TEST_F(WBS3Test, ChecksumIsNotComputedOnTheWriterThread)
{
    if (DB::OpenSSLInitializer::instance().isFIPSEnabled())
        return;

    getSettings()[Setting::s3_max_single_part_upload_size] = 0;
    getSettings()[Setting::s3_min_upload_part_size] = 1;
    getSettings()[Setting::s3_max_inflight_parts_for_one_file] = 0;

    auto async_tasks = std::make_unique<MockS3::SimpleAsyncTasks>();
    auto * async_tasks_ptr = async_tasks.get();
    async_policy = std::move(async_tasks);

    MockS3::ScopedMD5UpdateCounter md5_counter;

    auto buffer = getWriteBuffer("checksum_not_on_writer_thread");
    writeAsOneBlock(*buffer, 10);

    /// Staging ran on this thread and nobody has sent anything yet.
    buffer->preFinalize();
    EXPECT_EQ(md5_counter.updateCalls(), 0u);

    /// The upload workers hash each part when they run.
    async_tasks_ptr->setAutoExecute(true);
    buffer->finalize();
    EXPECT_GT(md5_counter.updateCalls(), 0u);
    EXPECT_EQ(md5_counter.wholeBodyComputations(), 0u);
}

TEST_F(WBS3Test, S3ExpressHonorsExplicitUploadChecksumAlgorithm)
{
    /// S3Express forces CRC32 only as a default; an explicit SHA256 must survive `setIsS3ExpressBucket`,
    /// which is applied when the request is sent (after the upload algorithm has been chosen).
    client = MockS3::Client::CreateClient(bucket, /* is_s3express_bucket */ true);

    auto injection = std::make_shared<MockS3::ChecksumRecordingInjection>();
    setInjectionModel(injection);

    getSettings()[Setting::s3_upload_checksum_algorithm] = "SHA256";

    auto buffer = getWriteBuffer("s3express_explicit_sha256");
    writeAsOneBlock(*buffer, 10);

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    ASSERT_EQ(Aws::S3::Model::ChecksumAlgorithm::SHA256, injection->put_object_algorithm);
    ASSERT_TRUE(injection->put_object_request_checksum_required);
    /// The value must be the precalculated SHA256 of the payload, not an empty placeholder the SDK
    /// would treat as "already provided" and send as is.
    ASSERT_EQ(
        injection->put_object_sha256_checksum,
        Aws::Utils::HashingUtils::Base64Encode(Aws::Utils::HashingUtils::CalculateSHA256(Aws::String(10, 'a'))));
}

TEST_P(SyncAsync, ExceptionOnCompleteMPU) {
    setInjectionModel(std::make_shared<MockS3::CompleteMPUFailIngection>());

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // no single part
    getSettings()[Setting::s3_min_upload_part_size] = 1; // small parts ara ok

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("exception_on_complete_mpu_1");
            buffer->write('A');

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch(const DB::Exception & e)
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("CompleteMPUFailIngection"));
            throw;
        }
      }, DB::S3Exception);
}

/// A conditional (`If-None-Match: *`) PutObject replayed after it already succeeded must report
/// success, not the spurious `PreconditionFailed` the replay gets back.
TEST_P(SyncAsync, SinglepartConditionalPutRetryAfterLostResponse) {
    auto injection = std::make_shared<MockS3::PutObjectLostResponseThenPreconditionFailed>(
        client->store, /* store_first_attempt= */ true);
    setInjectionModel(injection);

    auto buffer = getWriteBuffer("conditional_put_lost_response", conditionalCreateWriteSettings());
    buffer->write('A');

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    /// Two PUT attempts (NO_SUCH_KEY then 412) and one HEAD that verified our own write token.
    EXPECT_EQ(client->counters.putObject, 2u);
    EXPECT_EQ(client->counters.headObject, 1u);

    auto & bStore = client->store->GetBucketStore(bucket);
    EXPECT_EQ(bStore.objects["conditional_put_lost_response"], "A");

    /// Both attempts carried the same token, and it is the one stored with the object.
    ASSERT_EQ(injection->seen_metadata.size(), 2u);
    const auto token = injection->seen_metadata[0].at("clickhouse-idempotency-id");
    EXPECT_FALSE(token.empty());
    EXPECT_EQ(injection->seen_metadata[1].at("clickhouse-idempotency-id"), token);
    EXPECT_EQ(bStore.object_metadata["conditional_put_lost_response"].at("clickhouse-idempotency-id"), token);

    /// This mode conditions on absence, so it sends `If-None-Match` and no `If-Match`.
    ASSERT_EQ(injection->seen_if_none_match.size(), 2u);
    for (size_t i = 0; i < 2; ++i)
    {
        EXPECT_EQ(injection->seen_if_none_match[i], "*");
        EXPECT_TRUE(injection->seen_if_match[i].empty());
    }
}

/// A 412 caused by an object this request did NOT write must still fail. The pre-existing object is
/// byte-identical to the payload on purpose, so a byte or size comparison would wrongly accept it.
TEST_P(SyncAsync, SinglepartConditionalPutDoesNotMaskForeignObject) {
    auto & bStore = client->store->GetBucketStore(bucket);
    bStore.PutObject("conditional_put_foreign", "1", {{"clickhouse-idempotency-id", "written-by-somebody-else"}});

    auto injection = std::make_shared<MockS3::PutObjectPreconditionFailedInjection>();
    setInjectionModel(injection);

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("conditional_put_foreign", conditionalCreateWriteSettings());
            buffer->write('1');

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            /// The thrown message carries the 412 text; the exception name is logged, not rethrown.
            EXPECT_THAT(e.what(), testing::HasSubstr("pre-conditions you specified did not hold"));
            throw;
        }
      }, DB::S3Exception);

    /// The foreign object is untouched, and the PUT really was conditional on absence.
    EXPECT_EQ(bStore.objects["conditional_put_foreign"], "1");
    EXPECT_EQ(bStore.object_metadata["conditional_put_foreign"].at("clickhouse-idempotency-id"), "written-by-somebody-else");
    ASSERT_FALSE(injection->seen_if_none_match.empty());
    EXPECT_EQ(injection->seen_if_none_match[0], "*");
    EXPECT_TRUE(injection->seen_if_match[0].empty());
}

/// An ordinary (unconditional) S3 write sends no `If-None-Match`, and a 412 over an object this buffer
/// did not write is still thrown. Every write carries an id, so what refuses the 412 is the id at the
/// key not matching -- not the absence of one.
TEST_P(SyncAsync, SinglepartPutWithoutIfNoneMatchStillThrows) {
    auto injection = std::make_shared<MockS3::PutObjectPreconditionFailedInjection>();
    setInjectionModel(injection);

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("unconditional_put_412");
            buffer->write('A');

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            /// The thrown message carries the 412 text; the exception name is logged, not rethrown.
            EXPECT_THAT(e.what(), testing::HasSubstr("pre-conditions you specified did not hold"));
            throw;
        }
      }, DB::S3Exception);

    /// The request was not conditional. The id was stamped, and the HEAD that looked it up found
    /// nothing at the key, which is why the 412 was reported rather than absorbed.
    ASSERT_FALSE(injection->seen_metadata.empty());
    for (const auto & metadata : injection->seen_metadata)
        EXPECT_FALSE(metadata.at("clickhouse-idempotency-id").empty());
    for (const auto & if_none_match : injection->seen_if_none_match)
        EXPECT_TRUE(if_none_match.empty());
    for (const auto & if_match : injection->seen_if_match)
        EXPECT_TRUE(if_match.empty());
    EXPECT_GE(client->counters.headObject, 1u);
}

/// `If-Match` is the other conditional single-part write: Iceberg advances `version-hint.text` with
/// it once the file exists. A lost response leaves the object carrying a new ETag, so the replayed
/// PUT sees its own `If-Match` fail. On our own object that is success, not a CAS conflict.
TEST_P(SyncAsync, SinglepartIfMatchPutRecoversLostResponse) {
    auto injection = std::make_shared<MockS3::PutObjectLostResponseThenPreconditionFailed>(
        client->store, /* store_first_attempt= */ true);
    setInjectionModel(injection);

    auto buffer = getWriteBuffer("conditional_put_if_match", conditionalReplaceWriteSettings());
    buffer->write('A');

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    auto & bStore = client->store->GetBucketStore(bucket);
    EXPECT_EQ(bStore.objects["conditional_put_if_match"], "A");
    EXPECT_FALSE(bStore.object_metadata["conditional_put_if_match"].at("clickhouse-idempotency-id").empty());

    /// Both attempts really carried the caller's `If-Match` etag, and no `If-None-Match` beside it.
    /// Without this the test would also pass on a buffer that never sends `If-Match` at all, and the
    /// recovery it proves would not be the one Iceberg's CAS on `version-hint.text` depends on.
    ASSERT_EQ(injection->seen_if_match.size(), 2u);
    for (size_t i = 0; i < 2; ++i)
    {
        EXPECT_EQ(injection->seen_if_match[i], "some-etag");
        EXPECT_TRUE(injection->seen_if_none_match[i].empty());
    }
}

/// The protective half: the same 412 over an object somebody else wrote is a real conflict.
TEST_P(SyncAsync, SinglepartIfMatchPutDoesNotMaskForeignObject) {
    auto & bStore = client->store->GetBucketStore(bucket);
    bStore.PutObject("conditional_put_if_match_foreign", "1", {{"clickhouse-idempotency-id", "written-by-somebody-else"}});

    auto injection = std::make_shared<MockS3::PutObjectPreconditionFailedInjection>();
    setInjectionModel(injection);

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("conditional_put_if_match_foreign", conditionalReplaceWriteSettings());
            buffer->write('A');

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("pre-conditions you specified did not hold"));
            throw;
        }
      }, DB::S3Exception);

    EXPECT_EQ(bStore.objects["conditional_put_if_match_foreign"], "1");
    EXPECT_EQ(
        bStore.object_metadata["conditional_put_if_match_foreign"].at("clickhouse-idempotency-id"),
        "written-by-somebody-else");

    /// The 412 was refused on a request that really was an `If-Match` CAS, not on an unconditional one
    /// that this injection would have failed anyway.
    ASSERT_FALSE(injection->seen_if_match.empty());
    EXPECT_EQ(injection->seen_if_match[0], "some-etag");
    EXPECT_TRUE(injection->seen_if_none_match[0].empty());
}

/// A caller-supplied `object_metadata` must survive next to the write token -- the token is merged in,
/// never substituted for the caller's map.
TEST_P(SyncAsync, SinglepartConditionalPutKeepsCallerMetadata) {
    auto injection = std::make_shared<MockS3::PutObjectLostResponseThenPreconditionFailed>(
        client->store, /* store_first_attempt= */ true);
    setInjectionModel(injection);

    auto buffer = getWriteBuffer(
        "conditional_put_caller_metadata", conditionalCreateWriteSettings(), ObjectAttributes{{"caller-key", "caller-value"}});
    buffer->write('A');

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    ASSERT_FALSE(injection->seen_metadata.empty());
    EXPECT_EQ(injection->seen_metadata[0].at("caller-key"), "caller-value");
    EXPECT_FALSE(injection->seen_metadata[0].at("clickhouse-idempotency-id").empty());
}

/// With `s3_use_idempotency_id` disabled, neither a single-part nor a multipart upload puts the token into
/// the object metadata: some S3-compatible storages (Amazon S3 Tables) reject any `x-amz-meta-*` header.
TEST_P(SyncAsync, DisabledIdempotencyIdIsNotStamped) {
    /// Set by name, so the test compiles (and fails) without the setting.
    getSettings().set("s3_use_idempotency_id", false);

    {
        auto buffer = getWriteBuffer("no_idempotency_id_put", {}, ObjectAttributes{{"caller-key", "caller-value"}});
        buffer->write('A');

        getAsyncPolicy().setAutoExecute(true);
        buffer->finalize();
    }

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // no single part
    getSettings()[Setting::s3_min_upload_part_size] = 1; // small parts are ok

    {
        auto buffer = getWriteBuffer("no_idempotency_id_mpu", {}, ObjectAttributes{{"caller-key", "caller-value"}});
        writeAsOneBlock(*buffer, 10);

        getAsyncPolicy().setAutoExecute(true);
        buffer->finalize();
    }

    auto & bStore = client->store->GetBucketStore(bucket);
    for (const auto * key : {"no_idempotency_id_put", "no_idempotency_id_mpu"})
    {
        const auto & metadata = bStore.object_metadata.at(key);
        EXPECT_FALSE(metadata.contains("clickhouse-idempotency-id")) << key;
        EXPECT_EQ(metadata.at("caller-key"), "caller-value") << key;
    }
}

/// Amazon S3 Tables refuses to overwrite an object, so the replay of an unconditional PUT whose response was lost
/// gets 412. Without the idempotency id, a PUT that sets nothing but the bytes is proven by them.
TEST_P(SyncAsync, SinglepartBodyOnlyPutRecoversRefusedOverwrite) {
    getSettings().set("s3_use_idempotency_id", false);

    auto injection = std::make_shared<MockS3::PutObjectLostResponseThenOverwriteRefused>(client->store);
    setInjectionModel(injection);

    auto buffer = getWriteBuffer("body_only_put_overwrite_refused");
    writeAsOneBlock(*buffer, 1000);

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    EXPECT_EQ(client->counters.putObject, 2u);
    EXPECT_EQ(client->counters.headObject, 1u);

    auto & bStore = client->store->GetBucketStore(bucket);
    const auto & data = bStore.objects["body_only_put_overwrite_refused"];
    ASSERT_EQ(data.size(), 1000u);
    for (char c : data)
        ASSERT_EQ(c, 'a');
    EXPECT_EQ(bStore.object_etags["body_only_put_overwrite_refused"], "\"cabe45dcc9ae5b66ba86600cca6b8ba8\"");
    EXPECT_FALSE(bStore.object_metadata["body_only_put_overwrite_refused"].contains("clickhouse-idempotency-id"));

    /// Neither attempt carried an id or a condition: the 412 came from the refused overwrite.
    ASSERT_EQ(injection->seen_metadata.size(), 2u);
    for (size_t i = 0; i < 2; ++i)
    {
        EXPECT_FALSE(injection->seen_metadata[i].contains("clickhouse-idempotency-id"));
        EXPECT_TRUE(injection->seen_if_none_match[i].empty());
        EXPECT_TRUE(injection->seen_if_match[i].empty());
    }
}

/// An object of the same size with other bytes is not this write.
TEST_P(SyncAsync, SinglepartBodyOnlyPutDoesNotMaskOtherBytes) {
    getSettings().set("s3_use_idempotency_id", false);

    auto & bStore = client->store->GetBucketStore(bucket);
    bStore.PutObject("body_only_put_other_bytes", "B");

    setInjectionModel(std::make_shared<MockS3::PutObjectPreconditionFailedInjection>());
    writeExpectingPreconditionFailed("body_only_put_other_bytes", 'A');

    EXPECT_EQ(client->counters.headObject, 1u);
    EXPECT_EQ(bStore.objects["body_only_put_other_bytes"], "B");
}

/// Identical bytes from another writer never make a create-if-absent succeed: a condition is not a body header.
TEST_P(SyncAsync, SinglepartConditionalPutDoesNotMaskIdenticalBytesWithoutIdempotencyId) {
    getSettings().set("s3_use_idempotency_id", false);

    auto & bStore = client->store->GetBucketStore(bucket);
    bStore.PutObject("conditional_put_identical_bytes_no_id", "1");

    auto injection = std::make_shared<MockS3::PutObjectPreconditionFailedInjection>();
    setInjectionModel(injection);
    writeExpectingPreconditionFailed("conditional_put_identical_bytes_no_id", '1', conditionalCreateWriteSettings());

    EXPECT_EQ(bStore.objects["conditional_put_identical_bytes_no_id"], "1");
    ASSERT_FALSE(injection->seen_if_none_match.empty());
    EXPECT_EQ(injection->seen_if_none_match[0], "*");
}

/// With the idempotency id, the id is the only proof: identical bytes without it are another write.
TEST_P(SyncAsync, SinglepartPutWithIdempotencyIdDoesNotMaskIdenticalBytes) {
    auto & bStore = client->store->GetBucketStore(bucket);
    bStore.PutObject("put_with_id_identical_bytes", "A");

    auto injection = std::make_shared<MockS3::PutObjectPreconditionFailedInjection>();
    setInjectionModel(injection);
    writeExpectingPreconditionFailed("put_with_id_identical_bytes", 'A');

    EXPECT_EQ(bStore.objects["put_with_id_identical_bytes"], "A");
    ASSERT_FALSE(injection->seen_metadata.empty());
    EXPECT_FALSE(injection->seen_metadata[0].at("clickhouse-idempotency-id").empty());
}

/// A PUT with caller metadata sets more than the bytes, so identical bytes without that metadata do not prove it.
TEST_P(SyncAsync, SinglepartPutWithMetadataDoesNotMaskIdenticalBytes) {
    getSettings().set("s3_use_idempotency_id", false);

    auto & bStore = client->store->GetBucketStore(bucket);
    bStore.PutObject("put_with_metadata_identical_bytes", "A");

    setInjectionModel(std::make_shared<MockS3::PutObjectPreconditionFailedInjection>());
    writeExpectingPreconditionFailed(
        "put_with_metadata_identical_bytes", 'A', {}, ObjectAttributes{{"caller-key", "caller-value"}});

    EXPECT_EQ(bStore.objects["put_with_metadata_identical_bytes"], "A");
    EXPECT_TRUE(bStore.object_metadata["put_with_metadata_identical_bytes"].empty());
}

/// The content type is part of what the PUT leaves at the key.
TEST_P(SyncAsync, SinglepartBodyOnlyPutDoesNotMaskOtherContentType) {
    getSettings().set("s3_use_idempotency_id", false);

    auto & bStore = client->store->GetBucketStore(bucket);
    bStore.PutObject("body_only_put_other_content_type", "A", {}, "text/plain");

    setInjectionModel(std::make_shared<MockS3::PutObjectPreconditionFailedInjection>());
    writeExpectingPreconditionFailed("body_only_put_other_content_type", 'A');

    EXPECT_EQ(client->counters.headObject, 1u);
    EXPECT_EQ(bStore.objects["body_only_put_other_content_type"], "A");
    EXPECT_EQ(bStore.object_content_types["body_only_put_other_content_type"], "text/plain");
}

/// Headers configured on the client go with every request and may set properties of the object.
TEST_P(SyncAsync, SinglepartBodyOnlyPutWithClientHeadersDoesNotMaskIdenticalBytes) {
    getSettings().set("s3_use_idempotency_id", false);
    client = MockS3::Client::CreateClient(bucket, false, {}, {{"x-amz-acl", "private"}});

    auto & bStore = client->store->GetBucketStore(bucket);
    bStore.PutObject("body_only_put_client_headers", "A");

    setInjectionModel(std::make_shared<MockS3::PutObjectPreconditionFailedInjection>());
    writeExpectingPreconditionFailed("body_only_put_client_headers", 'A');

    EXPECT_EQ(bStore.objects["body_only_put_client_headers"], "A");
}

/// A flexible checksum is stored with the object, so the bytes alone do not prove it was applied.
TEST_P(SyncAsync, SinglepartPutWithFlexibleChecksumDoesNotMaskIdenticalBytes) {
    getSettings().set("s3_use_idempotency_id", false);
    getSettings()[Setting::s3_upload_checksum_algorithm] = "CRC32";

    auto & bStore = client->store->GetBucketStore(bucket);
    bStore.PutObject("put_with_checksum_identical_bytes", "A");

    setInjectionModel(std::make_shared<MockS3::PutObjectPreconditionFailedInjection>());
    writeExpectingPreconditionFailed("put_with_checksum_identical_bytes", 'A');

    EXPECT_EQ(bStore.objects["put_with_checksum_identical_bytes"], "A");
}

/// A 412 must not be accepted on an object carrying no token at all -- a pre-Fix or non-ClickHouse
/// writer produced it, so this is a genuine conflict.
TEST_P(SyncAsync, SinglepartConditionalPutDoesNotMaskUntokenedObject) {
    auto & bStore = client->store->GetBucketStore(bucket);
    bStore.PutObject("conditional_put_untokened", "1", {});

    auto injection = std::make_shared<MockS3::PutObjectPreconditionFailedInjection>();
    setInjectionModel(injection);

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("conditional_put_untokened", conditionalCreateWriteSettings());
            buffer->write('1');

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("pre-conditions you specified did not hold"));
            throw;
        }
      }, DB::S3Exception);

    EXPECT_EQ(bStore.objects["conditional_put_untokened"], "1");
    EXPECT_TRUE(bStore.object_metadata["conditional_put_untokened"].empty());
    ASSERT_FALSE(injection->seen_if_none_match.empty());
    EXPECT_EQ(injection->seen_if_none_match[0], "*");
}

/// A 412 with no object stored at all (a pathological server) must throw: the guard proves our own
/// write, it never infers one from the status code.
TEST_P(SyncAsync, SinglepartConditionalPutDoesNotMaskAbsentObject) {
    auto injection = std::make_shared<MockS3::PutObjectPreconditionFailedInjection>();
    setInjectionModel(injection);

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("conditional_put_absent", conditionalCreateWriteSettings());
            buffer->write('A');

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("pre-conditions you specified did not hold"));
            throw;
        }
      }, DB::S3Exception);

    /// The guard was consulted and found nothing to match against, so the payload never landed.
    EXPECT_EQ(client->counters.headObject, 1u);
    EXPECT_TRUE(client->store->GetBucketStore(bucket).objects["conditional_put_absent"].empty());
}

/// When the verifying HEAD itself fails the write must still report the original 412, not the HEAD
/// error and not success.
TEST_P(SyncAsync, SinglepartConditionalPutThrowsWhenHeadFails) {
    setInjectionModel(std::make_shared<MockS3::PutObjectPreconditionFailedAndHeadFailsInjection>());

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("conditional_put_head_fails", conditionalCreateWriteSettings());
            buffer->write('A');

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("pre-conditions you specified did not hold"));
            EXPECT_THAT(e.what(), testing::Not(testing::HasSubstr("HeadObjectFailIngection")));
            throw;
        }
      }, DB::S3Exception);

    EXPECT_GE(client->counters.headObject, 1u);
}

/// The multipart carrier of the same defect: with `s3_max_single_part_upload_size = 0` a conditional
/// Iceberg create takes the multipart path, whose CompleteMultipartUpload sets the same
/// `If-None-Match` and is likewise replayed on a lost response. The token is stamped on
/// CreateMultipartUpload and lands on the completed object.
TEST_P(SyncAsync, MultipartConditionalCompleteRetryAfterLostResponse) {
    auto injection = std::make_shared<MockS3::CompleteMPULostResponseThenPreconditionFailed>(client->store);
    setInjectionModel(injection);

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // force the multipart path
    getSettings()[Setting::s3_min_upload_part_size] = 1;

    auto buffer = getWriteBuffer("conditional_mpu_lost_response", conditionalCreateWriteSettings());
    buffer->write('A');

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    EXPECT_EQ(client->counters.multiUploadComplete, 2u);
    EXPECT_EQ(client->counters.headObject, 1u);
    EXPECT_EQ(client->counters.multiUploadAbort, 0u);

    auto & bStore = client->store->GetBucketStore(bucket);
    EXPECT_EQ(bStore.objects["conditional_mpu_lost_response"], "A");
    EXPECT_FALSE(bStore.object_metadata["conditional_mpu_lost_response"].at("clickhouse-idempotency-id").empty());

    /// This mode conditions on absence, so the completion sends `If-None-Match` and no `If-Match`.
    ASSERT_EQ(injection->seen_if_none_match.size(), 2u);
    for (size_t i = 0; i < 2; ++i)
    {
        EXPECT_EQ(injection->seen_if_none_match[i], "*");
        EXPECT_TRUE(injection->seen_if_match[i].empty());
    }
}

/// The multipart twin of the foreign-object arm: a 412 on a completion whose object somebody else
/// wrote must still fail. The pre-existing object is byte-identical on purpose.
TEST_P(SyncAsync, MultipartConditionalCompleteDoesNotMaskForeignObject) {
    auto & bStore = client->store->GetBucketStore(bucket);
    bStore.PutObject("conditional_mpu_foreign", "A", {{"clickhouse-idempotency-id", "written-by-somebody-else"}});

    auto injection = std::make_shared<MockS3::CompleteMPUPreconditionFailedInjection>();
    setInjectionModel(injection);

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // force the multipart path
    getSettings()[Setting::s3_min_upload_part_size] = 1;

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("conditional_mpu_foreign", conditionalCreateWriteSettings());
            buffer->write('A');

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("pre-conditions you specified did not hold"));
            throw;
        }
      }, DB::S3Exception);

    EXPECT_EQ(bStore.objects["conditional_mpu_foreign"], "A");
    EXPECT_EQ(bStore.object_metadata["conditional_mpu_foreign"].at("clickhouse-idempotency-id"), "written-by-somebody-else");

    /// CreateMultipartUpload carried a token, so the guard had something to compare and rejected it.
    ASSERT_FALSE(injection->seen_create_metadata.empty());
    EXPECT_FALSE(injection->seen_create_metadata[0].at("clickhouse-idempotency-id").empty());

    /// And the completion really was conditional on absence.
    ASSERT_FALSE(injection->seen_if_none_match.empty());
    EXPECT_EQ(injection->seen_if_none_match[0], "*");
    EXPECT_TRUE(injection->seen_if_match[0].empty());
}

/// The multipart carrier of the `If-Match` mode: `CompleteMultipartUpload` sets the caller's etag the
/// same way `PutObject` does, so a lost completion response leaves the replay failing its own
/// condition. On our own object that is success, not a CAS conflict.
TEST_P(SyncAsync, MultipartIfMatchCompleteRecoversLostResponse) {
    auto injection = std::make_shared<MockS3::CompleteMPULostResponseThenPreconditionFailed>(client->store);
    setInjectionModel(injection);

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // force the multipart path
    getSettings()[Setting::s3_min_upload_part_size] = 1;

    auto buffer = getWriteBuffer("conditional_mpu_if_match", conditionalReplaceWriteSettings());
    buffer->write('A');

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    EXPECT_EQ(client->counters.multiUploadComplete, 2u);
    EXPECT_EQ(client->counters.headObject, 1u);
    EXPECT_EQ(client->counters.multiUploadAbort, 0u);

    auto & bStore = client->store->GetBucketStore(bucket);
    EXPECT_EQ(bStore.objects["conditional_mpu_if_match"], "A");
    EXPECT_FALSE(bStore.object_metadata["conditional_mpu_if_match"].at("clickhouse-idempotency-id").empty());

    /// Both completions really carried the caller's `If-Match` etag, and no `If-None-Match` beside it.
    ASSERT_EQ(injection->seen_if_match.size(), 2u);
    for (size_t i = 0; i < 2; ++i)
    {
        EXPECT_EQ(injection->seen_if_match[i], "some-etag");
        EXPECT_TRUE(injection->seen_if_none_match[i].empty());
    }
}

/// The protective half of the multipart `If-Match` mode: the same 412 over an object somebody else
/// wrote is a real CAS conflict, so the completion must fail and leave that object alone.
TEST_P(SyncAsync, MultipartIfMatchCompleteDoesNotMaskForeignObject) {
    auto & bStore = client->store->GetBucketStore(bucket);
    bStore.PutObject("conditional_mpu_if_match_foreign", "A", {{"clickhouse-idempotency-id", "written-by-somebody-else"}});

    auto injection = std::make_shared<MockS3::CompleteMPUPreconditionFailedInjection>();
    setInjectionModel(injection);

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // force the multipart path
    getSettings()[Setting::s3_min_upload_part_size] = 1;

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("conditional_mpu_if_match_foreign", conditionalReplaceWriteSettings());
            buffer->write('A');

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("pre-conditions you specified did not hold"));
            throw;
        }
      }, DB::S3Exception);

    EXPECT_EQ(bStore.objects["conditional_mpu_if_match_foreign"], "A");
    EXPECT_EQ(
        bStore.object_metadata["conditional_mpu_if_match_foreign"].at("clickhouse-idempotency-id"),
        "written-by-somebody-else");

    /// The 412 was refused on a completion that really was an `If-Match` CAS.
    ASSERT_FALSE(injection->seen_if_match.empty());
    EXPECT_EQ(injection->seen_if_match[0], "some-etag");
    EXPECT_TRUE(injection->seen_if_none_match[0].empty());
}

/// The other door into the same replay: a completion that already landed can come back as
/// `NO_SUCH_UPLOAD` (consumed upload id) instead of 412. On our own object that is still success.
TEST_P(SyncAsync, MultipartConditionalCompleteRecoversNoSuchUploadOnOwnObject) {
    setInjectionModel(std::make_shared<MockS3::CompleteMPUNoSuchUploadInjection>(
        client->store, /* complete_first_attempt= */ true));

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // force the multipart path
    getSettings()[Setting::s3_min_upload_part_size] = 1;

    auto buffer = getWriteBuffer("conditional_mpu_no_such_upload", conditionalCreateWriteSettings());
    buffer->write('A');

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    /// The token was consulted rather than existence assumed, and the completed upload is not aborted.
    EXPECT_GE(client->counters.headObject, 1u);
    EXPECT_EQ(client->counters.multiUploadAbort, 0u);

    auto & bStore = client->store->GetBucketStore(bucket);
    EXPECT_EQ(bStore.objects["conditional_mpu_no_such_upload"], "A");
    EXPECT_FALSE(bStore.object_metadata["conditional_mpu_no_such_upload"].at("clickhouse-idempotency-id").empty());
}

/// The same `NO_SUCH_UPLOAD` over an object somebody else wrote must still fail: existence at the key
/// is not authorship, and reporting success would let a conditional create silently lose its payload.
TEST_P(SyncAsync, MultipartConditionalCompleteDoesNotMaskForeignObjectOnNoSuchUpload) {
    auto & bStore = client->store->GetBucketStore(bucket);
    bStore.PutObject("conditional_mpu_no_such_upload_foreign", "A", {{"clickhouse-idempotency-id", "written-by-somebody-else"}});

    auto injection = std::make_shared<MockS3::CompleteMPUNoSuchUploadInjection>(
        client->store, /* complete_first_attempt= */ false);
    setInjectionModel(injection);

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // force the multipart path
    getSettings()[Setting::s3_min_upload_part_size] = 1;

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("conditional_mpu_no_such_upload_foreign", conditionalCreateWriteSettings());
            buffer->write('A');

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("The specified upload does not exist"));
            throw;
        }
      }, DB::S3Exception);

    EXPECT_EQ(bStore.objects["conditional_mpu_no_such_upload_foreign"], "A");
    EXPECT_EQ(
        bStore.object_metadata["conditional_mpu_no_such_upload_foreign"].at("clickhouse-idempotency-id"),
        "written-by-somebody-else");
    ASSERT_FALSE(injection->seen_if_none_match.empty());
    EXPECT_EQ(injection->seen_if_none_match[0], "*");
    EXPECT_TRUE(injection->seen_if_match[0].empty());
}

/// An unconditional completion recovers too, and for the same reason as a conditional one: the token
/// is minted for every write, so `copyS3File` and the disk write paths keep the recovery they had.
TEST_P(SyncAsync, MultipartUnconditionalCompleteRecoversNoSuchUploadOnOwnObject) {
    setInjectionModel(std::make_shared<MockS3::CompleteMPUNoSuchUploadInjection>(
        client->store, /* complete_first_attempt= */ true));

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // force the multipart path
    getSettings()[Setting::s3_min_upload_part_size] = 1;

    auto buffer = getWriteBuffer("unconditional_mpu_no_such_upload");
    buffer->write('A');

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    /// The token was consulted rather than existence assumed, and the completed upload is not aborted.
    EXPECT_GE(client->counters.headObject, 1u);
    EXPECT_EQ(client->counters.multiUploadAbort, 0u);

    auto & bStore = client->store->GetBucketStore(bucket);
    EXPECT_EQ(bStore.objects["unconditional_mpu_no_such_upload"], "A");
    EXPECT_FALSE(bStore.object_metadata["unconditional_mpu_no_such_upload"].at("clickhouse-idempotency-id").empty());
}

/// The reported data loss, at the layer where it happens. An unconditional write to a key that already
/// holds an object, whose upload is aborted between create and complete: the completion must fail and
/// the prior object must survive. Reporting success here acknowledges rows that were never stored and
/// keeps serving the old ones, which is silent and unrecoverable. See issue #114348.
TEST_P(SyncAsync, MultipartUnconditionalCompleteDoesNotMaskForeignObjectOnNoSuchUpload) {
    auto & bStore = client->store->GetBucketStore(bucket);
    bStore.PutObject("unconditional_mpu_no_such_upload_foreign", "OLD");

    setInjectionModel(std::make_shared<MockS3::CompleteMPUNoSuchUploadInjection>(
        client->store, /* complete_first_attempt= */ false));

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // force the multipart path
    getSettings()[Setting::s3_min_upload_part_size] = 1;

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("unconditional_mpu_no_such_upload_foreign");
            buffer->write('A');

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("The specified upload does not exist"));
            throw;
        }
      }, DB::S3Exception);

    /// The object at the key is untouched: it is the prior one, and it carries no token of ours.
    EXPECT_EQ(bStore.objects["unconditional_mpu_no_such_upload_foreign"], "OLD");
    EXPECT_FALSE(bStore.object_metadata["unconditional_mpu_no_such_upload_foreign"].contains("clickhouse-idempotency-id"));
}

/// A transient MinIO `InvalidPart` on CompleteMultipartUpload must be retried, not surfaced as a
/// hard failure. Regression test for the `Code: 499 ... InvalidPart` flake at hits_s3 fixture load.
/// The injection fails the first completion attempt with `InvalidPart` (UNKNOWN type, name only),
/// then succeeds; the write must finalize and store the object. Without the retry-predicate fix in
/// WriteBufferFromS3::completeMultipartUpload the first failure is thrown straight through and this
/// test fails.
TEST_P(SyncAsync, CompleteMPURetriesInvalidPart) {
    setInjectionModel(std::make_shared<MockS3::CompleteMPUInvalidPartOnceIngection>(/* fail_times= */ 1));

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // no single part
    getSettings()[Setting::s3_min_upload_part_size] = 1; // small parts are ok

    auto buffer = getWriteBuffer("complete_mpu_invalid_part_retry");
    buffer->write('A');

    getAsyncPolicy().setAutoExecute(true);
    buffer->finalize();

    /// The completion was attempted twice: once failing with InvalidPart, once succeeding.
    EXPECT_EQ(client->counters.multiUploadComplete, 2u);
    EXPECT_EQ(client->counters.multiUploadAbort, 0u);

    auto & bStore = client->store->GetBucketStore(bucket);
    EXPECT_EQ(bStore.objects["complete_mpu_invalid_part_retry"].size(), 1u);
}

/// The same transient MinIO `InvalidPart` on CompleteMultipartUpload must also be retried by the
/// copyDataToS3File / copyS3File helper path (UploadHelper::completeMultipartUpload), which backs
/// MinIO-backed backups and DiskObjectStorage server-side copies. Injects `InvalidPart` on the first
/// completion attempt, then succeeds; the copy must finalize and store the object. Without the shared
/// retry predicate in UploadHelper::completeMultipartUpload the first failure is thrown straight
/// through and this test fails.
TEST_F(WBS3Test, CopyDataToS3FileRetriesInvalidPart) {
    setInjectionModel(std::make_shared<MockS3::CompleteMPUInvalidPartOnceIngection>(/* fail_times= */ 1));

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // force multipart
    getSettings()[Setting::s3_min_upload_part_size] = 1; // small parts are ok
    getSettings()[Setting::s3_check_objects_after_upload] = false;

    S3::S3RequestSettings request_settings;
    request_settings.updateFromSettings(settings, /* if_changed */ true, /* validate_settings */ false);

    client->resetCounters();

    const String payload = "copy_invalid_part_payload";
    auto create_read_buffer = [&]() -> std::unique_ptr<SeekableReadBuffer>
    {
        return std::make_unique<ReadBufferFromOwnString>(payload);
    };

    /// Empty schedule => the multipart upload (and completion) runs synchronously on this thread.
    copyDataToS3File(
        create_read_buffer,
        /* offset= */ 0,
        /* size= */ payload.size(),
        client,
        bucket,
        "copy_data_invalid_part_retry",
        request_settings,
        /* blob_storage_log= */ nullptr,
        /* schedule= */ {},
        /* object_metadata= */ std::nullopt);

    /// The completion was attempted twice: once failing with InvalidPart, once succeeding.
    EXPECT_EQ(client->counters.multiUploadComplete, 2u);
    EXPECT_EQ(client->counters.multiUploadAbort, 0u);

    auto & bStore = client->store->GetBucketStore(bucket);
    EXPECT_EQ(bStore.objects["copy_data_invalid_part_retry"].size(), payload.size());
}

/// The completion recovery in UploadHelper::completeMultipartUpload is separate code from the write
/// buffer's: its own id, its own NO_SUCH_UPLOAD branch, its own authorship check. It backs backups and
/// server-side copies, so it gets the same two arms. Here the earlier attempt did complete the upload
/// server-side and only its response was lost, which is success.
TEST_F(WBS3Test, CopyDataToS3FileAbsorbsNoSuchUploadForOwnObject) {
    setInjectionModel(std::make_shared<MockS3::CompleteMPUNoSuchUploadInjection>(
        client->store, /* complete_first_attempt= */ true));

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // force multipart
    getSettings()[Setting::s3_min_upload_part_size] = 1;
    getSettings()[Setting::s3_check_objects_after_upload] = false;

    S3::S3RequestSettings request_settings;
    request_settings.updateFromSettings(settings, /* if_changed */ true, /* validate_settings */ false);

    client->resetCounters();

    const String payload = "copy_no_such_upload_payload";
    auto create_read_buffer = [&]() -> std::unique_ptr<SeekableReadBuffer>
    {
        return std::make_unique<ReadBufferFromOwnString>(payload);
    };

    copyDataToS3File(
        create_read_buffer,
        /* offset= */ 0,
        /* size= */ payload.size(),
        client,
        bucket,
        "copy_data_no_such_upload_own",
        request_settings,
        /* blob_storage_log= */ nullptr,
        /* schedule= */ {},
        /* object_metadata= */ std::nullopt);

    /// The id was consulted rather than existence assumed, and the completed upload is not aborted.
    EXPECT_GE(client->counters.headObject, 1u);
    EXPECT_EQ(client->counters.multiUploadAbort, 0u);

    auto & bStore = client->store->GetBucketStore(bucket);
    EXPECT_EQ(bStore.objects["copy_data_no_such_upload_own"].size(), payload.size());
    EXPECT_FALSE(bStore.object_metadata["copy_data_no_such_upload_own"].at("clickhouse-idempotency-id").empty());
}

/// The data-loss arm on the copy path: the upload was really aborted and somebody else's object sits at
/// the key. Reporting success would acknowledge a copy that never happened and leave the old object
/// being served, which is the bug this pull request exists to fix. See issue #114348.
TEST_F(WBS3Test, CopyDataToS3FileDoesNotMaskForeignObjectOnNoSuchUpload) {
    auto & bStore = client->store->GetBucketStore(bucket);
    bStore.PutObject("copy_data_no_such_upload_foreign", "OLD");

    setInjectionModel(std::make_shared<MockS3::CompleteMPUNoSuchUploadInjection>(
        client->store, /* complete_first_attempt= */ false));

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // force multipart
    getSettings()[Setting::s3_min_upload_part_size] = 1;
    getSettings()[Setting::s3_check_objects_after_upload] = false;

    S3::S3RequestSettings request_settings;
    request_settings.updateFromSettings(settings, /* if_changed */ true, /* validate_settings */ false);

    const String payload = "copy_no_such_upload_payload";
    auto create_read_buffer = [&]() -> std::unique_ptr<SeekableReadBuffer>
    {
        return std::make_unique<ReadBufferFromOwnString>(payload);
    };

    EXPECT_THROW({
        try {
            copyDataToS3File(
                create_read_buffer,
                /* offset= */ 0,
                /* size= */ payload.size(),
                client,
                bucket,
                "copy_data_no_such_upload_foreign",
                request_settings,
                /* blob_storage_log= */ nullptr,
                /* schedule= */ {},
                /* object_metadata= */ std::nullopt);
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("The specified upload does not exist"));
            throw;
        }
      }, DB::S3Exception);

    /// The prior object is untouched and carries no id of ours.
    EXPECT_EQ(bStore.objects["copy_data_no_such_upload_foreign"], "OLD");
    EXPECT_FALSE(bStore.object_metadata["copy_data_no_such_upload_foreign"].contains("clickhouse-idempotency-id"));
}

/// copyS3File routing between whole-object CopyObject and ranged UploadPartCopy. A small copy would take
/// CopyObject, which carries no byte range and copies the ENTIRE source; a partial-range copy must therefore
/// force UploadPartCopy, which sets a CopySourceRange per part -- but only when S3 would accept the source as
/// a byte-range copy source (it must be greater than 5 MB), otherwise the range is read through buffers.
class CopyS3FileRoutingTest : public WBS3Test
{
protected:
    /// S3 rejects a byte-range copy source of 5 MB or less, so tests need sources on both sides of it.
    static constexpr size_t min_source_size_for_range_copy = 5 * 1024 * 1024;

    /// A source object with position-dependent bytes, so a wrong (whole-object) copy is detectable both by
    /// size and by content.
    String putSource(const String & key, size_t size)
    {
        String data;
        data.reserve(size);
        for (size_t i = 0; i < size; ++i)
            data += static_cast<char>('0' + (i % 10));
        client->store->GetBucketStore(bucket).PutObject(MockS3::BucketMemStore::Key(key), data);
        return data;
    }

    S3::S3RequestSettings makeRequestSettings()
    {
        getSettings()[Setting::s3_check_objects_after_upload] = false;
        S3::S3RequestSettings request_settings;
        request_settings.updateFromSettings(settings, /* if_changed */ true, /* validate_settings */ false);
        return request_settings;
    }

    CreateReadBuffer wholeSourceReader(const String & src_key)
    {
        return [this, src_key]() -> std::unique_ptr<SeekableReadBuffer>
        {
            return std::make_unique<ReadBufferFromOwnString>(client->store->GetBucketStore(bucket).objects[MockS3::BucketMemStore::Key(src_key)]);
        };
    }

    void runWholeCopy(const String & src_key, size_t size, const String & dst_key)
    {
        auto request_settings = makeRequestSettings();
        client->resetCounters();
        copyS3File(
            client, bucket, src_key, size,
            /* dest_s3_client= */ client, bucket, dst_key,
            request_settings, ReadSettings{},
            /* blob_storage_log= */ nullptr, /* schedule= */ {},
            wholeSourceReader(src_key));
    }

    void runRangeCopy(const String & src_key, size_t offset, size_t size, size_t src_object_size, const String & dst_key)
    {
        auto request_settings = makeRequestSettings();
        client->resetCounters();
        copyS3FileRange(
            client, bucket, src_key, offset, size, src_object_size,
            /* dest_s3_client= */ client, bucket, dst_key,
            request_settings, ReadSettings{},
            /* blob_storage_log= */ nullptr, /* schedule= */ {},
            wholeSourceReader(src_key));
    }
};

TEST_F(CopyS3FileRoutingTest, WholeObjectUsesCopyObject)
{
    const String source = putSource("src", /* size= */ 100);
    runWholeCopy("src", /* size= */ source.size(), "dst");

    EXPECT_EQ(client->counters.copyObject, 1u);
    EXPECT_EQ(client->counters.uploadPartCopy, 0u);
    EXPECT_EQ(client->store->GetBucketStore(bucket).objects["dst"], source);
}

/// A source above the 5 MB threshold can be range-copied server-side, so UploadPartCopy is used. The
/// sub-range content check discriminates: a wrong whole-object copy would copy the entire source.
TEST_F(CopyS3FileRoutingTest, RangedCopyOfLargeSourceUsesUploadPartCopy)
{
    const size_t source_size = min_source_size_for_range_copy + 1024;
    const String source = putSource("src", source_size);
    runRangeCopy("src", /* offset= */ 10, /* size= */ 20, source_size, "dst");

    EXPECT_EQ(client->counters.copyObject, 0u);
    EXPECT_GT(client->counters.uploadPartCopy, 0u);
    EXPECT_EQ(client->store->GetBucketStore(bucket).objects["dst"], source.substr(10, 20));
}

/// A prefix range [0, n) with n < full size is still a range: starting at offset 0 must NOT make it a
/// whole-object copy, which would copy the entire source instead of the first 20 bytes.
TEST_F(CopyS3FileRoutingTest, PrefixRangeOfLargeSourceUsesUploadPartCopy)
{
    const size_t source_size = min_source_size_for_range_copy + 1024;
    const String source = putSource("src", source_size);
    runRangeCopy("src", /* offset= */ 0, /* size= */ 20, source_size, "dst");

    EXPECT_EQ(client->counters.copyObject, 0u);
    EXPECT_GT(client->counters.uploadPartCopy, 0u);
    EXPECT_EQ(client->store->GetBucketStore(bucket).objects["dst"], source.substr(0, 20));
}

/// S3 rejects a byte-range copy source of 5 MB or less (InvalidRequest), so such a range must be read through
/// buffers up front -- no server-side copy of either kind may be issued.
TEST_F(CopyS3FileRoutingTest, RangedCopyOfSmallSourceUsesBuffers)
{
    const String source = putSource("src", /* size= */ 100);
    runRangeCopy("src", /* offset= */ 10, /* size= */ 20, source.size(), "dst");

    EXPECT_EQ(client->counters.uploadPartCopy, 0u);
    EXPECT_EQ(client->counters.copyObject, 0u);
    EXPECT_EQ(client->store->GetBucketStore(bucket).objects["dst"], source.substr(10, 20));
}

/// Some endpoints reject a CopyObject of an empty object. A multipart upload cannot write an empty object,
/// so the copy must fall back to a regular upload.
TEST_F(CopyS3FileRoutingTest, RejectedCopyOfEmptyObjectUsesRegularUpload)
{
    for (const char * error : {"InvalidArgument", "InvalidRequest", "EntityTooLarge"})
    {
        SCOPED_TRACE(error);
        const String src_key = String("src_") + error;
        const String dst_key = String("dst_") + error;
        putSource(src_key, /* size= */ 0);
        setInjectionModel(std::make_shared<MockS3::RejectCopyAndPutInjection>(error));

        const auto & objects = client->store->GetBucketStore(bucket).objects;
        ASSERT_FALSE(objects.contains(MockS3::BucketMemStore::Key(dst_key)));

        EXPECT_NO_THROW(runWholeCopy(src_key, /* size= */ 0, dst_key));

        EXPECT_EQ(client->counters.copyObject, 1u);
        EXPECT_EQ(client->counters.putObject, 1u);
        EXPECT_EQ(client->counters.multiUploadCreate, 0u);
        ASSERT_TRUE(objects.contains(MockS3::BucketMemStore::Key(dst_key)));
        EXPECT_TRUE(objects.at(MockS3::BucketMemStore::Key(dst_key)).empty());
    }
}

/// If the regular upload of an empty object is rejected too, the endpoint's error is reported.
TEST_F(CopyS3FileRoutingTest, RejectedUploadOfEmptyObjectThrowsS3Error)
{
    for (const char * error : {"InvalidRequest", "EntityTooLarge"})
    {
        SCOPED_TRACE(error);
        const String src_key = String("src_") + error;
        const String dst_key = String("dst_") + error;
        putSource(src_key, /* size= */ 0);
        setInjectionModel(std::make_shared<MockS3::RejectCopyAndPutInjection>("InvalidArgument", error));

        EXPECT_THROW({
            try
            {
                runWholeCopy(src_key, /* size= */ 0, dst_key);
            }
            catch (const DB::Exception & e)
            {
                ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
                EXPECT_THAT(e.what(), testing::HasSubstr("RejectPutInjection"));
                throw;
            }
        }, DB::S3Exception);

        EXPECT_EQ(client->counters.copyObject, 1u);
        EXPECT_EQ(client->counters.putObject, 1u);
        EXPECT_EQ(client->counters.multiUploadCreate, 0u);
        EXPECT_FALSE(client->store->GetBucketStore(bucket).objects.contains(MockS3::BucketMemStore::Key(dst_key)));
    }
}

/// The multipart retry of a rejected CopyObject sends byte ranges, which S3 rejects for a source of 5 MB or
/// less, so such a copy must fall back to a regular upload.
TEST_F(CopyS3FileRoutingTest, RejectedCopyOfSmallObjectUsesRegularUpload)
{
    for (size_t size : {size_t{100}, min_source_size_for_range_copy})
    {
        SCOPED_TRACE(size);
        const String src_key = "src_" + std::to_string(size);
        const String dst_key = "dst_" + std::to_string(size);
        const String source = putSource(src_key, size);
        setInjectionModel(std::make_shared<MockS3::RejectCopyAndPutInjection>("InvalidRequest"));

        const auto & objects = client->store->GetBucketStore(bucket).objects;
        ASSERT_FALSE(objects.contains(MockS3::BucketMemStore::Key(dst_key)));

        EXPECT_NO_THROW(runWholeCopy(src_key, size, dst_key));

        EXPECT_EQ(client->counters.copyObject, 1u);
        EXPECT_EQ(client->counters.uploadPartCopy, 0u);
        EXPECT_EQ(client->counters.multiUploadCreate, 0u);
        EXPECT_EQ(client->counters.putObject, 1u);
        ASSERT_TRUE(objects.contains(MockS3::BucketMemStore::Key(dst_key)));
        EXPECT_EQ(objects.at(MockS3::BucketMemStore::Key(dst_key)), source);
    }
}

/// The multipart retry of a rejected CopyObject is used only if multipart copy is allowed.
TEST_F(CopyS3FileRoutingTest, RejectedCopyRetriesAsMultipartCopyOnlyIfAllowed)
{
    const size_t size = min_source_size_for_range_copy + 1024;
    for (bool allow : {true, false})
    {
        SCOPED_TRACE(allow);
        const String src_key = allow ? "src_allowed" : "src_disallowed";
        const String dst_key = allow ? "dst_allowed" : "dst_disallowed";
        const String source = putSource(src_key, size);
        getSettings()[Setting::s3_allow_multipart_copy] = allow;
        setInjectionModel(std::make_shared<MockS3::RejectCopyAndPutInjection>("EntityTooLarge"));

        EXPECT_NO_THROW(runWholeCopy(src_key, size, dst_key));

        EXPECT_EQ(client->counters.copyObject, 1u);
        if (allow)
        {
            EXPECT_GT(client->counters.uploadPartCopy, 0u);
            EXPECT_EQ(client->counters.putObject, 0u);
        }
        else
        {
            EXPECT_EQ(client->counters.uploadPartCopy, 0u);
            EXPECT_EQ(client->counters.multiUploadCreate, 0u);
            EXPECT_EQ(client->counters.putObject, 1u);
        }
        EXPECT_EQ(client->store->GetBucketStore(bucket).objects.at(MockS3::BucketMemStore::Key(dst_key)), source);
    }
}

TEST_P(SyncAsync, ExceptionOnUploadPart) {
    setInjectionModel(std::make_shared<MockS3::UploadPartFailIngection>());

    getSettings()[Setting::s3_max_single_part_upload_size] = 0; // no single part
    getSettings()[Setting::s3_min_upload_part_size] = 1; // small parts ara ok

    MockS3::EventCounts counters = {.multiUploadCreate = 1, .multiUploadAbort = 1};

    counters.uploadParts = 2;

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("exception_on_upload_part_1");

            buffer->write('A');
            buffer->next();
            buffer->write('A');
            buffer->next();

            getAsyncPolicy().setAutoExecute(true);

            buffer->finalize();
        }
        catch(const DB::Exception & e)
        {
            assertCountersEQ(counters);
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("UploadPartFailIngection"));
            throw;
        }
      }, DB::S3Exception);

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("exception_on_upload_part_2");
            getAsyncPolicy().setAutoExecute(true);

            buffer->write('A');
            buffer->next();

            buffer->write('A');
            buffer->next();

            buffer->finalize();
        }
        catch(const DB::Exception & e)
        {
            assertCountersEQ(counters);
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("UploadPartFailIngection"));
            throw;
        }
      }, DB::S3Exception);

    counters.uploadParts = 1;

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("exception_on_upload_part_3");
            buffer->write('A');

            buffer->preFinalize();

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch(const DB::Exception & e)
        {
            assertCountersEQ(counters);
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("UploadPartFailIngection"));
            throw;
        }
      }, DB::S3Exception);

    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("exception_on_upload_part_4");
            buffer->write('A');

            getAsyncPolicy().setAutoExecute(true);
            buffer->finalize();
        }
        catch(const DB::Exception & e)
        {
            assertCountersEQ(counters);
            ASSERT_EQ(ErrorCodes::S3_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("UploadPartFailIngection"));
            throw;
        }
      }, DB::S3Exception);
}


TEST_F(WBS3Test, PrefinalizeCalledMultipleTimes) {
#ifdef DEBUG_OR_SANITIZER_BUILD
    GTEST_SKIP() << "this test trigger LOGICAL_ERROR, runs only if DEBUG_OR_SANITIZER_BUILD is not defined";
#else
    EXPECT_THROW({
        try {
            auto buffer = getWriteBuffer("prefinalize_called_multiple_times");
            buffer->write('A');
            buffer->next();
            buffer->preFinalize();
            buffer->write('A');
            buffer->next();
            buffer->preFinalize();
            buffer->finalize();
        }
        catch(const DB::Exception & e)
        {
            ASSERT_EQ(ErrorCodes::LOGICAL_ERROR, e.code());
            EXPECT_THAT(e.what(), testing::HasSubstr("write to prefinalized buffer for S3"));
            throw;
        }
    }, DB::Exception);
#endif
}

TEST_P(SyncAsync, EmptyFile) {
    getSettings()[Setting::s3_check_objects_after_upload] = true;

    MockS3::EventCounts counters = {.headObject = 2, .putObject = 1};
    runSimpleScenario(counters, 0);
}

TEST_P(SyncAsync, ManualNextCalls) {
    getSettings()[Setting::s3_check_objects_after_upload] = true;

    {
        MockS3::EventCounts counters = {.headObject = 2, .putObject = 1};

        auto buffer = getWriteBuffer("manual_next_calls_1");
        buffer->next();

        getAsyncPolicy().setAutoExecute(true);
        buffer->finalize();

        assertCountersEQ(counters);
    }

    {
        MockS3::EventCounts counters = {.headObject = 2, .putObject = 1};

        auto buffer = getWriteBuffer("manual_next_calls_2");
        buffer->next();
        buffer->next();

        getAsyncPolicy().setAutoExecute(true);
        buffer->finalize();

        assertCountersEQ(counters);
    }

    {
        MockS3::EventCounts counters = {.headObject = 2, .putObject = 1, .writtenSize = 1};

        auto buffer = getWriteBuffer("manual_next_calls_3");
        buffer->next();
        buffer->write('A');
        buffer->next();

        getAsyncPolicy().setAutoExecute(true);
        buffer->finalize();

        assertCountersEQ(counters);
    }

    {
        MockS3::EventCounts counters = {.headObject = 2, .putObject = 1, .writtenSize = 2};

        auto buffer = getWriteBuffer("manual_next_calls_4");
        buffer->write('A');
        buffer->next();
        buffer->write('A');
        buffer->next();
        buffer->next();

        getAsyncPolicy().setAutoExecute(true);
        buffer->finalize();

        assertCountersEQ(counters);
     }
}

TEST_P(SyncAsync, SmallFileIsOnePutRequest) {
    getSettings()[Setting::s3_check_objects_after_upload] = true;

    {
        getSettings()[Setting::s3_max_single_part_upload_size] = 1000;
        getSettings()[Setting::s3_min_upload_part_size] = 10;

        MockS3::EventCounts counters = {.headObject = 2, .putObject = 1};

        runSimpleScenario(counters, 1);
        runSimpleScenario(counters, getSettings()[Setting::s3_max_single_part_upload_size] - 1);
        runSimpleScenario(counters, getSettings()[Setting::s3_max_single_part_upload_size]);
        runSimpleScenario(counters, getSettings()[Setting::s3_max_single_part_upload_size] / 2);
    }

    {
        getSettings()[Setting::s3_max_single_part_upload_size] = 10;
        getSettings()[Setting::s3_min_upload_part_size] = 1000;

        MockS3::EventCounts counters = {.headObject = 2, .putObject = 1};

        runSimpleScenario(counters, 1);
        runSimpleScenario(counters, getSettings()[Setting::s3_max_single_part_upload_size] - 1);
        runSimpleScenario(counters, getSettings()[Setting::s3_max_single_part_upload_size]);
        runSimpleScenario(counters, getSettings()[Setting::s3_max_single_part_upload_size] / 2);
    }
}

TEST_P(SyncAsync, LittleBiggerFileIsMultiPartUpload) {
    getSettings()[Setting::s3_check_objects_after_upload] = true;

    {
        getSettings()[Setting::s3_max_single_part_upload_size] = 1000;
        getSettings()[Setting::s3_min_upload_part_size] = 10;

        MockS3::EventCounts counters = {.headObject = 2, .multiUploadCreate = 1, .multiUploadComplete = 1, .uploadParts = 2};
        runSimpleScenario(counters, settings[Setting::s3_max_single_part_upload_size] + 1);

        counters.uploadParts = 101;
        runSimpleScenario(counters, 2 * settings[Setting::s3_max_single_part_upload_size]);
    }

    {
        getSettings()[Setting::s3_max_single_part_upload_size] = 10;
        getSettings()[Setting::s3_min_upload_part_size] = 1000;

        MockS3::EventCounts counters = {.headObject = 2, .multiUploadCreate = 1, .multiUploadComplete = 1, .uploadParts = 1};

        runSimpleScenario(counters, settings[Setting::s3_max_single_part_upload_size] + 1);
        runSimpleScenario(counters, 2 * settings[Setting::s3_max_single_part_upload_size]);
        runSimpleScenario(counters, settings[Setting::s3_min_upload_part_size] - 1);
        runSimpleScenario(counters, settings[Setting::s3_min_upload_part_size]);
    }
}

TEST_P(SyncAsync, BiggerFileIsMultiPartUpload) {
    getSettings()[Setting::s3_check_objects_after_upload] = true;

    {
        getSettings()[Setting::s3_max_single_part_upload_size] = 1000;
        getSettings()[Setting::s3_min_upload_part_size] = 10;

        auto counters = MockS3::EventCounts{.headObject = 2, .multiUploadCreate = 1, .multiUploadComplete = 1, .uploadParts = 2};
        runSimpleScenario(counters, settings[Setting::s3_max_single_part_upload_size] + settings[Setting::s3_min_upload_part_size]);

        counters.uploadParts = 3;
        runSimpleScenario(counters, settings[Setting::s3_max_single_part_upload_size] + settings[Setting::s3_min_upload_part_size] + 1);
        runSimpleScenario(counters, settings[Setting::s3_max_single_part_upload_size] + 2 * settings[Setting::s3_min_upload_part_size] - 1);
        runSimpleScenario(counters, settings[Setting::s3_max_single_part_upload_size] + 2 * settings[Setting::s3_min_upload_part_size]);
    }


    {
        // but not in that case, when s3_min_upload_part_size > s3_max_single_part_upload_size
        getSettings()[Setting::s3_max_single_part_upload_size] = 10;
        getSettings()[Setting::s3_min_upload_part_size] = 1000;

        auto counters = MockS3::EventCounts{.headObject = 2, .multiUploadCreate = 1, .multiUploadComplete = 1, .uploadParts = 2};
        runSimpleScenario(counters, settings[Setting::s3_max_single_part_upload_size] + settings[Setting::s3_min_upload_part_size]);
        runSimpleScenario(counters, settings[Setting::s3_max_single_part_upload_size] + settings[Setting::s3_min_upload_part_size] + 1);
        runSimpleScenario(counters, 2 * settings[Setting::s3_min_upload_part_size] - 1);
        runSimpleScenario(counters, 2 * settings[Setting::s3_min_upload_part_size]);

        counters.uploadParts = 3;
        runSimpleScenario(counters, 2 * settings[Setting::s3_min_upload_part_size] + 1);
    }
}

TEST_P(SyncAsync, IncreaseUploadBuffer) {
    getSettings()[Setting::s3_check_objects_after_upload] = true;

    {
        getSettings()[Setting::s3_max_single_part_upload_size] = 10;
        getSettings()[Setting::s3_min_upload_part_size] = 10;
        getSettings()[Setting::s3_upload_part_size_multiply_parts_count_threshold] = 1;
        // parts: 10 20 40 80  160
        // size:  10 30 70 150 310

        auto counters = MockS3::EventCounts{.headObject = 2, .multiUploadCreate = 1, .multiUploadComplete = 1, .uploadParts = 6};
        runSimpleScenario(counters, 350);

        auto actual_parts_sizes = MockS3::BucketMemStore::GetPartSizes(getCompletedPartUploads().back().second);
        ASSERT_THAT(actual_parts_sizes, testing::ElementsAre(10, 20, 40, 80, 160, 40));
    }

    {
        getSettings()[Setting::s3_max_single_part_upload_size] = 10;
        getSettings()[Setting::s3_min_upload_part_size] = 10;
        getSettings()[Setting::s3_upload_part_size_multiply_parts_count_threshold] = 2;
        getSettings()[Setting::s3_upload_part_size_multiply_factor] = 3;
        // parts: 10 10 30 30 90
        // size:  10 20 50 80 170

        auto counters = MockS3::EventCounts{.headObject = 2, .multiUploadCreate = 1, .multiUploadComplete = 1, .uploadParts = 6};
        runSimpleScenario(counters, 190);

        auto actual_parts_sizes = MockS3::BucketMemStore::GetPartSizes(getCompletedPartUploads().back().second);
        ASSERT_THAT(actual_parts_sizes, testing::ElementsAre(10, 10, 30, 30, 90, 20));
    }
}

TEST_P(SyncAsync, IncreaseLimited) {
    getSettings()[Setting::s3_check_objects_after_upload] = true;

    {
        getSettings()[Setting::s3_max_single_part_upload_size] = 10;
        getSettings()[Setting::s3_min_upload_part_size] = 10;
        getSettings()[Setting::s3_upload_part_size_multiply_parts_count_threshold] = 1;
        getSettings()[Setting::s3_max_upload_part_size] = 45;
        // parts: 10 20 40 45  45  45
        // size:  10 30 70 115 160 205

        auto counters = MockS3::EventCounts{.headObject = 2, .multiUploadCreate = 1, .multiUploadComplete = 1, .uploadParts = 7};
        runSimpleScenario(counters, 220);

        auto actual_parts_sizes = MockS3::BucketMemStore::GetPartSizes(getCompletedPartUploads().back().second);
        ASSERT_THAT(actual_parts_sizes, testing::ElementsAre(10, 20, 40, 45, 45, 45, 15));
    }
}

TEST_P(SyncAsync, StrictUploadPartSize) {
    getSettings()[Setting::s3_check_objects_after_upload] = false;

    {
        getSettings()[Setting::s3_max_single_part_upload_size] = 10;
        getSettings()[Setting::s3_strict_upload_part_size] = 11;

        {
            auto counters = MockS3::EventCounts{.multiUploadCreate = 1, .multiUploadComplete = 1, .uploadParts = 6};
            runSimpleScenario(counters, 66);

            auto actual_parts_sizes = MockS3::BucketMemStore::GetPartSizes(getCompletedPartUploads().back().second);
            ASSERT_THAT(actual_parts_sizes, testing::ElementsAre(11, 11, 11, 11, 11, 11));

            // parts: 11 22 33 44 55 66
            // size:  11 11 11 11 11 11
        }

        {
            auto counters = MockS3::EventCounts{.multiUploadCreate = 1, .multiUploadComplete = 1, .uploadParts = 7};
            runSimpleScenario(counters, 67);

            auto actual_parts_sizes = MockS3::BucketMemStore::GetPartSizes(getCompletedPartUploads().back().second);
            ASSERT_THAT(actual_parts_sizes, testing::ElementsAre(11, 11, 11, 11, 11, 11, 1));
        }
    }
}

[[maybe_unused]] static String fillStringWithPattern(String pattern, int n)
{
    String data;
    for (int i = 0; i < n; ++i)
    {
        data += pattern;
    }
    return data;
}

#endif
