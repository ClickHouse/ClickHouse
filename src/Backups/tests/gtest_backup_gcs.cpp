#include "config.h"

#if USE_AWS_S3 && USE_GOOGLE_CLOUD

#include <Backups/BackupIO_S3.h>
#include <Disks/DiskObjectStorage/DiskObjectStorageTransaction.h>
#include <Disks/DiskObjectStorage/MetadataStorages/Memory/MetadataStorageFromMemory.h>
#include <Disks/DiskObjectStorage/ObjectStorages/GCS/GCSObjectStorage.h>
#include <IO/S3/tests/TestPocoHTTPServer.h>
#include <Disks/DiskObjectStorage/ObjectStorages/GCS/GCSCommon.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/setThreadName.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_helper_functions.h>

#include <Poco/Util/MapConfiguration.h>
#include <gtest/gtest.h>

#include <atomic>
#include <thread>

namespace DB
{

namespace ErrorCodes
{
    extern const int QUERY_WAS_CANCELLED;
}

namespace
{

/// In-memory metadata supports multiple locations. Its owner must collect the replication records before commit.
class RestoreDisk : public DiskObjectStorage
{
public:
    using DiskObjectStorage::DiskObjectStorage;

    void writeFileUsingBlobWritingFunction(const String & path, WriteMode mode, WriteBlobFunction && write_blob) override
    {
        auto tx = std::dynamic_pointer_cast<DiskObjectStorageTransaction>(createTransaction());
        tx->writeFileUsingBlobWritingFunction(path, mode, std::move(write_blob));
        auto metadata = std::dynamic_pointer_cast<MetadataStorageFromMemoryTransaction>(tx->getMetadataTransaction());
        auto records = metadata->takeReplicationRecords();
        EXPECT_EQ(records.at(getStorageObjects(path).at(0).remote_path), Locations{"old"});
        tx->commit();
    }
};

class RestoreHandlerFactory : public HTTPRequestHandlerFactory
{
public:
    using Callback = std::function<void(HTTPServerRequest &, HTTPServerResponse &)>;
    explicit RestoreHandlerFactory(Callback callback_) : callback(std::move(callback_)) {}

    std::unique_ptr<HTTPRequestHandler> createRequestHandler(const HTTPServerRequest &) override
    {
        struct Handler : public HTTPRequestHandler
        {
            explicit Handler(Callback callback_) : callback(std::move(callback_)) {}
            void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &) override
            {
                callback(request, response);
            }
            Callback callback;
        };
        return std::make_unique<Handler>(callback);
    }
private:
    Callback callback;
};

TEST(BackupGCS, RestoreSwitchesLocationDuringHead)
{
    /// `EnvironmentProxyConfigurationResolver` reads the proxy environment variables once per process,
    /// and this test makes the first HTTP requests of the unit tests. Set the variables the way
    /// `EnvironmentProxyConfigurationResolver.TestHTTPandHTTPS` expects them: `no_proxy` bypasses the
    /// proxy for all hosts, so the requests below still go to the mock servers directly.
    EnvironmentProxySetter proxy_setter;

    auto cluster = std::make_shared<ClusterConfiguration>("disk", std::unordered_map<Location, LocationInfo>{
        {"old", {true, true, ""}}, {"new", {true, false, ""}}});
    /// The disk applies the section `disk.locations` of its configuration on construction, so the switched locations
    /// are kept in a separate configuration that is applied only during `HEAD`.
    Poco::AutoPtr<Poco::Util::MapConfiguration> config(new Poco::Util::MapConfiguration);
    Poco::AutoPtr<Poco::Util::MapConfiguration> switched_config(new Poco::Util::MapConfiguration);
    switched_config->setBool("disk.locations.old.enabled", false);
    switched_config->setBool("disk.locations.old.local", false);
    switched_config->setBool("disk.locations.new.enabled", true);
    switched_config->setBool("disk.locations.new.local", true);

    /// Both endpoints have the same bucket name. Only the original one has the backup.
    TestHTTPServer source(std::make_shared<RestoreHandlerFactory>([&](HTTPServerRequest & request, HTTPServerResponse & response)
    {
        /// The storage class of the bucket of the disk, looked up before `HEAD`.
        if (Poco::URI(request.getURI()).getPath() == "/storage/v1/b/bucket")
        {
            EXPECT_EQ(request.getMethod(), "GET");
            sendResponse(response, R"({"name":"bucket","storageClass":"STANDARD"})");
            return;
        }
        EXPECT_EQ(request.getURI(), "/backups/file");
        response.setContentLength(9);
        if (request.getMethod() == "HEAD")
        {
            cluster->applyNewSettings(*switched_config, "disk");
            response.set("x-goog-generation", "42");
            sendResponseWithoutBody(response);
            return;
        }
        EXPECT_EQ(request.getMethod(), "GET");
        sendResponse(response, "xyz-12345");
    }), 0, makeMockServerParams());

    String uploaded_key;
    String uploaded_body;
    TestHTTPServer destination(std::make_shared<RestoreHandlerFactory>([&](HTTPServerRequest & request, HTTPServerResponse & response)
    {
        EXPECT_EQ(request.getMethod(), "POST");
        for (const auto & [name, value] : Poco::URI(request.getURI()).getQueryParameters())
            if (name == "name")
                uploaded_key = value;
        uploaded_body = readRequestBody(request);
        sendResponse(response, R"({"bucket":"bucket","generation":"1","size":"9"})");
    }), 0, makeMockServerParams());
    source.start();
    destination.start();

    const auto & context = getContext().context;
    auto endpoint = [](const TestHTTPServer & server) { return fmt::format("http://127.0.0.1:{}", server.socket().address().port()); };
    auto generator = createObjectStorageKeyGeneratorByPrefix("");
    auto make_storage = [&](const TestHTTPServer & server)
    {
        GCSObjectStorageSettings settings;
        settings.bucket = "bucket";
        settings.endpoint_override = endpoint(server);
        settings.no_sign_request = true;
        return std::make_shared<GCSObjectStorage>(getGCSClient(settings, context), settings, endpoint(server), generator, "disk");
    };
    auto router = std::make_shared<ObjectStorageRouter>(std::unordered_map<Location, ObjectStoragePtr>{
        {"old", make_storage(source)}, {"new", make_storage(destination)}});
    auto disk = std::make_shared<RestoreDisk>(
        "disk", cluster, std::make_shared<MetadataStorageFromMemory>("/", generator), router, nullptr, *config, "disk");
    BackupReaderS3 reader(
        S3::URI(endpoint(source) + "/backups"), "key", "secret", {}, {}, {}, {}, /*allow_s3_native_copy=*/true,
        {}, {}, context, /*is_internal_backup=*/false);
    reader.copyFileToDisk("file", 9, false, disk, "restored", WriteMode::Rewrite);
    destination.stop();
    const auto objects = disk->getStorageObjects("restored");
    ASSERT_EQ(objects.size(), 1u);
    EXPECT_EQ(uploaded_key, objects.front().remote_path);
    EXPECT_TRUE(uploaded_body.contains("xyz-12345"));
}

/// Once the query is cancelled, the retry policy of the backup makes the SDK skip the request and return an error status.
/// The copy must throw the cancellation rather than that error, and must not let the caller fall back to buffers.
TEST(BackupGCS, CopyThrowsCancellation)
{
    EnvironmentProxySetter proxy_setter;

    std::atomic<size_t> requests = 0;
    TestHTTPServer server(std::make_shared<RestoreHandlerFactory>([&](HTTPServerRequest &, HTTPServerResponse & response)
    {
        ++requests;
        sendResponse(response, R"({"name":"bucket","storageClass":"STANDARD"})");
    }), 0, makeMockServerParams());
    server.start();

    const auto & context = getContext().context;
    const String endpoint = fmt::format("http://127.0.0.1:{}", server.socket().address().port());
    GCSObjectStorageSettings settings;
    settings.bucket = "bucket";
    settings.endpoint_override = endpoint;
    settings.no_sign_request = true;
    GCSObjectStorage storage(getGCSClient(settings, context), settings, endpoint, createObjectStorageKeyGeneratorByPrefix(""), "disk");
    const auto retry_options = makeGCSRetryOptions(3, 1, 1);

    std::optional<int> storage_class_error;
    std::optional<int> copy_error;
    /// A dedicated thread, so the thread group does not depend on what other gtests left behind.
    std::thread thread([&]
    {
        ThreadStatus thread_status;
        auto group = std::make_shared<ThreadGroup>(context, 0);
        group->setQueryCancellationPredicates(
            [] { return true; },
            [] { throw Exception(ErrorCodes::QUERY_WAS_CANCELLED, "Query was cancelled"); });
        ThreadGroupSwitcher switcher(group, ThreadName::TCP_HANDLER);

        try
        {
            storage.tryGetDefaultStorageClass(endpoint, "backups", retry_options);
        }
        catch (const Exception & e)
        {
            storage_class_error = e.code();
        }

        try
        {
            storage.tryCopyObjectBetweenBuckets(
                endpoint, "bucket", "src", std::nullopt, "backups", "dest", 9, "STANDARD", std::nullopt, nullptr, retry_options);
        }
        catch (const Exception & e)
        {
            copy_error = e.code();
        }
    });
    thread.join();
    server.stop();

    EXPECT_EQ(storage_class_error, ErrorCodes::QUERY_WAS_CANCELLED);
    EXPECT_EQ(copy_error, ErrorCodes::QUERY_WAS_CANCELLED);
    EXPECT_EQ(requests.load(), 0u);
}

}
}

#endif
