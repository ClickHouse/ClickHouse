#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <atomic>
#include <chrono>
#include <memory>
#include <thread>

#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureBlobStorageCommon.h>
#include <IO/AzureBlobStorage/PocoHTTPClient.h>
#include <IO/AzureBlobStorage/copyAzureBlobStorageFile.h>
#include <IO/ReadSettings.h>
#include <Server/tests/TestHTTPServer.h>
#include <Common/RemoteHostFilter.h>
#include <Common/Stopwatch.h>

#include <Poco/Net/HTTPRequestHandler.h>
#include <Poco/Net/HTTPRequestHandlerFactory.h>
#include <Poco/Net/HTTPServerParams.h>
#include <Poco/Net/HTTPServerRequest.h>
#include <Poco/Net/HTTPServerResponse.h>
#include <Poco/Net/ServerSocket.h>

#include <azure/storage/blobs/blob_container_client.hpp>

#include <gtest/gtest.h>

namespace
{

constexpr size_t blob_size = 100;

/// Longer than the 3 s first-attempt receive timeout of a `PUT`, far below the configured request timeout.
constexpr auto server_side_copy_delay = std::chrono::milliseconds(3500);

/// An endpoint that, like Azure, answers a synchronous `Copy Blob From URL` only after `copy_delay`.
class ServerSideCopyStubServer
{
public:
    explicit ServerSideCopyStubServer(std::chrono::milliseconds copy_delay_)
        : server_socket(std::make_unique<Poco::Net::ServerSocket>(0))
        , factory(new Factory(*this))
        , server(std::make_unique<DB::TestHTTPServer>(factory, *server_socket, makeServerParams()))
        , copy_delay(copy_delay_)
    {
        server->start();
    }

    ~ServerSideCopyStubServer() { server->stop(); }

    String getUrl() const { return "http://" + server_socket->address().toString(); }

    std::atomic<size_t> copy_requests = 0;
    std::atomic<size_t> other_requests = 0;

private:
    /// Keep-alive is disabled so stopping the server does not wait for an idle connection.
    static Poco::AutoPtr<Poco::Net::HTTPServerParams> makeServerParams()
    {
        Poco::AutoPtr<Poco::Net::HTTPServerParams> params(new Poco::Net::HTTPServerParams());
        params->setKeepAlive(false);
        return params;
    }

    class Handler : public Poco::Net::HTTPRequestHandler
    {
    public:
        explicit Handler(ServerSideCopyStubServer & stub_) : stub(stub_), copy_delay(stub_.copy_delay) {}

        void handleRequest(Poco::Net::HTTPServerRequest & request, Poco::Net::HTTPServerResponse & response) override
        {
            const bool is_copy = request.getMethod() == Poco::Net::HTTPRequest::HTTP_PUT && request.has("x-ms-copy-source");
            if (!is_copy)
            {
                ++stub.other_requests;
                response.setStatus(Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
                response.setContentLength(0);
                response.send();
                return;
            }

            ++stub.copy_requests;

            /// The stub is not touched after the delay: the client may have given up on this request already.
            std::this_thread::sleep_for(copy_delay);

            response.setStatus(Poco::Net::HTTPResponse::HTTP_ACCEPTED);
            response.setContentLength(0);
            response.set("ETag", "\"0x8DA000000000001\"");
            response.set("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT");
            response.set("x-ms-copy-id", "copy-id");
            response.set("x-ms-copy-status", "success");
            response.send();
        }

    private:
        ServerSideCopyStubServer & stub;
        const std::chrono::milliseconds copy_delay;
    };

    class Factory : public Poco::Net::HTTPRequestHandlerFactory
    {
    public:
        explicit Factory(ServerSideCopyStubServer & stub_) : stub(stub_) {}

        Poco::Net::HTTPRequestHandler * createRequestHandler(const Poco::Net::HTTPServerRequest &) override
        {
            return new Handler(stub);
        }

    private:
        ServerSideCopyStubServer & stub;
    };

    std::unique_ptr<Poco::Net::ServerSocket> server_socket;
    Poco::SharedPtr<Factory> factory;
    std::unique_ptr<DB::TestHTTPServer> server;
    const std::chrono::milliseconds copy_delay;
};

}

TEST(AzureNativeCopy, SynchronousCopyIsNotRetriedAfterTheAdaptiveTimeout)
{
    ServerSideCopyStubServer server(server_side_copy_delay);

    DB::RemoteHostFilter remote_host_filter;
    DB::PocoAzureHTTPClientConfiguration configuration{
        .remote_host_filter = remote_host_filter,
        .max_redirects = 0,
        .for_disk_azure = false,
        .request_throttler = {},
        .extra_headers = {},
        .request_timeout_ms = 30 * 1000,
        .use_adaptive_timeouts = true,
    };

    Azure::Storage::Blobs::BlobClientOptions client_options;
    /// A cut attempt is resent, so it shows up as a second copy request.
    client_options.Retry.MaxRetries = 1;
    client_options.Transport.Transport = std::make_shared<DB::PocoAzureHTTPClient>(configuration);

    auto container_client = std::make_shared<const DB::AzureBlobStorage::ContainerClient>(
        Azure::Storage::Blobs::BlobContainerClient(server.getUrl() + "/container", client_options), /* blob_prefix */ "");

    auto settings = std::make_shared<DB::AzureBlobStorage::RequestSettings>();
    settings->use_native_copy = true;
    /// A blob below `max_single_part_copy_size` is copied with the synchronous `Copy Blob From URL`.
    settings->max_single_part_copy_size = blob_size + 1;

    Stopwatch watch;
    bool copied = DB::copyAzureBlobStorageFile(
        container_client,
        container_client,
        /* src_container_for_logging */ "container",
        /* src_blob */ "blob",
        /* src_size */ blob_size,
        /* dest_container_for_logging */ "container",
        /* dest_blob */ "copy",
        settings,
        DB::ReadSettings{},
        /* object_to_attributes */ std::nullopt);

    EXPECT_TRUE(copied);
    EXPECT_EQ(server.copy_requests.load(), 1u);
    EXPECT_EQ(server.other_requests.load(), 0u);
    EXPECT_GE(watch.elapsedMilliseconds(), static_cast<UInt64>(server_side_copy_delay.count()));
}

#endif
