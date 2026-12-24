#pragma once

#include <Disks/IO/ReadBufferFromHTTPFileBase.h>
#include <IO/HTTPHeaderEntries.h>
#include <IO/IReadBufferMetadataProvider.h>
#include <Core/Field.h>
#include <Interpreters/Context_fwd.h>
#include <Poco/Net/HTTPBasicCredentials.h>

#include <vector>

namespace DB
{

/* Read buffer, which reads via http, but is used as ReadBufferFromFileBase.
 * Used to read files, hosted on a web server with static files.
 */
class ReadBufferFromWebServer : public ReadBufferFromHTTPFileBase, public IReadBufferMetadataProvider
{
public:
    explicit ReadBufferFromWebServer(
        const String & url_,
        ContextPtr context_,
        std::optional<size_t> file_size_ = std::nullopt,
        const ReadSettings & settings_ = {},
        bool use_external_buffer_ = false,
        size_t read_until_position = 0,
        HTTPHeaderEntries headers_ = {},
        String expected_etag_ = {},
        bool follow_redirects_ = true);

    explicit ReadBufferFromWebServer(
        std::vector<String> urls_,
        ContextPtr context_,
        std::optional<size_t> file_size_ = std::nullopt,
        const ReadSettings & settings_ = {},
        bool use_external_buffer_ = false,
        size_t read_until_position = 0,
        HTTPHeaderEntries headers_ = {},
        String expected_etag_ = {},
        bool follow_redirects_ = true);

    ~ReadBufferFromWebServer() override;

    [[nodiscard]] String getFileName() const override { return current_url; }

    [[nodiscard]] Map getResponseHeaders() const;
    [[nodiscard]] std::optional<Field> getMetadata(const String & name) const override;

private:
    [[nodiscard]] bool openAndReadFirstBlock() override;

    ContextPtr context;

    const std::vector<String> urls;
    String current_url;
    Poco::Net::HTTPBasicCredentials credentials{};
    HTTPHeaderEntries headers;
    /// If not empty, every response must carry this `ETag` (see `BuilderRWBufferFromHTTP::withExpectedETag`).
    String expected_etag;
    /// Otherwise a redirect fails the read, whatever `max_http_get_redirects` is.
    bool follow_redirects;
};

}
