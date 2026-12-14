#include <Disks/IO/ReadBufferFromWebServer.h>

#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <Interpreters/Context.h>


namespace DB
{
namespace Setting
{
    extern const SettingsSeconds http_connection_timeout;
    extern const SettingsSeconds http_receive_timeout;
    extern const SettingsBool enable_url_encoding;
    extern const SettingsUInt64 max_http_get_redirects;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

std::optional<size_t> getKnownFileSize(size_t file_size)
{
    if (file_size == StoredObject::UnknownSize)
        return std::nullopt;

    return file_size;
}

}

ReadBufferFromWebServer::ReadBufferFromWebServer(
    const String & url_,
    ContextPtr context_,
    size_t file_size_,
    const ReadSettings & settings_,
    bool use_external_buffer_,
    size_t read_until_position_,
    HTTPHeaderEntries headers_,
    String expected_etag_,
    bool follow_redirects_)
    : ReadBufferFromWebServer(
        std::vector<String>{url_},
        context_,
        file_size_,
        settings_,
        use_external_buffer_,
        read_until_position_,
        std::move(headers_),
        std::move(expected_etag_),
        follow_redirects_)
{
}

ReadBufferFromWebServer::ReadBufferFromWebServer(
    std::vector<String> urls_,
    ContextPtr context_,
    size_t file_size_,
    const ReadSettings & settings_,
    bool use_external_buffer_,
    size_t read_until_position_,
    HTTPHeaderEntries headers_,
    String expected_etag_,
    bool follow_redirects_)
    : ReadBufferFromHTTPFileBase(
        getKnownFileSize(file_size_), settings_, use_external_buffer_, read_until_position_ ? std::optional(read_until_position_) : std::nullopt)
    , context(std::move(context_))
    , urls(std::move(urls_))
    , current_url(urls.empty() ? "" : urls.front())
    , headers(std::move(headers_))
    , expected_etag(std::move(expected_etag_))
    , follow_redirects(follow_redirects_)
{
    if (urls.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "At least one URL option is required");
}

ReadBufferFromWebServer::~ReadBufferFromWebServer()
{
    /// The HTTP buffer holds a reference to `credentials`.
    impl.reset();
}

bool ReadBufferFromWebServer::openAndReadFirstBlock()
{
    const auto & settings = context->getSettingsRef();
    const auto & server_settings = context->getServerSettings();

    auto connection_timeouts = ConnectionTimeouts::getHTTPTimeouts(settings, server_settings);
    connection_timeouts.withConnectionTimeout(std::max<Poco::Timespan>(settings[Setting::http_connection_timeout], Poco::Timespan(20, 0)));
    connection_timeouts.withReceiveTimeout(std::max<Poco::Timespan>(settings[Setting::http_receive_timeout], Poco::Timespan(20, 0)));

    const bool enable_url_encoding = settings[Setting::enable_url_encoding];
    const UInt64 max_redirects = follow_redirects ? settings[Setting::max_http_get_redirects] : 0;

    for (size_t i = 0; i < urls.size(); ++i)
    {
        const auto & url = urls[i];
        Poco::URI uri(url, enable_url_encoding);
        setCredentialsFromURL(credentials, uri, context->getHTTPHeaderFilter());
        current_url = url;
        try
        {
            return startReading(BuilderRWBufferFromHTTP(uri)
                .withConnectionGroup(HTTPConnectionGroupType::DISK)
                .withSettings(read_settings)
                .withTimeouts(connection_timeouts)
                .withBufSize(read_settings.remote_fs_settings.buffer_size)
                .withRedirects(max_redirects)
                .withEnableUrlEncoding(enable_url_encoding)
                .withHostFilter(&context->getRemoteHostFilter())
                .withHeaders(headers)
                .withExpectedETag(expected_etag)
                .withExternalBuf(use_external_buffer)
                .withDelayInit(true)
                .create(credentials));
        }
        catch (...)
        {
            if (i + 1 == urls.size())
                throw;
        }
    }

    UNREACHABLE();
}

Map ReadBufferFromWebServer::getResponseHeaders() const
{
    return impl ? impl->getResponseHeaders() : Map{};
}

std::optional<Field> ReadBufferFromWebServer::getMetadata(const String & name) const
{
    if (name != "headers" || !impl)
        return {};
    return Field(impl->getResponseHeaders());
}

}
