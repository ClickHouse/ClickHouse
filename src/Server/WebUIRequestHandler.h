#pragma once


#include <Server/HTTP/HTTPRequestHandler.h>

#include <optional>
#include <span>
#include <string_view>


namespace DB
{

class IServer;

/// The root of the server as a URL relative to the requested page, e.g. `./` for `/docs` and `../` for
/// `/docs/`: the embedded JavaScript and CSS files that the built-in pages reference live under
/// `<root>js/`. A root-absolute `/js/...` would bypass the path prefix of a reverse proxy that exposes
/// the server as `https://proxy.example/clickhouse/`, while a relative URL resolves under that prefix,
/// and to the same `/js/...` when there is no proxy.
String relativeServerRootURL(const HTTPServerRequest & request);

/// The query string of the requested page without the credentials (`user`, `password`), the SQL (`query`)
/// and the parameters that hold the state of the page itself (`page_parameters`), as `?...`, or empty:
/// a reverse proxy can select a backend with routing parameters such as `?cluster=a`, which the requests
/// for the embedded files need as well. Characters that are unsafe in an HTML attribute
/// are percent-encoded.
String routingQueryOfRequest(const HTTPServerRequest & request, std::span<const std::string_view> page_parameters = {});

/// The URL of an embedded JavaScript or CSS file `js/<name>` for the requested page: relative to the page
/// (`relativeServerRootURL`) and with its routing parameters (`routingQueryOfRequest`).
String serverAssetURL(const HTTPServerRequest & request, std::string_view name, std::span<const std::string_view> page_parameters = {});

/// Response with HTML page that allows to send queries and show results in browser.

class PlayWebUIRequestHandler : public HTTPRequestHandler
{
public:
    explicit PlayWebUIRequestHandler(IServer &) {}
    explicit PlayWebUIRequestHandler(IServer & server_, const std::unordered_map<String, String> & http_response_headers_override_)
        : PlayWebUIRequestHandler(server_)
    {
        http_response_headers_override = http_response_headers_override_;
    }
    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;
private:
    /// Overrides for response headers.
    std::unordered_map<String, String> http_response_headers_override;
};

class DashboardWebUIRequestHandler : public HTTPRequestHandler
{
public:
    explicit DashboardWebUIRequestHandler(IServer &) {}
    explicit DashboardWebUIRequestHandler(IServer & server_, const std::unordered_map<String, String> & http_response_headers_override_)
        : DashboardWebUIRequestHandler(server_)
    {
        http_response_headers_override = http_response_headers_override_;
    }
    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;
private:
    /// Overrides for response headers.
    std::unordered_map<String, String> http_response_headers_override;
};

class BinaryWebUIRequestHandler : public HTTPRequestHandler
{
public:
    explicit BinaryWebUIRequestHandler(IServer &) {}
    explicit BinaryWebUIRequestHandler(IServer & server_, const std::unordered_map<String, String> & http_response_headers_override_)
        : BinaryWebUIRequestHandler(server_)
    {
        http_response_headers_override = http_response_headers_override_;
    }
    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;
private:
    /// Overrides for response headers.
    std::unordered_map<String, String> http_response_headers_override;
};

class MergesWebUIRequestHandler : public HTTPRequestHandler
{
public:
    explicit MergesWebUIRequestHandler(IServer &) {}
    explicit MergesWebUIRequestHandler(IServer & server_, const std::unordered_map<String, String> & http_response_headers_override_)
        : MergesWebUIRequestHandler(server_)
    {
        http_response_headers_override = http_response_headers_override_;
    }
    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;
private:
    /// Overrides for response headers.
    std::unordered_map<String, String> http_response_headers_override;
};

class JavaScriptWebUIRequestHandler : public HTTPRequestHandler
{
public:
    explicit JavaScriptWebUIRequestHandler(IServer &) {}
    explicit JavaScriptWebUIRequestHandler(IServer & server_, const std::unordered_map<String, String> & http_response_headers_override_)
        : JavaScriptWebUIRequestHandler(server_)
    {
        http_response_headers_override = http_response_headers_override_;
    }
    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;
private:
    /// Overrides for response headers.
    std::unordered_map<String, String> http_response_headers_override;
};

class JemallocWebUIRequestHandler : public HTTPRequestHandler
{
public:
    explicit JemallocWebUIRequestHandler(IServer &) {}
    explicit JemallocWebUIRequestHandler(IServer & server_, const std::unordered_map<String, String> & http_response_headers_override_)
        : JemallocWebUIRequestHandler(server_)
    {
        http_response_headers_override = http_response_headers_override_;
    }
    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;
private:
    /// Overrides for response headers.
    std::unordered_map<String, String> http_response_headers_override;
};

class SchemaWebUIRequestHandler : public HTTPRequestHandler
{
public:
    explicit SchemaWebUIRequestHandler(IServer &) {}
    explicit SchemaWebUIRequestHandler(IServer & server_, const std::unordered_map<String, String> & http_response_headers_override_)
        : SchemaWebUIRequestHandler(server_)
    {
        http_response_headers_override = http_response_headers_override_;
    }
    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;
private:
    /// Overrides for response headers.
    std::unordered_map<String, String> http_response_headers_override;
};

class DocsWebUIRequestHandler : public HTTPRequestHandler
{
public:
    explicit DocsWebUIRequestHandler(IServer &) {}
    explicit DocsWebUIRequestHandler(IServer & server_, const std::unordered_map<String, String> & http_response_headers_override_)
        : DocsWebUIRequestHandler(server_)
    {
        http_response_headers_override = http_response_headers_override_;
    }
    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;
private:
    /// Overrides for response headers.
    std::unordered_map<String, String> http_response_headers_override;
};

class ClickStackUIRequestHandler : public HTTPRequestHandler
{
public:
    explicit ClickStackUIRequestHandler(IServer &) {}
    explicit ClickStackUIRequestHandler(IServer & server_, const std::unordered_map<String, String> & http_response_headers_override_)
        : ClickStackUIRequestHandler(server_)
    {
        http_response_headers_override = http_response_headers_override_;
    }
    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;
private:
    /// Overrides for response headers.
    std::unordered_map<String, String> http_response_headers_override;
    /// Returning std::nullopt means the handler should reject the request.
    [[nodiscard]] std::optional<std::string> getResourcePath(const std::string & uri) const;
};

class ProcessorsProfileWebUIRequestHandler : public HTTPRequestHandler
{
public:
    explicit ProcessorsProfileWebUIRequestHandler(IServer &) {}
    explicit ProcessorsProfileWebUIRequestHandler(IServer & server_, const std::unordered_map<String, String> & http_response_headers_override_)
        : ProcessorsProfileWebUIRequestHandler(server_)
    {
        http_response_headers_override = http_response_headers_override_;
    }
    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;
private:
    /// Overrides for response headers.
    std::unordered_map<String, String> http_response_headers_override;
};

class SQLConsoleUIRequestHandler : public HTTPRequestHandler
{
public:
    explicit SQLConsoleUIRequestHandler(IServer &) {}
    explicit SQLConsoleUIRequestHandler(IServer & server_, const std::unordered_map<String, String> & http_response_headers_override_)
        : SQLConsoleUIRequestHandler(server_)
    {
        http_response_headers_override = http_response_headers_override_;
    }
    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;
private:
    /// Overrides for response headers.
    std::unordered_map<String, String> http_response_headers_override;
    [[nodiscard]] std::string getResourcePath(const std::string & uri) const;
};

}
