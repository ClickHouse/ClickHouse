#include <Server/WebUIRequestHandler.h>
#include <Server/HTTP/HTTPResponseHelpers.h>
#include <Server/HTTPResponseHeaderWriter.h>

#include <Common/EmbeddedResource.h>
#include <Common/re2.h>
#include <Common/Hex.h>
#include <Common/StringUtils.h>
#include <Core/ServerSettings.h>
#include <IO/HTTPCommon.h>
#include <IO/Operators.h>
#include <Interpreters/Context.h>
#include <Server/HTTP/WriteBufferFromHTTPServerResponse.h>
#include <ClickStackResources.generated.h>
#include <SQLConsoleResources.generated.h>
#include <WebUIResources.generated.h>

#include <Poco/Net/HTTPServerResponse.h>
#include <Poco/URI.h>
#include <Poco/Util/LayeredConfiguration.h>

#include <algorithm>
#include <stdexcept>


namespace DB
{

String relativeServerRootURL(const HTTPServerRequest & request)
{
    std::string_view path = request.getURI();
    path = path.substr(0, path.find_first_of("?#"));

    /// An absolute-form request target (`GET http://host/docs HTTP/1.1`): skip the scheme and the authority.
    if (!path.starts_with('/'))
    {
        size_t authority = path.find("://");
        size_t path_start = authority == std::string_view::npos ? std::string_view::npos : path.find('/', authority + 3);
        path = path_start == std::string_view::npos ? std::string_view("/") : path.substr(path_start);
    }

    /// Every `/` after the first one is a directory level of the page to climb out of.
    size_t depth = std::count(path.begin(), path.end(), '/');
    if (depth <= 1)
        return "./";

    String url;
    for (size_t i = 1; i < depth; ++i)
        url += "../";
    return url;
}

/// Decodes a parameter name of a query string as `URLSearchParams` in the browser does: `+` is a space,
/// a valid `%XX` escape is the byte it encodes, and an invalid escape is kept as is.
static String decodeQueryParameterName(std::string_view name)
{
    String result;
    result.reserve(name.size());
    for (size_t i = 0; i < name.size(); ++i)
    {
        if (name[i] == '+')
        {
            result += ' ';
        }
        else if (name[i] == '%' && i + 2 < name.size() && isHexDigit(name[i + 1]) && isHexDigit(name[i + 2]))
        {
            result += static_cast<char>(unhex2(&name[i + 1]));
            i += 2;
        }
        else
        {
            result += name[i];
        }
    }
    return result;
}

String routingQueryOfRequest(const HTTPServerRequest & request, std::span<const std::string_view> page_parameters)
{
    std::string_view query = request.getURI();
    size_t query_start = query.find('?');
    if (query_start == std::string_view::npos)
        return {};
    query = query.substr(query_start + 1);
    query = query.substr(0, query.find('#'));

    String result;
    while (!query.empty())
    {
        size_t end = query.find('&');
        std::string_view parameter = query.substr(0, end);
        query = end == std::string_view::npos ? std::string_view() : query.substr(end + 1);

        /// The credentials are never routing information, and neither is `query`, which the HTTP interface executes,
        /// nor the parameters that hold the state of the page itself (`page_parameters`, such as the selected server
        /// or the map position in `/binary`): copying them into the asset requests would put them into access logs,
        /// proxy logs and cache keys. The name is compared decoded, as the page and the HTTP interface see it, so that
        /// an encoded `%70assword` is dropped as well, while the retained parameters keep their original bytes.
        String name = decodeQueryParameterName(parameter.substr(0, parameter.find('=')));
        if (parameter.empty() || name == "user" || name == "password" || name == "query"
            || std::find(page_parameters.begin(), page_parameters.end(), name) != page_parameters.end())
            continue;

        result += result.empty() ? '?' : '&';
        /// The result is inserted into an HTML attribute and into an `RE2` rewrite string, so every character
        /// that could end the attribute or start an escape is percent-encoded. Existing escapes are kept as is.
        for (char c : parameter)
        {
            if (isAlphaNumericASCII(c) || std::string_view("-._~%+=:@/?!,*;").contains(c))
            {
                result += c;
            }
            else
            {
                static constexpr char hex[] = "0123456789ABCDEF";
                result += '%';
                result += hex[static_cast<unsigned char>(c) >> 4];
                result += hex[static_cast<unsigned char>(c) & 0xF];
            }
        }
    }
    return result;
}

String serverAssetURL(const HTTPServerRequest & request, std::string_view name, std::span<const std::string_view> page_parameters)
{
    return relativeServerRootURL(request) + "js/" + String(name) + routingQueryOfRequest(request, page_parameters);
}

/// Replace a link to an external JavaScript or CSS file on a CDN with the embedded copy served under `/js/`
/// (`local_url`, made by `serverAssetURL`).
/// This allows to open the HTML without running a server (then the CDN links in the source are used)
/// and to host it on the server without loading third-party code into the ClickHouse HTTP origin.
/// The CDN links carry subresource integrity hashes of the CDN files, but the embedded copies may differ
/// from them (e.g. they have license banners prepended), so the pattern matches the URL up to its closing
/// quote together with the `integrity` attribute that follows it, and both are replaced.
static void replaceExternalAsset(std::string & html, const re2::RE2 & pattern, const String & local_url)
{
    RE2::Replace(&html, pattern, local_url + '"');
}

/// The headers and the status of a response with a page or a file of the Web UI.
static void prepareResponse(HTTPServerRequest & request, HTTPServerResponse & response,
                            const std::unordered_map<String, String> & http_response_headers_override)
{
    applyHTTPResponseHeaders(response, http_response_headers_override);
    if (response.getContentType().empty())
        response.setContentType("text/html; charset=UTF-8");
    if (request.getVersion() == HTTPServerRequest::HTTP_1_1)
        response.setChunkedTransferEncoding(true);

    setResponseDefaultHeaders(response);
    response.setStatusAndReason(Poco::Net::HTTPResponse::HTTP_OK);
}

static void sendBody(HTTPServerRequest & request, HTTPServerResponse & response, std::string_view body)
{
    auto buf = responseWriteBuffer(request, response);
    buf.get()->write(body.data(), body.size());
    buf.get()->finalize();
}

static void handle(HTTPServerRequest & request, HTTPServerResponse & response, std::string_view html,
                   const std::unordered_map<String, String> & http_response_headers_override = {})
{
    prepareResponse(request, response, http_response_headers_override);
    sendBody(request, response, html);
}

/// Sends a file that is embedded into the binary compressed with zstd.
///
/// When the client accepts zstd, the server compresses a response with it (see `chooseHTTPCompressionMethod`),
/// so the compressed file is sent as is: it is smaller than what the compression on the fly gives, and it costs nothing.
/// Otherwise, the file is decompressed, and `responseWriteBuffer` compresses it with a method that the client accepts, if any.
static void handle(HTTPServerRequest & request, HTTPServerResponse & response, const EmbeddedResource & resource,
                   const std::unordered_map<String, String> & http_response_headers_override = {})
{
    prepareResponse(request, response, http_response_headers_override);

    /// A `Content-Encoding` configured for the handler means that the body is sent as it is, without a compression.
    if (response.has("Content-Encoding")
        || chooseHTTPCompressionMethod(request.get("Accept-Encoding", "")) != CompressionMethod::Zstd)
    {
        sendBody(request, response, resource.decompress());
        return;
    }

    response.set("Content-Encoding", toContentEncodingName(CompressionMethod::Zstd));
    /// The encoding is chosen by the `Accept-Encoding` header of the request, and a cache has to know it.
    addVaryField(response, "Accept-Encoding");
    /// `responseWriteBuffer` does not compress a response that has `Content-Encoding` already.
    sendBody(request, response, resource.compressed());
}

/// A page or a script of the Web UI by the path of its file relative to `programs/server`.
/// The lookup is done at compile time, so a missing file is a compilation error.
static consteval const EmbeddedResource & webUIResource(std::string_view path)
{
    for (const auto & resource : WebUI::embedded_resources)
        if (resource.path == path)
            return resource;

    throw std::logic_error("There is no such file among the embedded resources of the Web UI");
}

static void handleEmbeddedResource(
    HTTPServerRequest & request,
    HTTPServerResponse & response,
    const EmbeddedResource & resource,
    const std::unordered_map<String, String> & http_response_headers_override)
{
    response.setContentType(std::string(resource.mime_type));
    handle(request, response, resource, http_response_headers_override);
}

void PlayWebUIRequestHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    handle(request, response, webUIResource("play.html"), http_response_headers_override);
}

void DashboardWebUIRequestHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    std::string html = webUIResource("dashboard.html").decompress();

    /// Note: we can embed the JavaScript file inline to the HTML,
    /// but we don't do it to keep the "view-source" perfectly readable.

    static const re2::RE2 uplot_url = R"(https://[^\s"'`]+u[Pp]lot[^\s"'`]*\.js"(?:\s+integrity="[^"]*")?)";
    replaceExternalAsset(html, uplot_url, serverAssetURL(request, "uplot.js"));

    static const re2::RE2 lz_string_url = R"(https://[^\s"'`]+lz-string[^\s"'`]*\.js"(?:\s+integrity="[^"]*")?)";
    replaceExternalAsset(html, lz_string_url, serverAssetURL(request, "lz-string.js"));

    handle(request, response, html, http_response_headers_override);
}

void BinaryWebUIRequestHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    std::string html = webUIResource("binary.html").decompress();

    /// The page parameters of `binary.html` besides the credentials and `query` (its `PAGE_URL_PARAMETERS`).
    static constexpr std::string_view binary_page_parameters[] = {"host", "x", "y", "zoom", "px", "py"};

    static const re2::RE2 leaflet_js_url = R"(https://[^\s"'`]+leaflet[^\s"'`]*\.js"(?:\s+integrity="[^"]*")?)";
    replaceExternalAsset(html, leaflet_js_url, serverAssetURL(request, "leaflet.js", binary_page_parameters));

    static const re2::RE2 leaflet_css_url = R"(https://[^\s"'`]+leaflet[^\s"'`]*\.css"(?:\s+integrity="[^"]*")?)";
    replaceExternalAsset(html, leaflet_css_url, serverAssetURL(request, "leaflet.css", binary_page_parameters));

    handle(request, response, html, http_response_headers_override);
}

void MergesWebUIRequestHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    handle(request, response, webUIResource("merges.html"), http_response_headers_override);
}

void JavaScriptWebUIRequestHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    /// The handler is attached to the paths that start with `/js/`,
    /// and the files are named by their paths relative to `programs/server`, such as `js/uplot.js`.
    /// The page links carry the routing parameters of a reverse proxy (`serverAssetURL`), which are not part of the path.
    std::string_view path = request.getURI();
    path = path.substr(0, path.find_first_of("?#"));
    if (path.starts_with("/js/"))
    {
        if (const auto * resource = findEmbeddedResource(WebUI::embedded_resources, path.substr(1)))
        {
            auto headers = http_response_headers_override;
            headers["Content-Type"] = resource->mime_type;
            handle(request, response, *resource, headers);
            return;
        }
    }

    response.setStatusAndReason(Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
    *response.send() << "Not found.\n";
}

void JemallocWebUIRequestHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    std::string html = webUIResource("jemalloc.html").decompress();

    /// The page parameters of `jemalloc.html` besides the credentials and `query` (its `PAGE_URL_PARAMETERS`).
    static constexpr std::string_view jemalloc_page_parameters[] = {"x", "y", "s"};

    static const re2::RE2 uplot_js_url = R"(https://[^\s"'`]+u[Pp]lot[^\s"'`]*\.js"(?:\s+integrity="[^"]*")?)";
    replaceExternalAsset(html, uplot_js_url, serverAssetURL(request, "uplot.js", jemalloc_page_parameters));

    static const re2::RE2 uplot_css_url = R"(https://[^\s"'`]+u[Pp]lot[^\s"'`]*\.css"(?:\s+integrity="[^"]*")?)";
    replaceExternalAsset(html, uplot_css_url, serverAssetURL(request, "uplot.min.css", jemalloc_page_parameters));

    handle(request, response, html, http_response_headers_override);
}

void SchemaWebUIRequestHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    handle(request, response, webUIResource("schema.html"), http_response_headers_override);
}

void ProcessorsProfileWebUIRequestHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    handle(request, response, webUIResource("processors_profile.html"), http_response_headers_override);
}

void DocsWebUIRequestHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    std::string html = webUIResource("docs.html").decompress();

    /// The page parameters of `docs.html` besides the credentials and `query` (its `PAGE_URL_PARAMETERS`).
    static constexpr std::string_view docs_page_parameters[] = {"theme"};

    /// Replace links to external JavaScript/CSS files (the Marked Markdown renderer and the
    /// KaTeX math renderer) with embedded files served from the same origin.
    /// This keeps the page self-contained and, more importantly, avoids executing third-party
    /// network code in the ClickHouse HTTP origin, which handles user credentials.
    /// The original CDN links are kept in the source so the page also works when opened as a
    /// local file (file://) against a remote server, mirroring the `dashboard.html` handling.

    static const re2::RE2 marked_url = R"(https://[^\s"'`]+marked[^\s"'`]*\.js"(?:\s+integrity="[^"]*")?)";
    replaceExternalAsset(html, marked_url, serverAssetURL(request, "marked.min.js", docs_page_parameters));

    static const re2::RE2 katex_js_url = R"(https://[^\s"'`]+katex[^\s"'`]*\.js"(?:\s+integrity="[^"]*")?)";
    replaceExternalAsset(html, katex_js_url, serverAssetURL(request, "katex.min.js", docs_page_parameters));

    static const re2::RE2 katex_css_url = R"(https://[^\s"'`]+katex[^\s"'`]*\.css"(?:\s+integrity="[^"]*")?)";
    replaceExternalAsset(html, katex_css_url, serverAssetURL(request, "katex.min.css", docs_page_parameters));

    handle(request, response, html, http_response_headers_override);
}

std::optional<std::string> ClickStackUIRequestHandler::getResourcePath(const std::string & uri) const
{
    std::string_view path = uri;
    if (path.starts_with("/clickstack"))
        path.remove_prefix(11); // length of "/clickstack"

    if (!path.empty() && path[0] == '/')
        path.remove_prefix(1);

    // Remove query parameters and fragments
    path = stripQueryAndFragment(path);

    // Remove trailing slash
    if (!path.empty() && path.back() == '/')
        path.remove_suffix(1);

    /// `Poco::URI::decode` throws `Poco::URISyntaxException` on malformed
    /// percent-encoding (e.g. lone `%`, `%X`, `%ZZ`). Without this catch the
    /// exception would unwind into the server error handler and produce a 500
    /// for any client that sends a malformed URI; returning std::nullopt lets
    /// the request handler answer with a deterministic 400.
    std::string decoded;
    try
    {
        Poco::URI::decode(path, decoded);
    }
    catch (const Poco::URISyntaxException &)
    {
        return std::nullopt;
    }

    // Handle clean URLs - map page routes to .html files
    // If path is empty or just "/", serve index.html
    if (decoded.empty())
        return std::string("index.html");

    if (decoded.contains('.'))
        return decoded;

    // assuming a path with no "." is an html page
    return decoded + ".html";
}

namespace
{

/// Resolve a page request against Next.js-style dynamic routes.
/// Example: /trace/abc -> /trace/[traceId].html
const EmbeddedResource * resolveDynamicRoute(const std::string & resource_path)
{
    static constexpr std::string_view html_suffix = ".html";
    static constexpr std::string_view dynamic_tail_suffix = "].html";

    if (!std::string_view{resource_path}.ends_with(html_suffix))
        return nullptr;

    size_t last_slash = resource_path.rfind('/');
    std::string_view prefix = last_slash == std::string::npos
        ? std::string_view{}
        : std::string_view{resource_path}.substr(0, last_slash + 1);

    for (const auto & candidate : ClickStack::embedded_resources)
    {
        std::string_view candidate_path{candidate.path};
        if (!candidate_path.starts_with(prefix))
            continue;

        std::string_view tail = candidate_path.substr(prefix.size());
        if (tail.empty() || tail.front() != '[')
            continue;
        if (!tail.ends_with(dynamic_tail_suffix))
            continue;
        if (tail.contains('/'))
            continue;

        return &candidate;
    }

    return nullptr;
}

}

void ClickStackUIRequestHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    auto resource_path_opt = getResourcePath(request.getURI());
    if (!resource_path_opt)
    {
        response.setStatusAndReason(Poco::Net::HTTPResponse::HTTP_BAD_REQUEST);
        *response.send() << "Malformed URL.\n";
        return;
    }
    const std::string & resource_path = *resource_path_opt;

    const auto * resource = findEmbeddedResource(ClickStack::embedded_resources, resource_path);

    /// If the literal lookup missed and the request is for a page, try to
    /// resolve it against a Next.js dynamic-route export (`foo/[id].html`).
    /// This is what makes URLs like `/clickstack/trace/<trace-id>` serve the
    /// `trace/[traceId].html` redirect page instead of 404ing.
    if (!resource)
        resource = resolveDynamicRoute(resource_path);

    // Check if resource was found
    if (!resource)
    {
        response.setStatusAndReason(Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
        *response.send() << "Not found.\n";
        return;
    }

    handleEmbeddedResource(request, response, *resource, http_response_headers_override);
}

std::string SQLConsoleUIRequestHandler::getResourcePath(const std::string & uri) const
{
    constexpr std::string_view sql_console_path = "/ui";
    std::string_view path = uri;
    if (path.starts_with(sql_console_path))
        path.remove_prefix(sql_console_path.size());

    if (!path.empty() && path[0] == '/')
        path.remove_prefix(1);

    path = stripQueryAndFragment(path);

    if (!path.empty() && path.back() == '/')
        path.remove_suffix(1);

    if (path.empty())
        return "index.html";

    return std::string(path);
}

namespace
{

/// Missing hashed/root assets must 404; other unmatched paths are SPA routes (quoted identifiers may contain '.').
bool isSQLConsoleStaticAsset(std::string_view resource_path)
{
    if (resource_path.starts_with("assets/") || resource_path.starts_with("monacoeditorwork/"))
        return true;

    return resource_path == "env.js" || resource_path == "index.html";
}

}

void SQLConsoleUIRequestHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    std::string resource_path = getResourcePath(request.getURI());

    if (const auto * resource = findEmbeddedResource(SQLConsole::embedded_resources, resource_path))
    {
        handleEmbeddedResource(request, response, *resource, http_response_headers_override);
        return;
    }

    if (!isSQLConsoleStaticAsset(resource_path))
    {
        if (const auto * resource = findEmbeddedResource(SQLConsole::embedded_resources, "index.html"))
        {
            handleEmbeddedResource(request, response, *resource, http_response_headers_override);
            return;
        }
    }

    response.setStatusAndReason(Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
    *response.send() << "Not found.\n";
}

}
