#include <Frontend.h>

#if USE_SILK

#include <Relay.h>

#include <StatusPage.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>

#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>

#include <base/scope_guard.h>

#include <silk/fibers/fiber.h>

#include <Server/HTTPQueryConstructor.h>

#include <Poco/Ascii.h>
#include <Poco/Net/HTTPBasicCredentials.h>
#include <Poco/Net/MessageHeader.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/String.h>
#include <Poco/URI.h>

#include <fmt/format.h>

#include <algorithm>
#include <optional>


namespace DB::Proxy
{

namespace
{

void sendResponse(FiberSocket & client, int code, const String & reason, const String & content_type, const String & body)
{
    const String data = fmt::format(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        code, reason, content_type, body.size(), body);
    try
    {
        client.sendAll(data.data(), data.size());
    }
    catch (...)  // NOLINT(bugprone-empty-catch)
    {
        /// The client may have disconnected before reading the response; that is Ok.
    }
}

/// Returns the received bytes with the `Connection` headers of the request head `[0, head_end)` removed
/// and `Connection: close` added after the request line. @p extra_headers (complete lines, each ending with CRLF)
/// are added after all the headers of the client, just before the empty line that ends the head. The bytes after
/// the head (the body) are kept as is. The head has been read by `readStrictLine`, so every line of it, including
/// the final empty one, ends with CRLF.
String forceConnectionClose(const String & received, size_t head_end, const String & extra_headers)
{
    const size_t request_line_end = received.find('\n');
    chassert(request_line_end != String::npos && request_line_end + 3 <= head_end);
    chassert(std::string_view(received).substr(head_end - 2, 2) == "\r\n");

    String result = received.substr(0, request_line_end + 1);
    result += "Connection: close\r\n";
    /// The headers are the lines between the request line and the final empty line.
    const size_t headers_end = head_end - 2;
    size_t line_begin = request_line_end + 1;
    while (line_begin < headers_end)
    {
        const size_t line_end = received.find('\n', line_begin);
        chassert(line_end != String::npos && line_end < headers_end);
        const std::string_view line(received.data() + line_begin, line_end + 1 - line_begin);
        const size_t colon = line.find(':');
        const bool is_connection = colon != std::string_view::npos
            && Poco::icompare(Poco::trim(String(line.substr(0, colon))), "connection") == 0;
        if (!is_connection)
            result.append(line);
        line_begin = line_end + 1;
    }
    result += extra_headers;
    result += "\r\n";
    result.append(received, head_end, String::npos);
    return result;
}

String stripPort(const String & host)
{
    /// Strip ":port" but keep bracketed IPv6 literals intact.
    if (!host.empty() && host.front() == '[')
    {
        const size_t bracket = host.find(']');
        return bracket == String::npos ? host : host.substr(0, bracket + 1);
    }
    const size_t colon = host.rfind(':');
    return colon == String::npos ? host : host.substr(0, colon);
}

/// Reads one line of the request head or of the chunked framing. The server does not read these as lines:
/// it splits the request line at any ASCII whitespace, ends a header value at a lone CR, and reads a chunk header
/// up to the next CR. So a line that is not terminated by exactly CRLF, or has a CR or a NUL inside, could mean
/// one request to the proxy and another one to the backend, and is reported as @p malformed instead of being interpreted.
/// Returns false on end of stream.
bool readStrictLine(RecordingReader & reader, String & line, size_t max_length, bool & malformed)
{
    malformed = false;
    if (!reader.readLine(line, max_length))
        return false;
    const String & received = reader.received();
    const size_t position = reader.position();
    malformed = position < 2 || received[position - 1] != '\n' || received[position - 2] != '\r'
        || line.find_first_of(std::string_view("\r\0", 2)) != String::npos;
    return true;
}

bool hasWhitespace(std::string_view text)
{
    return std::any_of(text.begin(), text.end(), [](char c) { return Poco::Ascii::isSpace(c); });
}

/// Splits the request line into `method SP request-target SP HTTP-version`. `HTTPServerRequest::readRequest`
/// separates the three by any run of ASCII whitespace and ignores what follows the version, so anything but
/// exactly two single spaces is rejected: otherwise the proxy and the backend could see different targets.
bool parseRequestLine(const String & request_line, String & method, String & target)
{
    const size_t method_end = request_line.find(' ');
    if (method_end == String::npos)
        return false;
    const size_t target_end = request_line.find(' ', method_end + 1);
    if (target_end == String::npos)
        return false;

    method = request_line.substr(0, method_end);
    target = request_line.substr(method_end + 1, target_end - method_end - 1);
    const std::string_view version = std::string_view(request_line).substr(target_end + 1);

    return !method.empty() && !target.empty() && !hasWhitespace(method) && !hasWhitespace(target)
        && (version == "HTTP/1.0" || version == "HTTP/1.1");
}

/// The framing of an HTTP request body, from the request headers.
struct HTTPBodyFraming
{
    std::optional<UInt64> content_length;
    bool chunked = false;
    bool encoded = false;               /// A `Content-Encoding` other than `identity`: the body cannot be read as text.
    bool expect_continue = false;       /// The client waits for `100 Continue` before sending the body.
};

/// Appends the next @p length bytes of the body to @p query as they arrive, and classifies the text so far
/// each time it has grown to twice the size classified before (so the total work is linear), and once all
/// @p length bytes are read. Stops as soon as the type is known: a slowly streamed `INSERT` is routed after
/// its first bytes, not after the whole inspected window. @p ends_body is whether these bytes end the body.
/// Returns `std::nullopt` if the stream ends before, and an empty string if the type is still not known.
std::optional<String> readAndClassify(RecordingReader & reader, String & query, size_t length, bool ends_body, size_t & classified_size)
{
    size_t done = 0;
    while (done < length)
    {
        if (reader.buffered() == 0 && !reader.ensure(1))
            return std::nullopt;
        const size_t portion = std::min(reader.buffered(), length - done);
        query += reader.readFixed(portion);
        done += portion;

        const bool is_prefix = done < length || !ends_body;
        if (done == length || query.size() >= 2 * classified_size)
        {
            classified_size = query.size();
            String query_type = classifyQuery(query, is_prefix);
            if (!query_type.empty() || done == length)
                return query_type;
        }
    }
    return classifyQuery(query, !ends_body);
}

/// Without a `query` parameter, the body of the request is the query. Reads the beginning of the body
/// (the bytes stay in the reader's buffer and are forwarded to the backend unchanged) after @p query,
/// the text from the URL, until the query type is established, the body ends, or 64 KiB of it are read.
/// Returns an empty string if the type is not known: the body is compressed, its framing is not known,
/// or the inspected beginning is not enough.
String classifyQueryWithBody(FiberSocket & client, RecordingReader & reader, const HTTPBodyFraming & framing, String query)
{
    /// Enough for the leading keyword after a reasonable amount of whitespace and comments.
    constexpr size_t max_prefix_bytes = 64 * 1024;
    /// Each chunk is classified with the ones before it, so their number bounds the work.
    constexpr size_t max_chunks = 256;

    if (framing.encoded || (!framing.chunked && !framing.content_length))
        return "";

    if (framing.expect_continue)
    {
        /// Without this, the client does not send the body until the backend answers, which it cannot do
        /// before the proxy chooses it. The backend answers `100 Continue` once more: a client must accept
        /// any number of interim responses.
        static constexpr std::string_view response = "HTTP/1.1 100 Continue\r\n\r\n";
        client.sendAll(response.data(), response.size());
    }

    size_t classified_size = query.size();

    if (!framing.chunked)
    {
        const UInt64 size = *framing.content_length;
        const size_t length = std::min<UInt64>(size, max_prefix_bytes);
        return readAndClassify(reader, query, length, /*ends_body=*/ length == size, classified_size).value_or("");
    }

    /// The chunks are read as long as the beginning of the query is not enough, for example, to see past
    /// a comment opener split between chunks: chunk-size [ ";" chunk-ext ] CRLF chunk-data CRLF.
    size_t body_bytes = 0;
    for (size_t chunk = 0; chunk < max_chunks; ++chunk)
    {
        /// As in `HTTPChunkedReadBuffer::readChunkHeader`: the size is the leading hexadecimal digits of the line,
        /// and the rest of the line (a chunk extension) is ignored.
        String chunk_header;
        bool malformed = false;
        if (!readStrictLine(reader, chunk_header, 1024, malformed) || malformed)
            return "";
        size_t digits = 0;
        while (digits < chunk_header.size() && isHexDigit(chunk_header[digits]))
            ++digits;
        if (digits == 0 || digits > 15)
            return "";
        const UInt64 size = std::stoull(chunk_header.substr(0, digits), nullptr, 16);
        if (size == 0)
            return classifyQuery(query, /*is_prefix=*/ false);     /// The last chunk: the whole body is read.

        const size_t length = std::min<UInt64>(size, max_prefix_bytes - body_bytes);
        const std::optional<String> query_type = readAndClassify(reader, query, length, /*ends_body=*/ false, classified_size);
        if (!query_type)
            return "";
        body_bytes += length;
        if (!query_type->empty() || length < size)
            return *query_type;

        String chunk_end;
        if (!readStrictLine(reader, chunk_end, 1024, malformed) || malformed || !chunk_end.empty())
            return "";
    }
    return "";
}

const StaticPageConfig * findStaticPage(const HTTPConfig & http, const String & path)
{
    for (const auto & page : http.static_pages)
        if (page.path == path)
            return &page;
    return nullptr;
}

void serveStaticPage(FiberSocket & client, const StaticPageConfig & page)
{
    if (!page.content.empty())
    {
        sendResponse(client, 200, "OK", page.content_type, page.content);
        return;
    }

    String body;
    bool have_body = false;
    {
        /// Reading a file from disk blocks; step out of the cooperative scheduler while doing it.
        silk::FiberScheduler::ThreadModeScope thread_mode;
        try
        {
            ReadBufferFromFile file(page.file);
            readStringUntilEOF(body, file);
            have_body = true;
        }
        catch (...)  // NOLINT(bugprone-empty-catch)
        {
            /// A missing or unreadable file is Ok: it is reported as 404 below.
        }
    }

    if (have_body)
        sendResponse(client, 200, "OK", page.content_type, body);
    else
        sendResponse(client, 404, "Not Found", "text/plain; charset=UTF-8", "Not found\n");
}

}

void handleHTTP(FiberSocket & client, const FrontendContext & ctx)
{
    client.setTimeouts(ctx.config.handshake_timeout_ms, ctx.config.send_timeout_ms);

    RecordingReader reader(client);

    auto bad_request = [&](const String & message)
    {
        sendResponse(client, 400, "Bad Request", "text/plain; charset=UTF-8", message + "\n");
    };

    String request_line;
    bool malformed = false;
    if (!readStrictLine(reader, request_line, 64 * 1024, malformed) || request_line.empty())
        return;

    String method;
    String target;
    if (malformed || !parseRequestLine(request_line, method, target))
    {
        bad_request("Bad request: the request line must be `method SP request-target SP HTTP-version CRLF`");
        return;
    }

    RouteAttributes attributes;
    attributes.protocol = ListenerProtocol::HTTP;
    attributes.peer_address = client.peerAddress().host().toString();

    /// The server resolves a repeated query parameter or header to its *first* occurrence
    /// (`Poco::Net::NameValueCollection::get`), so the proxy has to route by the first occurrence too.
    /// Otherwise a client could send `?user=a&user=b`, make the proxy route by `b`,
    /// and have the backend authenticate and execute the query as `a`.
    auto assign_first = [](std::optional<String> & destination, const String & value)
    {
        if (!destination)
            destination = value;
    };

    std::optional<String> param_user;
    bool param_password = false;
    std::optional<String> param_database;
    std::optional<String> param_session_id;
    std::optional<String> param_query;
    std::optional<String> param_decompress_value;

    /// The server looks up `user`, `password`, `session_id`, `query` and `decompress` in an `HTMLForm`,
    /// whose `NameValueCollection` compares names case-insensitively, so `?Query=INSERT...&query=SELECT...`
    /// executes the `INSERT`. Match these names case-insensitively too, or a client could route by one value
    /// and have the backend act on another. `database` is different: it is a setting, and the server applies
    /// settings by their exact name, so it is matched exactly.
    auto is_param = [](const String & key, const char * name) { return Poco::icompare(key, name) == 0; };

    Poco::URI uri(target);
    for (const auto & [key, value] : uri.getQueryParameters())
    {
        if (is_param(key, "user"))
            assign_first(param_user, value);
        else if (is_param(key, "password"))
            param_password = true;
        else if (key == "database")
            param_database = value;     /// Unlike the above, a setting: the server applies them in order, so the last one wins.
        else if (is_param(key, "session_id"))
            assign_first(param_session_id, value);
        else if (is_param(key, "query"))
            assign_first(param_query, value);
        else if (is_param(key, "decompress"))
            param_decompress_value = value;
    }

    /// The server reads `decompress` as `HTMLForm::getParsedLast<bool>`: the last occurrence, parsed as a boolean,
    /// so that `decompress=false` and `decompress=1&decompress=0` leave the body a plain query.
    /// It rejects a value that is not a boolean, and so does the proxy.
    bool param_decompress = false;
    if (param_decompress_value)
    {
        try
        {
            param_decompress = parse<bool>(*param_decompress_value);
        }
        catch (...)
        {
            /// Ok: the only possible failure is a value that is not a boolean, and it is reported to the client.
            bad_request("Bad request: the value of the `decompress` parameter is not a boolean");
            return;
        }
    }

    /// Read the request headers.
    /// RecordingReader keeps every byte received so far to replay the request head to the backend,
    /// so the per-line limit alone does not bound memory: cap the total size of the request head,
    /// or a client could stream an unbounded number of headers before a backend is even chosen.
    constexpr size_t max_request_head_bytes = 1024 * 1024;
    std::optional<String> header_host;
    std::optional<String> header_user;
    std::optional<String> header_database;
    std::optional<String> header_authorization;
    bool seen_content_type = false;
    bool seen_transfer_encoding = false;
    bool multipart_form_data = false;
    HTTPBodyFraming body_framing;
    String header;
    while (true)
    {
        /// The request head is parsed as strictly as `readHeaders` of the server allows, and what the server
        /// would read differently is rejected. For example, it takes a line that begins with whitespace
        /// for a field without a name, so ` X-ClickHouse-User: alice` must not be routed as the user `alice`.
        if (!readStrictLine(reader, header, 64 * 1024, malformed))
            return;
        if (malformed)
        {
            bad_request("Bad request: a header line must end with CRLF and must not contain CR or NUL");
            return;
        }
        if (header.empty())
            break;

        if (reader.received().size() > max_request_head_bytes)
        {
            sendResponse(client, 431, "Request Header Fields Too Large", "text/plain; charset=UTF-8",
                "The request head exceeds " + std::to_string(max_request_head_bytes) + " bytes\n");
            return;
        }

        const size_t colon = header.find(':');
        if (colon == String::npos || colon == 0 || hasWhitespace(std::string_view(header).substr(0, colon)))
        {
            bad_request("Bad request: a header line must be `field-name: value`, without whitespace in or around the name");
            return;
        }
        const String name = Poco::toLower(header.substr(0, colon));
        /// The server decodes RFC 2047 encoded words in every header value (`readHeaders`), so that
        /// `X-ClickHouse-User: =?UTF-8?Q?alice?=` authenticates as `alice`, and the proxy has to route by the same value.
        /// Like the server, it skips the spaces and tabs before the raw value and the whitespace after it,
        /// and does not trim the decoded one: `=?UTF-8?Q?_alice_?=` is ` alice `.
        size_t value_begin = colon + 1;
        while (value_begin < header.size() && isWhitespaceASCIIOneLine(header[value_begin]))
            ++value_begin;
        const String value = Poco::Net::MessageHeader::decodeWord(Poco::trimRight(header.substr(value_begin)));

        if (name == "content-length")
        {
            /// The server takes the first `Content-Length` and parses it leniently (a sign, thousands separators).
            /// Only a plain number is accepted here, and repeated headers have to agree.
            UInt64 content_length = 0;
            if (value.empty() || value.size() > 18 || !std::all_of(value.begin(), value.end(), isNumericASCII)
                || !tryParse(content_length, value)
                || (body_framing.content_length && *body_framing.content_length != content_length))
            {
                bad_request("Bad request: invalid or conflicting `Content-Length`");
                return;
            }
            body_framing.content_length = content_length;
        }
        else if (name == "transfer-encoding")
        {
            /// The server reads a chunked body only if the first `Transfer-Encoding` header is exactly `chunked`
            /// (`HTTPMessage::getChunkedTransferEncoding`), and otherwise takes the bytes of the body as they are.
            /// Any other or repeated transfer coding is rejected, so that both sides frame the body the same way.
            if (seen_transfer_encoding || Poco::icompare(value, "chunked") != 0)
            {
                sendResponse(client, 501, "Not Implemented", "text/plain; charset=UTF-8",
                    "The only supported `Transfer-Encoding` is a single `chunked`\n");
                return;
            }
            seen_transfer_encoding = true;
            body_framing.chunked = true;
        }
        else if (name == "content-encoding")
            body_framing.encoded |= !value.empty() && Poco::icompare(value, "identity") != 0;
        else if (name == "expect")
            body_framing.expect_continue |= Poco::icompare(value, "100-continue") == 0;
        else if (name == "host")
            assign_first(header_host, Poco::toLower(stripPort(value)));   /// DNS hostnames are case-insensitive.
        else if (name == "content-type")
        {
            if (!seen_content_type)
                multipart_form_data = Poco::toLower(value).starts_with("multipart/form-data");
            seen_content_type = true;
        }
        else if (name == "x-clickhouse-user")
            assign_first(header_user, value);
        else if (name == "x-clickhouse-database")
            assign_first(header_database, value);
        else if (name == "authorization")
            assign_first(header_authorization, value);
    }
    /// The end of the request head in the received bytes (just after the empty line).
    const size_t request_head_end = reader.position();

    /// The user from the `Authorization` header, parsed as in `authenticateUserByHTTP`:
    /// `Poco::Net::HTTPRequest::getCredentials` splits the first header into a scheme and the rest
    /// at any whitespace, and the scheme is compared case-insensitively.
    std::optional<String> basic_auth_user;
    if (header_authorization && *header_authorization != "never")
    {
        const String & value = *header_authorization;
        const auto is_space = [](char c) { return Poco::Ascii::isSpace(c); };
        const auto scheme_end = std::find_if(value.begin(), value.end(), is_space);
        const auto info_begin = std::find_if_not(scheme_end, value.end(), is_space);
        if (Poco::icompare(String(value.begin(), scheme_end), "Basic") == 0)
        {
            try
            {
                basic_auth_user = Poco::Net::HTTPBasicCredentials(String(info_begin, value.end())).getUsername();
            }
            catch (...)  // NOLINT(bugprone-empty-catch)
            {
                /// A malformed Authorization header is Ok to ignore: the request is routed without a user.
            }
        }
    }

    /// The server ignores empty `X-ClickHouse-User` and `X-ClickHouse-Database` headers.
    if (header_user && header_user->empty())
        header_user.reset();
    if (header_database && header_database->empty())
        header_database.reset();

    /// The same precedence as in `authenticateUserByHTTP`: the `X-ClickHouse-User` header wins,
    /// then the query parameters, and the `Authorization` header is only used if neither
    /// a `user` nor a `password` parameter is present.
    attributes.host = header_host.value_or("");
    attributes.database = header_database.value_or(param_database.value_or(""));

    /// With the default `http_allow_database_as_path` and `http_allow_table_as_file`, the server takes
    /// the database from a URL path such as `/db/table.format`, as `HTTPHandler::processQuery` does
    /// (the legacy query endpoints `/` and `/query` are not parsed). A database in both the path and
    /// a parameter or header must be the same, or the server rejects the request, so the proxy rejects it
    /// too, instead of routing it (and running first-seen hooks) by a database the request will not use.
    /// As in `DynamicQueryHandler::allowMutatingIdempotentMethods`, a `PUT` without a `query` parameter is an upload
    /// to the table of the path, for which the server generates the query `INSERT INTO table FORMAT format`.
    const bool is_path_table_upload = method == "PUT" && !param_query && !multipart_form_data;
    HTTPPathInfo path_info;
    {
        const String raw_path = target.substr(0, target.find('?'));
        if (!raw_path.empty() && raw_path != "/" && raw_path != "/query")
        {
            try
            {
                path_info = parseHTTPPath(raw_path, /*allow_database=*/ true, /*allow_table=*/ true, /*allow_filters=*/ true,
                    /*allow_table_after_database=*/ is_path_table_upload);
            }
            catch (...)  // NOLINT(bugprone-empty-catch)
            {
                /// Not a `database/table` path: the server does not take a database from it either,
                /// and it is a path of another handler or the server rejects the request. Ok to ignore.
                /// The formats are registered in the proxy (see `ProxyApplication::main`), so a path
                /// with a format and a compression suffix, such as `/db/table.CSV.gz`, is parsed as by the server.
            }
        }
    }
    const String & path_database = path_info.database;
    String database_conflict;
    if (!path_database.empty())
    {
        if (!attributes.database.empty() && attributes.database != path_database)
            database_conflict = "Conflicting database specification: '" + path_database + "' in URL path vs '"
                + attributes.database + "' in `database` setting.\n";
        attributes.database = path_database;
    }
    attributes.session_id = param_session_id.value_or("");

    /// As in `DynamicQueryHandler::getQuery`, the query is the first `query` URL parameter, a line break,
    /// and then the request body (`ConcatReadBuffer`), so the parameter and the body are classified together.
    /// With `multipart/form-data`, the query is concatenated from all the `query` parameters of the URL
    /// and of the form, so it is not classified.
    /// Without `Content-Length` and chunked encoding, `HTTPServerRequest` takes everything up to the end of the stream
    /// as the body of a request whose method is not `GET`, `HEAD` or `DELETE`. Such a body cannot be inspected
    /// (the client may wait for the response before closing its side), so the query type is known only
    /// if the `query` parameter already establishes it.
    const bool body_until_end_of_stream = !body_framing.chunked && !body_framing.content_length
        && method != "GET" && method != "HEAD" && method != "DELETE";
    const bool has_body = body_framing.chunked || body_framing.content_length.value_or(0) > 0 || body_until_end_of_stream;
    if (ctx.router.needsQueryType(ListenerProtocol::HTTP) && !path_info.table.empty() && is_path_table_upload)
    {
        /// The body is the data of the generated `INSERT`, not a query. With filters or without a body, the server
        /// rejects the upload, and it also rejects an upload without a known format.
        if (path_info.path_filters.empty() && has_body)
            attributes.query_type = "insert";
    }
    else if (ctx.router.needsQueryType(ListenerProtocol::HTTP) && !path_info.table.empty() && (!param_query || param_query->empty()) && !has_body)
    {
        /// Without a query and a body, the server generates the query `SELECT * FROM table` for the table of the path.
        attributes.query_type = "select";
    }
    else if (ctx.router.needsQueryType(ListenerProtocol::HTTP) && !multipart_form_data && (param_query || has_body))
    {
        String query_head;
        if (param_query && !param_query->empty())
            query_head = *param_query + "\n";

        /// The URL alone may already establish the query type (for example, an `INSERT` whose data is
        /// in the body): then the body is not waited for, and is relayed as it arrives.
        if (!query_head.empty())
            attributes.query_type = classifyQuery(query_head, has_body);

        /// With `decompress=1` the body is in the compressed native format and cannot be inspected.
        if (attributes.query_type.empty() && has_body && !param_decompress)
            attributes.query_type = classifyQueryWithBody(client, reader, body_framing, query_head);
        else if (attributes.query_type.empty() && !has_body)
            attributes.query_type = classifyQuery(query_head, /*is_prefix=*/ false);
    }

    if (header_user)
        attributes.user = *header_user;
    else if (param_user)
        attributes.user = *param_user;
    else if (basic_auth_user && !param_password)
        attributes.user = *basic_auth_user;

    /// Endpoints the proxy serves itself, without a user or a backend.
    const String & path = uri.getPath();
    if (!ctx.config.http.ping_path.empty() && path == ctx.config.http.ping_path)
    {
        sendResponse(client, 200, "OK", "text/plain; charset=UTF-8", "Ok.\n");
        return;
    }
    if (!ctx.config.http.status_path.empty() && path == ctx.config.http.status_path)
    {
        sendResponse(client, 200, "OK", "application/json; charset=UTF-8", buildStatusJSON(ctx.router));
        return;
    }
    if (const StaticPageConfig * page = findStaticPage(ctx.config.http, path))
    {
        serveStaticPage(client, *page);
        return;
    }

    if (!database_conflict.empty())
    {
        sendResponse(client, 400, "Bad Request", "text/plain; charset=UTF-8", database_conflict);
        return;
    }

    RouteResult route = routeConnection(ctx, attributes);
    if (!route.backend)
    {
        sendResponse(client, 503, "Service Unavailable", "text/plain; charset=UTF-8",
            "No backend available: " + route.failure_reason + "\n");
        return;
    }

    Backend & backend = *route.backend;
    backend.onConnectionStart();
    SCOPE_EXIT({ backend.onConnectionEnd(); });

    FiberSocket backend_socket;
    try
    {
        backend_socket = connectToBackend(ctx, backend, backend.config().secure);
    }
    catch (...)
    {
        LOG_WARNING(ctx.log, "Cannot connect to backend {}: {}", backend.name(),
            getCurrentExceptionMessage(/*with_stacktrace=*/ false));
        sendResponse(client, 502, "Bad Gateway", "text/plain; charset=UTF-8", "Cannot connect to backend\n");
        return;
    }

    /// Forward the request head (and any buffered body). Optionally announce the client address.
    ///
    /// Only the first request on the client connection is routed: afterwards both sockets are relayed
    /// byte for byte. A later request on a keep-alive connection could carry another `Host`, user,
    /// database, `session_id` or query, and must not reach the backend chosen for the first one.
    /// So the client's `Connection` headers are replaced by `Connection: close`: the backend closes
    /// the connection after the response (and tells the client so), and the client opens a new
    /// connection, which is routed again, for its next request.
    ///
    /// The server joins all `X-Forwarded-For` headers in order, and with `auth_use_forwarded_address` authenticates
    /// the user by the last address (`ClientInfo::getLastForwardedFor`). So the address of the client is added after
    /// any `X-Forwarded-For` headers the client sent: otherwise the client could choose the address it is
    /// authenticated by.
    String extra_headers;
    if (ctx.config.http.add_x_forwarded_for && !attributes.peer_address.empty())
        extra_headers = "X-Forwarded-For: " + attributes.peer_address + "\r\n";
    const String initial = forceConnectionClose(reader.received(), request_head_end, extra_headers);

    LOG_DEBUG(ctx.log, "Routing HTTP {} {} (host='{}', user='{}', database='{}') to backend {}",
        method, path, attributes.host, attributes.user, attributes.database, backend.name());

    runRelay(client, backend_socket, &backend, initial, ctx.config.relay_buffer_size, ctx.config.send_timeout_ms);
    client.close();
    backend_socket.close();
}

}

#endif
