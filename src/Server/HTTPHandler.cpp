#include <Server/HTTPHandler.h>
#include <Server/ConnectionRegistry.h>
#include <Server/HTTPQueryConstructor.h>

#include <Access/AccessControl.h>
#include <Access/User.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Compression/chooseNetworkCompressionCodec.h>
#include <Core/ExternalTable.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <IO/CompressionMethod.h>
#include <IO/WriteBufferFromString.h>
#include <Poco/String.h>
#include <Poco/URI.h>
#include <Common/quoteString.h>
#include <Disks/StoragePolicy.h>
#include <IO/CascadeWriteBuffer.h>
#include <IO/ConcatReadBuffer.h>
#include <IO/MemoryReadWriteBuffer.h>
#include <IO/PeekableReadBuffer.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/copyData.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Access/Common/AccessFlags.h>
#include <Storages/IStorage.h>
#include <Interpreters/TableNameHints.h>
#include <Interpreters/TemporaryDataOnDisk.h>
#include <Parsers/Lexer.h>
#include <Parsers/ParserQuery.h>
#include <Parsers/QueryParameterVisitor.h>
#include <Parsers/parseQuery.h>
#include <Common/SQLDefinedHandlers/SQLDefinedHandler.h>
#include <Common/SQLDefinedHandlers/SQLDefinedHandlerFromAST.h>
#include <Interpreters/executeQuery.h>
#include <Interpreters/Session.h>
#include <Processors/Port.h>
#include <Server/HTTPHandlerFactory.h>
#include <Server/HTTPHandlerRequestFilter.h>
#include <Server/IServer.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/Logger.h>
#include <Common/logger_useful.h>
#include <Common/maskSensitiveQueryParameters.h>
#include <Common/SettingsChanges.h>
#include <Common/Stopwatch.h>
#include <Common/StringUtils.h>
#include <Common/scope_guard_safe.h>
#include <Common/setThreadName.h>
#include <Common/typeid_cast.h>
#include <Parsers/ASTSetQuery.h>
#include <Processors/Formats/Framing/FramingFormatFactory.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Formats/FormatFactory.h>

#include <base/EnumReflection.h>
#include <base/getFQDNOrHostName.h>
#include <base/isSharedPtrUnique.h>
#include <Server/HTTP/HTTPResponse.h>
#include <Server/HTTP/HTTPResponseHelpers.h>
#include <Server/HTTP/authenticateUserByHTTP.h>
#include <Server/HTTP/createTableForHTTPPathUpload.h>
#include <Server/HTTP/deferHTTP100Continue.h>
#include <Server/HTTP/sendExceptionToHTTPClient.h>
#include <Server/HTTP/setReadOnlyIfHTTPMethodIdempotent.h>
#include <Server/HTTP/AWSSignatureV4.h>
#include <Poco/DateTimeFormat.h>
#include <Poco/DateTimeFormatter.h>

#include <Poco/Net/HTTPMessage.h>
#include <Poco/Net/MessageHeader.h>
#include <Poco/Util/LayeredConfiguration.h>

#include <algorithm>
#include <atomic>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/algorithm/string/trim.hpp>
#include <format>
#include <memory>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <utility>


namespace DB
{
namespace Setting
{
    extern const SettingsBool add_http_cors_header;
    extern const SettingsBool allow_experimental_codecs_in_received_data;
    extern const SettingsBool cancel_http_readonly_queries_on_client_close;
    extern const SettingsBool enable_http_compression;
    extern const SettingsUInt64 http_headers_progress_interval_ms;
    extern const SettingsUInt64 http_max_request_param_data_size;
    extern const SettingsUInt64 http_max_multipart_form_data_size;
    extern const SettingsBool http_native_compression_disable_checksumming_on_decompress;
    extern const SettingsUInt64 http_response_buffer_size;
    extern const SettingsUInt64 interactive_delay;
    extern const SettingsBool http_wait_end_of_query;
    extern const SettingsBool http_write_exception_in_output_format;
    extern const SettingsInt64 http_zlib_compression_level;
    extern const SettingsUInt64 output_format_compression_level;
    extern const SettingsUInt64 input_format_max_block_wait_ms;
    extern const SettingsMaxThreads max_generic_compression_threads;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsUInt64 max_temporary_data_on_disk_size_for_query;
    extern const SettingsUInt64 max_temporary_data_on_disk_size_for_user;
    extern const SettingsString temporary_files_codec;
    extern const SettingsNonZeroUInt64 temporary_files_buffer_size;
    extern const SettingsUInt64 readonly;
    extern const SettingsBool run_query_in_background;
    extern const SettingsBool send_progress_in_http_headers;
    extern const SettingsSnappyMode snappy_mode;
    extern const SettingsBool throw_on_unsupported_query_inside_transaction;
    extern const SettingsInt64 zstd_window_log_max;

    extern const SettingsBool http_allow_database_as_path;
    extern const SettingsBool http_allow_table_as_file;
    extern const SettingsBool http_allow_filters_as_path;
    extern const SettingsBool http_allow_filters_as_unrecognized_url_parameters;
    extern const SettingsBool http_put_create_table_with_inferred_schema_if_not_exists;
    extern const SettingsBool http_x_clickhouse_format_overrides_output_format;
    extern const SettingsString compression;
    extern const SettingsString filter;
    extern const SettingsString format;
    extern const SettingsString input_format;
    extern const SettingsString output_format;
    extern const SettingsString default_format;
    extern const SettingsString database;
    extern const SettingsString implicit_table_at_top_level;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;

    extern const int NO_ELEMENTS_IN_CONFIG;

    extern const int INVALID_SESSION_TIMEOUT;
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int HTTP_LENGTH_REQUIRED;
    extern const int AUTHENTICATION_FAILED;
    extern const int SESSION_ID_EMPTY;
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_TABLE;
    extern const int NOT_IMPLEMENTED;
    extern const int FAULT_INJECTED;
    extern const int READONLY;
}

namespace FailPoints
{
    extern const char http_output_finalize_throw[];
    extern const char http_push_delayed_results_throw[];
}

namespace
{
/// Whether the request declares a body that the HTTP handler layer reads by itself, regardless of the query:
/// Poco's `HTMLForm` loads `application/x-www-form-urlencoded` payloads, and `multipart/form-data` is parsed as
/// "external data for query processing". Such a body must come with a length on a non-chunked request.
/// Match URL-encoded forms case-insensitively. Keep multipart framing aligned with the existing
/// case-sensitive multipart consumers until those are updated together.
bool requestDeclaresFormBody(const HTTPServerRequest & request)
{
    return isContentType(request, "application/x-www-form-urlencoded")
        || startsWith(request.getContentType(), "multipart/form-data");
}

/// Only table paths with a known format and no path filters can be used as upload destinations.
void validateHTTPPathUpload(const HTTPPathInfo & path_info)
{
    if (path_info.table.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "HTTP PUT table uploads require a table path with a known format, for example /database/table.CSV");

    if (path_info.format.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "HTTP PUT table uploads require a known format in the URL path, for example /database/table.CSV");

    if (!path_info.path_filters.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "HTTP PUT table uploads do not support filters in the URL path");
}

/// Reads the data staged in a temporary file and owns the file, which is removed when the buffer is destroyed.
class ReadBufferFromStagedTemporaryData : public ReadBuffer
{
public:
    explicit ReadBufferFromStagedTemporaryData(std::unique_ptr<TemporaryDataBuffer> staged_)
        : ReadBuffer(nullptr, 0)
        , staged(std::move(staged_))
        , in(staged->read())
    {
    }

private:
    bool nextImpl() override
    {
        in->position() = position();
        if (!in->next())
            return false;
        BufferBase::set(in->buffer().begin(), in->buffer().size(), in->offset());
        return true;
    }

    std::unique_ptr<TemporaryDataBuffer> staged;
    std::unique_ptr<ReadBuffer> in;
};

void addHTTPOptionHeadersFromConfig(HTTPServerResponse & response, const Context::ServerConnectionConfig & config)
{
    for (const auto & [name, value] : config.http_options_response_headers)
        if (!isHTTPFramingHeader(name))
            response.add(name, value);
}

/// Process options request. Useful for CORS.
void processOptionsRequest(HTTPServerResponse & response, const Context::ServerConnectionConfig & config)
{
    /// Add extra response headers (e.g. for CORS) when an `http_options_response` section is configured.
    addHTTPOptionHeadersFromConfig(response, config);

    /// Always answer an OPTIONS request, even when there is nothing to add from the config. Otherwise the
    /// connection is closed without any HTTP response and the client sees an empty reply. The default
    /// `clickhouse-server` config ships an `http_options_response` section, but `clickhouse-local` (which
    /// typically runs without a config) does not, so without this the web UI (`/play`) reports the
    /// connection as broken — its `OPTIONS` health-check fails — even though queries work.
    response.setKeepAlive(false);
    response.setStatusAndReason(HTTPResponse::HTTP_NO_CONTENT);
    response.send();
}

/// Passes the name of the external table of every file part to `reject`, before its data is read.
class RejectingPartHandler : public HTMLForm::PartHandler
{
public:
    explicit RejectingPartHandler(std::function<void(const String &)> reject_) : reject(std::move(reject_)) {}

    void handlePart(const Poco::Net::MessageHeader & header, ReadBuffer &) override
    {
        Poco::Net::NameValueCollection content;
        std::string label;
        Poco::Net::MessageHeader::splitParameters(header.get("Content-Disposition"), label, content);
        reject(content.get("name", "_data"));
    }

private:
    std::function<void(const String &)> reject;
};
}

static std::chrono::steady_clock::duration parseSessionTimeout(
    const Context::ServerConnectionConfig & config,
    const HTMLForm & params)
{
    unsigned session_timeout = config.default_session_timeout;

    if (params.has("session_timeout"))
    {
        unsigned max_session_timeout = config.max_session_timeout;
        std::string session_timeout_str = params.get("session_timeout");

        ReadBufferFromString buf(session_timeout_str);
        if (!tryReadIntText(session_timeout, buf) || !buf.eof())
            throw Exception(ErrorCodes::INVALID_SESSION_TIMEOUT, "Invalid session timeout: '{}'", session_timeout_str);

        if (session_timeout > max_session_timeout)
            throw Exception(ErrorCodes::INVALID_SESSION_TIMEOUT, "Session timeout '{}' is larger than max_session_timeout: {}. "
                "Maximum session timeout could be modified in configuration file.",
                session_timeout_str, max_session_timeout);
    }

    return std::chrono::seconds(session_timeout);
}

/// Returns true if `url` starts with `prefix` and either matches it exactly or is followed by a
/// segment boundary (`/`, `?`, or `#`). Plain `starts_with` would also accept `/api/v11/...` under
/// prefix `/api/v1`, which leaks unrelated endpoints into the dynamic-query factory and produces
/// nonsensical path parsing after the prefix is stripped.
static bool hasUrlPrefixWithSegmentBoundary(std::string_view url, std::string_view prefix)
{
    if (!url.starts_with(prefix))
        return false;
    if (url.size() == prefix.size())
        return true;
    /// A prefix that already ends in a boundary character (e.g. `/api/v1/`) is itself
    /// segment-aligned, so any non-empty continuation is a valid child path: `/api/v1/db/hits`
    /// must match prefix `/api/v1/` even though `url[prefix.size()]` is `d`.
    if (!prefix.empty() && (prefix.back() == '/' || prefix.back() == '?' || prefix.back() == '#'))
        return true;
    const char next = url[prefix.size()];
    return next == '/' || next == '?' || next == '#';
}

HTTPHandlerConnectionConfig::HTTPHandlerConnectionConfig(const Poco::Util::AbstractConfiguration & config, const std::string & config_prefix)
{
    if (config.has(config_prefix + ".handler.password"))
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "{}.handler.password will be ignored. Please remove it from config.", config_prefix);
    if (config.has(config_prefix + ".handler.user"))
        credentials.emplace(config.getString(config_prefix + ".handler.user", "default"));
}


HTTPHandler::HTTPHandler(IServer & server_, const HTTPHandlerConnectionConfig & connection_config_, const std::string & name, const HTTPResponseHeaderSetup & http_response_headers_override_, const std::string & url_prefix_, HTTPPathHintsPtr path_hints_)
    : log(getLogger(name))
    , server(server_)
    , default_settings(server.context()->getSettingsRef())
    , http_response_headers_override(http_response_headers_override_)
    , url_prefix(url_prefix_)
    , path_hints(std::move(path_hints_))
    , connection_config(connection_config_)
{
    server_display_name = server.context()->getServerConnectionConfig()->display_name;
}


/// We need d-tor to be present in this translation unit to make it play well with some
/// forward decls in the header. Other than that, the default d-tor would be OK.
HTTPHandler::~HTTPHandler() = default;


String HTTPHandler::getURIForLogging(const HTTPServerRequest & request) const
{
    return maskSensitiveQueryParametersInURI(request.getURI(), [this](const std::string & name) { return isQueryTextParameter(name); });
}

bool HTTPHandler::authenticateUser(HTTPServerRequest & request, HTMLForm & params, HTTPServerResponse & response)
{
    return authenticateUserByHTTP(
        request, params, response, *session, request_credentials, connection_config, server.context(), log, allowsAWSSignatureV4());
}


void HTTPHandler::processQuery(
    HTTPServerRequest & request,
    HTMLForm & params,
    HTTPServerResponse & response,
    Output & used_output,
    QueryScope & query_scope,
    const ProfileEvents::Event & write_event)
{
    using namespace Poco::Net;

    LOG_TRACE(log, "Request URI: {}", getURIForLogging(request));

    if (!authenticateUser(request, params, response))
        return; // '401 Unauthorized' response with 'Negotiate' has been sent at this point.

    /// The request is authenticated by AWS Signature Version 4, as S3 clients do.
    const bool is_aws_signature_v4 = allowsAWSSignatureV4() && isAWSSignatureV4Request(request);
    const String aws_payload_hash = is_aws_signature_v4 ? getAWSSignatureV4PayloadHash(request) : "";
    if (is_aws_signature_v4 && startsWith(request.getContentType(), "multipart/form-data"))
    {
        /// A multipart body is parsed into the query and the external tables, and the parser can stop before
        /// the end of the body, where its hash is verified.
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The multipart/form-data request body is not supported with AWS Signature Version 4 authentication");
    }
    if (is_aws_signature_v4 && request.has("Range") && !isAWSRangeFromBeginning(request.get("Range")))
    {
        /// The response is generated by a query on the fly, its size is not known in advance, and the result of
        /// the same query is not guaranteed to be the same byte by byte. A client downloading an object in parts
        /// would get an inconsistent result, so the range requests are rejected rather than ignored (an S3 client
        /// is not prepared to receive the whole object in response to a request for a part of it).
        /// A range from the beginning (as S3 clients request the whole object, e.g. `bytes=0-<size - 1>` with the size
        /// from `HeadObject`) is ignored, and the whole result is sent: the client gets the range it requested,
        /// followed by the rest of the object, if any. The status is 400, because the 5xx codes are retried by the
        /// clients, and 416 is interpreted by some of them as the end of the object.
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Range requests are not supported, except for a range from the beginning of the object (the whole object is sent). "
            "Configure the S3 client to download the object in one request");
    }

    /// S3 clients expect the modification time of an object (e.g. `aws s3 cp` requires it in `HeadObject`).
    /// The object is the result of the query, generated now.
    if (is_aws_signature_v4)
        response.set("Last-Modified", Poco::DateTimeFormatter::format(Poco::Timestamp(), Poco::DateTimeFormat::HTTP_FORMAT));

    const bool runs_with_sql_security = runsWithSQLSecurity();
    if (runs_with_sql_security && params.has("session_id"))
        rejectRequestInput("session_id");

    /// The user could specify session identifier and session timeout.
    /// It allows to modify settings, create temporary tables and reuse them in subsequent requests.

    String session_id;
    std::chrono::steady_clock::duration session_timeout;
    bool session_is_set = params.has("session_id");
    /// Close http session (if any) after processing the request
    bool close_session = false;
    if (params.getParsed<bool>("close_session", false) && server.config().getBool("enable_http_close_session", true))
        close_session = true;

    if (session_is_set)
    {
        session_id = params.get("session_id");
        if (session_id.empty())
            throw Exception(ErrorCodes::SESSION_ID_EMPTY, "Session id query parameter was provided, but it was empty");
        session_timeout = parseSessionTimeout(*server.context()->getServerConnectionConfig(), params);
        std::string session_check = params.get("session_check", "");
        session->makeSessionContext(session_id, session_timeout, session_check == "1");
    }
    else
    {
        session_id = "";
        /// We should create it even if we don't have a session_id
        session->makeSessionContext();
    }

    /// We need to have both releasing/closing a session here and below. The problem with having it only as a SCOPE_EXIT
    /// is that it will be invoked after finalizing the buffer in the end of processQuery, and that technically means that
    /// the client has received all the data, but the session is not released yet. And it can (and sometimes does) happen
    /// that we'll try to acquire the same session in another request before releasing the session here, and the session for
    /// the following request will be technically locked, while it shouldn't be.
    /// Also, SCOPE_EXIT is still needed to release a session in case of any exception. If the exception occurs at some point
    /// after releasing the session below, this whole call will be no-op (due to named_session being nullptr already inside a session).
    SCOPE_EXIT_SAFE({ releaseOrCloseSession(session_id, close_session); });

    bool has_external_data = startsWith(request.getContentType(), "multipart/form-data");

    const AccessControl & access_control = session->sessionContext()->getAccessControl();
    NameToNameMap query_parameters = session->sessionContext()->getQueryParametersCopy();
    customizeInheritedQueryParams(query_parameters);

    auto param_could_be_skipped = [&] (const String & name)
    {
        /// Empty parameter appears when URL like ?&a=b or a=b&&c=d. Just skip them for user's convenience.
        if (name.empty())
            return true;

        /// HTTP-specific parameters that are consumed by the handler itself and never propagated as settings.
        /// `database` and `default_format` are NOT here — they are now proper settings and flow through the
        /// settings pipeline (with `changeable_in_readonly` constraints in the default profile so they remain
        /// settable on read-only HTTP methods).
        /// `filter` is NOT here either: it is collected as a construction filter only after
        /// `customizeQueryParam` has had a chance to bind it (e.g. a `predefined_query_handler` with a
        /// `{filter:String}` query parameter); see the parameter loop below.
        static const NameSet reserved_param_names{"compress", "decompress", "user", "password", "quota_key", "query_id", "stacktrace", "role",
            "buffer_size", "wait_end_of_query", "session_id", "session_timeout", "session_check", "client_protocol_version", "close_session"};

        if (reserved_param_names.contains(name))
            return true;

        /// The parameters of a presigned URL and the operation name added by AWS SDKs. They are covered by the signature.
        if (is_aws_signature_v4 && isAWSSignatureV4QueryParameter(name))
            return true;

        if (has_external_data)
        {
            /// For external data we have unspecified parameters which literally are {'<temp_table_name>_format', '<temp_table_name>_types', '<temp_table_name>_structure'}.
            /// That parameters are not supposed to be used in the query as a settings. They have to be skipped.
            /// But we could not just skip all parameters with suffixes '_format', '_types', '_structure',
            /// because some of them are used in the query as a settings, like 'date_time_input_format',
            static const Names reserved_param_suffixes = {"_format", "_types", "_structure"};
            for (const String & suffix : reserved_param_suffixes)
            {
                if (endsWith(name, suffix))
                    return (!access_control.isSettingNameAllowed(name));
            }
        }

        return false;
    };

    auto is_known_setting = [&](const String & name) -> bool
    {
        /// A few names aren't declared as settings via `DECLARE(...)` but are still handled by
        /// `Context::setSetting` as "settings" — most importantly `profile`, which triggers
        /// profile loading rather than mapping to a stored value. Without this carve-out, those
        /// names would be deferred to the unrecognized-URL-params path and (if the
        /// `http_allow_filters_as_unrecognized_url_parameters` feature is on) misinterpreted as
        /// filter expressions.
        if (name == "profile")
            return true;
        return access_control.isSettingNameAllowed(name);
    };

    /// Collect filter URL parameters and unrecognized parameters (as filters when enabled).
    /// We need to consult the resolved settings to decide what to do with unrecognized params,
    /// so we apply settings in two phases: first the recognized ones, then optionally add filters
    /// from unrecognized ones.
    std::vector<String> url_filters_from_params;
    std::vector<std::pair<String, String>> deferred_unrecognized_params;

    /// Settings can be overridden in the query.
    SettingsChanges settings_changes;
    for (const auto & [key, value] : params)
    {
        if (param_could_be_skipped(key))
            continue;
        if (customizeQueryParam(query_parameters, key, value))
            continue;
        /// `filter` is a construction setting, but the HTTP interface allows multiple `?filter=`
        /// parameters combined with AND, so collect them here rather than letting the single-valued
        /// `is_known_setting` path apply only the last one. This runs after `customizeQueryParam`, so
        /// a configured handler that binds a `filter` query parameter (e.g. a `predefined_query_handler`
        /// with `{filter:String}`) still receives it.
        if (key == "filter")
        {
            url_filters_from_params.push_back("(" + value + ")");
            continue;
        }
        /// Recognized as a setting if it has a known setting name or starts with allowed prefixes.
        /// Otherwise, defer for possible filter treatment.
        if (is_known_setting(key))
            settings_changes.setSetting(key, value);
        else
            deferred_unrecognized_params.emplace_back(key, value);
    }

    /// `buffer_size` and `wait_end_of_query` are the old names of these settings; the setting itself wins.
    for (const auto & [param_name, setting_name] :
         {std::pair{"buffer_size", "http_response_buffer_size"}, std::pair{"wait_end_of_query", "http_wait_end_of_query"}})
    {
        if (auto it = params.findLast(param_name); it != params.end() && !params.has(setting_name))
            settings_changes.setSetting(setting_name, it->second);
    }

    /// The order of the parameters is not covered by the AWS signature (they are sorted in the canonical request), while
    /// the settings are applied sequentially, so their order matters: a `profile` overrides the settings before it, and
    /// a setting overrides its alias before it. Apply them in a canonical order: the `profile` first, then by name.
    /// The repeated parameters are rejected by `parseAWSSignatureV4Request`.
    if (is_aws_signature_v4)
    {
        std::ranges::sort(settings_changes, [](const SettingChange & lhs, const SettingChange & rhs)
        {
            return std::pair(lhs.name != "profile", std::string_view(lhs.name)) < std::pair(rhs.name != "profile", std::string_view(rhs.name));
        });
        std::ranges::sort(deferred_unrecognized_params);
    }

    /// The `X-ClickHouse-Database` header is an alias for the `database` setting. It overrides a
    /// matching URL parameter (preserving the historical precedence).
    if (auto header_value = request.get("X-ClickHouse-Database", ""); !header_value.empty())
        settings_changes.setSetting("database", header_value);

    /// The `X-ClickHouse-Format` header is applied below, once the settings from the URL and the user
    /// profile are in effect: which setting it aliases depends on
    /// `http_x_clickhouse_format_overrides_output_format`.
    const String format_header_value = request.get("X-ClickHouse-Format", "");

    if (runs_with_sql_security)
    {
        for (const auto & change : settings_changes)
            if (change.name != "default_format" && change.name != "output_format")
                rejectRequestInput(change.name);
        if (!url_filters_from_params.empty())
            rejectRequestInput("filter");
        if (!deferred_unrecognized_params.empty())
            rejectRequestInput(deferred_unrecognized_params.front().first);
        if (params.has("role"))
            rejectRequestInput("role");
        /// The query runs as the definer: these would choose its running query to replace and its quota key.
        for (const auto * name : {"query_id", "quota_key"})
            if (params.has(name))
                rejectRequestInput(name);
        for (const auto * name : {"X-ClickHouse-Query-Id", "X-ClickHouse-Quota"})
            if (request.has(name))
                rejectRequestInput(name);
    }

    ContextMutablePtr context;
    /// The query context of the authenticated user, when `context` is not.
    ContextPtr caller_context;
    {
        /// To decide whether to make a detached query context, we need the run_query_in_background setting's value.
        /// But the setting value may be altered by setting the profile via HTTP params.
        /// So, we construct settings_changes (including profile) and then we apply them to a temporary context,
        /// which was copied from the session context.
        /// And from that we derive the effective value of run_query_in_background.
        /// For HTTP handler, run_query_in_background cannot be enabled in the SETTINGS clause of the query.

        auto tmp_context = Context::createCopy(session->sessionContext());
        SettingsChanges settings_changes_copy = settings_changes;

        tmp_context->checkSettingsConstraints(settings_changes_copy, SettingSource::QUERY);
        tmp_context->applySettingsChanges(settings_changes_copy);

        const bool run_query_in_background = tmp_context->getSettingsRef()[Setting::run_query_in_background];
        const bool throw_on_unsupported_query_inside_transaction = tmp_context->getSettingsRef()[Setting::throw_on_unsupported_query_inside_transaction];

        if (runs_with_sql_security)
        {
            /// Made for every request: it checks that the credentials are still valid and records the login.
            caller_context = session->makeQueryContext();
            context = makeSQLSecurityQueryContext(caller_context);
            if (run_query_in_background || context->getSettingsRef()[Setting::run_query_in_background])
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Handler `{}` with SQL SECURITY {} does not support `run_query_in_background`",
                    introspection_handler_name, magic_enum::enum_name(*sql_security_type));
        }
        else
            context = run_query_in_background ? session->makeDetachedQueryContext() : session->makeQueryContext();

        if (run_query_in_background && session->sessionContext()->getCurrentTransaction()
            && throw_on_unsupported_query_inside_transaction)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Background queries inside transactions are not supported");
    }
    context->setQueryParameters(query_parameters);

    /// Expose the HTTP request URL and the SQL-defined handler name (if any) to the query
    /// via `currentRequestURL()` / `currentHandler()` and the query_log.
    /// The URL of a request signed with AWS Signature Version 4 is exposed in the canonical form, which is what
    /// the signature covers: the original request target can be respelled without invalidating the signature.
    context->setHTTPRequestURL(is_aws_signature_v4 ? getAWSSignatureV4CanonicalURL(request) : request.getURI());
    if (!introspection_handler_name.empty())
    {
        context->setHTTPHandlerName(introspection_handler_name);

    }

    /// === Authentication and user profile are applied first ===
    /// Authentication has already happened above (line `authenticateUser`); makeQueryContext()
    /// loads the user's default profile. Auth-related parameters (role) are applied immediately
    /// after, so that the resulting settings/constraints are in effect before we process any
    /// general settings.
    auto roles = params.getAll("role");
    if (!roles.empty())
        context->setCurrentRoles(roles);

    /// POST always allows modifying queries. For SQL-defined handlers (which set `introspection_handler_name`)
    /// the mutating idempotent methods PUT and DELETE are allowed to modify data too, as decided per handler in
    /// `makeSQLDefinedHandler`. Dynamic path uploads are also allowed to modify data, but only for their specific
    /// PUT request shape; all other built-in and config-defined handlers keep the POST-only behavior.
    /// This decision is made before request settings and path parsing are applied because the readonly
    /// default must be selected first. The path and body are validated below before any query is executed.
    const bool is_path_table_upload = allowMutatingIdempotentMethods(request, params);
    setReadOnlyIfHTTPMethodIdempotent(
        context,
        request.getMethod(),
        /*allow_mutating_idempotent_methods=*/ !introspection_handler_name.empty() || is_path_table_upload);

    /// `ContextAccess` does not check `readonly` for a context without a user.
    if (sql_security_type == SQLSecurityType::NONE && sql_security_query_requires_mutating_method
        && context->getSettingsRef()[Setting::readonly])
        throw Exception(ErrorCodes::READONLY,
            "Cannot execute the query of handler `{}` in readonly mode: it modifies data. "
            "For queries over HTTP, safe methods such as GET imply readonly",
            introspection_handler_name);

    /// Set the query id supplied by the user, if any, and also update the OpenTelemetry fields.
    String query_id = params.get("query_id", request.get("X-ClickHouse-Query-Id", ""));

    /// Sanitize query_id: remove ASCII control characters to prevent CRLF injection
    /// into HTTP response headers (the query_id is reflected in X-ClickHouse-Query-Id).
    std::erase_if(query_id, isControlOrDeleteASCII);

    context->setCurrentQueryId(query_id);

    /// Set the connection of this request to active in `system.connections` until the request ends.
    /// The connection gets its registration on its first query. The registration stays until the socket closes.
    /// Between the requests, the connection is idle. See `HTTPConnectionRegistration`.
    /// Refresh an existing registration also if `collect_connection_metrics` is `false` now.
    /// The registry keeps such registrations and shows them again when the setting changes to `true`.
    /// Thus, they must have the client properties and the state of the last request, not of a request before the change.
    /// The setting controls only new registrations.
    HTTPConnectionRegistration * connection_registration = request.getConnectionRegistration();
    if (connection_registration && (connection_registration->handle || ConnectionRegistry::instance().isEnabled()))
    {
        /// Each request sets the client properties again.
        /// A reverse proxy can send the requests of different clients and users on one keep-alive connection.
        /// Use `current_address` for the address and for the port. Do not use `request.clientAddress`.
        /// `request.clientAddress` is always the direct TCP peer. Behind a proxy, it is the address of the proxy.
        /// `authenticateUserByHTTP` sets `current_address`. If `auth_use_forwarded_address` is `true`, this address comes from `X-Forwarded-For`.
        /// Thus, `system.connections`, `system.processes`, and `system.query_log` show the same address and port.
        const auto & peer_context = caller_context ? caller_context : context;
        const auto & http_client_info = peer_context->getClientInfo();
        ConnectionPeer peer;
        peer.user = http_client_info.current_user;
        peer.user_id = peer_context->getUserID();
        peer.client_address = http_client_info.current_address->host();
        peer.client_port = http_client_info.current_address->port();
        peer.client_name = request.get("User-Agent", "");

        if (!connection_registration->handle)
        {
            ConnectionInfo info;
            info.protocol = "HTTP";
            info.server_port = request.serverAddress().port();
            info.connected_time = connection_registration->connected_time;
            connection_registration->handle = ConnectionRegistry::instance().add(std::move(info), peer);
        }
        connection_registration->handle.setActive(context->getCurrentQueryId(), std::move(peer));
    }
    SCOPE_EXIT({
        if (connection_registration)
            connection_registration->handle.setIdle();
    });

    /// Read before `checkSettingsConstraints`, which drops a change equal to the current value.
    const bool http_response_headers_from_request = settings_changes.tryGet("http_response_headers") != nullptr;
    context->checkSettingsConstraints(settings_changes, SettingSource::QUERY);
    context->applySettingsChanges(settings_changes);

    /// The query a SQL-defined handler executes is the server's own stored text, parsed and validated
    /// when the handler was created (possibly in a session with raised parser limits) and re-parsed
    /// with unlimited limits on every reload (see `SQLDefinedHandlersMetadataStorage::readHandler`).
    /// The parser limits are not zeroed on the query context here: `executeQuery` lifts them only for
    /// the stored text itself via the `parse_server_owned_query_without_limits` flag (`has_server_owned_query`
    /// is set by `PredefinedQueryHandler`, from which `SQLDefinedQueryHandler` inherits), so the
    /// request-controlled construction snippets (`select`/`filter`/`order`/`page`) keep the caller's limits. The
    /// same flag also pins the stored text to the ClickHouse SQL parser, so a request cannot make the handler
    /// unparsable by asking for another `dialect`.

    /// The `X-ClickHouse-Format` header is an alias for the `output_format` setting, or - when
    /// `http_x_clickhouse_format_overrides_output_format` is disabled - for the `default_format`
    /// setting, which is what it meant before 26.8. Either way it overrides the URL parameter of the
    /// same name (preserving the historical precedence). The choice is read from the context after
    /// the URL parameters and the user profile have been applied, so the compatibility setting can
    /// come from either of them.
    ///
    /// By default `X-ClickHouse-Format` maps to `output_format` rather than to `default_format`:
    /// sending this header means the client definitely wants the response in that format, so it is
    /// an explicit override (winning over the query's `FORMAT` clause and the path extension), not a
    /// fallback used only when nothing else selects a format. It maps to `output_format` and not to
    /// the bidirectional `format`, because the header has always described the response only: the
    /// same header on `INSERT INTO t FORMAT JSONEachRow …` must not reinterpret the request body.
    if (!format_header_value.empty())
    {
        SettingsChanges format_header_changes;
        format_header_changes.setSetting(
            context->getSettingsRef()[Setting::http_x_clickhouse_format_overrides_output_format] ? "output_format" : "default_format",
            format_header_value);
        context->checkSettingsConstraints(format_header_changes, SettingSource::QUERY);
        context->applySettingsChanges(format_header_changes);
    }

    const auto & settings = context->getSettingsRef();

    /// === URL path parsing happens after settings are applied ===
    /// This way the `http_allow_*_as_path` settings are read from the authenticated, profile-resolved
    /// context (the same way any per-user setting works), not from server defaults. If the user
    /// has all path features off, we skip path parsing entirely — the rest of the request is treated
    /// exactly as it would be at the root URL.
    HTTPPathInfo path_info;
    String request_path;
    String request_path_after_prefix;
    const bool allow_table_after_database
        = is_path_table_upload && settings[Setting::http_allow_database_as_path];
    const bool any_path_feature_enabled = settings[Setting::http_allow_database_as_path]
                                       || settings[Setting::http_allow_table_as_file]
                                       || settings[Setting::http_allow_filters_as_path];

    auto handler_hint = [&](const String & component) -> String
    {
        if (!path_hints)
            return {};
        auto hints = path_hints->getHintsForPath(request_path);
        if (hints.empty() && !request_path_after_prefix.empty())
            hints = path_hints->getHintsForPath(request_path, request_path_after_prefix);
        if (hints.empty() && !component.empty())
            hints = path_hints->getHintsForPath(request_path, component);
        return hints.empty() ? String{} : hints.front();
    };

    if (parsesHTTPPath() && any_path_feature_enabled)
    {
        const String & raw_uri = request.getURI();
        String path_only = raw_uri;
        auto qmark = path_only.find('?');
        if (qmark != String::npos)
            path_only = path_only.substr(0, qmark);
        request_path = path_only;
        /// Keep `path_only` percent-encoded here. `parseHTTPPath` splits on '/' and then percent-decodes
        /// each component, so an encoded slash (`%2F`) stays as data inside one component instead of being
        /// turned into a component boundary — which `Poco::URI::getPath` (returning the fully decoded path)
        /// would do, splitting legal encoded data into extra path components. The query string, if any, was
        /// already stripped above.

        /// If this handler is registered under a URL prefix, strip it so only the trailing portion
        /// is interpreted as `database/table.format` (or filters / hive partitions). Require a
        /// segment boundary so that prefix `/api/v1` does not also match `/api/v11/...`.
        if (!url_prefix.empty() && hasUrlPrefixWithSegmentBoundary(path_only, url_prefix))
        {
            path_only = path_only.substr(url_prefix.size());
            if (path_only.empty())
                path_only = "/";
            request_path_after_prefix = path_only;
        }

        /// The legacy query endpoints — `/` and `/query`, plus the `?…` / `/?…` / `/query?…` forms the
        /// routing filter (`addDefaultHandlersFactory`) claims as the query route — are not table-as-file
        /// paths. Skip path parsing for them, so e.g. `GET /query?query=SELECT+1` keeps working when the
        /// user has a path feature enabled; otherwise `parseHTTPPath` would read `query` as a table name
        /// and the pre-check below would throw `UNKNOWN_TABLE` (or `implicit_table_at_top_level` would
        /// rewrite a FROM-less query) before the SQL runs.
        if (!path_only.empty() && path_only != "/" && path_only != "/query")
        {
            try
            {
                path_info = parseHTTPPath(
                    path_only,
                    settings[Setting::http_allow_database_as_path],
                    settings[Setting::http_allow_table_as_file],
                    settings[Setting::http_allow_filters_as_path],
                    allow_table_after_database);
            }
            catch (Exception & e)
            {
                if (e.code() == ErrorCodes::UNKNOWN_TABLE)
                {
                    auto hint = handler_hint({});
                    if (!hint.empty())
                        e.addMessage("Or maybe HTTP handler {}?", hint);
                }
                throw;
            }
        }
    }

    if (is_path_table_upload)
        validateHTTPPathUpload(path_info);

    /// Resolve the current database from the path and the `database` setting, in that order.
    /// If both are specified and differ, that's an error. We do this *before* `QueryScope::create`
    /// — if `setCurrentDatabase` throws (e.g. the database doesn't exist), the exception unwinds
    /// cleanly without leaving an in-flight query scope behind that would deadlock the response
    /// buffers.
    /// When the URL path supplied the database, we additionally append a hint about the closest
    /// matching configured HTTP handler path (e.g. `/dashboard`) so a user who typed `/sashbord`
    /// sees both the closest-handler suggestion and the closest-database-name suggestion.
    {
        /// The database explicitly supplied by *this request* via the `database` URL parameter or the
        /// `X-ClickHouse-Database` header — it was collected into `settings_changes` and already
        /// validated/applied above. A profile *default* for `database` is deliberately not treated as
        /// request-supplied, so a path like `/db2/table` does not spuriously conflict with (and is not
        /// blocked by) an inherited default — the path simply takes precedence over the default.
        const Field * explicit_database_field = settings_changes.tryGet("database");
        const String explicit_database = explicit_database_field ? explicit_database_field->safeGet<String>() : "";

        String resolved_database = settings[Setting::database];
        if (!path_info.database.empty())
        {
            if (!explicit_database.empty() && explicit_database != path_info.database)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Conflicting database specification: '{}' in URL path vs '{}' in `database` setting.",
                    path_info.database, explicit_database);

            /// A database from the URL path bypasses the `database` URL-parameter/header pipeline, so
            /// run it through `checkSettingsConstraints` here too — otherwise a `database` constraint
            /// (e.g. marked `const`, or restricted values) would protect the URL-parameter/header form
            /// but not the `/database/table` path form. The path takes precedence over a profile default.
            ///
            /// Apply it as the `database` setting as well (not just `setCurrentDatabase` below): `executeQuery`
            /// re-applies a non-empty `database` setting via `setCurrentDatabase` after the query SETTINGS are
            /// resolved, so an inherited profile default such as `database = 'db1'` would otherwise switch the
            /// query back to `db1` after `/db2/...` had already set the current database — making unqualified
            /// names resolve in the wrong database. Overwriting the setting here keeps the two in sync.
            SettingsChanges database_change;
            database_change.setSetting("database", path_info.database);
            context->checkSettingsConstraints(database_change, SettingSource::QUERY);
            context->applySettingsChanges(database_change);
            resolved_database = path_info.database;
        }
        if (!resolved_database.empty())
        {
            try
            {
                context->setCurrentDatabase(resolved_database);
            }
            catch (Exception & e)
            {
                if (!path_info.database.empty())
                {
                    auto hint = handler_hint("/" + path_info.database);
                    if (!hint.empty())
                        e.addMessage("Or maybe HTTP handler {}?", hint);
                }
                throw;
            }
        }
    }

    /// Initialize query scope, once query_id is initialized.
    /// (To track as much allocations as possible)
    query_scope = QueryScope::create(context);

    /// Now we know the resolved settings. Decide what to do with unrecognized URL params:
    /// - if http_allow_filters_as_unrecognized_url_parameters is true: treat them as filter expressions
    /// - otherwise: pass them through as settings (which will likely fail with "unknown setting"),
    ///   preserving the original behavior.
    std::vector<String> url_filters_from_unrecognized;
    if (settings[Setting::http_allow_filters_as_unrecognized_url_parameters])
    {
        for (const auto & [key, value] : deferred_unrecognized_params)
        {
            String f = parseURLParameterAsFilter(key, value);
            if (!f.empty())
                url_filters_from_unrecognized.push_back(f);
        }
    }
    else
    {
        SettingsChanges extra_changes;
        for (const auto & [key, value] : deferred_unrecognized_params)
            extra_changes.setSetting(key, value);
        if (!extra_changes.empty())
        {
            context->checkSettingsConstraints(extra_changes, SettingSource::QUERY);
            context->applySettingsChanges(extra_changes);
        }
    }

    /// This parameter is used to tune the behavior of output formats (such as Native) for compatibility.
    if (params.has("client_protocol_version"))
    {
        UInt64 version_param = parse<UInt64>(params.get("client_protocol_version"));
        context->setClientProtocolVersion(version_param);
    }

    /// Apply compression from path (if no `compression` setting was specified explicitly).
    SettingsChanges path_derived_changes;
    if (!is_path_table_upload && !path_info.compression.empty())
    {
        /// Only a compression supplied by this request (URL parameter or header, collected into
        /// `settings_changes` above) counts as an explicit override that can conflict with the path.
        /// A value inherited from a user profile or session default is a fallback, and the extension
        /// written in the path is per-request and more specific, so the path wins over it — the same
        /// precedence rule as for `default_format` below.
        const Field * request_compression = settings_changes.tryGet("compression");
        const String current_compression = request_compression ? request_compression->safeGet<String>() : String{};
        /// Compare the resolved `CompressionMethod`, not the raw strings: `chooseCompressionMethod`
        /// treats `gzip`/`gz`, `zstd`/`zst`, `lzma`/`xz`, `brotli`/`br` etc. as aliases, so
        /// `/hits.CSV.gz?compression=gzip` must not be rejected as a conflict.
        const CompressionMethod request_compression_method = chooseCompressionMethod(path_info.filename_for_disposition, current_compression);
        const CompressionMethod path_compression_method = chooseCompressionMethod({}, path_info.compression);
        if (!current_compression.empty() && request_compression_method != path_compression_method)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Conflicting compression: '{}' in URL path vs '{}' in `compression` setting.",
                path_info.compression, current_compression);
        /// Resolve `compression = 'auto'` against the path extension before storing it in the
        /// context. The response writer does not otherwise have a filename to use as autodetection
        /// context, so leaving `auto` there would produce an uncompressed response for `/t.CSV.gz`.
        if (current_compression.empty() || Poco::icompare(current_compression, "auto") == 0)
            path_derived_changes.setSetting("compression", path_info.compression);
    }
    /// Apply format from path (if no explicit `format`/`output_format` override exists).
    /// "When there is a format from the file extension and there is also an explicit override, the override wins."
    ///
    /// `default_format` is not an override: it is the fallback used when nothing else selects a format,
    /// and it often comes from a user profile or a session-wide default rather than from this request.
    /// The extension in the path is written per request and is more specific, so it wins over
    /// `default_format` — but still loses to the explicit `format` / `output_format` overrides.
    if (!path_info.format.empty())
    {
        const String & format_override = settings[Setting::format];
        const String & output_format_override = settings[Setting::output_format];
        if (format_override.empty() && output_format_override.empty())
        {
            /// Use as default_format so that queries with an explicit FORMAT clause still honor that clause.
            path_derived_changes.setSetting("default_format", path_info.format);
        }
    }
    if (!path_derived_changes.empty())
    {
        context->checkSettingsConstraints(path_derived_changes, SettingSource::QUERY);
        context->applySettingsChanges(path_derived_changes);
    }

    /// The client can pass a HTTP header indicating supported compression method (gzip or deflate).
    String http_response_compression_methods = request.get("Accept-Encoding", "");
    CompressionMethod http_response_compression_method = CompressionMethod::None;

    if (!http_response_compression_methods.empty())
        http_response_compression_method = chooseHTTPCompressionMethod(http_response_compression_methods);

    bool client_supports_http_compression = http_response_compression_method != CompressionMethod::None;

    /// Client can pass a 'compress' flag in the query string. In this case the query result is
    /// compressed using internal algorithm. This is not reflected in HTTP headers.
    bool internal_compression = params.getParsedLast<bool>("compress", false);

    /// If wait_end_of_query is specified, the whole result will be buffered.
    ///  First ~buffer_size bytes will be buffered in memory, the remaining bytes will be stored in temporary file.
    const size_t buffer_size_http = settings[Setting::http_response_buffer_size];
    const bool wait_end_of_query = settings[Setting::http_wait_end_of_query];
    const bool enable_http_compression = settings[Setting::enable_http_compression];
    const Int64 http_zlib_compression_level = settings[Setting::http_zlib_compression_level];
    /// HTTP `Content-Encoding: snappy` is standardized to use the snappy framing format,
    /// independent of the user-tunable `snappy_mode` (which controls generic `file()`/`url()` reads).
    auto snappy_mode = SnappyMode::Framed;

    used_output.out_holder =
        std::make_shared<WriteBufferFromHTTPServerResponse>(
            response,
            request.getMethod() == HTTPRequest::HTTP_HEAD,
            write_event);
    used_output.out_maybe_compressed = used_output.out_holder;
    used_output.out = used_output.out_holder;

    /// The compressing buffers below are built before the query is executed, so, like the other response-shaping
    /// settings read here, `max_generic_compression_threads` comes from the URL parameters and the user profile;
    /// an in-query `SETTINGS` clause cannot change how the already constructed response is compressed.
    if (client_supports_http_compression && enable_http_compression)
    {
        used_output.out_holder->setCompressionMethodHeader(http_response_compression_method);
        used_output.wrap_compressed_holder = wrapWriteBufferWithCompressionMethod(
            used_output.out.get(),
            http_response_compression_method,
            getContentEncodingCompressionLevel(http_response_compression_method, http_zlib_compression_level),
            0,
            snappy_mode,
            DBMS_DEFAULT_BUFFER_SIZE,
            nullptr,
            0,
            false,
            context->getSettingsRef()[Setting::max_generic_compression_threads]);
        used_output.out_maybe_compressed = used_output.wrap_compressed_holder;
        used_output.out = used_output.wrap_compressed_holder;
    }

    /// Generic response-body compression from the `compression` setting (or URL path file extension).
    /// This is independent of HTTP Content-Encoding — the bytes sent to the client are compressed
    /// and the client is expected to decompress them.
    const String & response_compression_name = settings[Setting::compression];
    if (!response_compression_name.empty())
    {
        /// `chooseCompressionMethod` throws for an unrecognized hint and returns `None` for the recognized
        /// no-op hints (`none`, or `auto` with no matching extension). Only wrap when a codec is actually
        /// selected, so `compression = 'none'` disables a profile/default codec instead of being rejected.
        CompressionMethod response_compression_method = chooseCompressionMethod({}, response_compression_name);
        if (response_compression_method != CompressionMethod::None)
        {
            /// The body is the query result written as a compressed file, like with `INTO OUTFILE` or the `file`
            /// table function, so the level is `output_format_compression_level` for every method, including
            /// `gzip` and `deflate`: `http_zlib_compression_level` is for the `Content-Encoding` above only.
            used_output.generic_compression_holder = wrapWriteBufferWithCompressionMethod(
                used_output.out.get(),
                response_compression_method,
                static_cast<int>(settings[Setting::output_format_compression_level]),
                0,
                settings[Setting::snappy_mode],
                DBMS_DEFAULT_BUFFER_SIZE,
                nullptr,
                0,
                false,
                settings[Setting::max_generic_compression_threads]);
            used_output.out_maybe_compressed = used_output.generic_compression_holder;
            used_output.out = used_output.generic_compression_holder;
        }
    }

    if (internal_compression)
    {
        /// The frames are the same self-describing format as the native protocol's, so the codec comes from
        /// the same setting. It must not come from the default codec for table data: that one is chosen for
        /// how data sits on disk, and tying the two together silently changes, on every such change, what
        /// each `compress=1` client has to be able to decode.
        used_output.out_compressed_holder
            = std::make_shared<CompressedWriteBuffer>(*used_output.out, chooseNetworkCompressionCodec(&settings));
        used_output.out_maybe_compressed = used_output.out_compressed_holder;
        used_output.out = used_output.out_compressed_holder;
    }

    if (buffer_size_http > 0 || wait_end_of_query)
    {
        CascadeWriteBuffer::WriteBufferPtrs cascade_buffers;
        CascadeWriteBuffer::WriteBufferConstructors cascade_buffers_lazy;

        if (buffer_size_http > 0)
            cascade_buffers.emplace_back(std::make_shared<MemoryWriteBuffer>(buffer_size_http));

        if (wait_end_of_query)
        {
            auto tmp_data = server.context()->getTempDataOnDisk();
            cascade_buffers_lazy.emplace_back([tmp_data](const WriteBufferPtr &) -> WriteBufferPtr
            {
                return std::make_unique<TemporaryDataBuffer>(tmp_data);
            });
        }
        else
        {
            auto push_memory_buffer_and_continue = [next_buffer = used_output.out] (const WriteBufferPtr & prev_buf)
            {
                auto * prev_memory_buffer = typeid_cast<MemoryWriteBuffer *>(prev_buf.get());
                if (!prev_memory_buffer)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected MemoryWriteBuffer");

                auto rdbuf = prev_memory_buffer->tryGetReadBuffer();
                copyData(*rdbuf, *next_buffer);

                return next_buffer;
            };

            cascade_buffers_lazy.emplace_back(push_memory_buffer_and_continue);
        }

        used_output.out_delayed_and_compressed_holder = std::make_unique<CascadeWriteBuffer>(std::move(cascade_buffers), std::move(cascade_buffers_lazy));
        used_output.out_maybe_delayed_and_compressed = used_output.out_delayed_and_compressed_holder;
    }
    else
    {
        used_output.out_maybe_delayed_and_compressed = used_output.out_maybe_compressed;
    }

    /// Request body can be compressed using algorithm specified in the Content-Encoding header.
    String http_request_compression_method_str = request.get("Content-Encoding", "");
    int zstd_window_log_max = static_cast<int>(context->getSettingsRef()[Setting::zstd_window_log_max]);

    std::unique_ptr<ReadBuffer> request_body = wrapReadBufferPointer(request.getStream());

    /// A body covered by the AWS signature is received before the query starts, so a deferred `100 Continue`
    /// (`X-ClickHouse-100-Continue: defer`), which is sent by the query after the quota checks, has to be sent
    /// before that: otherwise the client would wait for it while the server waits for the body.
    bool http_continue_sent = false;
    auto send_http_continue_before_reading_body = [&]
    {
        if (shouldDeferHTTP100Continue(request) && request.getExpectContinue() && response.getStatus() == HTTPResponse::HTTP_OK)
        {
            response.sendContinue();
            http_continue_sent = true;
        }
    };

    if (is_aws_signature_v4)
    {
        /// Verify the body against the hash covered by the signature, or decode the `aws-chunked` encoding.
        http_request_compression_method_str = removeAWSChunkedContentEncoding(http_request_compression_method_str);
        request_body = wrapAWSSignatureV4RequestBody(std::move(request_body), aws_payload_hash, request);

        /// A body that is a part of the query is verified as a whole before the query is executed: its consumer
        /// can stop before the end of the body, where the hash is verified, or act on the data read before that.
        /// The body is held in memory, so the size is limited the same way as of a `multipart/form-data` content.
        /// The body of an upload into a table is verified as a whole before the `INSERT` as well: the table can
        /// commit the blocks read before the end of the body (e.g. a `MergeTree` part per block), so an upload with
        /// a wrong hash would insert a part of its rows. It is staged in a temporary file, as it can be large.
        /// A body with an unsigned payload is rejected below, unless it is an upload.
        if (isAWSSignatureV4PayloadSigned(aws_payload_hash))
        {
            if (is_path_table_upload)
            {
                /// The body is received before the query is started, so the access and the limits of the temporary data,
                /// which are applied to a query when it starts, are checked here: a user who cannot insert into the
                /// table cannot fill the temporary disk, and a staged body is not larger than any of the limits.
                /// The columns are the same as of the generated `INSERT` without a column list (not `EPHEMERAL` ones).
                {
                    /// The same resolution as for the table of the generated `INSERT`: a temporary table of the session,
                    /// or a table in the database from the path or in the current database.
                    const StorageID table_id = context->resolveStorageID(StorageID{path_info.database, path_info.table});
                    StoragePtr table;
                    if (settings[Setting::http_put_create_table_with_inferred_schema_if_not_exists])
                        table = DatabaseCatalog::instance().tryGetTable(table_id, context);

                    if (!table && settings[Setting::http_put_create_table_with_inferred_schema_if_not_exists])
                    {
                        /// The table is created from the staged body before the `INSERT`, see
                        /// `createTableForHTTPPathUploadIfNotExists`, which checks the same right before reading the body.
                        /// The columns are not known before the schema is inferred from the body, so `INSERT` is checked
                        /// there on the inferred columns: a grant of `INSERT` on these columns only is enough.
                        context->checkAccess(AccessType::CREATE_TABLE, table_id);
                    }
                    else
                    {
                        /// The lookup of the table does not check if the user can see it, so the visibility is checked first:
                        /// otherwise a user without grants would tell an existing table (`ACCESS_DENIED`) from a missing one
                        /// (`UNKNOWN_TABLE`). Any grant on the table, including `INSERT` on some columns, makes it visible.
                        context->checkAccess(AccessType::SHOW_TABLES, table_id);
                        if (!table)
                            table = DatabaseCatalog::instance().getTable(table_id, context);
                        auto metadata_snapshot = table->getInMemoryMetadataPtr(context, false);
                        context->checkAccess(AccessType::INSERT, table_id, metadata_snapshot->getSampleBlockNonMaterialized().getNames());
                    }
                }

                send_http_continue_before_reading_body();

                const auto & query_settings = context->getSettingsRef();
                size_t max_staged_size = 0;
                for (size_t limit : {query_settings[Setting::max_temporary_data_on_disk_size_for_query].value,
                                     query_settings[Setting::max_temporary_data_on_disk_size_for_user].value})
                {
                    if (limit && (!max_staged_size || limit < max_staged_size))
                        max_staged_size = limit;
                }
                auto staging_scope = std::make_shared<TemporaryDataOnDiskScope>(
                    server.context()->getTempDataOnDisk(),
                    TemporaryDataOnDiskSettings{
                        .max_size_on_disk = max_staged_size,
                        .compression_codec = query_settings[Setting::temporary_files_codec],
                        .buffer_size = query_settings[Setting::temporary_files_buffer_size],
                        .metrics = {},
                    });

                auto staged = std::make_unique<TemporaryDataBuffer>(std::move(staging_scope));
                copyData(*request_body, *staged);
                staged->finishWriting();
                request_body = std::make_unique<ReadBufferFromStagedTemporaryData>(std::move(staged));
            }
            else
            {
                send_http_continue_before_reading_body();

                String body;
                {
                    WriteBufferFromString out(body);
                    copyDataMaxBytes(*request_body, out, context->getSettingsRef()[Setting::http_max_multipart_form_data_size]);
                }
                request_body = std::make_unique<ReadBufferFromOwnString>(std::move(body));
            }
        }
    }

    /// The compression extension in the path of an uploaded file, e.g. `PUT /table.csv.gz`, describes the request body.
    /// It is checked after the `aws-chunked` content encoding of a signed request is removed above.
    if (is_path_table_upload && !path_info.compression.empty())
    {
        const auto path_compression = chooseCompressionMethod({}, path_info.compression);
        if (!http_request_compression_method_str.empty()
            && chooseCompressionMethod({}, http_request_compression_method_str) != path_compression)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Conflicting compression: '{}' in URL path vs '{}' in `Content-Encoding` header.",
                path_info.compression, http_request_compression_method_str);

        if (http_request_compression_method_str.empty())
            http_request_compression_method_str = path_info.compression;
    }
    CompressionMethod http_request_compression_method = chooseCompressionMethod({}, http_request_compression_method_str);

    /// TODO check
    /// input stream are hold inside in_post instance
    auto in_post = wrapReadBufferWithCompressionMethod(
        std::move(request_body),
        http_request_compression_method,
        zstd_window_log_max,
        snappy_mode);

    /// The data can also be compressed using incompatible internal algorithm. This is indicated by
    /// 'decompress' query parameter.
    std::unique_ptr<ReadBuffer> in_post_maybe_compressed;
    if (params.getParsedLast<bool>("decompress", false))
    {
        auto compressed_body = std::make_unique<CompressedReadBuffer>(
            std::move(in_post), /* allow_different_codecs_ = */ false, /* external_data_ = */ true);
        /// Apply the checksum policy before any body read, including the path-upload eof() probe.
        if (settings[Setting::http_native_compression_disable_checksumming_on_decompress])
            compressed_body->disableChecksumming();
        if (!settings[Setting::allow_experimental_codecs_in_received_data])
            compressed_body->refuseGatedCodecs();
        in_post_maybe_compressed = std::move(compressed_body);
    }
    else
    {
        in_post_maybe_compressed = std::move(in_post);
    }

    /// NOTE: this may create pretty huge allocations that will not be accounted in trace_log,
    /// because memory_profiler_sample_probability/memory_profiler_step are not applied yet,
    /// they will be applied in ProcessList::insert() from executeQuery() itself.
    const auto & raw_query = getQuery(request, params, context, *in_post_maybe_compressed);

    /// Combine all HTTP filter sources into the `filter` setting. The query-construction settings
    /// (`select`/`filter`/`order`/`sort`/`page`) are applied by the engine in `executeQuery`, on the
    /// parsed AST — see `applyQueryConstructionSettings`. The HTTP interface only needs to assemble
    /// the `filter` value here, because it has additional sources the engine does not: the existing
    /// `filter` setting value, filters from the URL path, repeated `?filter=` parameters, and (when
    /// enabled) unrecognized URL parameters, combined with `AND` in that order. `select`, `order`,
    /// `sort` and `page` are already regular settings applied from the URL parameters, so the engine
    /// reads them directly.
    {
        /// The filters that the HTTP request *adds* on top of the existing `filter` setting: filters
        /// from the URL path, repeated `?filter=` parameters, and (when enabled) unrecognized URL
        /// parameters.
        std::vector<String> added_filters;
        for (const auto & f : path_info.path_filters)
            added_filters.push_back(f);
        for (const auto & f : url_filters_from_params)
            added_filters.push_back(f);
        for (const auto & f : url_filters_from_unrecognized)
            added_filters.push_back(f);

        /// Only act when the request actually adds filters. Otherwise the existing `filter` setting
        /// (e.g. a profile default) is left untouched and applied as-is by
        /// `applyQueryConstructionSettings`. (Re-submitting the already-applied value through
        /// `checkSettingsConstraints` would reject a `filter` constrained as `const` even when the
        /// request changes nothing.)
        if (!added_filters.empty())
        {
            String added_combined;
            for (const auto & f : added_filters)
            {
                if (!added_combined.empty())
                    added_combined += " AND ";
                added_combined += f;
            }

            /// Enforce the `filter` constraint on the added sources: build the full value (the
            /// existing `filter` setting AND the added filters) and run `checkSettingsConstraints`,
            /// so a profile that constrains `filter` (e.g. marks it `const`) blocks adding filters
            /// via `?filter=` / the URL path. The check throws on violation; the value is not applied.
            std::vector<String> all_filters;
            if (!settings[Setting::filter].value.empty())
                all_filters.push_back("(" + settings[Setting::filter].value + ")");
            for (const auto & f : added_filters)
                all_filters.push_back(f);
            String full_filter;
            for (const auto & f : all_filters)
            {
                if (!full_filter.empty())
                    full_filter += " AND ";
                full_filter += f;
            }
            SettingsChanges filter_change;
            filter_change.setSetting("filter", full_filter);
            context->checkSettingsConstraints(filter_change, SettingSource::QUERY);

            /// Stash the added filters in an overwrite-immune context channel (NOT the `filter`
            /// setting) so they still apply — combined with `AND` — when the query carries its own
            /// `SETTINGS filter = ...` clause, which would otherwise overwrite the `filter` setting.
            context->setHTTPCombinedFilter(added_combined);
        }
    }

    /// Framing tells us whether the request body is bounded and can be read. For path uploads, the
    /// decoded stream is checked below as well, so a zero-length chunked or compressed body does not
    /// satisfy the non-empty upload contract.
    const bool request_body_is_framed = feeds_request_body_to_query
        && (request.getChunkedTransferEncoding() || request.getContentLength64() > 0);

    /// Determine base query: from URL path table, or from `query` param (raw_query).
    String final_query = raw_query;

    /// Set for a path upload that creates its destination table if it does not exist, see the
    /// `http_put_create_table_with_inferred_schema_if_not_exists` setting.
    struct PathUploadTableToCreate
    {
        StorageID table_id;
        /// The format of the body, to infer the structure of the table from.
        String format;
        /// The body. It is owned by `in_post_maybe_compressed` and then by the buffer of the query.
        PeekableReadBuffer * body = nullptr;
    };
    std::optional<PathUploadTableToCreate> path_upload_table_to_create;

    if (!path_info.table.empty())
    {
        /// `qualified_table` is the back-quoted `database.table` (or just `table`) from the URL path.
        /// It is used both as SQL text spliced into a generated query (`SELECT * FROM <qualified_table>`)
        /// and as the value of the `implicit_table_at_top_level` setting for a FROM-less query. The
        /// analyzer parses that setting as a quoted compound identifier (see
        /// `QueryTreeBuilder::buildJoinTree`), so back-quoting is required and correct: it lets a
        /// database/table whose name needs quoting (e.g. `/weird-db/my-table`) and — crucially — a table
        /// name that contains a literal dot (e.g. `/db/my.table` → `` `db`.`my.table` ``) resolve to the
        /// right identifier parts instead of being split on every `.`.
        String qualified_table;
        if (!path_info.database.empty())
            qualified_table = backQuote(path_info.database) + "." + backQuote(path_info.table);
        else
            qualified_table = backQuote(path_info.table);

        /// Validate up-front that the table from the URL path actually exists, so a typo like
        /// `/sashboards` produces a single clean response that combines the closest table-name
        /// hint with the closest configured-handler hint (e.g. `/dashboard`). Without this check
        /// the table-existence error would be raised later from query execution and would carry
        /// only the table-name hint.
        ///
        /// Skip the pre-check when the parsed table name still contains a dot: that means the
        /// path parser tried to extract a format/compression extension and failed (e.g.
        /// `/hits.Parquet` on a build that does not register Parquet). Deferring to the normal
        /// query execution path preserves the existing response headers (Content-Disposition,
        /// X-ClickHouse-Format) that other tests assert on.
        ///
        /// Skip the pre-check when the user supplied an explicit query: either via the `query` URL
        /// parameter (`raw_query`) or via a body. In those cases the path table is at
        /// most a filename hint for `Content-Disposition`, or the source for
        /// `implicit_table_at_top_level` (only applied to FROM-less queries). Forcing the path
        /// table to exist would reject valid requests like `/foo.CSV?query=SELECT+1+FROM+other`
        /// or `POST /db/path_table` with body `SELECT ... FROM other_table`.
        ///
        /// Skip it for path uploads as well: this check runs before access control, so an upload - a write - to a
        /// missing table would reveal its non-existence (and the names of similar tables) to a caller without the
        /// `INSERT` privilege. The generated `INSERT` reports a missing table through the normal checks instead.
        const String table_db = path_info.database.empty() ? context->getCurrentDatabase() : path_info.database;
        const bool table_name_is_simple = !path_info.table.contains('.');
        if (table_name_is_simple && !table_db.empty() && raw_query.empty()
            && !is_path_table_upload && !request_body_is_framed)
        {
            StorageID table_id(table_db, path_info.table);
            if (!DatabaseCatalog::instance().isTableExist(table_id, context))
            {
                auto db_ptr = DatabaseCatalog::instance().tryGetDatabase(table_db);
                TableNameHints table_hints(db_ptr, context);
                auto table_name_hints = table_hints.getHints(path_info.table);
                /// Format the message so it remains greppable by historical tests that look for
                /// `There is no handle /X. Maybe you meant /Y` (02842, 03522). The leading clause
                /// matches `NotFoundHandler` exactly; the trailing clauses add the database/table
                /// context that the original handler did not have.
                String message = fmt::format("There is no handle /{}.", path_info.table);
                auto handler_hint_for_table = handler_hint("/" + path_info.table);
                if (!handler_hint_for_table.empty())
                    message += fmt::format(" Maybe you meant {}?", handler_hint_for_table);
                message += fmt::format(" Or table {} (which does not exist)", table_id.getNameForLogs());
                if (!table_name_hints.empty())
                    message += fmt::format(" - maybe you meant table {}", backQuoteIfNeed(table_name_hints.front()));
                message += ".";
                throw Exception(ErrorCodes::UNKNOWN_TABLE, "{}", message);
            }
        }

        /// Always set implicit_table_at_top_level so a FROM-less SELECT (whether user-supplied
        /// or auto-generated) picks up the table from the URL path.
        SettingsChanges implicit_change;
        implicit_change.setSetting("implicit_table_at_top_level", qualified_table);
        context->checkSettingsConstraints(implicit_change, SettingSource::QUERY);
        context->applySettingsChanges(implicit_change);

        if (is_path_table_upload)
        {
            /// Do not probe a deferred Expect: 100-continue body here. The client waits for the continue
            /// response before sending it; the deferred callback below performs the same probe after the
            /// query has passed the normal parsing and quota checks.
            /// A body staged for the AWS signature verification was already received after a `100 Continue`.
            const bool defer_http_continue = !http_continue_sent && shouldDeferHTTP100Continue(request) && request.getExpectContinue();
            if (!request_body_is_framed || (!defer_http_continue && in_post_maybe_compressed->eof()))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "HTTP PUT table uploads require a non-empty request body");

            if (settings[Setting::http_put_create_table_with_inferred_schema_if_not_exists])
            {
                /// The table is created by the callback that `executeQuery` calls after the quota checks, see below.
                /// By then the body belongs to the buffer of the query, so make it possible to read it ahead here.
                auto peekable_body = makePeekableHTTPPathUploadBody(std::move(in_post_maybe_compressed));

                /// The `input_format` and `format` settings override the format from the path,
                /// the same way as for the data of the `INSERT`, see `getInputFormatFromASTInsertQuery`.
                String upload_format = path_info.format;
                if (!settings[Setting::input_format].value.empty())
                    upload_format = settings[Setting::input_format].value;
                else if (!settings[Setting::format].value.empty())
                    upload_format = settings[Setting::format].value;

                /// The same resolution as for the table of the generated `INSERT`: a temporary table of the session,
                /// or a table in the database from the path or in the current database.
                path_upload_table_to_create.emplace(
                    context->resolveStorageID(StorageID{path_info.database, path_info.table}), upload_format, peekable_body.get());

                in_post_maybe_compressed = std::move(peekable_body);
            }

            final_query = "INSERT INTO " + qualified_table + " FORMAT " + path_info.format + "\n";

            /// A body that is not covered by the AWS signature (e.g. uploaded by a presigned URL) is accepted only as data:
            /// the `Values` format can evaluate the expressions in it (with subqueries, dictionaries, etc.) with the
            /// privileges of the signer, so only the literals are allowed, whatever the effective input format is.
            if (is_aws_signature_v4 && !isAWSSignatureV4PayloadSigned(aws_payload_hash))
            {
                context->setSetting("input_format_values_interpret_expressions", false);
                context->setSetting("input_format_values_deduce_templates_of_expressions", false);
                /// The body follows the query text, and a `SETTINGS` clause at its beginning would be parsed as a part
                /// of the `INSERT` query, so it could turn these settings back on.
                context->setSetting("allow_settings_after_format_in_insert", false);
            }
        }
        /// If there is no user-supplied query (URL param empty AND no body), generate a default one.
        else if (raw_query.empty() && !request_body_is_framed)
            final_query = "SELECT * FROM " + qualified_table;
    }

    /// With an unsigned payload (always the case for presigned URLs) the body is not covered by the signature.
    /// It can be accepted only as the data of the `INSERT` generated by the upload into a table, not as a part of a query:
    /// otherwise anyone who got a presigned URL could change the query.
    /// A request without `Content-Length` and `Transfer-Encoding` has a body delimited by the end of the connection,
    /// unless its method is `GET`, `HEAD` or `DELETE` (see `HTTPServerRequest`), so it is rejected as well.
    const auto & request_method = request.getMethod();
    const bool request_may_have_body = request.getChunkedTransferEncoding() || request.getContentLength64() > 0
        || (!request.hasContentLength() && request_method != HTTPRequest::HTTP_GET && request_method != HTTPRequest::HTTP_HEAD
            && request_method != HTTPRequest::HTTP_DELETE);
    if (is_aws_signature_v4 && !is_path_table_upload && !isAWSSignatureV4PayloadSigned(aws_payload_hash) && request_may_have_body)
    {
        throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
            "The request body has to be covered by the AWS signature (the x-amz-content-sha256 header must contain its SHA-256)");
    }

    /// The query-construction settings (`select`/`filter`/`order`/`sort`/`page`) are applied by the
    /// engine (`executeQuery`) on the parsed AST, so the query text is not wrapped here. When the
    /// SQL comes from the request body, `final_query` is empty and the body is concatenated below;
    /// the engine then wraps the parsed body query just the same.
    const String & query = final_query;
    std::unique_ptr<ReadBuffer> in_param = std::make_unique<ReadBufferFromString>(query);

    used_output.out_holder->setSendProgress(settings[Setting::send_progress_in_http_headers]);
    used_output.out_holder->setSendProgressInterval(settings[Setting::http_headers_progress_interval_ms]);

    /// Add CORS header if 'add_http_cors_header' setting is turned on send * in Access-Control-Allow-Origin
    /// Note that whether the header is added is determined by the settings, and we can only get the user settings after authentication.
    /// Once the authentication fails, the header can't be added.
    if (settings[Setting::add_http_cors_header] && !request.get("Origin", "").empty()
        && !server.context()->getServerConnectionConfig()->has_http_options_response)
        used_output.out_holder->addHeaderCORS(true);

    auto append_callback = [my_context = context] (ProgressCallback callback)
    {
        auto prev = my_context->getProgressCallback();

        my_context->setProgressCallback([prev, callback] (const Progress & progress)
        {
            if (prev)
                prev(progress);

            callback(progress);
        });
    };

    /// While still no data has been sent, we will report about query execution progress by sending HTTP headers.
    /// Note that for foreground queries we add it unconditionally so the progress is available for `X-ClickHouse-Summary`
    if (!settings[Setting::run_query_in_background])
        append_callback([&used_output, &context](const Progress & progress)
        {
            used_output.out_holder->onProgress(progress, context);
        });

    if (!settings[Setting::run_query_in_background] && settings[Setting::readonly] > 0 && settings[Setting::cancel_http_readonly_queries_on_client_close])
    {
        /// Assume that at the point this method is called no one is reading data from the socket any more:
        /// should be true for read-only queries.
        auto client_connected = [&request] { return request.checkPeerConnected(); };
        context->setClientConnectedCallback(client_connected);
        /// Called for every block read: check the socket (a syscall) at most once per `interactive_delay`, like `TCPHandler`.
        /// Read the setting at call time, so that the `SETTINGS` clause of the query (applied later in `executeQuery`) takes effect.
        /// The first call always checks, so that a client that is already gone is noticed even if the query reads
        /// all its data within the first interval and then spends a long time in processing without further callbacks.
        struct PeerCheckThrottle
        {
            AtomicStopwatch last_check;
            std::atomic<bool> checked_once{false};
        };
        auto peer_check_throttle = std::make_shared<PeerCheckThrottle>();
        append_callback([&context, client_connected, peer_check_throttle](const Progress &)
        {
            if (peer_check_throttle->checked_once.exchange(true, std::memory_order_relaxed))
            {
                const double peer_check_interval_seconds = static_cast<double>(context->getSettingsRef()[Setting::interactive_delay]) / 1'000'000;
                if (!peer_check_throttle->last_check.compareAndRestart(peer_check_interval_seconds))
                    return;
            }
            else
            {
                peer_check_throttle->last_check.restart();
            }
            if (!client_connected())
                context->killCurrentQuery();
        });
    }

    customizeContext(request, context, *in_post_maybe_compressed);
    /// Keep a non-owning pointer for the deferred-continue callback. Path uploads transfer ownership of the body
    /// into the second buffer in `in`; the object remains alive until `executeQuery` has finished with the callback.
    /// The pointer is cleared below if the body is destroyed instead.
    ReadBuffer * path_upload_body = is_path_table_upload ? in_post_maybe_compressed.get() : nullptr;
    std::unique_ptr<ReadBuffer> in;
    /// `feeds_request_body_to_query` is false for a handler whose stored query never reads the body. Appending
    /// the body to such a query would be meaningless, and it would also hang a lengthless non-chunked `PUT`: that
    /// body is delimited only by the connection close, while `executeQuery` reads the query text ahead up to
    /// `max_query_size`, so it would wait for a client that is itself waiting for the response.
    if (has_external_data || !feeds_request_body_to_query)
    {
        in = std::move(in_param);
        in_post_maybe_compressed.reset();
        path_upload_body = nullptr;
        path_upload_table_to_create.reset();
    }
    else
    {
        in = std::make_unique<ConcatReadBuffer>(std::move(in_param), std::move(in_post_maybe_compressed));
    }

    applyHTTPResponseHeaders(response, http_response_headers_override);

    /// Capture data needed for Content-Disposition computation from the surrounding scope. The
    /// filename normally comes from the URL path component verbatim (preserving the case the user
    /// wrote, e.g. `hits.CSV.gz`); when the path did not name a table it is empty and a
    /// `result.<format>.<compression>` fallback is built below.
    ///
    /// An explicit output-format override (`output_format` / `format`) changes the bytes, so the
    /// path's format extension would be wrong (e.g. `/hits.CSV?output_format=Native` sends `Native`).
    /// In that case rebuild the filename from the path table name plus the override format (which
    /// carries the user's casing — the path-derived format goes to `default_format`, not these). The
    /// `compression` setting is handled similarly: if the response is compressed but the path
    /// filename does not already carry that extension (`/hits.CSV?compression=gz`), it is appended.
    String disposition_filename = path_info.filename_for_disposition;
    String disposition_base = path_info.table;
    String disposition_path_format = path_info.format;
    String disposition_compression = settings[Setting::compression];
    /// Only advertise a compression suffix when a codec is actually selected. The response-buffer setup
    /// wraps via `chooseCompressionMethod` and skips wrapping when it returns `None` (the recognized no-op
    /// hints `none` / `auto`), so mirror that here — otherwise a plain response would get a misleading
    /// `.none` / `.auto` suffix in the attachment filename.
    if (!disposition_compression.empty()
        && chooseCompressionMethod({}, disposition_compression) == CompressionMethod::None)
        disposition_compression.clear();
    /// Canonicalize the compression to its file-extension form (`gzip` -> `gz`, `zstd` -> `zst`, …) so
    /// the `Content-Disposition` filename uses the same suffix as the URL path. Otherwise an accepted
    /// alias would duplicate the extension: `/hits.CSV.gz?compression=gzip` has a path filename of
    /// `hits.CSV.gz` but a raw `gzip` setting, and appending `.gzip` would yield `hits.CSV.gz.gzip`.
    /// Unknown values are left as-is (the response-buffer setup throws on them anyway).
    if (!disposition_compression.empty())
        if (String canonical = canonicalizeCompressionExtension(disposition_compression); !canonical.empty())
            disposition_compression = std::move(canonical);
    String disposition_format_override = !settings[Setting::output_format].value.empty()
        ? settings[Setting::output_format].value
        : settings[Setting::format].value;
    auto set_query_result
        = [&response, &used_output, this, disposition_filename, disposition_base, disposition_path_format, disposition_compression, disposition_format_override]
        (const QueryResultDetails & details)
    {
        response.add("X-ClickHouse-Query-Id", details.query_id);

        if (details.framed)
            used_output.framed = true;

        if (!(http_response_headers_override && http_response_headers_override->contains(Poco::Net::HTTPMessage::CONTENT_TYPE))
            && details.content_type)
            response.setContentType(*details.content_type);

        if (details.format)
            response.add("X-ClickHouse-Format", *details.format);

        /// A framed response has the content type of the framing format,
        /// so the content type of the output format, which is in the payload, goes separately.
        if (details.format_content_type)
            response.add("X-ClickHouse-Format-Content-Type", *details.format_content_type);

        if (details.timezone)
            response.add("X-ClickHouse-Timezone", *details.timezone);

        if (details.query_cache_entry_created_at)
            response.add("Age", std::to_string(std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now() - *details.query_cache_entry_created_at).count()));

        if (details.query_cache_entry_expires_at)
            response.add("Expires", std::format("{:%a, %d %b %Y %H:%M:%S} GMT", *details.query_cache_entry_expires_at));

        /// Set Content-Disposition: attachment for `INTO OUTFILE`, binary and compressed responses, unless the handler
        /// already configured a `Content-Disposition` header. A `predefined_query_handler` /
        /// `dynamic_query_handler` may set `Content-Disposition: inline` or a fixed filename via
        /// `http_response_headers`; that explicit contract must win over the automatic attachment,
        /// mirroring the `Content-Type` guard above.
        /// Configured HTTP header names are case-insensitive, so match `Content-Disposition` that way —
        /// a config spelling like `content-disposition` is applied earlier and must still suppress the
        /// automatic attachment header below.
        bool content_disposition_configured = false;
        if (http_response_headers_override)
            for (const auto & header : *http_response_headers_override)
                if (boost::iequals(header.first, "Content-Disposition"))
                {
                    content_disposition_configured = true;
                    break;
                }
        bool response_is_binary = details.format && isBinaryOutputFormat(*details.format);
        bool response_is_compressed = !disposition_compression.empty();
        String out_file_name;
        if (details.out_file)
        {
            out_file_name = *details.out_file;
            if (size_t last_separator = out_file_name.find_last_of("/\\"); last_separator != String::npos)
                out_file_name = out_file_name.substr(last_separator + 1);
        }
        if (!content_disposition_configured && (details.out_file || response_is_binary || response_is_compressed))
        {
            String filename;
            if (!out_file_name.empty())
            {
                /// The `INTO OUTFILE` name describes the file before the response compression.
                filename = out_file_name;
                if (response_is_compressed)
                    filename += "." + disposition_compression;
            }
            else if (!disposition_format_override.empty())
            {
                /// An explicit `output_format` / `format` override supersedes the path's format
                /// extension; rebuild from the path table name (or `result`) + the override format.
                filename = (disposition_base.empty() ? "result" : disposition_base) + "." + disposition_format_override;
                if (response_is_compressed)
                    filename += "." + disposition_compression;
            }
            else if (!disposition_filename.empty()
                && (disposition_path_format.empty() || !details.format || *details.format == disposition_path_format))
            {
                /// The path filename already reflects the effective output format (both `path_info.format`
                /// and `details.format` are canonical format names), so keep it — it preserves the user's
                /// casing (`/hits.csv`).
                filename = disposition_filename;
                /// The response is compressed (e.g. via `?compression=gz`); make sure the path-derived
                /// filename ends with the effective compression extension instead of advertising bytes
                /// it does not carry.
                if (response_is_compressed)
                {
                    const String compression_suffix = "." + disposition_compression;
                    if (!filename.ends_with(compression_suffix))
                        filename += compression_suffix;
                }
            }
            else if (details.format)
            {
                /// The effective output format (`details.format`) differs from the path's extension —
                /// this happens when a query-level `SETTINGS output_format = …` / `format = …` (applied
                /// inside `executeQuery`, after `disposition_format_override` was captured from the
                /// URL/profile settings) overrides the path. Honor the same "explicit override wins over
                /// the path extension" contract by rebuilding the filename from the path table name (or
                /// `result`) + the effective format.
                filename = (disposition_base.empty() ? "result" : disposition_base) + "." + *details.format;
                if (response_is_compressed)
                    filename += "." + disposition_compression;
            }
            else
            {
                /// No filename from the URL path: build `result.<format>[.<compression>]`.
                filename = "result";
                if (details.format)
                {
                    filename += ".";
                    filename += *details.format;
                }
                if (response_is_compressed)
                {
                    filename += ".";
                    filename += disposition_compression;
                }
            }
            /// Sanitize filename: strip control and quote characters to avoid header injection, and the
            /// path separators `/` and `\` so a back-quoted, percent-encoded path component (e.g.
            /// `` `..%2F..%2Fout.Native` ``, whose encoded slashes the path parser preserves as data) cannot
            /// put request-controlled path-traversal metadata into the attachment filename.
            String safe;
            safe.reserve(filename.size());
            for (char c : filename)
            {
                if (isControlOrDeleteASCII(c) || c == '"' || c == '\\' || c == '/')
                    continue;
                safe += c;
            }
            response.set("Content-Disposition", "attachment; filename=\"" + safe + "\"");
        }

        for (const auto & [name, value] : details.additional_headers)
            setConfiguredHTTPResponseHeader(response, name, value);
    };

    auto handle_exception_in_output_format = [&, session_id, close_session](IOutputFormat & current_output_format,
                                                 const String & format_name,
                                                 const ContextPtr & context_,
                                                 const std::optional<FormatSettings> & format_settings)
    {
        const auto & framing = current_output_format.getFraming();

        /// Latch the fail-close guard for framed responses here as well, not only in
        /// `set_query_result`. On the exception path `executeQuery` deliberately swallows a failure
        /// of the `set_result_details` callback (see the
        /// `execute_query_calling_empty_set_result_func_on_exception` failpoint and the `04629`
        /// test), so the callback may never run even though the response is about to be written
        /// through a framing format. Without this, a second failure - while writing the exception
        /// packet or while closing the response - would make `trySendExceptionToClient` miss the
        /// framed fast path and append a plain `__exception__` block after a partial packet stream.
        if (framing)
            used_output.framed = true;

        /// With a framing format, the exception is always written as a separate packet, because the
        /// client parses the response as a stream of packets. Otherwise the exception is written into
        /// the output format if the format supports it and the corresponding setting is enabled.
        if (framing || (settings[Setting::http_write_exception_in_output_format] && current_output_format.supportsWritingException()))
        {
            /// If wait_end_of_query=true in case of an exception all data written to output format during query execution will be
            /// ignored, so we cannot write exception message in current output format as it will be also ignored.
            /// Instead, we create exception_writer function that will write exception in required format
            /// and will use it later in trySendExceptionToClient when all buffers will be prepared.
            if (wait_end_of_query)
            {
                auto header = current_output_format.getPort(IOutputFormat::PortKind::Main).getHeader();
                FramingOutputFormat framing_format = framing
                    ? SettingFieldFramingOutputFormatTraits::fromString(framing->getName()) : FramingOutputFormat::None;

                /// The buffered output is discarded on an exception, so the framing format is recreated
                /// below from `framing_format` alone. Carry over the log and profile-events queues that
                /// were attached during parsing and planning (the `framing` object goes out of scope
                /// before this writer runs, so the queues are captured by value here) - otherwise the
                /// framed exception response would drop the `log` / `profile_events` packets that the
                /// streaming path and the documentation promise.
                std::shared_ptr<InternalTextLogsQueue> framing_logs_queue = framing ? framing->getLogsQueue() : nullptr;
                InternalProfileEventsQueuePtr framing_profile_events_queue = framing ? framing->getProfileEventsQueue() : nullptr;
                String framing_profile_events_host_name = framing ? framing->getProfileEventsHostName() : "";
                UInt64 framing_profile_events_period_us = framing ? framing->getProfileEventsPeriodMicroseconds() : 0;

                used_output.exception_writer = [&, format_name, framing_format, header, context_, format_settings, session_id, close_session,
                    framing_logs_queue, framing_profile_events_queue, framing_profile_events_host_name, framing_profile_events_period_us](WriteBuffer & buf, int code, const String & message)
                {
                    if (used_output.out_holder->isCanceled())
                    {
                        chassert(buf.isCanceled());
                        return;
                    }

                    drainRequestIfNeeded(request, response);
                    used_output.out_holder->setExceptionCode(code);

                    if (framing_format != FramingOutputFormat::None)
                    {
                        /// All the output buffered so far is discarded, so the framing format is created
                        /// anew, and the response consists of the auxiliary packets (logs, profile events)
                        /// accumulated so far followed by a single exception packet.
                        auto framing_for_exception = createFramingFormat(
                            framing_format, buf, format_settings ? *format_settings : getFormatSettings(context_), {.is_http = true});
                        if (framing_logs_queue)
                            framing_for_exception->setLogsQueue(framing_logs_queue);
                        if (framing_profile_events_queue)
                            framing_for_exception->setProfileEventsQueue(
                                framing_profile_events_queue, framing_profile_events_host_name, framing_profile_events_period_us);
                        framing_for_exception->setException(message);
                        framing_for_exception->finalize();
                    }
                    else
                    {
                        auto output_format = FormatFactory::instance().getOutputFormat(format_name, buf, header, context_, format_settings);
                        output_format->setException(message);
                        output_format->finalize();
                    }
                    releaseOrCloseSession(session_id, close_session);
                    used_output.finalize();
                    used_output.exception_is_written = true;
                };
            }
            else
            {
                if (used_output.out_holder->isCanceled())
                    return;

                /// The format was finalized before the query failed (it was killed while the format wrote its epilogue),
                /// so the exception can't be written into it anymore. `trySendExceptionToClient` sends it instead.
                if (!framing && current_output_format.isFinalized())
                    return;

                bool with_stacktrace = (params.getParsed<bool>("stacktrace", false) && server.config().getBool("enable_http_stacktrace", true));
                ExecutionStatus status = ExecutionStatus::fromCurrentException("", with_stacktrace);

                drainRequestIfNeeded(request, response);
                used_output.out_holder->setExceptionCode(status.code);
                if (framing)
                    framing->setException(status.message);
                else
                    current_output_format.setException(status.message);
                current_output_format.finalize();
                /// The output format may defer finalizing the framing format (see
                /// `deferFramingFinalize`); finalize it here so the exception packet is written.
                /// `finalize` is idempotent, so this is a no-op if it was already finalized.
                if (framing)
                    framing->finalize();
                releaseOrCloseSession(session_id, close_session);
                used_output.finalize();

                used_output.exception_is_written = true;
            }
        }
    };

    auto query_finish_callback = [&]()
    {
        releaseOrCloseSession(session_id, close_session);

        /// Flush all the data from one buffer to another. For a plain response the callback runs
        /// before the QueryFinish entry is recorded (inside `finishExecutedQuery`), so the
        /// NetworkSendElapsedMicroseconds/NetworkSendBytes of this flush are attributed to the
        /// query. For a framed response it runs after the QueryFinish entry instead (the framed
        /// stream tail must include the packets emitted by the query-finish logging, and closing
        /// the response must come after that - see `executeQuery.h`), so the send counters of the
        /// response tail are not part of the query's snapshot, like the trailing sends of the
        /// native protocol.
        used_output.finalize();
    };

    /// The callback that `executeQuery` calls after the quota checks, before the query reads its data.
    /// It sends a deferred HTTP 100 Continue response, so that a request rejected by a quota does not transfer the body.
    /// It also creates the destination table of a path upload: at this point the request is accounted by the quota,
    /// it is in the list of processes with its limits, and the body can be read for the schema inference.
    HTTPContinueCallback http_continue_callback = {};
    const bool defer_http_continue = shouldDeferHTTP100Continue(request);
    bool http_continue_callback_is_called = false;
    if (defer_http_continue || path_upload_table_to_create)
    {
        http_continue_callback
            = [&request, &response, &context, &path_upload_table_to_create, &http_continue_callback_is_called, &http_continue_sent, path_upload_body, defer_http_continue]()
        {
            /// `executeQuery` calls it once more when an asynchronous insert is executed synchronously instead.
            if (std::exchange(http_continue_callback_is_called, true))
                return;

            if (defer_http_continue && !http_continue_sent && request.getExpectContinue() && response.getStatus() == HTTPResponse::HTTP_OK)
            {
                response.sendContinue();
                if (path_upload_body && path_upload_body->eof())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "HTTP PUT table uploads require a non-empty request body");
            }

            if (path_upload_table_to_create)
                createTableForHTTPPathUploadIfNotExists(
                    path_upload_table_to_create->table_id, path_upload_table_to_create->format, *path_upload_table_to_create->body, context);
        };
    }

    QueryFlags query_flags;
    /// Streaming `INSERT` needs the parser to stop at the end of the URL-provided query so the
    /// request body stays intact for the input format. Only enable this when the URL query
    /// alone already begins with an `INSERT` statement, otherwise we would break the legacy
    /// behavior of splitting SQL text between the `query` parameter and the request body.
    /// Leading whitespace and SQL comments are skipped so that forms like `/*trace*/ INSERT ...`
    /// also take the streaming-safe parse path.
    auto url_query_starts_with_insert = [&query]()
    {
        Lexer lexer(query.data(), query.data() + query.size());
        Token token = lexer.nextToken();
        while (!token.isSignificant() && !token.isEnd() && !token.isError())
            token = lexer.nextToken();
        if (token.type != TokenType::BareWord)
            return false;
        static constexpr std::string_view kw = "INSERT";
        if (static_cast<size_t>(token.end - token.begin) != kw.size())
            return false;
        for (size_t j = 0; j < kw.size(); ++j)
            if (toUpperIfAlphaASCII(token.begin[j]) != kw[j])
                return false;
        return true;
    };
    query_flags.parse_query_from_initial_buffer
        = settings[Setting::input_format_max_block_wait_ms] != 0 && url_query_starts_with_insert();
    /// A handler with a stored query appends the request body to its query text only as the data of an `INSERT` (see
    /// `SQLDefinedHandler::feeds_request_body_to_query`). Parse the query from the stored text alone, so that the body
    /// is never parsed as SQL: otherwise a query without a literal data boundary, such as `INSERT INTO t SELECT x FROM
    /// input('x UInt64')` without `FORMAT`, would be extended by a body starting with `UNION ALL SELECT ...`.
    if (body_contract_known && feeds_request_body_to_query)
        query_flags.parse_query_from_initial_buffer = true;
    query_flags.parse_server_owned_query_without_limits = has_server_owned_query;
    query_flags.http_response_headers_from_request = http_response_headers_from_request;

    executeQuery(
        std::move(in),
        *used_output.out_maybe_delayed_and_compressed,
        context,
        set_query_result,
        query_flags,
        {},
        handle_exception_in_output_format,
        query_finish_callback,
        http_continue_callback);
}

void HTTPHandler::rejectRequestInput(const String & input) const
{
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Handler `{}` with SQL SECURITY {} does not accept `{}` in a request: its query does not run as the "
        "requesting user, so a request can choose only the output format (`default_format`, `output_format` or the "
        "`X-ClickHouse-Format` header) and query parameters",
        introspection_handler_name, magic_enum::enum_name(*sql_security_type), input);
}

ContextMutablePtr HTTPHandler::makeSQLSecurityQueryContext(const ContextPtr & caller_context) const
{
    auto query_context = Context::createCopy(server.context()->getGlobalContext());
    query_context->makeQueryContext();
    /// The client info of a normal query of this request: the query kind, the addresses, the interface.
    query_context->setClientInfo(caller_context->getClientInfo());

    if (*sql_security_type == SQLSecurityType::DEFINER)
    {
        if (!sql_security_definer)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Handler `{}` with SQL SECURITY DEFINER has no definer", introspection_handler_name);
        query_context->setUser(query_context->getAccessControl().getID<User>(*sql_security_definer));
        /// So the remote parts of the query authenticate as the definer as well.
        query_context->setCurrentUserName(*sql_security_definer);
        query_context->setInitialUserName(*sql_security_definer);
    }
    else
    {
        query_context->setCurrentUserName({});
        query_context->setInitialUserName({});
    }

    /// The stricter of the caller's and the definer's readonly modes (1 is stricter than 2).
    const UInt64 caller_readonly = caller_context->getSettingsRef()[Setting::readonly].value;
    const UInt64 definer_readonly = query_context->getSettingsRef()[Setting::readonly].value;
    const UInt64 readonly = (caller_readonly == 1 || definer_readonly == 1) ? 1 : std::max(caller_readonly, definer_readonly);
    query_context->setSetting("readonly", Field(readonly));
    return query_context;
}

bool HTTPHandler::trySendExceptionToClient(
    int exception_code, const std::string & message, HTTPServerRequest & request, HTTPServerResponse & response, Output & used_output)
try
{
    if (!used_output.out_holder && !used_output.exception_is_written)
    {
        /// If nothing was sent yet and we don't even know if we must compress the response.
        /// Most successful requests set chunked transfer encoding while preparing the query output.
        /// Exceptions raised before that point still need a bounded response so a drained HTTP/1.1
        /// request can safely reuse its connection.
        if (response.getKeepAlive() && request.getVersion() == HTTPServerRequest::HTTP_1_1 && !response.hasContentLength())
            response.setChunkedTransferEncoding(true);
        auto wb = WriteBufferFromHTTPServerResponse(response, request.getMethod() == HTTPRequest::HTTP_HEAD);
        return wb.cancelWithException(request, exception_code, message, nullptr);
    }

    /// A framed response fails closed once its transmission has started. That covers a failure in
    /// the middle of `Output::finalize` after some of the response was pushed towards the client
    /// (pushing the delayed results, finalizing the compression, closing the response stream) and
    /// a failure of the framed exception delivery itself: when `handle_exception_in_output_format`
    /// throws while writing the terminal `exception` packet (for example while draining the `log`
    /// / `profile_events` queues) after `data` packets were already streamed, the escaped
    /// exception lands here with the packet stream unterminated and `exception_is_written` still
    /// false. In both cases some (or all) of the framed stream is already on the wire. The same
    /// applies when framed packets are merely buffered: even before `response.sent()`, bytes
    /// written into `out_maybe_compressed` / `out_holder` are not discarded by
    /// `cancelWithException` (it keeps non-empty buffers and appends the error message after
    /// them), so the client would receive a partial packet stream followed by a plain error body.
    /// Note that `count` is cumulative (bytes ever consumed by the buffer, not bytes currently
    /// pending in its working buffer), and `out_maybe_compressed` is the buffer the framing
    /// writes into - the topmost of the HTTP compression wrapper, the internal `compress=1`
    /// layer and the response buffer. So framed bytes that a transport compressor has already
    /// swallowed into its internal codec state (where nothing can discard them, and where a
    /// `count` of the buffers below would show nothing) still make this check fire.
    /// Appending anything at that point - whether a fresh framed `exception` stream or the generic
    /// `__exception__` block that `cancelWithException` writes -
    /// would follow a partial packet stream, breaking the "always a stream of packets" contract.
    /// The client observes a truncated response and an aborted connection instead - the same
    /// fail-close rule as for a half-written packet (see `IFramingFormat`). A framed response
    /// that has not produced any output yet takes the paths below instead: the `exception_writer`
    /// set up for `wait_end_of_query` discards the stream buffered in the cascade (which does not
    /// pass through `out_maybe_compressed` until `pushDelayedResults`) and writes a fresh framed
    /// exception response, and the generic path produces a proper HTTP error response.
    /// Deliberately NOT gated on `Output::isFinalized`: `finalized` is latched at the very start
    /// of `Output::finalize`, before `pushDelayedResults` moves anything out of the cascade. Under
    /// `wait_end_of_query` that push can fail before a single delayed byte reaches
    /// `out_maybe_compressed` (finalizing the cascade, reopening a temporary file to re-read it),
    /// and then the response is still untouched - `response.sent()` is false and both counters
    /// are zero - so a clean error response is still possible and fail-close would only turn a
    /// reportable error into an aborted connection for no benefit.
    bool framed_bytes_produced = (used_output.out_maybe_compressed && used_output.out_maybe_compressed->count() > 0)
        || (used_output.out_holder && used_output.out_holder->count() > 0);
    if (used_output.framed && !used_output.exception_is_written
        && (response.sent() || framed_bytes_produced))
    {
        used_output.cancel();
        return false;
    }

    chassert(used_output.out_maybe_compressed);

    /// Destroy CascadeBuffer to actualize buffers' positions and reset extra references
    if (used_output.hasDelayed())
    {
        /// do not call finalize here for CascadeWriteBuffer used_output.out_maybe_delayed_and_compressed,
        /// exception is written into used_output.out_maybe_compressed later
        auto write_buffers = used_output.out_delayed_and_compressed_holder->getResultBuffers();
        /// cancel the rest unused buffers
        for (auto & wb : write_buffers)
            if (isSharedPtrUnique(wb))
                wb->cancel();

        used_output.out_maybe_delayed_and_compressed = used_output.out_maybe_compressed;
        used_output.out_delayed_and_compressed_holder.reset();
    }

    if (used_output.exception_is_written)
    {
        LOG_TRACE(log, "Exception has already been written to output format by current output formatter, nothing to do");
        /// everything has been held by output format write
        return true;
    }

    /// We might have special formatter for exception message.
    if (used_output.exception_writer)
    {
        used_output.exception_writer(*used_output.out_maybe_compressed, exception_code, message);
        return true;
    }

    /// This is the worst case scenario
    /// There is no support from output_format.
    /// output_format either did not faced the exception or did not support the exception writing

    /// A response that was going to be a file download (`INTO OUTFILE`, a binary result, a
    /// `Content-Disposition` from `http_response_headers`) and failed before any of the file was
    /// written carries only the error message. Send it as a plain text page instead of the file, so a
    /// browser shows the error rather than saving it under the file name. Chrome does not save a
    /// response with an error status anyway, and shows its own error page instead of the message.
    /// When the message itself is compressed as the file (the `compression` setting, the compression
    /// in the URL path, `compress=1`), it is still that file, and stays the attachment it was
    /// announced as. The HTTP `Content-Encoding` is not part of the file and does not matter here.
    const auto & top_buffer = *used_output.out_maybe_compressed;
    const bool nothing_written = top_buffer.count() == top_buffer.offset()
        && used_output.out_holder->count() == used_output.out_holder->offset();
    if (!response.sent() && nothing_written
        && !used_output.generic_compression_holder && !used_output.out_compressed_holder
        && response.has("Content-Disposition")
        && Poco::toLower(response.get("Content-Disposition")).starts_with("attachment"))
    {
        response.erase("Content-Disposition");
        response.setContentType("text/plain; charset=UTF-8");
    }

    /// Send the error message into already used (and possibly compressed) stream.
    /// Note that the error message will possibly be sent after some data.
    /// Also HTTP code 200 could have already been sent.
    return used_output.out_holder->cancelWithException(request, exception_code, message, used_output.out_maybe_compressed.get());
}
catch (...)
{
    /// The message could be not sent due to error on allocations
    /// or due to exception in used_output.exception_writer
    /// or because the socket is broken
    tryLogCurrentException(log, "Cannot send exception to client");
    return false;
}

void HTTPHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event)
{
    DB::setThreadName(ThreadName::HTTP_HANDLER);

    session = std::make_unique<Session>(server.context(), ClientInfo::Interface::HTTP, request.isSecure());
    SCOPE_EXIT({ session.reset(); });
    QueryScope query_scope;

    Output used_output;

    /// In case of exception, send stack trace to client.
    bool with_stacktrace = false;

    OpenTelemetry::TracingContextHolderPtr thread_trace_context;
    SCOPE_EXIT({
        // make sure the response status is recorded
        if (thread_trace_context)
            thread_trace_context->root_span.addAttribute("clickhouse.http_status", response.getStatus());
    });

    try
    {
        if (request.getMethod() == HTTPServerRequest::HTTP_OPTIONS)
        {
            processOptionsRequest(response, *server.context()->getServerConnectionConfig());
            return;
        }

        // Parse the OpenTelemetry traceparent header.
        auto & client_trace_context = session->getClientTraceContext();
        if (request.has("traceparent"))
        {
            std::string opentelemetry_traceparent = request.get("traceparent");
            std::string error;
            if (!client_trace_context.parseTraceparentHeader(opentelemetry_traceparent, error))
            {
                LOG_DEBUG(log, "Failed to parse OpenTelemetry traceparent header '{}': {}", opentelemetry_traceparent, error);
            }
            client_trace_context.tracestate = request.get("tracestate", "");
        }

        // Setup tracing context for this thread
        auto context = session->sessionOrGlobalContext();
        thread_trace_context = std::make_unique<OpenTelemetry::TracingContextHolder>("HTTPHandler",
            client_trace_context,
            context->getSettingsRef(),
            context->getOpenTelemetrySpanLog());
        thread_trace_context->root_span.kind = OpenTelemetry::SpanKind::SERVER;
        thread_trace_context->root_span.addAttribute(
            "clickhouse.uri", [&] { return getURIForLogging(request); });
        thread_trace_context->root_span.addAttribute("http.referer", request.get("Referer", ""));
        thread_trace_context->root_span.addAttribute("http.user.agent", request.get("User-Agent", ""));
        thread_trace_context->root_span.addAttribute("http.method", request.getMethod());

        response.setContentType("text/plain; charset=UTF-8");
        response.add("Access-Control-Expose-Headers", "X-ClickHouse-Query-Id,X-ClickHouse-Summary,X-ClickHouse-Progress,X-ClickHouse-Server-Display-Name,X-ClickHouse-Format,X-ClickHouse-Format-Content-Type,X-ClickHouse-Timezone,X-ClickHouse-Exception-Code,X-ClickHouse-Exception-Tag,Content-Disposition");
        response.set("X-ClickHouse-Server-Display-Name", server_display_name);

        if (!request.get("Origin", "").empty())
            addHTTPOptionHeadersFromConfig(response, *server.context()->getServerConnectionConfig());

        /// For keep-alive to work.
        if (request.getVersion() == HTTPServerRequest::HTTP_1_1)
            response.setChunkedTransferEncoding(true);

        HTMLForm params = [&]()
        {
            try
            {
                return HTMLForm(default_settings, request);
            }
            catch (const Poco::URISyntaxException &)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Malformed HTTP request URI");
            }
        }();

        if (params.getParsed<bool>("stacktrace", false) && server.config().getBool("enable_http_stacktrace", true))
            with_stacktrace = true;

        /// FIXME: maybe this check is already unnecessary.
        /// Workaround. Poco does not detect 411 Length Required case.
        /// SQL-defined handlers (CREATE HANDLER) may run mutating queries over PUT and DELETE, in which case those
        /// methods carry a request body just like POST. Without Content-Length a non-chunked PUT body is read until
        /// EOF - so a dropped connection would be accepted as a partial INSERT - and a non-chunked DELETE is treated
        /// as an empty body. Require the length up front for these methods too, matching the POST contract.
        ///
        /// But require it only when the body is actually consumed - either by the handler's query
        /// (`consumes_request_body`) or by the form/multipart parsing that the handler layer itself performs. A
        /// handler such as `CREATE HANDLER h URL '/x' METHODS (DELETE) AS SELECT 1` never looks at the body, and
        /// demanding `Content-Length: 0` from every ordinary HTTP client would make that class of handlers unusable.
        /// The same applies to `POST` when the handler's body contract is known (a handler with a stored query): a
        /// plain `curl -X POST` sends neither a body nor `Content-Length`, and a handler that never reads the body
        /// must accept it. For the dynamic query handler `POST` keeps the historical unconditional requirement: its
        /// body may be the rest of the query text or the data of an `INSERT`, so it has to assume that it is consumed.
        ///
        /// Accepting a lengthless non-chunked `POST`/`PUT` here is framing-safe even if the client does send
        /// bytes: the request stream stays unbounded (EOF-delimited), so `HTTPServerRequest::canKeepAlive`
        /// returns false, `HTTPServerResponse::writeHeaders` advertises `Connection: close`, and
        /// `HTTPServerConnection` closes the socket after the response - the unread bytes can never be
        /// misread as the next request on the connection (pinned by 04826_handler_lengthless_body_keep_alive).
        const auto & method = request.getMethod();
        const bool is_body_carrying_method
            = method == HTTPRequest::HTTP_POST || method == HTTPRequest::HTTP_PUT || method == HTTPRequest::HTTP_DELETE;
        const bool is_path_table_upload = allowMutatingIdempotentMethods(request, params);
        const bool body_may_be_consumed = body_contract_known
            ? (consumes_request_body || requestDeclaresFormBody(request))
            : (is_path_table_upload || method == HTTPRequest::HTTP_POST || requestDeclaresFormBody(request));
        const bool method_requires_content_length = is_body_carrying_method && body_may_be_consumed;
        if (method_requires_content_length && !request.getChunkedTransferEncoding() && !request.hasContentLength())
        {
            throw Exception(ErrorCodes::HTTP_LENGTH_REQUIRED,
                            "The Transfer-Encoding is not chunked and there "
                            "is no Content-Length header for a {} request", method);
        }

        processQuery(request, params, response, used_output, query_scope, write_event);
        if (request_credentials)
            LOG_DEBUG(log, "Authentication in progress...");
        else
            LOG_DEBUG(log, "Done processing query");
    }
    catch (...)
    {
        SCOPE_EXIT({
            request_credentials.reset(); // ...so that the next requests on the connection have to always start afresh in case of exceptions.
        });

        tryLogCurrentException(log);

        /** If exception is received from remote server, then stack trace is embedded in message.
          * If exception is thrown on local server, then stack trace is in separate field.
          */
        const bool include_version = session && session->sessionContext();
        ExecutionStatus status = ExecutionStatus::fromCurrentException("", with_stacktrace, include_version);
        auto error_sent = trySendExceptionToClient(status.code, status.message, request, response, used_output);

        used_output.cancel();

        if (!error_sent && thread_trace_context)
                thread_trace_context->root_span.addAttribute("clickhouse.exception", "Cannot flush data to client");

        if (thread_trace_context)
            thread_trace_context->root_span.addAttribute(status);
    }
}

void HTTPHandler::releaseOrCloseSession(const String & session_id, bool close_session)
{
    if (!session_id.empty())
    {
        if (close_session)
            session->closeSession(session_id);
        else
            session->releaseSessionID();
    }
}

DynamicQueryHandler::DynamicQueryHandler(
    IServer & server_,
    const HTTPHandlerConnectionConfig & connection_config_,
    const std::string & param_name_,
    const HTTPResponseHeaderSetup & http_response_headers_override_,
    const std::string & url_prefix_,
    HTTPPathHintsPtr path_hints_,
    bool parse_http_path_,
    bool allow_path_table_uploads_,
    bool allow_aws_signature_v4_)
    : HTTPHandler(server_, connection_config_, "DynamicQueryHandler", http_response_headers_override_, url_prefix_, std::move(path_hints_))
    , param_name(param_name_)
    , parse_http_path(parse_http_path_)
    , allow_path_table_uploads(allow_path_table_uploads_)
    , allow_aws_signature_v4(allow_aws_signature_v4_)
{
}

bool DynamicQueryHandler::allowMutatingIdempotentMethods(const HTTPServerRequest & request, const HTMLForm & params) const
{
    /// The catch-all factory only routes PUT requests whose last path component has a format suffix.
    /// The full path is validated after authentication and path parsing in HTTPHandler::processQuery.
    return allow_path_table_uploads
        && param_name == "query"
        && request.getMethod() == Poco::Net::HTTPRequest::HTTP_PUT
        && !params.has(param_name)
        && !mayBeParsedAsMultipartFormData(request);
}

bool DynamicQueryHandler::customizeQueryParam(NameToNameMap & query_parameters, const std::string & key, const std::string & value)
{
    if (key == param_name)
        return true;    /// do nothing

    if (startsWith(key, QUERY_PARAMETER_NAME_PREFIX))
    {
        /// Save name and values of substitution in dictionary.
        const String parameter_name = key.substr(strlen(QUERY_PARAMETER_NAME_PREFIX));

        query_parameters.emplace(parameter_name, value);
        return true;
    }

    return false;
}

bool DynamicQueryHandler::isQueryTextParameter(const std::string & name) const
{
    /// Case-insensitive, like the params.get(param_name) lookup in getQuery.
    return Poco::icompare(name, param_name) == 0 || startsWith(name, QUERY_PARAMETER_NAME_PREFIX);
}

std::string DynamicQueryHandler::getQuery(HTTPServerRequest & request, HTMLForm & params, ContextMutablePtr context, ReadBuffer & body)
{
    /// Only the built-in catch-all enables path uploads. Config-defined handlers keep their query parameters.
    if (allow_path_table_uploads && request.getMethod() == HTTPRequest::HTTP_PUT && params.has(param_name))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "HTTP PUT table uploads do not support the 'query' parameter");

    if (likely(!startsWith(request.getContentType(), "multipart/form-data")))
    {
        /// Part of the query can be passed in the 'query' parameter and the rest in the request body
        /// (http method need not necessarily be POST). In this case the entire query consists of the
        /// contents of the 'query' parameter, a line break and the request body.
        std::string query_param = params.get(param_name, "");
        return query_param.empty() ? query_param : query_param + "\n";
    }

    /// Support for "external data for query processing".
    /// Used in case of POST request with form-data, but it isn't expected to be deleted after that scope.
    ExternalTablesHandler handler(context, params);
    /// The form was created before authentication, so its limits are the server defaults.
    params.setBodyLimits(context->getSettingsRef());
    params.load(request, body, handler);

    std::string full_query;
    NameToNameMap query_parameters = context->getQueryParameters();
    /// Params are of both form params POST and uri (GET params)
    for (const auto & it : params)
    {
        if (it.first == param_name)
        {
            full_query += it.second;
        }
        else
        {
            customizeQueryParam(query_parameters, it.first, it.second);
        }
    }
    context->setQueryParameters(query_parameters);

    return full_query;
}

PredefinedQueryHandler::PredefinedQueryHandler(
    IServer & server_,
    const HTTPHandlerConnectionConfig & connection_config,
    const NameSet & receive_params_,
    const std::string & predefined_query_,
    bool consumes_request_body_,
    bool feeds_request_body_to_query_,
    const CompiledRegexPtr & url_regexp_,
    const std::unordered_map<String, CompiledRegexPtr> & header_name_with_regexp_,
    const HTTPResponseHeaderSetup & http_response_headers_override_)
    : HTTPHandler(server_, connection_config, "PredefinedQueryHandler", http_response_headers_override_)
    , receive_params(receive_params_)
    , predefined_query(predefined_query_)
    , url_regexp(url_regexp_)
    , header_name_with_capture_regexp(header_name_with_regexp_)
    , uses_request_body_param(receive_params_.contains("_request_body"))
{
    setHasServerOwnedQuery();
    setRequestBodyContract(consumes_request_body_, feeds_request_body_to_query_);
}

bool PredefinedQueryHandler::customizeQueryParam(NameToNameMap & query_parameters, const std::string & key, const std::string & value)
{
    auto set_query_parameter = [&query_parameters](const String & name, const String & parameter_value)
    {
        if (!query_parameters.emplace(name, parameter_value).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Duplicate name {} of query parameter", backQuote(name));
    };

    /// `_request_body` is bound from the request body (see `customizeContext`), or from a capture of the `URL REGEXP`
    /// of a SQL-defined handler. Supplying it in the URL query string would leave the body unread. This is checked with
    /// `uses_request_body_param` rather than `receive_params`, which does not contain a captured `_request_body` of a
    /// SQL-defined handler.
    const auto check_not_request_body = [&](const String & name)
    {
        if (uses_request_body_param && name == "_request_body")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The query parameter `_request_body` is bound from the HTTP request body and cannot be passed in the URL");
    };

    check_not_request_body(key);
    if (receive_params.contains(key))
    {
        set_query_parameter(key, value);
        return true;
    }

    if (startsWith(key, QUERY_PARAMETER_NAME_PREFIX))
    {
        /// Save name and values of substitution in dictionary.
        const String parameter_name = key.substr(strlen(QUERY_PARAMETER_NAME_PREFIX));

        check_not_request_body(parameter_name);
        if (receive_params.contains(parameter_name))
            set_query_parameter(parameter_name, value);
        return true;
    }

    return false;
}

void PredefinedQueryHandler::customizeInheritedQueryParams(NameToNameMap & query_parameters)
{
    /// `_request_body` is bound only from the current request: from its body, or from a capture of the `URL REGEXP`
    /// of a SQL-defined handler. A value left in a named session by `SET param__request_body = ...` would make
    /// `getQuery` and `customizeContext` skip reading the body, so the handler would get a stale value instead of the
    /// current body.
    if (uses_request_body_param)
        query_parameters.erase("_request_body");
}

bool PredefinedQueryHandler::isQueryTextParameter(const std::string & name) const
{
    return receive_params.contains(name) || startsWith(name, QUERY_PARAMETER_NAME_PREFIX);
}

void PredefinedQueryHandler::customizeContext(HTTPServerRequest & request, ContextMutablePtr context, ReadBuffer & body)
{
    /// If in the configuration file, the handler's header is regex and contains named capture group
    /// We will extract regex named capture groups as query parameters

    const auto & set_query_params = [&](const char * begin, const char * end, const CompiledRegexPtr & compiled_regex)
    {
        int num_captures = compiled_regex->NumberOfCapturingGroups() + 1;

        std::vector<std::string_view> matches(num_captures);
        std::string_view input(begin, end - begin);
        if (compiled_regex->Match(input, 0, end - begin, re2::RE2::Anchor::ANCHOR_BOTH, matches.data(), num_captures))
        {
            for (const auto & [capturing_name, capturing_index] : compiled_regex->NamedCapturingGroups())
            {
                const auto & capturing_value = matches[capturing_index];

                /// A capture binding `_request_body` would leave the body unread (see below). A configuration-defined
                /// handler binds `_request_body` only from the request body. A SQL-defined handler never has a captured
                /// `_request_body` in `receive_params` (see `makeSQLDefinedHandler`): it binds the capture and appends
                /// the body only to an `INSERT`, so it is not rejected here.
                if (capturing_value.data() && capturing_name == "_request_body" && receive_params.contains(capturing_name))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "The query parameter `_request_body` is bound from the HTTP request body and cannot be captured "
                        "from the URL or a header");

                if (capturing_value.data())
                    context->setQueryParameter(capturing_name, String(capturing_value.data(), capturing_value.size()));
            }
        }
    };

    if (url_regexp)
    {
        const auto & uri = request.getURI();
        set_query_params(uri.data(), find_first_symbols<'?'>(uri.data(), uri.data() + uri.size()), url_regexp);
    }

    for (const auto & [header_name, regex] : header_name_with_capture_regexp)
    {
        /// Use a defaulted lookup like `headersFilter` does: a missing header is treated as an empty string.
        /// A header regex can match the empty string, so the rule may match a request without that header,
        /// and reading it here without a default would raise an exception after the rule has already matched.
        const auto header_value = request.get(header_name, "");
        set_query_params(header_value.data(), header_value.data() + header_value.size(), regex);
    }

    if (unlikely(receive_params.contains("_request_body") && !context->getQueryParameters().contains("_request_body")))
    {
        WriteBufferFromOwnString value;
        const auto & settings = context->getSettingsRef();

        copyDataMaxBytes(body, value, settings[Setting::http_max_request_param_data_size]);
        context->setQueryParameter("_request_body", value.str());
    }
}

std::string PredefinedQueryHandler::getQuery(HTTPServerRequest & request, HTMLForm & params, ContextMutablePtr context, ReadBuffer & body)
{
    /// The form was created before authentication, so its limits are the server defaults.
    params.setBodyLimits(context->getSettingsRef());
    bool body_fields_loaded = false;

    /// A handler may declare `_request_body` alongside form-bindable parameters. Form parsing consumes the
    /// body, while `_request_body` is bound in `customizeContext`, which runs only after `getQuery` - so it
    /// would find the body at EOF and bind an empty string. Preserve a copy of the raw body up front and
    /// parse the form from the copy, so both contracts hold: `_request_body` receives the raw body and the
    /// form fields bind their parameters. The copy is bounded by `http_max_request_param_data_size` - the same
    /// limit `customizeContext` applies when it reads the body itself.
    const auto & preserve_raw_body = [&]
    {
        WriteBufferFromOwnString value;
        copyDataMaxBytes(body, value, context->getSettingsRef()[Setting::http_max_request_param_data_size]);
        context->setQueryParameter("_request_body", value.str());
        return std::make_unique<ReadBufferFromOwnString>(std::move(value.str()));
    };
    const bool wants_request_body
        = receive_params.contains("_request_body") && !context->getQueryParameters().contains("_request_body");

    if (unlikely(startsWith(request.getContentType(), "multipart/form-data")))
    {
        /// Support for "external data for query processing".
        ExternalTablesHandler external_tables_handler(context, params);
        RejectingPartHandler rejecting_handler([this](const String & name) { rejectRequestInput(name); });
        HTMLForm::PartHandler & handler = runsWithSQLSecurity()
            ? static_cast<HTMLForm::PartHandler &>(rejecting_handler) : external_tables_handler;
        if (wants_request_body)
        {
            auto body_copy = preserve_raw_body();
            params.load(request, *body_copy, handler);
        }
        else
            params.load(request, body, handler);
        body_fields_loaded = true;
    }
    else if (unlikely(isContentType(request, "application/x-www-form-urlencoded")))
    {
        /// A urlencoded body carries parameter values for the query, so parse it - but only for a handler that
        /// declares parameters bindable this way, and only on a body-carrying method. `_request_body` alone does
        /// not count: a handler whose only body use is `_request_body` gets the raw body instead of form parsing.
        const bool wants_form_body_params = std::any_of(
            receive_params.begin(), receive_params.end(), [](const String & name) { return name != "_request_body"; });
        const auto & method = request.getMethod();
        const bool body_carrying_method
            = method == HTTPRequest::HTTP_POST || method == HTTPRequest::HTTP_PUT || method == HTTPRequest::HTTP_DELETE;
        if (wants_form_body_params && body_carrying_method)
        {
            if (wants_request_body)
            {
                auto body_copy = preserve_raw_body();
                params.read(*body_copy);
            }
            else
                params.read(body);
            body_fields_loaded = true;
        }
    }

    if (body_fields_loaded)
    {
        /// The parameter loop in `processQuery` ran before the body was parsed, so bind the body-sourced fields
        /// here. Unlike URL parameters they only bind declared query parameters and are never treated as settings
        /// (mirroring the `DynamicQueryHandler` multipart path), and a parameter already bound - e.g. from the
        /// URL query string, which `params` still also contains - keeps its value.
        for (const auto & [key, value] : params)
        {
            String name = key;
            if (startsWith(key, QUERY_PARAMETER_NAME_PREFIX))
                name = key.substr(strlen(QUERY_PARAMETER_NAME_PREFIX));

            if (receive_params.contains(name) && !context->getQueryParameters().contains(name))
                context->setQueryParameter(name, value);
        }
    }

    return predefined_query;
}

SQLDefinedQueryHandler::SQLDefinedQueryHandler(
    IServer & server_,
    const HTTPHandlerConnectionConfig & connection_config,
    const SQLDefinedHandler & handler)
    : PredefinedQueryHandler(
        server_,
        connection_config,
        handler.receive_params,
        handler.query,
        handler.consumes_request_body,
        handler.feeds_request_body_to_query,
        handler.url_match_type == SQLDefinedHandler::URLMatchType::Regexp ? handler.url_regex : CompiledRegexPtr{},
        {},
        std::nullopt)
{
    setIntrospectionHandlerName(handler.name);
    setUsesRequestBodyParam(handler.uses_request_body_param);
    if (handler.sql_security_type)
        setSQLSecurity(*handler.sql_security_type, handler.definer, handler.requires_mutating_method);
}

std::string SQLDefinedQueryHandler::getQuery(HTTPServerRequest & request, HTMLForm & params, ContextMutablePtr context, ReadBuffer & body)
{
    return PredefinedQueryHandler::getQuery(request, params, context, body) + "\n";
}

HTTPRequestHandlerFactoryPtr createDynamicHandlerFactory(IServer & server,
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    std::unordered_map<String, String> & common_headers,
    const std::optional<String> & default_session_user,
    HTTPPathHintsPtr path_hints)
{
    auto query_param_name = config.getString(config_prefix + ".handler.query_param_name", "query");

    /// Optional URL prefix under which this handler is mounted. When set, the prefix is required
    /// to match incoming requests and is stripped before the remaining URL path is parsed as
    /// `database/table.format[.compression]` (or filters / hive partitions). Example config:
    ///   <url_prefix>/api</url_prefix>
    /// A request `GET /api/db/hits.csv` is then processed as if the path were `/db/hits.csv`.
    auto url_prefix = config.getString(config_prefix + ".url_prefix", "");
    /// Normalize the prefix once (strip a trailing slash) before it is used for BOTH the routing filter
    /// below and path stripping in the handler. `addFiltersFromConfig` already installs a `url_prefix`
    /// filter that tolerates a trailing slash (it matches `/api/v1?query=...` for `<url_prefix>/api/v1/`),
    /// so without normalizing, the extra raw-prefix `hasUrlPrefixWithSegmentBoundary` filter below would
    /// reject that same request — a regression for configured prefixes written with a trailing slash.
    while (url_prefix.size() > 1 && url_prefix.ends_with('/'))
        url_prefix.pop_back();

    HTTPHandlerConnectionConfig connection_config(config, config_prefix);
    connection_config.default_session_user = default_session_user;
    HTTPResponseHeaderSetup http_response_headers_override = parseHTTPResponseHeaders(config, config_prefix);
    if (!common_headers.empty())
    {
        if (!http_response_headers_override.has_value())
            http_response_headers_override.emplace();
        http_response_headers_override.value().insert(common_headers.begin(), common_headers.end());
    }

    auto creator = [&server, query_param_name, http_response_headers_override, connection_config, url_prefix, path_hints]() -> std::unique_ptr<DynamicQueryHandler>
    {
        /// A rule without `url_prefix` is matched by its own `url`, which is not a `database/table.format` path.
        const bool parse_http_path = !url_prefix.empty();
        return std::make_unique<DynamicQueryHandler>(
            server, connection_config, query_param_name, http_response_headers_override, url_prefix, path_hints, parse_http_path);
    };

    auto factory = std::make_shared<HandlingRuleHTTPHandlerFactory<DynamicQueryHandler>>(std::move(creator));
    factory->addFiltersFromConfig(config, config_prefix);
    if (!url_prefix.empty())
        factory->addFilter([url_prefix](const auto & request)
        { return hasUrlPrefixWithSegmentBoundary(request.getURI(), url_prefix); });
    return factory;
}

HTTPRequestHandlerFactoryPtr createPredefinedHandlerFactory(IServer & server,
    const Poco::Util::AbstractConfiguration & config,
    const std::string & config_prefix,
    std::unordered_map<String, String> & common_headers,
    const std::optional<String> & default_session_user)
{
    if (!config.has(config_prefix + ".handler.query"))
        throw Exception(ErrorCodes::NO_ELEMENTS_IN_CONFIG, "There is no path '{}.handler.query' in configuration file.", config_prefix);

    std::string predefined_query = config.getString(config_prefix + ".handler.query");
    /// Remove leading and trailing whitespace that may come from XML formatting in the config file.
    /// This prevents whitespace from being interpreted as data for binary formats like MsgPack.
    boost::algorithm::trim(predefined_query);

    /// The stored query is server-owned and can be accepted with parser limits higher than the defaults.
    /// Parse it without parser depth or backtrack limits while discovering its query parameters, just as it
    /// is parsed when the handler serves a request.
    const char * query_begin = predefined_query.data();
    const char * query_end = query_begin + predefined_query.size();
    ParserQuery parser(query_end);
    auto query_ast = parseQuery(parser, query_begin, query_end, "predefined query handler", 0, 0, 0);
    NameSet analyze_receive_params = analyzeReceiveQueryParams(query_ast);
    /// The body contract of the stored query, as for a SQL-defined handler, see `makeSQLDefinedHandler`.
    const bool feeds_request_body_to_query = queryConsumesRequestBody(*query_ast);
    const bool consumes_request_body = feeds_request_body_to_query || analyze_receive_params.contains("_request_body");

    HTTPHandlerConnectionConfig connection_config(config, config_prefix);
    connection_config.default_session_user = default_session_user;

    /// Regular expressions from the rule's url/headers whose named capturing groups are referenced by the query;
    /// their captured values are passed to the query as parameters by PredefinedQueryHandler::customizeContext.
    auto regexps = HTTPHandlerRegexpsWithNamedGroups::fromConfig(config, config_prefix, analyze_receive_params);

    HTTPResponseHeaderSetup http_response_headers_override = parseHTTPResponseHeaders(config, config_prefix);
    if (!common_headers.empty())
    {
        if (!http_response_headers_override.has_value())
            http_response_headers_override.emplace();
        http_response_headers_override.value().insert(common_headers.begin(), common_headers.end());
    }

    auto creator = [
        &server,
        analyze_receive_params,
        predefined_query,
        consumes_request_body,
        feeds_request_body_to_query,
        url_regexp = regexps.url_regexp,
        headers_name_with_regexp = std::move(regexps.headers_name_with_regexp),
        http_response_headers_override,
        connection_config]
        -> std::unique_ptr<PredefinedQueryHandler>
    {
        return std::make_unique<PredefinedQueryHandler>(
            server,
            connection_config,
            analyze_receive_params,
            predefined_query,
            consumes_request_body,
            feeds_request_body_to_query,
            url_regexp,
            headers_name_with_regexp,
            http_response_headers_override);
    };
    auto factory = std::make_shared<HandlingRuleHTTPHandlerFactory<PredefinedQueryHandler>>(std::move(creator));
    factory->addFiltersFromConfig(config, config_prefix);
    return factory;
}

void HTTPHandler::Output::pushDelayedResults() const
{
    /// Test-only: emulate a failure before any delayed byte reaches the real response (finalizing
    /// the cascade, reopening a temporary file to re-read it). A framed response must still get a
    /// proper HTTP error response here, not an aborted connection (see `trySendExceptionToClient`).
    fiu_do_on(FailPoints::http_push_delayed_results_throw,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault before pushing the delayed results");
    });

    auto * cascade_buffer = typeid_cast<CascadeWriteBuffer *>(out_maybe_delayed_and_compressed.get());
    if (!cascade_buffer)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected CascadeWriteBuffer");

    cascade_buffer->finalize();
    auto write_buffers = cascade_buffer->getResultBuffers();

    if (write_buffers.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "At least one buffer is expected to overwrite result into HTTP response");

    ConcatReadBuffer::Buffers read_buffers;
    for (auto & write_buf : write_buffers)
    {
        if (auto * write_buf_concrete = dynamic_cast<TemporaryDataBuffer *>(write_buf.get()))
        {
            if (auto reread_buf = write_buf_concrete->read())
            {
                read_buffers.emplace_back(std::move(reread_buf));
            }
        }

        if (auto * write_buf_concrete = dynamic_cast<IReadableWriteBuffer *>(write_buf.get()))
        {
            if (auto reread_buf = write_buf_concrete->tryGetReadBuffer())
            {
                read_buffers.emplace_back(std::move(reread_buf));
            }
        }
    }

    if (!read_buffers.empty())
    {
        ConcatReadBuffer concat_read_buffer(std::move(read_buffers));
        copyData(concat_read_buffer, *out_maybe_compressed);
    }
}

void HTTPHandler::Output::finalize()
{
    if (finalized)
        return;
    finalized = true;

    if (hasDelayed())
        pushDelayedResults();

    /// Test-only: emulate a failure in the middle of finalizing the response - after the delayed
    /// results were pushed towards the client, but before the response stream is closed. A framed
    /// response must fail closed here (see `trySendExceptionToClient`).
    fiu_do_on(FailPoints::http_output_finalize_throw,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault while finalizing the HTTP response");
    });

    if (out_delayed_and_compressed_holder)
        out_delayed_and_compressed_holder->finalize();
    if (out_compressed_holder)
        out_compressed_holder->finalize();
    if (generic_compression_holder)
        generic_compression_holder->finalize();
    if (wrap_compressed_holder)
        wrap_compressed_holder->finalize();
    if (out_holder)
        out_holder->finalize();
}

void HTTPHandler::Output::cancel()
{
    if (canceled)
        return;
    canceled = true;

    if (out_delayed_and_compressed_holder)
        out_delayed_and_compressed_holder->cancel();
    if (out_compressed_holder)
        out_compressed_holder->cancel();
    if (generic_compression_holder)
        generic_compression_holder->cancel();
    if (wrap_compressed_holder)
        wrap_compressed_holder->cancel();
    if (out_holder)
        out_holder->cancel();
}
}
